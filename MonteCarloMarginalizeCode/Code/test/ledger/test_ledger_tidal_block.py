"""Ledger runs with tidal_block "lambda_tilde": block A holds lambda_tilde (RIFT/ledger/space.py) and the
proposal learns its square root (proposal.TidalBlockProposal).  The oracles use lalsimutils'
lambda_tilde and uniform draws of lambda1 and lambda2, never the density under test."""
import json
import os
import shutil
import subprocess
import sys

import numpy as np
import pytest
from scipy import integrate, stats

import fake_engine
from ledger_common import RIFT_RUN, _command, run_bounded, verify_as
from RIFT import lalsimutils
from RIFT.ledger import adapt, controller, proposal, space
from RIFT.ledger.backends._sky_proposal import plan_pilot_rows

RANGES = {"equal": ((0.0, 5000.0), (0.0, 5000.0)), "unequal, lower edges": ((300.0, 2000.0), (500.0, 4000.0)),
          "lambda1 = 0": ((0.0, 0.0), (0.0, 5000.0)), "lambda2 fixed": ((200.0, 3000.0), (700.0, 700.0))}


def _lambda_tilde(delta, l1, l2):
    return lalsimutils.tidal_lambda_tilde(1.0 + delta, 1.0 - delta, l1, l2)[0]


@pytest.mark.parametrize("name", RANGES)
def test_the_prior_of_lambda_tilde_is_that_of_uniform_lambdas(name):
    """Protects: the prior density of lambda_tilde given delta, which every weight carries.
    Oracle: it integrates to one, and its distribution function is that of independent uniform draws."""
    r1, r2 = RANGES[name]
    box = space.Box([1.1, 1.4], [0.02, 0.25], 0.05, r1, r2, tidal_block="lambda_tilde")
    rng = np.random.default_rng(1)
    for delta in (0.0, 0.1, 0.6, 0.95):
        ends = [_lambda_tilde(delta, a, b) for a in r1 for b in r2]
        x = np.unique(np.concatenate([np.linspace(min(ends), max(ends), 20001), ends]))
        p = np.exp(box.ln_prior_lambda_tilde(delta, 0.5 * (x[1:] + x[:-1])))
        cdf = np.concatenate([[0.0], np.cumsum(p * np.diff(x))])
        assert cdf[-1] == pytest.approx(1.0, abs=1e-6), delta
        draws = _lambda_tilde(delta, rng.uniform(*r1, 20000), rng.uniform(*r2, 20000))
        assert stats.kstest(draws, lambda y: np.interp(y, x, cdf)).pvalue > 1e-3, delta
        outside = [min(ends) - 1.0, max(ends) + 1.0]
        assert np.all(np.isneginf(box.ln_prior_lambda_tilde(delta, outside)))


@pytest.mark.parametrize("coords", ["prior", "mc", "mu"])
@pytest.mark.parametrize("name", RANGES)
def test_plan_weights_are_exact(name, coords):
    """Protects: p(A) / q(A) of a plan is the weight of its grid rows, lambda1 and lambda2 included: the
    prior of block A, the position on the segment of constant lambda_tilde, the square root's Jacobian,
    the fold in delta and the mu coordinates.  Oracle: calibration.  For a normalised density g on
    (mc, delta, s1z, s2z, lambda1, lambda2), the mean of (p / q) g / p over draws of q is one, with p over
    the masses and spins from a box without tides and 1 / width for each lambda that varies."""
    r1, r2 = RANGES[name]
    masses = dict(mc_range=[1.1, 1.4], eta_range=[0.16, 0.25], chi_max=0.4)
    box = space.Box(lambda1_range=r1, lambda2_range=r2, tidal_block="lambda_tilde", **masses)
    centre, sd = np.array([1.25, 0.12, 0.10, -0.12]), np.array([0.02, 0.08, 0.05, 0.05])
    vary = [i for i, r in enumerate((r1, r2)) if r[1] > r[0]]
    lam = {i: stats.truncnorm(-1.25, 3.75, loc=r[0] + 0.25 * (r[1] - r[0]), scale=0.2 * (r[1] - r[0]))
           for i, r in enumerate((r1, r2)) if i in vary}
    rng = np.random.default_rng(2)
    g4 = centre + sd * rng.standard_normal((4000, 4))
    signed, g4[:, 1] = g4[:, 1].copy(), np.abs(g4[:, 1])
    l1, l2 = (lam[i].rvs(4000, random_state=rng) if i in vary else np.full(4000, r[0]) for i, r in enumerate((r1, r2)))
    rows = np.column_stack([g4, _lambda_tilde(g4[:, 1], l1, l2)])
    if coords == "prior":
        prop, n = proposal.PriorProposal(box, 7), 60000
    else:
        cls, n = proposal.FITTED[coords, "lambda_tilde"], 12000
        y = cls.to_fit(rows)
        y[:, 1] = signed                         # a component off delta = 0, so its two folds differ
        prop = cls.from_covariances([1.0], [y.mean(axis=0)], [1.5 * np.cov(y.T)], y.mean(axis=0), 3 * np.cov(y.T), a=0.2, seed=8)
    pl = proposal.draw_plan(prop, box, 1, 0, n)
    a, g = pl["a"][pl["ok"]], pl["grid"][pl["ok"]]
    np.testing.assert_allclose(space.summaries(g)["lambda_tilde"], a[:, 4], rtol=1e-9)
    ln_g = np.sum(stats.norm.logpdf(a[:, [0, 2, 3]], centre[[0, 2, 3]], sd[[0, 2, 3]]), axis=1) + np.logaddexp(
        stats.norm.logpdf(a[:, 1], centre[1], sd[1]), stats.norm.logpdf(-a[:, 1], centre[1], sd[1]))
    ln_p = space.Box(**masses).ln_prior_A(a[:, :4])
    for i in vary:
        ln_g += lam[i].logpdf(g[:, 8 + i])
        ln_p -= np.log((r1, r2)[i][1] - (r1, r2)[i][0])
    val = np.zeros(n)
    val[pl["ok"]] = np.exp(pl["ln_pq"][pl["ok"]] + ln_g - ln_p)
    err = val.std(ddof=1) / np.sqrt(n)
    assert err < (0.12 if coords == "prior" else 0.03), "this test density is too rarely hit"
    assert abs(val.mean() - 1.0) < 4 * err


def test_prior_draws_are_uniform_independent_lambdas():
    """Protects: lambda1 and lambda2 rebuilt from lambda_tilde and the position on its segment follow the
    stated prior.  Oracle: analytic.  Each is uniform on its range, and independent of the other, of
    delta and of the azimuth phi2, which are drawn beside it."""
    r1, r2 = (0.0, 3000.0), (500.0, 5000.0)
    box = space.Box([1.1, 1.4], [0.16, 0.25], 0.4, r1, r2, tidal_block="lambda_tilde")
    g = proposal.draw_plan(proposal.PriorProposal(box, 11), box, 1, 0, 60000)["grid"]
    l1, l2 = g[:, 8], g[:, 9]
    for x, (lo, hi) in ((l1, r1), (l2, r2)):
        assert stats.kstest(x, stats.uniform(lo, hi - lo).cdf).pvalue > 1e-3
    delta, phi2 = (g[:, 0] - g[:, 1]) / (g[:, 0] + g[:, 1]), np.arctan2(g[:, 6], g[:, 5])
    rank = {k: (stats.rankdata(x) - 1) * 10 // len(x) for k, x in dict(l1=l1, l2=l2, delta=delta, phi2=phi2).items()}
    for a, b in (("l1", "l2"), ("l1", "delta"), ("l2", "delta"), ("l1", "phi2"), ("l2", "phi2")):
        counts = np.histogram2d(rank[a], rank[b], bins=10)[0]
        assert stats.chi2_contingency(counts).pvalue > 1e-3, (a, b)


def test_a_draw_below_zero_is_outside_the_support():
    """Protects: a proposal with half its weight below sqrt(lambda_tilde) = 0 still gives exact weights:
    those draws count with weight zero and are not folded back.  Oracle: calibration, as in
    test_plan_weights_are_exact, with g the prior in lambda_tilde; folded draws would give two."""
    masses = dict(mc_range=[1.1, 1.4], eta_range=[0.16, 0.25], chi_max=0.4)
    box = space.Box(lambda1_range=(0.0, 0.0), lambda2_range=(0.0, 300.0), tidal_block="lambda_tilde", **masses)
    centre, sd = np.array([1.25, 0.30, 0.10, -0.12, 0.0]), np.array([0.01, 0.03, 0.02, 0.02, 8.0])
    prop = proposal.TidalBlockProposal.from_covariances([1.0], [centre], [np.diag(sd ** 2)], centre, np.diag(4 * sd ** 2), a=0.2, seed=3)
    n = 20000
    pl = proposal.draw_plan(prop, box, 1, 0, n)
    a, val = pl["a"][pl["ok"], :4], np.zeros(n)
    assert 0.4 < np.mean(np.isnan(pl["a"][:, 4])) < 0.6
    ln_g = np.sum(stats.norm.logpdf(a, centre[:4], 0.8 * sd[:4]), axis=1)
    val[pl["ok"]] = np.exp(pl["ln_pq"][pl["ok"]] + ln_g - space.Box(**masses).ln_prior_A(a))
    err = val.std(ddof=1) / np.sqrt(n)
    assert err < 0.03 and abs(val.mean() - 1.0) < 4 * err


def test_a_fit_at_a_loud_low_mass_posterior():
    """Protects: the fit works where the variances of chirp mass and lambda_tilde differ by ten orders of
    magnitude (scipy refused the covariance of unwhitened rows of a loud neutron-star run).
    Oracle: analytic.  The rows are draws of a Gaussian in (mc, delta, s1z, s2z, sqrt lambda_tilde), so
    the efficiency of the fitted proposal against it is near one."""
    box = space.Box([1.19, 1.21], [0.2, 0.25], 0.4, (0.0, 5000.0), (0.0, 5000.0), tidal_block="lambda_tilde")
    centre, sd = np.array([1.2, 0.15, 0.05, 0.02, 25.0]), np.array([2e-6, 0.03, 0.01, 0.01, 3.0])
    x = centre + sd * np.random.default_rng(5).standard_normal((3000, 5))
    a = np.column_stack([x[:, :4], x[:, 4] ** 2])
    ln_target = np.sum(stats.norm.logpdf(x, centre, sd), axis=1) - np.log(2 * x[:, 4])
    wide = proposal.TidalBlockProposal.from_covariances([1.0], [centre], [np.diag(sd ** 2)], centre, np.diag(sd ** 2), seed=4)
    fitted, info = adapt.next_version(a, ln_target, [wide], 3, tidal_block="lambda_tilde")
    y = np.array([fitted.draw(0, i)[0] for i in range(3000)])
    y = y[np.isfinite(box.ln_prior_A(y))]
    ln_t = np.sum(stats.norm.logpdf(np.column_stack([y[:, :4], np.sqrt(y[:, 4])]), centre, sd), axis=1) - np.log(2 * np.sqrt(y[:, 4]))
    assert info["beta"] == 1.0 and adapt.kish(ln_t - fitted.ln_q(y)) / 3000 > 0.5


LAMBDAS, SEEN = ((0.0, 3000.0), (0.0, 5000.0)), (900.0, 120.0)          # the prior, and the likelihood in lambda_tilde


@pytest.fixture(scope="module", params=[("mc", "psi"), ("mu", "own")], ids=["mc", "mu, own check"])
def tidal_run(request, tmp_path_factory):
    run_dir = str(tmp_path_factory.mktemp("tidal") / "run")
    cmd, env = _command(run_dir, ["--lambda1-range", json.dumps(LAMBDAS[0]), "--lambda2-range", json.dumps(LAMBDAS[1]),
                                  "--set", "tidal_block=lambda_tilde", "--set", "block_a_coords=" + request.param[0],
                                  "--set", "freeze_check=" + request.param[1]])
    env["LEDGER_FAKE_LAMBDA_TILDE"] = "%r,%r" % SEEN
    assert run_bounded(cmd, env=env).returncode == 0
    return run_dir, cmd, env


def test_a_run_recovers_a_known_posterior_in_lambda_tilde(tidal_run):
    """Protects: a certified run with lambda_tilde in block A reports ln Z and the lambda_tilde and lambda2
    posteriors within their errors, and learns lambda_tilde (its efficiency is over 0.4; with the lambdas
    from the prior it was 0.11 on the first setting).  Oracle: a direct sum over draws of delta from its Gaussian
    posterior and of uniform lambdas, weighted by the likelihood; that also gives chirp mass."""
    run_dir, _, _ = tidal_run
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    est = cert["estimate"]
    assert cert["certified"] and cert["config"]["tidal_block"] == "lambda_tilde"
    rng = np.random.default_rng(6)
    d = np.abs(rng.normal(fake_engine.MU[1], fake_engine.SD[1], 1000000))
    l1, l2 = rng.uniform(*LAMBDAS[0], len(d)), rng.uniform(*LAMBDAS[1], len(d))
    lt = _lambda_tilde(d, l1, l2)
    w = np.exp(-0.5 * ((lt - SEEN[0]) / SEEN[1]) ** 2)
    assert abs(est["lnZ"] - np.log(w.mean())) < 4 * np.hypot(est["lnZ_err"], w.std() / w.mean() / 1000.0)
    assert abs(est["params"]["mc"]["mean"] - fake_engine.MU[0]) < 4 * est["params"]["mc"]["se_mean"]
    rows = np.loadtxt(os.path.join(run_dir, "posterior_weighted.dat"))
    mine = dict(lt=_lambda_tilde((rows[:, 2] - rows[:, 3]) / (rows[:, 2] + rows[:, 3]), rows[:, 10], rows[:, 11]), l2=rows[:, 11])
    v = np.exp(rows[:, 12])
    for name, ref in (("lt", lt), ("l2", l2)):
        order = np.argsort(ref)
        q = np.interp([0.05, 0.25, 0.5, 0.75, 0.95], np.cumsum(w[order]) / w.sum(), ref[order])
        for x, p in zip(q, (0.05, 0.25, 0.5, 0.75, 0.95)):
            got = np.sum(v * (mine[name] < x)) / v.sum()
            assert abs(got - p) < 4 * np.sqrt(p * (1 - p) / est["n_eff"]), (name, p, got)
    assert cert["efficiency"] > 0.4


def test_resume_verify_and_final_with_lambda_tilde(tidal_run, tmp_path):
    """Protects: the plan and proposal files of such a run hold what a resume, `verify` and a final
    stage need.  Oracle: differential.  A run cut back to its second version and started again ends in the
    same proposals, plans and rows; `verify` refits every version to the same bytes; a final stage keeps the
    frozen rows and certifies; and a restart that names the other tidal_block is refused."""
    run_dir, cmd, env = tidal_run
    status, out = verify_as(run_dir, "refit")
    assert status == 0 and all(f["same_bytes"] for f in out["fits"]), out
    cut = str(tmp_path / "cut")
    shutil.copytree(run_dir, cut)
    for d in ("", "artifacts", "plans", "leases", "ledger"):
        for f in os.listdir(os.path.join(cut, d)):
            if (not d and f.endswith((".dat", "HEAD.json", "certificate.json"))) or (d and "v01" not in f and "v02" not in f):
                os.remove(os.path.join(cut, d, f))
    again = [x.replace(run_dir, cut) for x in cmd]
    refused = run_bounded(again + ["--set", "tidal_block=prior"], env=env, stderr=subprocess.PIPE, text=True)
    assert refused.returncode != 0 and "tidal_block" in refused.stderr
    assert run_bounded(again, env=env).returncode == 0
    for d in ("artifacts", "plans"):
        names = sorted(os.listdir(os.path.join(run_dir, d)))
        assert names == sorted(os.listdir(os.path.join(cut, d)))
        assert all(controller.sha256_file(os.path.join(run_dir, d, f)) == controller.sha256_file(os.path.join(cut, d, f)) for f in names)
    child, first = str(tmp_path / "final"), json.load(open(os.path.join(run_dir, "certificate.json")))
    assert run_bounded([sys.executable, "-B", RIFT_RUN, "final", "--run-dir", run_dir, "--final-dir", child, "--target-n-eff",
                        str(1.5 * first["estimate"]["n_eff"])], env=dict(env, LEDGER_FAKE_EXTRINSIC="2")).returncode == 0
    last = json.load(open(os.path.join(child, "certificate.json")))
    assert last["certified"] and last["per_stream"] > first["per_stream"]
    assert abs(last["estimate"]["lnZ"] - first["estimate"]["lnZ"]) < 4 * first["estimate"]["lnZ_err"]
    assert verify_as(child, "cli")[0] == 0


def test_the_setting_is_checked_and_the_default_is_unchanged(tmp_path):
    """Protects: tidal_block needs a tidal prior that varies; without it, or in a run made before it, block
    A keeps its four columns and its draws; and the sky pilot reads the grid columns of both plans.
    Oracle: reference.  The numbers are draw 3 of stream 1 from RIFT rift_O4d 5003fad9b."""
    tides = dict(lambda1_range=[0.0, 5000.0], lambda2_range=[0.0, 4000.0])
    for i, (kw, value) in enumerate([({}, "lambda_tilde"), (tides, "lambda"),
                                     (dict(lambda1_range=[0.0, 0.0], lambda2_range=[400.0, 400.0]), "lambda_tilde")]):
        with pytest.raises(ValueError, match="tidal_block"):
            controller.init(str(tmp_path / ("no%d" % i)), space.Box([1.1, 1.4], [0.2, 0.25], 0.05, **kw), tidal_block=value)
        assert not os.path.exists(str(tmp_path / ("no%d" % i) / "config.json"))
    cmd, env = _command(str(tmp_path / "cli"))                       # no tidal prior
    for extra, said in ((["--set", "tidal_block=lambda_tilde"], "needs a tidal prior"),
                        (["--lambda1-range", "[0,5000]", "--set", "tidal_block=lambda"], "must be one of")):
        out = run_bounded(cmd + extra, env=env, stderr=subprocess.PIPE, text=True)
        assert out.returncode == 1 and said in out.stderr and "Traceback" not in out.stderr
        assert not os.path.exists(str(tmp_path / "cli" / "engine.json"))
    grids = {}
    for name, given in (("default", {}), ("old", {}), ("learned", dict(tidal_block="lambda_tilde"))):
        path = str(tmp_path / name)
        controller.init(path, space.Box([1.1, 1.4], [0.2, 0.25], 0.05, **tides), seed=7, learn_per_stream=8, **given)
        if name == "old":
            cfg = json.load(open(path + "/config.json"))
            assert cfg.pop("tidal_block") == "prior"
            json.dump(cfg, open(path + "/config.json", "w"))
            os.remove(path + "/config.sha256")
        run = controller.Run(path)
        controller.tick(run)
        controller.tick(run)
        pl = run.plan(1)
        grids[name] = pl
        assert pl["a"].shape[1] == (5 if name == "learned" else 4)
        assert plan_pilot_rows(path, 1, 5) == [tuple(r) for r in pl["grid"][:5]]
    j, reference = 8 + 3, [1.2639578408471746, 0.10140454887800977, -0.0032525280446775383, 0.0037727149884446694,
                           4958.953649251639, 3318.8772212911576]
    np.testing.assert_allclose(np.concatenate([grids["default"]["a"][j], grids["default"]["grid"][j][8:]]), reference, rtol=1e-12)
    assert np.array_equal(grids["default"]["grid"], grids["old"]["grid"])
    assert adapt.n_fit(4) == 70 and adapt.n_fit(5) == 100


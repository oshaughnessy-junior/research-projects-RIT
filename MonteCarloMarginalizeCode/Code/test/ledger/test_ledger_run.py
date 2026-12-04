"""Ledger runs (RIFT/ledger), driven through bin/rift-run with a known-answer engine.

fake_engine.py evaluates ln L = ln N(A; MU, COV) - ln p(A): the posterior of block A is
that Gaussian and the evidence is 1.  No real likelihood is involved.
"""
import contextlib
import glob
import gzip
import hashlib
import json
import os
import platform
import shlex
import shutil
import signal
import subprocess
import sys
import time

import numpy as np
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(os.path.dirname(HERE))
RIFT_RUN = os.path.join(CODE, "bin", "rift-run")
sys.path.insert(0, HERE)
sys.path.insert(0, CODE)

import fake_engine  # noqa: E402
import stub_ile  # noqa: E402
from RIFT.ledger import controller, engine, estimator, inproc, proposal, rundir, spool  # noqa: E402
from RIFT.ledger.space import Box, summaries, to_grid  # noqa: E402

SIZES = ["--set", "seed=7", "--set", "learn_per_stream=250", "--set", "frozen_per_stream=250", "--set", "target_n_eff=500"]
FINAL_CIP = ("1 --lnL-protect-overflow --no-plots --fit-method rf --parameter mc --parameter delta_mc "
             "--mc-range [21.418182160215295,41.97447913941358] --eta-range [0.045351473922902494,0.25] --chi-max 0.99 "
             "--chi-small-max 0.99 --parameter-implied xi --parameter-implied chiMinus --use-precessing "
             "--parameter-nofit chi1 --parameter-nofit chi2 --parameter-nofit cos_theta1 --parameter-nofit cos_theta2 "
             "--parameter-nofit phi1 --parameter-nofit phi2 --parameter-implied s1x --parameter-implied s1y "
             "--parameter-implied s2x --parameter-implied s2y --n-output-samples 2500 --n-eff 2500 --n-max 100000000 "
             "--fail-unless-n-eff 27 --downselect-parameter m2 --downselect-parameter-range [1,1000] "
             "--sampler-method AV --eccentricity-prior uniform --posterior-unique-draw")
ILE = ("--manual-logarithm-offset 224.5 --time-marginalization --vectorized --gpu --force-xpy --sampler-method AV "
       "--n-chunk 10000 --distance-marginalization")
ILE_EXE = os.path.join(CODE, "bin", "integrate_likelihood_extrinsic_batchmode")


def run_bounded(*args, **kwargs):
    """subprocess.run with a time limit, so a run that never ends fails its test."""
    kwargs.setdefault("timeout", 300)
    return subprocess.run(*args, **kwargs)


def _command(run_dir, extra=()):
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    engine = "%s -B %s {lease} {keys} {shard}" % (sys.executable, os.path.join(HERE, "fake_engine.py"))
    box = fake_engine.BOX
    cmd = [sys.executable, "-B", RIFT_RUN, "--run-dir", run_dir, "--engine-command", engine,
           "--mc-range", json.dumps(box["mc_range"]), "--eta-range", json.dumps(box["eta_range"]),
           "--chi-max", str(box["chi_max"])] + SIZES + list(extra)
    return cmd, env


@pytest.fixture(scope="module")
def clean_run(tmp_path_factory):
    run_dir = str(tmp_path_factory.mktemp("ledger") / "clean")
    cmd, env = _command(run_dir)
    assert run_bounded(cmd, env=env).returncode == 0
    return run_dir


def test_certified_estimate_matches_the_known_posterior(clean_run):
    """Protects: a certified run reports ln Z and a posterior mean within their stated errors.
    Oracle: analytic.  The fake likelihood has ln Z = 0 and a block-A posterior N(MU, COV)."""
    cert = json.load(open(os.path.join(clean_run, "certificate.json")))
    est = cert["estimate"]
    assert cert["certified"] and cert["open_indices"] == 0
    assert abs(est["lnZ"]) < 4 * est["lnZ_err"]
    mc = est["params"]["mc"]
    assert abs(mc["mean"] - fake_engine.MU[0]) < 4 * mc["se_mean"]
    assert abs(mc["sd"] / fake_engine.SD[0] - 1) < 4 / np.sqrt(2 * est["n_eff"])
    draws = np.loadtxt(os.path.join(clean_run, "posterior_samples.dat"), ndmin=2)
    m1, m2 = draws[:, 2], draws[:, 3]
    mc_draws = (m1 * m2) ** 0.6 / (m1 + m2) ** 0.2
    assert abs(mc_draws.mean() - fake_engine.MU[0]) < 4 * np.hypot(mc["se_mean"], fake_engine.SD[0] / np.sqrt(len(draws)))


def test_a_certificate_states_a_rule_that_held_and_tables_drawn_by_weight(clean_run):
    """Protects: a certified run met every line of its own stop rule; the certificate carries the
    hashes of both tables and of engine.json; and posterior_samples.dat is drawn from the weighted
    rows in proportion to their weights.  Oracle: analytic (the rule; for a draw by weight the mean
    ln weight of the drawn rows is sum(w ln w) / sum(w))."""
    cert = json.load(open(os.path.join(clean_run, "certificate.json")))
    cfg, est = cert["config"], cert["estimate"]
    assert cert["certified"] and all(cert["checks"].values())
    assert est["n_eff"] >= cfg["target_n_eff"] == 500 and est["lnZ_err"] <= cfg["lnz_tol"] and est["k_hat"] < cfg["k_max"]
    assert max(cert["group_chi2"].values()) < cfg["chi2_max"]
    assert cert["failed_rows"] <= cfg["max_failed_fraction"] * cert["draws"]
    assert cert["collapsed"] == dict(rows=0, weight_share=0.0)
    for name, sha in cert["products"]["sha256"].items():
        assert controller.sha256_file(os.path.join(clean_run, name)) == sha
    assert sorted(cert["products"]["sha256"]) == ["posterior_samples.dat", "posterior_weighted.dat"]
    assert cert["engine_sha256"] == controller.sha256_file(os.path.join(clean_run, "engine.json"))
    weighted = np.loadtxt(os.path.join(clean_run, "posterior_weighted.dat"), ndmin=2)
    draws = np.loadtxt(os.path.join(clean_run, "posterior_samples.dat"), ndmin=2)
    ln_w = dict(zip(map(tuple, weighted[:, :10]), weighted[:, 10]))
    drawn = np.array([ln_w[tuple(r)] for r in draws])            # every drawn row is a weighted row
    w = np.exp(weighted[:, 10])
    want = np.sum(w * weighted[:, 10]) / w.sum()
    sd = np.sqrt(np.sum(w * (weighted[:, 10] - want) ** 2) / w.sum())
    assert abs(drawn.mean() - want) < 4 * sd / np.sqrt(len(drawn))
    assert abs(weighted[:, 10].mean() - want) > 8 * sd / np.sqrt(len(drawn)), "the test cannot tell a draw without weights"


def test_kills_and_restarts_leave_the_certificate_unchanged(clean_run, tmp_path):
    """Protects: engine kills inside a lease, a killed supervisor and a different number of
    engines change no proposal and no estimate.  Oracle: metamorphic, against the uninterrupted
    one-engine run with the same seed."""
    run_dir = str(tmp_path / "killed")
    cmd, env = _command(run_dir, ["--chaos", "engine=2,rows=150", "--engines", "2"])
    env["LEDGER_FAKE_SLEEP"] = "0.001"
    first = subprocess.Popen(cmd, env=env)
    time.sleep(3.0)
    first.send_signal(signal.SIGKILL)            # the supervisor dies; its engine is orphaned
    first.wait()
    for _ in range(20):
        if run_bounded(cmd, env=env).returncode == 0:
            break
    else:
        pytest.fail("the killed run did not finish")
    kills = [json.loads(x) for x in open(os.path.join(run_dir, "ctl", "chaos.jsonl"))]
    assert len(kills) == 2 and all(k["rows_kept"] >= 150 and k["in_flight"] is not None for k in kills)
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["proposals"] == b["proposals"]
    assert a["estimate"] == b["estimate"]


def test_the_recorded_plan_is_the_record(clean_run, monkeypatch):
    """Protects: an estimate is computed from the points that were evaluated, when a rebuilt
    plan would differ (another LAPACK build, another numpy).  Oracle: metamorphic.  The draw
    routine is perturbed after the run; the recomputed certificate must not move."""
    run = controller.Run(clean_run)
    arts = run.artifacts()
    assert len(set(a["proposal"]["seed"] for a in arts)) == len(arts)      # each version draws from its own seed
    recorded = run.plan(len(arts))
    monkeypatch.setattr(proposal, "_affine", lambda mean, chol, z: [float(m) * (1 + 1e-6) for m in mean])
    prop = proposal.proposal_from_json(arts[-1]["proposal"], run.box)
    redrawn = proposal.draw_plan(prop, run.box, run.cfg["n_streams"], 0, 8)
    assert not np.allclose(redrawn["a"], recorded["a"][recorded["index"] < 8], rtol=0, atol=1e-9)   # the mutant bites
    check = controller.verify(run)["certificate"]
    assert check["same_result"] and check["lnZ_difference"] == 0.0 and check["n_eff_difference"] == 0.0
    assert all(check["plans_match"].values())


def _correlated_proposal():
    sd = np.array([1.5, 0.08, 0.10, 0.12])
    corr = np.array([[1.0, 0.3, 0.8, -0.2], [0.3, 1.0, 0.1, -0.7], [0.8, 0.1, 1.0, 0.0], [-0.2, -0.7, 0.0, 1.0]])
    cov = corr * np.outer(sd, sd)
    mu = np.array([30.0, 0.25, 0.30, -0.30])
    near_equal_mass = mu + [1.0, -0.22, 0.05, 0.1]          # delta 0.03: half of this component folds
    return mu, sd, proposal.BlockProposal.from_covariances(
        [0.6, 0.4], [mu, near_equal_mass], [cov, 0.5 * cov], mu, 2.25 * cov, a=0.2, seed=5)


@pytest.mark.parametrize("kind", ["prior", "block shape", "block tail", "block fold"])
def test_a_proposal_density_is_the_density_of_its_draws(kind):
    """Protects: importance weights p L / q are valid, since q is the density the points were
    drawn from.  Oracle: calibration.  E_q[g / q] = 1 for a normalised test density g inside
    the support; the four g probe the prior's normalisation, the correlations of a component,
    the Student-t tail and the fold in delta."""
    box = Box.from_json(fake_engine.BOX)
    mu, sd, block = _correlated_proposal()
    cov = block.chols[0] @ block.chols[0].T
    if kind == "prior":
        prop, n = proposal.PriorProposal(box, 5), 120000
        lo, hi = np.array([22.0, 0.02, 0.02, -0.60]), np.array([41.0, 0.60, 0.60, -0.02])

        def ln_g(a):
            return np.where(np.all((a > lo) & (a < hi), axis=1), -np.log(np.prod(hi - lo)), -np.inf)
    else:
        prop, n = block, 40000
        centre, scale = {"block shape": (mu + 0.3 * sd * [1, -1, -1, 1], 0.5),
                         "block tail": (mu, 9.0),         # wider than the Student-t's own shape
                         "block fold": (block.means[1], 0.3)}[kind]
        if kind == "block tail":
            prop.a = 0.5
        chol = np.linalg.cholesky(scale * cov)

        def ln_g(a):       # a Gaussian folded in delta, as the proposal is
            return np.logaddexp(proposal.ln_normal(a, centre, chol), proposal.ln_normal(a * [1, -1, 1, 1], centre, chol))
    a = np.array([prop.draw(0, i)[0] for i in range(n)])
    val = np.exp(ln_g(a) - prop.ln_q(a))
    err = val.std(ddof=1) / np.sqrt(len(val))
    assert err < 0.02, "this test density is too rarely hit for the check to mean anything"
    assert abs(val.mean() - 1.0) < 4 * err


def test_one_extension_is_limited():
    """Protects: one heavy draw cannot make the frozen round ask for its whole draw limit in
    one step (gate G7, run A).  Oracle: analytic."""
    cfg = dict(controller.DEFAULTS)
    assert estimator.extend(cfg, 400, 1e9) == int(np.ceil(cfg["extension_factor"] * 400))
    assert estimator.extend(cfg, 400, 0.0) == 400 + cfg["min_extension"]
    assert estimator.extend(cfg, cfg["max_frozen_per_stream"] - 1, 1e9) == cfg["max_frozen_per_stream"]


@pytest.mark.parametrize("change, named", [
    (("--posterior-unique-draw", "--aligned-prior alignedspin-zprior"), "--aligned-prior"),
    (("--parameter-nofit chi1", "--parameter-nofit s1x"), "polar spin"),
    (("[1,1000]", "[10,1000]"), "--downselect-parameter"),
    (("--chi-small-max 0.99", "--chi-small-max 0.5"), "--chi-small-max"),
    (("[1,1000]", "[1,60]"), "--downselect-parameter"),
    (("--downselect-parameter m2", "--downselect-parameter q"), "--downselect-parameter"),
    (("--use-precessing ", ""), "--use-precessing"),
    (("--posterior-unique-draw", "--assume-volumetric-spin"), "--assume-volumetric-spin"),
])
def test_a_prior_that_is_not_implemented_is_refused(change, named):
    """Protects: the stage never samples a prior other than the one the run asked for.
    Oracle: analytic.  The unchanged line gives the campaign's box; each change is refused by name."""
    box = rundir.box_from_cip_tokens(FINAL_CIP.split()[1:])
    assert box.mc_range == (21.418182160215295, 41.97447913941358) and box.chi_max == 0.99
    assert abs(box.delta_max - np.sqrt(1 - 4 * 0.045351473922902494)) < 1e-15
    with pytest.raises(SystemExit) as err:
        rundir.box_from_cip_tokens(FINAL_CIP.replace(*change).split()[1:])
    assert named in str(err.value)


@pytest.mark.parametrize("change, named", [
    (("--force-xpy ", ""), "--force-xpy"),
    (("--gpu ", ""), "--gpu"),
    (("--vectorized ", ""), "--vectorized"),
    (("--time-marginalization ", ""), "--time-marginalization"),
    (("--sampler-method AV", "--sampler-method GMM"), "--sampler-method AV"),
    (("--distance-marginalization", "--auto-logarithm-offset"), "--auto-logarithm-offset"),
    (("--distance-marginalization", "--auto-logarithm-off"), "--auto-logarithm-offset"),       # optparse abbreviation
    (("--distance-marginalization", "--calibration-burn-in-neff 20"), "--calibration-burn-in-neff"),
    (("--distance-marginalization", "--mc-error-replicas 3"), "--mc-error-replicas"),
    (("--distance-marginalization", "--sampler-sequential-warmstart"), "--sampler-sequential-warmstart"),
    (("--distance-marginalization", "--no-adapt-after-first"), "--no-adapt-after-first"),
    (("--distance-marginalization", "--internal-soft-fail-on-cuda-error"), "--internal-soft-fail-on-cuda-error"),
])
def test_ile_arguments_off_the_supported_path_are_refused(change, named):
    """Protects: every engine command reaches the NoLoop likelihood under AV with a fixed
    ln L offset, one sampler call per point and no state carried between points.
    Oracle: analytic (the REDLINE of RIFT AGENTS.md; ILE's own option list)."""
    assert rundir.check_ile_tokens(ILE.split(), ILE_EXE) == 224.5
    assert rundir.check_ile_tokens((ILE + " --no-adapt").split(), ILE_EXE) == 224.5      # an option, not a prefix
    with pytest.raises(SystemExit) as err:
        rundir.check_ile_tokens(ILE.replace(*change).split(), ILE_EXE)
    assert named in str(err.value)


def test_an_engine_that_cannot_start_stops_the_run(tmp_path):
    """Protects: a broken engine is reported as such, and does not turn the points of a version
    into failed rows with weight zero one after another.  Oracle: analytic (exit status 6 and
    at most one key marked failed)."""
    run_dir = str(tmp_path / "broken")
    cmd, env = _command(run_dir)
    cmd[cmd.index("--engine-command") + 1] = "exit 7"
    assert run_bounded(cmd, env=env).returncode == 6
    assert controller.Run(run_dir).ledger()[0] == {}
    for _ in range(2):                       # nor do repeated starts
        assert run_bounded(cmd, env=env).returncode == 6
    assert controller.Run(run_dir).ledger()[0] == {}
    run_dir = str(tmp_path / "broken4")      # three launches end the run, however many engines one launch has
    cmd, env = _command(run_dir, ["--engines", "4"])
    cmd[cmd.index("--engine-command") + 1] = "exit 7"
    assert run_bounded(cmd, env=env).returncode == 6
    assert len(open(os.path.join(run_dir, "ctl", "leases.jsonl")).readlines()) == 12


def test_draws_differ_between_streams_and_between_versions():
    """Protects: the four streams are independent draws, and a frozen plan is not the plan its
    proposal was fitted to; identical streams would inflate n_eff fourfold and pass the stream
    check trivially.  Oracle: metamorphic."""
    box = Box.from_json(fake_engine.BOX)
    _, _, block = _correlated_proposal()
    for prop in (proposal.PriorProposal(box, 5), block):
        pl = proposal.draw_plan(prop, box, 4, 0, 50)
        a = pl["a"].reshape(4, 50, 4)
        for s1 in range(4):
            for s2 in range(s1):
                assert np.abs(a[s1] - a[s2]).min() > 0
        assert np.abs(a[0][1:] - a[0][:-1]).min() > 0
        assert np.abs(prop.draw(1, 2)[0] - prop.draw(2, 1)[0]).min() > 0
        assert np.array_equal(proposal.draw_plan(prop, box, 4, 20, 30)["a"].reshape(4, 10, 4), a[:, 20:30])
    other = proposal.BlockProposal.from_json(dict(block.to_json(), seed=block.seed + 1000))
    assert np.abs(proposal.draw_plan(other, box, 4, 0, 50)["a"] - proposal.draw_plan(block, box, 4, 0, 50)["a"]).min() > 0


def _synthetic_round(n_per=500, outside=0.0, failed=0.0, tail=None, shift_stream=None, seed=3):
    rng = np.random.default_rng(seed)
    n = 4 * n_per
    ok = rng.random(n) >= outside
    lnl = np.zeros(n)
    if tail is not None:
        lnl = np.log((1 - tail) * (1 - rng.random(n)) ** (-tail))     # mean-one weights, tail index `tail`
    lnl[rng.random(n) < failed] = -np.inf
    stream = np.repeat(np.arange(4), n_per)
    if shift_stream is not None:
        lnl[stream == shift_stream] += 1.0
    grid = np.column_stack([rng.uniform(25, 35, n), rng.uniform(15, 25, n), rng.uniform(-0.5, 0.5, (n, 6))])
    return dict(stream=stream, grid=grid, ok=ok, ln_pq=np.zeros(n)), lnl


def test_zero_weight_draws_count_and_too_many_failures_block_the_certificate():
    """Protects: a draw outside the prior support or with a failed evaluation counts with weight
    zero, and a round with more failed rows than `max_failed_fraction` is not certified.
    Oracle: analytic.  With unit weights, ln Z = ln(1 - f) for a fraction f of zero-weight draws."""
    cfg = dict(controller.DEFAULTS, target_n_eff=100.0)
    pl, lnl = _synthetic_round(outside=0.25)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    assert res["estimate"]["lnZ"] == pytest.approx(np.log(pl["ok"].mean()), abs=1e-12)
    assert res["outside_support"] == int((~pl["ok"]).sum())
    assert not res["checks"]["tail"] and not res["stop"]       # equal weights have no tail to fit: the check cannot pass
    pl, lnl = _synthetic_round(failed=0.1)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    assert res["estimate"]["lnZ"] == pytest.approx(np.log(np.isfinite(lnl).mean()), abs=1e-12)
    assert res["failed_rows"] == int((~np.isfinite(lnl)).sum())
    assert not res["checks"]["failed"] and not res["stop"]
    pl, lnl = _synthetic_round(failed=0.001, n_per=2000)
    assert estimator.frozen_estimate(cfg, pl, lnl)["checks"]["failed"]
    shifted = estimator.frozen_estimate(dict(cfg, lnl_offset=5.0), pl, lnl)
    assert shifted["estimate"]["lnZ"] == pytest.approx(5.0 + np.log(np.isfinite(lnl).mean()), abs=1e-12)
    assert all(g["lnZ"] > 4.9 for g in shifted["groups"])
    lnl[pl["stream"] == 1] = -np.inf                  # one stream with no weighted row: no estimate, no crash
    res = estimator.frozen_estimate(cfg, pl, lnl)
    assert not res["checks"]["groups"] and not res["stop"] and np.isnan(res["group_chi2"]["lnZ"])


def test_the_estimate_is_the_weighted_one_over_every_draw():
    """Protects: ln Z, n_eff, the errors and the stream estimates are the importance-weighted ones
    with weight exp(ln L + ln p - ln q), over every draw including those of weight zero.
    Oracle: the same quantities worked out here from the weights."""
    rng = np.random.default_rng(5)
    n_per = 300
    n = 4 * n_per
    stream = np.repeat(np.arange(4), n_per)
    ok = rng.random(n) >= 0.1
    ln_pq, lnl = rng.normal(0, 0.7, n), rng.normal(0, 0.7, n)
    lnl[rng.random(n) < 0.05] = -np.inf
    grid = np.column_stack([rng.uniform(25, 35, n), rng.uniform(15, 25, n), rng.uniform(-0.5, 0.5, (n, 6))])
    res = estimator.frozen_estimate(dict(controller.DEFAULTS), dict(stream=stream, grid=grid, ok=ok, ln_pq=ln_pq), lnl)
    w = np.where(ok & np.isfinite(lnl), np.exp(np.where(np.isfinite(lnl), lnl, 0.0) + ln_pq), 0.0)
    est = res["estimate"]
    n_eff = w.sum() ** 2 / np.sum(w ** 2)
    assert est["lnZ"] == pytest.approx(np.log(w.mean()), abs=1e-12)
    assert est["n_eff"] == pytest.approx(n_eff, rel=1e-12)
    assert est["lnZ_err"] == pytest.approx(np.sqrt(1 / n_eff - 1 / n), rel=1e-12)
    assert est["n_total"] == n and est["n_evaluated"] == int((w > 0).sum())
    mc = summaries(grid)["mc"]
    mean = np.sum(w * mc) / w.sum()
    assert est["params"]["mc"]["mean"] == pytest.approx(mean, rel=1e-12)
    assert est["params"]["mc"]["sd"] == pytest.approx(np.sqrt(np.sum(w * (mc - mean) ** 2) / w.sum()), rel=1e-12)
    assert est["params"]["mc"]["se_mean"] == pytest.approx(np.sqrt(np.sum(w ** 2 * (mc - mean) ** 2)) / w.sum(), rel=1e-12)
    for s, g in enumerate(res["groups"]):
        ws = w[stream == s]
        assert g["lnZ"] == pytest.approx(np.log(ws.mean()), abs=1e-12), "a stream's estimate counts its zero-weight draws"
        assert g["n_total"] == n_per
    assert res["efficiency"] == pytest.approx(n_eff / n, rel=1e-12)


def test_each_line_of_the_stop_rule_can_refuse():
    """Protects: the stop needs each of n_eff, the ln Z error, the tail index, the stream check and
    the failed-row limit, each at its stated threshold.  Oracle: analytic.  One threshold at a
    time is moved just past the round's own value."""
    pl, lnl = _synthetic_round(n_per=5000, tail=0.3)
    cfg = dict(controller.DEFAULTS, target_n_eff=100.0)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    est = res["estimate"]
    assert res["stop"] and all(res["checks"].values())
    moved = dict(n_eff=dict(target_n_eff=est["n_eff"] * 1.001), lnZ_err=dict(lnz_tol=est["lnZ_err"] * 0.999),
                 tail=dict(k_max=est["k_hat"] - 1e-6), groups=dict(chi2_max=max(res["group_chi2"].values()) - 1e-6))
    for check, change in moved.items():
        got = estimator.frozen_estimate(dict(cfg, **change), pl, lnl)
        assert not got["stop"] and [k for k, v in got["checks"].items() if not v] == [check], check
    assert estimator.frozen_estimate(dict(cfg, target_n_eff=est["n_eff"]), pl, lnl)["checks"]["n_eff"]
    assert estimator.frozen_estimate(dict(cfg, lnz_tol=est["lnZ_err"]), pl, lnl)["checks"]["lnZ_err"]
    limit = int(cfg["max_failed_fraction"] * len(lnl))               # 40 of 20000
    for failed, passes in ((limit, True), (limit + 1, False)):
        bad = lnl.copy()
        bad[np.argsort(lnl)[:failed]] = -np.inf                      # the smallest weights: no other check moves
        got = estimator.frozen_estimate(cfg, pl, bad)
        assert got["failed_rows"] == failed and got["checks"]["failed"] == passes and got["stop"] == passes


@pytest.mark.parametrize("k", [0.15, 0.45, 0.85])
def test_tail_index_and_checks_against_a_known_tail(k):
    """Protects: the tail index is the weights' tail index, the tail check refuses a heavy tail,
    and the stream check refuses streams that disagree.  Oracle: analytic (generalized-Pareto
    weights of index k; a stream whose weights are all e times larger)."""
    cfg = dict(controller.DEFAULTS, target_n_eff=10.0, lnz_tol=10.0)
    pl, lnl = _synthetic_round(n_per=5000, tail=k)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    assert abs(res["estimate"]["k_hat"] - k) < 0.2          # 424 tail weights give a standard error near 0.07
    assert res["checks"]["tail"] == (k < cfg["k_max"])
    if k < 0.5:
        # exact quantiles of the same tail: the evidence beyond the largest weight is (0.5 / n)^(1 - k)
        n = 8000
        w = (1 - k) * (1 - (np.arange(n) + 0.5) / n) ** (-k)
        k_fit, unseen = estimator.tail_fit(w)
        assert abs(k_fit - k) < 0.1
        assert 0.85 < unseen / (0.5 / n) ** (1 - k) < 1.4
        assert estimator.estimate(np.log(w), {})["lnZ_tail"] == pytest.approx(np.log1p(unseen * n / w.sum()), rel=1e-12)
    if k < 0.5:
        assert res["checks"]["groups"]
        pl, lnl = _synthetic_round(n_per=5000, tail=k, shift_stream=2)
        assert not estimator.frozen_estimate(cfg, pl, lnl)["checks"]["groups"]


def test_the_prior_is_the_stated_prior():
    """Protects: block A and block B together are uniform in (m1, m2) inside the box with spins
    uniform in magnitude and isotropic, including when the eta range ends below 0.25.
    Oracle: an independent rejection sample of that prior (the fake likelihood divides by the
    code's own prior density, so the end-to-end tests cannot see an error in it)."""
    from scipy import stats
    box = Box([25.0, 35.0], [0.12, 0.24], 0.8)
    prop = proposal.PriorProposal(box, 3)
    a, u = zip(*(prop.draw(0, i) for i in range(40000)))
    mine = summaries(to_grid(np.array(a), box.draw_B(np.array(a), np.array(u))))
    rng = np.random.default_rng(8)
    m1, m2 = rng.uniform(10, 120, 4000000), rng.uniform(10, 120, 4000000)
    mc, eta = (m1 * m2) ** 0.6 / (m1 + m2) ** 0.2, m1 * m2 / (m1 + m2) ** 2
    keep = (m1 >= m2) & (mc > 25) & (mc < 35) & (eta > 0.12) & (eta < 0.24)
    m1, m2 = m1[keep], m2[keep]
    n = len(m1)

    def spins():
        chi, cth, phi = rng.uniform(0, 0.8, n), rng.uniform(-1, 1, n), rng.uniform(0, 2 * np.pi, n)
        return chi * np.sqrt(1 - cth ** 2) * np.cos(phi), chi * np.sqrt(1 - cth ** 2) * np.sin(phi), chi * cth

    s1, s2 = spins(), spins()
    ref = summaries(np.column_stack([m1, m2, s1[0], s1[1], s1[2], s2[0], s2[1], s2[2]]))
    assert n > 20000
    for name in ("mc", "q", "chi_eff", "chi_p"):
        assert stats.ks_2samp(mine[name], ref[name]).pvalue > 1e-3, name


def test_the_first_row_of_a_key_wins(tmp_path):
    """Protects: one canonical row per key, chosen by shard name and not by value, and a count
    of repeats that disagree.  Oracle: analytic."""
    run_dir = str(tmp_path / "r")
    controller.init(run_dir, Box.from_json(fake_engine.BOX))
    os.makedirs(os.path.join(run_dir, "ledger"))
    for name, val in (("shard-v01-n0001.jsonl", 2.0), ("shard-v01-n0000.jsonl", 1.0), ("shard-v01-n0002.jsonl", 3.0)):
        with open(os.path.join(run_dir, "ledger", name), "w") as f:
            f.write(json.dumps(dict(v=1, s=0, i=0, status="OK", lnL=val)) + "\n")
    rows, stat = controller.Run(run_dir).ledger()
    assert rows[(1, 0, 0)]["lnL"] == 1.0 and stat["repeats"] == 2 and stat["repeat_mismatch"] == 2


def test_a_row_must_carry_its_keys_point(clean_run):
    """Protects: a row evaluated at another point than its key's cannot enter an estimate, and a
    row whose ln L is not finite counts as failed.  Oracle: metamorphic.  A change of any one
    column, both masses scaled together, and no point at all are each refused."""
    run = controller.Run(clean_run)
    rows, _ = run.ledger()
    pl = run.plan(1)
    j = int(np.flatnonzero(pl["ok"])[0])
    key = (1, int(pl["stream"][j]), int(pl["index"][j]))
    good = dict(rows[key])
    assert np.isfinite(run.lnl(rows, 1, pl)[j])
    changes = [lambda p, c=c: p[:c] + [p[c] * (1 + 1e-6) + 1e-6] + p[c + 1:] for c in range(8)]
    changes += [lambda p: [3 * p[0], 3 * p[1]] + p[2:], lambda p: None]
    for change in changes:
        row = dict(good, point=change(list(good["point"])))
        if row["point"] is None:
            del row["point"]
        with pytest.raises(SystemExit) as err:
            run.lnl(dict(rows, **{}) | {key: row}, 1, pl)
        assert "does not carry its key's point" in str(err.value)
    assert run.lnl({**rows, key: dict(good, lnL=float("nan"))}, 1, pl)[j] == -np.inf


def test_exit_statuses(tmp_path):
    """Protects: the supervisor's exit status says what happened: 3 budget spent, 4 stopped
    without a certificate, 5 an engine off the NoLoop path (and the run then stays stopped);
    a log that an ended supervisor never read is read at the next start.  Oracle: analytic."""
    run_dir = str(tmp_path / "budget")
    cmd, env = _command(run_dir, ["--budget", "1"])
    assert run_bounded(cmd, env=env).returncode == 3
    assert controller.Run(run_dir).ledger()[0] == {}
    run_dir = str(tmp_path / "nofreeze")
    cmd, env = _command(run_dir, ["--set", "max_learn_versions=1"])
    assert run_bounded(cmd, env=env).returncode == 4
    assert not os.path.exists(os.path.join(run_dir, "certificate.json"))
    run_dir = str(tmp_path / "offpath")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_OFF_NOLOOP"] = "1"
    assert run_bounded(cmd, env=env).returncode == 5
    del env["LEDGER_FAKE_OFF_NOLOOP"]
    assert run_bounded(cmd, env=env).returncode == 5
    assert controller.Run(run_dir).head()["state"] == "FAILED"
    run_dir = str(tmp_path / "late")
    cmd, env = _command(run_dir)
    assert run_bounded(cmd + ["--budget", "1"], env=env).returncode == 3
    with open(os.path.join(run_dir, "logs", "lease-v01-n0000.log"), "w") as f:
        f.write("some line\n" + inproc.OFF_NOLOOP[0] + "\n")
    assert run_bounded(cmd, env=env).returncode == 5
    assert controller.Run(run_dir).head()["state"] == "FAILED" and controller.Run(run_dir).ledger()[0] == {}
    run_dir = str(tmp_path / "packed")       # the line is in the second of two logs, and that one is compressed
    cmd, env = _command(run_dir)
    assert run_bounded(cmd + ["--budget", "1"], env=env).returncode == 3
    with open(os.path.join(run_dir, "logs", "lease-v01-n0000.log"), "w") as f:
        f.write("some line\n")
    with gzip.open(os.path.join(run_dir, "logs", "lease-v01-n0001.log.gz"), "wt") as f:
        f.write("some line\n" + inproc.OFF_NOLOOP[1] + "\n")
    assert run_bounded(cmd, env=env).returncode == 5


def test_failed_evaluations_end_a_run_and_never_a_certificate(clean_run, tmp_path):
    """Protects: a learning version with too many failed evaluations ends the run; a frozen round
    whose failures cannot be diluted is closed uncertified at once, without drawing to the limit;
    and `rift-run verify` exits 1 when a certificate does not follow from its ledger.
    Oracle: analytic."""
    run_dir = str(tmp_path / "many")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_FAIL"] = "0.3"
    assert run_bounded(cmd, env=env).returncode == 4
    head = controller.Run(run_dir).head()
    assert head["version"] == 1 and "evaluations failed" in head["reason"]
    run_dir = str(tmp_path / "few")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_FAIL"] = "0.02"
    assert run_bounded(cmd, env=env).returncode == 4
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    assert not cert["certified"] and not cert["checks"]["failed"] and cert["failed_rows"] > 6
    assert cert["draws"] == 1000, "the round was extended although more draws fail at the same rate"
    verify = [sys.executable, "-B", RIFT_RUN, "verify", "--run-dir"]
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 0
    edits = (("certified", True), ("failed_rows", 0), ("config", dict(cert["config"], target_n_eff=1.0)),
             ("draws", 2 * cert["draws"]), ("per_stream", 2 * cert["per_stream"]), ("proposals", []), ("fits", []),
             ("engine_sha256", "0" * 64), ("products", dict(cert["products"], posterior_samples=1)))
    for field, value in edits:
        path = os.path.join(run_dir, "certificate.json")
        edited = dict(cert, **{field: value})
        open(path, "w").write(json.dumps(edited))
        assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 1, field
        open(path, "w").write(json.dumps(cert))
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 0
    table = os.path.join(run_dir, "posterior_samples.dat")
    text = open(table).read()
    lines = text.split("\n")
    body = [x for x in lines if x and not x.startswith("#")]
    open(table, "w").write("\n".join([x for x in lines if x.startswith("#")] + [body[0]] * len(body)) + "\n")
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 1, "an edited table"
    open(table, "w").write(text)
    os.rename(os.path.join(run_dir, "posterior_weighted.dat"), os.path.join(run_dir, "moved.dat"))
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 1, "a missing table"
    os.rename(os.path.join(run_dir, "moved.dat"), os.path.join(run_dir, "posterior_weighted.dat"))
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL).returncode == 0
    plan = sorted(cert["plans"])[-1]                           # a plan cut at a line boundary is refused
    text = open(os.path.join(run_dir, "plans", plan)).read().split("\n")
    open(os.path.join(run_dir, "plans", plan), "w").write("\n".join(text[:-9]) + "\n")
    with pytest.raises(SystemExit) as err:
        controller.Run(run_dir).plan(cert["version"])
    assert "cut or edited" in str(err.value)
    assert run_bounded(verify + [run_dir], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0


@pytest.fixture(scope="module")
def stub_run(tmp_path_factory):
    """One learning version through rift-run, the real engine and the real AV sampler, with
    stub_ile.py in ILE's place.  The run stops by design after version 1."""
    work = tmp_path_factory.mktemp("stub")
    (work / "args_ile.txt").write_text("X --manual-logarithm-offset 0 --time-marginalization --vectorized --gpu "
                                       "--force-xpy --sampler-method AV --n-chunk 2000\n")
    (work / "args_cip_list.txt").write_text(FINAL_CIP + "\n")
    (work / "grid.dat").write_text("\n".join(controller.GRID_HEADER) + "\n")
    run_dir = str(work / "ledger")
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    cmd = [sys.executable, "-B", RIFT_RUN, "--run-dir", run_dir, "--ile-args-file", str(work / "args_ile.txt"),
           "--prior-args-file", str(work / "args_cip_list.txt"), "--grid-template", str(work / "grid.dat"),
           "--ile-exe", os.path.join(HERE, "stub_ile.py"), "--set", "seed=9", "--set", "learn_per_stream=20",
           "--set", "max_learn_versions=1", "--set", "n_max_samples=20000"]
    assert run_bounded(cmd, env=env, cwd=str(work)).returncode == 4
    return run_dir, env, str(work)


def test_the_engine_writes_keyed_rows_at_the_lease_sample_count(stub_run):
    """Protects: through the real engine, each row is the sampler's integral at the key's point,
    run to the lease's sample count, and a fresh process returns the same rows bit for bit.
    Oracle: analytic (ln L of stub_ile.py) and metamorphic (replay)."""
    run_dir, env, work = stub_run
    run = controller.Run(run_dir)
    rows, stat = run.ledger()
    pl = run.plan(1)
    assert stat["rows"] == int(pl["ok"].sum()) == 80
    lnl = run.lnl(rows, 1, pl)                       # also checks every row's point against its key
    z = []
    for j in np.flatnonzero(pl["ok"]):
        r = rows[(1, int(pl["stream"][j]), int(pl["index"][j]))]
        assert 20000 <= r["ntotal"] < 20000 + 2 * stub_ile.CHUNK
        z.append((lnl[j] - stub_ile.analytic(pl["grid"][j])) / r["sigma"])
    assert abs(np.mean(z)) < 4 / np.sqrt(len(z)) + 0.5        # AV reads slightly low at this count (gate G3)
    assert np.max(np.abs(z)) < 6
    assert len(set(r["key_seed"] for r in rows.values())) == 80
    out = run_bounded([sys.executable, "-B", RIFT_RUN, "replay", "--run-dir", run_dir, "--replay-keys", "8"],
                         env=env, cwd=work, stdout=subprocess.PIPE, text=True)
    assert out.returncode == 0, out.stdout
    assert json.loads(out.stdout)["identical"] == 8
    again = os.path.join(run_dir, "replay", "rows.jsonl")          # one replayed row differs: both commands say so
    text = open(again).read()
    lines = [json.loads(x) for x in text.split("\n") if x]
    for field, value in (("lnL", lines[0]["lnL"] + 1.0), ("ntotal", lines[0]["ntotal"] + 1), ("collapsed", True)):
        open(again, "w").write("\n".join(json.dumps(dict(x, **{field: value}) if n == 0 else x)
                                         for n, x in enumerate(lines)) + "\n")
        out = run_bounded([sys.executable, "-B", RIFT_RUN, "replay-check", "--run-dir", run_dir], env=env, cwd=work,
                          stdout=subprocess.PIPE, text=True)
        assert out.returncode == 1 and json.loads(out.stdout)["identical"] == 7, field
    open(again, "w").write(text)


def _engine_on_three_points(stub_run, tmp_path, flags=(), fault=None, row=None):
    """The engine alone on the first three points of the stub run's first lease.  Returns its
    exit status, the shard lines and the shard path."""
    run_dir, env, work = stub_run
    meta = json.load(open(os.path.join(run_dir, "leases", "lease-v01-n0000.json")))
    text = open(os.path.join(run_dir, "leases", "lease-v01-n0000.dat")).read().split("\n")
    head = [x for x in text if x.startswith("#")]
    body = [x for x in text if x and not x.startswith("#")][:3]
    (tmp_path / "lease.dat").write_text("\n".join(head + body) + "\n")
    (tmp_path / "lease.json").write_text(json.dumps(dict(meta, keys=meta["keys"][:3])))
    shard = str(tmp_path / "shard.jsonl")
    if fault:
        env = dict(env, **{fault: repr(float(body[row].split()[2]))})
    cmd = [sys.executable, "-B", "-m", "RIFT.ledger.engine", "--lease-keys", str(tmp_path / "lease.json"), "--shard", shard,
           "--", os.path.join(HERE, "stub_ile.py"), "--time-marginalization", "--vectorized", "--gpu", "--force-xpy",
           "--sampler-method", "AV", "--sim-grid", str(tmp_path / "lease.dat")] + list(flags)
    status = run_bounded(cmd, env=env, cwd=work, stderr=subprocess.DEVNULL).returncode
    return status, [json.loads(x) for x in open(shard)], shard


@pytest.mark.parametrize("flags, status", [(["--stub-skip", "0"], 0), (["--stub-skip", "1"], 0), (["--stub-skip", "2"], 0),
                                           (["--stub-exit", "1"], 3),
                                           (["--stub-double"], engine.EXIT_DOUBLE_CALL)])
def test_the_engine_reports_what_ile_did_to_a_point(stub_run, tmp_path, flags, status):
    """Protects: a point ILE skips gets a FAILED line of its own, wherever it is in the lease; a
    point ILE never starts gets no line, and ILE's exit status is the engine's; a second
    sampler call for one point voids the key and stops the engine, since ILE would swallow an
    exception and leave a row that holds only the first call.  Oracle: analytic."""
    got, lines, shard = _engine_on_three_points(stub_run, tmp_path, flags)
    assert got == status
    assert not os.path.exists(shard + ".inflight") or flags[0] == "--stub-double"
    if flags[0] == "--stub-skip":
        want = ["OK", "OK", "OK"]
        want[int(flags[1])] = "FAILED"
        assert sorted(x["lease_row"] for x in lines) == [0, 1, 2]
        assert [x["status"] for x in sorted(lines, key=lambda x: x["lease_row"])] == want
    elif flags[0] == "--stub-exit":
        assert [x["status"] for x in lines] == ["OK"]
    else:
        assert [x["status"] for x in lines] == ["INVALID"]
        controller.init(str(tmp_path / "run2"), Box.from_json(fake_engine.BOX))
        os.makedirs(tmp_path / "run2" / "ledger")
        os.replace(shard, str(tmp_path / "run2" / "ledger" / "shard-v01-n0000.jsonl"))
        with pytest.raises(SystemExit) as err:
            controller.Run(str(tmp_path / "run2")).ledger()
        assert "voided" in str(err.value)


@pytest.mark.parametrize("row", [0, 1, 2])
def test_what_ile_does_after_the_sampler_decides_the_row(stub_run, tmp_path, row):
    """Protects: a point ILE rejects after its sampler call returned is a FAILED row and not the
    sampler's OK row; a row whose sampler reported a collapsed live volume says so; and a memory
    error, which ILE re-raises, ends the engine with no line for the point and its key still in
    flight.  Oracle: analytic."""
    (tmp_path / "a").mkdir()
    got, lines, shard = _engine_on_three_points(stub_run, tmp_path / "a", fault="STUB_REJECT_AFTER", row=row)
    lines.sort(key=lambda x: x["lease_row"])
    want = ["OK", "OK", "OK"]
    want[row] = "FAILED"
    assert got == 0 and [x["status"] for x in lines] == want and "after the sampler returned" in lines[row]["reason"]
    assert not os.path.exists(shard + ".inflight")
    (tmp_path / "b").mkdir()
    got, lines, shard = _engine_on_three_points(stub_run, tmp_path / "b", fault="STUB_EMPTY_FIRST", row=row)
    lines.sort(key=lambda x: x["lease_row"])
    assert got == 0 and [x["status"] for x in lines] == ["OK"] * 3
    assert [bool(x.get("collapsed")) for x in lines] == [j == row for j in range(3)]
    (tmp_path / "c").mkdir()
    got, lines, shard = _engine_on_three_points(stub_run, tmp_path / "c", fault="STUB_GPU_SAMPLER", row=row)
    assert got != 0 and [x["lease_row"] for x in lines] == list(range(row)) and all(x["status"] == "OK" for x in lines)
    assert json.load(open(shard + ".inflight"))["key"][1:] == json.load(open(str(tmp_path / "c" / "lease.json")))["keys"][row]


def test_pseudo_pipe_builds_the_stage_and_refuses_what_it_cannot_run(tmp_path):
    """Protects: `--ledger-run` builds a workflow of one node whose files rift-run accepts, and
    is refused where the stage could not run.  Oracle: analytic.  (The pseudo-build gate holds
    the same checks, but CI does not run that gate.)"""
    import shutil
    import lal
    from RIFT import lalsimutils
    from RIFT.misc import hyperpipeline_io
    pts = []
    for m1, m2 in ((36.0, 29.0), (34.0, 30.0)):
        p = lalsimutils.ChooseWaveformParams()
        p.m1, p.m2, p.s1z, p.fref = m1 * lal.MSUN_SI, m2 * lal.MSUN_SI, 0.1, 20.0
        pts.append(p)
    grid = str(tmp_path / "seed.dat")
    hyperpipeline_io.write_grid_from_P_list(grid, pts, hyperpipeline_io.DEFAULT_BASE_COLUMNS, lal_module=lal,
                                            lalsimutils_module=lalsimutils)
    (tmp_path / "empty.cache").write_text("")
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]),
               PATH=os.pathsep.join([os.path.join(CODE, "bin"), os.path.dirname(sys.executable), os.environ["PATH"]]),
               RIFT_DAG_BACKEND="local", GW_SURROGATE="")
    env.pop("RIFT_HYPERPIPELINE_FORMAT", None)
    base = [sys.executable, os.path.join(CODE, "bin", "util_RIFT_pseudo_pipe.py"), "--manual-initial-grid", grid,
            "--fake-data-cache", str(tmp_path / "empty.cache"), "--event-time", "1126259462.391",
            "--manual-ifo-list", "H1,L1", "--approx", "IMRPhenomXPHM", "--assume-precessing", "--fmin-template", "20",
            "--internal-force-iterations", "2", "--internal-n-evaluations-per-iteration", "4", "--n-output-samples", "7",
            "--n-output-samples-last", "7", "--ile-jobs-per-worker", "3", "--skip-reproducibility", "--ledger-run"]

    def build(name, extra):
        return run_bounded(base + ["--use-rundir", str(tmp_path / name)] + extra, cwd=str(tmp_path), env=env, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    out = build("ok", ["--pipeline-builder", "Hyperpipe", "--ile-sampler-method", "AV", "--ledger-run-args", "--budget 600"])
    assert out.returncode == 0, out.stdout[-3000:]
    run = tmp_path / "ok"
    (stage,) = json.load(open(run / "terminal_stage_specs.json"))["stages"]
    assert stage["name"] == "ledger_run" and "instances" not in stage      # one pilot: the stage as it was without pilots
    nodes = [x for x in open(run / "marginalize_hyperparameters_local.sh").read().split("\n")
             if x.startswith(("run_unit ", "run_node "))]
    assert len(nodes) == 1 and "TERMINAL_ledger_run" in nodes[0]
    assert "--budget" in open(run / "TERMINAL_ledger_run.sub").read()
    assert "--transport inproc" in open(run / "TERMINAL_ledger_run.sub").read().replace('"', "")
    rundir.check_ile_tokens(rundir.read_args_line(str(run / "args_ile.txt")), ILE_EXE)
    rundir.box_from_cip_tokens(rundir.read_args_line(str(run / "args_cip_list.txt")))
    rundir.grid_header(str(run / "proposed-grid.dat"))
    out = build("pilots", ["--pipeline-builder", "Hyperpipe", "--ile-sampler-method", "AV", "--ledger-run-pilots", "3"])
    assert out.returncode == 0, out.stdout[-3000:]
    run = tmp_path / "pilots"                      # three nodes of one command, each a pilot of the same run
    nodes = [x for x in open(run / "marginalize_hyperparameters_local.sh").read().split("\n")
             if x.startswith(("run_unit ", "run_node "))]
    assert len(nodes) == 3 and all("TERMINAL_ledger_run" in x for x in nodes)
    assert "--transport spool --fleet 3" in open(run / "TERMINAL_ledger_run.sub").read().replace('"', "")
    shutil.rmtree(str(run))
    run = tmp_path / "ok"
    for name, extra, named in (
            ("r1", ["--pipeline-builder", "Hyperpipe"], "--ledger-run without --ile-sampler-method AV"),
            ("r2", ["--pipeline-builder", "Hyperpipe", "--ile-sampler-method", "AV", "--add-extrinsic",
                    "--add-extrinsic-time-resampling"], "--ledger-run with --add-extrinsic"),
            ("r3", ["--pipeline-builder", "Hyperpipe", "--ile-sampler-method", "AV", "--use-osg"], "--ledger-run with --use-osg"),
            ("r4", ["--pipeline-builder", "BasicIteration", "--ile-sampler-method", "AV"],
             "--ledger-run requires --pipeline-builder Hyperpipe")):
        out = build(name, extra)
        assert out.returncode != 0 and named in out.stdout, (name, out.stdout[-1500:])
    out = run_bounded([x for x in base if x != "--ledger-run"] + ["--use-rundir", str(tmp_path / "r5"), "--ledger-run-pilots", "3"],
                      cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out.returncode != 0 and "--ledger-run-pilots requires --ledger-run" in out.stdout, out.stdout[-1500:]
    shutil.rmtree(str(tmp_path / "ok"))


@pytest.mark.parametrize("fault, row, status, want", [
    ("STUB_CUDA_SAMPLER", 1, 62, ["OK"]), ("STUB_CUDA_SAMPLER", 0, 62, []),
    ("STUB_NAN_RESULT", 1, 0, ["OK", "FAILED", "OK"]), ("STUB_NAN_RESULT", 0, 0, ["FAILED", "OK", "OK"]),
    ("STUB_NO_SAMPLER", 1, 0, ["OK", "FAILED", "OK"]), ("STUB_NO_SAMPLER", 0, 0, ["FAILED", "OK", "OK"]),
    ("STUB_EXIT0", 1, 0, ["OK", "FAILED"]), ("STUB_EXIT0", 0, 0, ["FAILED"]),
    ("STUB_CAUGHT_INSIDE", 0, 0, ["OK", "OK", "OK"]), ("STUB_CAUGHT_INSIDE", 1, 0, ["OK", "OK", "OK"])])
def test_how_ile_leaves_a_point_decides_its_line(stub_run, tmp_path, fault, row, status, want):
    """Protects: a point on which ILE exits with an error status gets no line and stays in
    flight; a result that is not finite, a return without a sampler call, and an exit with
    status 0 inside a point each give a FAILED line; an exception ILE catches inside the point
    does not.  Each holds for the first point of a lease, which is followed by a trace function,
    and for a later one.  Oracle: analytic."""
    got, lines, shard = _engine_on_three_points(stub_run, tmp_path, fault=fault, row=row)
    lines.sort(key=lambda x: x["lease_row"])
    assert got == status and [x["status"] for x in lines] == want
    assert [x["lease_row"] for x in lines] == list(range(len(want)))
    if status:
        assert json.load(open(shard + ".inflight"))["key"][1:] == json.load(open(str(tmp_path / "lease.json")))["keys"][row]
    else:
        assert not os.path.exists(shard + ".inflight")
    reason = dict(STUB_NAN_RESULT="not finite", STUB_NO_SAMPLER="without a sampler result",
                  STUB_EXIT0="without a sampler result").get(fault)
    if reason:
        assert reason in lines[row]["reason"]


def _stub_command(work, extra=()):
    work.mkdir(exist_ok=True)
    (work / "args_ile.txt").write_text("X --manual-logarithm-offset 0 --time-marginalization --vectorized --gpu "
                                       "--force-xpy --sampler-method AV --n-chunk 2000\n")
    (work / "args_cip_list.txt").write_text(FINAL_CIP + "\n")
    (work / "grid.dat").write_text("\n".join(controller.GRID_HEADER) + "\n")
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    cmd = [sys.executable, "-B", RIFT_RUN, "--run-dir", str(work / "ledger"), "--ile-args-file", str(work / "args_ile.txt"),
           "--prior-args-file", str(work / "args_cip_list.txt"), "--grid-template", str(work / "grid.dat"),
           "--ile-exe", os.path.join(HERE, "stub_ile.py"), "--set", "seed=9", "--set", "learn_per_stream=5",
           "--set", "max_learn_versions=1", "--set", "n_max_samples=4000"] + list(extra)
    return cmd, env


@pytest.mark.parametrize("fault, row", [("STUB_ABORT_PRE", 7), ("STUB_ABORT_SAMPLER", 7), ("STUB_ABORT_PRE", 0),
                                        ("STUB_RAISE_SAMPLER", 7), ("STUB_GPU_SAMPLER", 7)])
def test_a_point_that_breaks_the_engine_is_failed_and_the_run_goes_on(tmp_path, fault, row):
    """Protects: one point that kills the engine, before or inside the sampler or by a memory
    error ILE re-raises, is marked failed after two deaths on it and the other points are all
    evaluated; a point whose integrand raises an error ILE catches is failed by the engine
    itself.  Oracle: analytic (19 rows OK, that one FAILED)."""
    cmd, env = _stub_command(tmp_path / "w")
    assert run_bounded(cmd + ["--budget", "1"], env=env, cwd=str(tmp_path / "w")).returncode == 3   # plan only
    run = controller.Run(str(tmp_path / "w" / "ledger"))
    pl = run.plan(1)
    env[fault] = repr(float(pl["grid"][row, 0]))
    for _ in range(6):
        status = run_bounded(cmd, env=env, cwd=str(tmp_path / "w")).returncode
        if status != 6:
            break
    assert status == 4                                   # the run got past the point; it stops by design after version 1
    rows, _ = run.ledger()
    bad = (1, int(pl["stream"][row]), int(pl["index"][row]))
    assert len(rows) == 20 and rows[bad]["status"] == "FAILED"
    assert sum(r["status"] == "OK" for r in rows.values()) == 19
    leases = [json.loads(x) for x in open(run.p("ctl", "leases.jsonl"))]
    assert sum("strike" in x for x in leases) == (0 if fault == "STUB_RAISE_SAMPLER" else 2)


def test_two_points_that_break_the_engine_at_the_end_of_a_version_are_both_failed(tmp_path):
    """Protects: when the only rows left are points on which the engine died with no row in the
    same launch, the lease starts with a key that already has a row, so the engine can show it
    works and the points are failed; the run does not stop with exit 6 for good.
    Oracle: analytic (18 rows OK, the last two FAILED, the repeated rows identical)."""
    cmd, env = _stub_command(tmp_path / "w")
    assert run_bounded(cmd + ["--budget", "1"], env=env, cwd=str(tmp_path / "w")).returncode == 3   # plan only
    run = controller.Run(str(tmp_path / "w" / "ledger"))
    pl = run.plan(1)
    env["STUB_ABORT_PRE"] = ",".join(repr(float(pl["grid"][row, 0])) for row in (18, 19))
    for _ in range(6):
        status = run_bounded(cmd, env=env, cwd=str(tmp_path / "w")).returncode
        if status != 6:
            break
    assert status == 4
    rows, stat = run.ledger()
    bad = [(1, int(pl["stream"][row]), int(pl["index"][row])) for row in (18, 19)]
    assert len(rows) == 20 and [rows[k]["status"] for k in bad] == ["FAILED", "FAILED"]
    assert sum(r["status"] == "OK" for r in rows.values()) == 18
    assert stat["repeats"] >= 1 and stat["repeat_mismatch"] == 0


@pytest.mark.parametrize("fault", ["STUB_ABORT_SAMPLER", "STUB_GPU_SAMPLER"])
def test_an_engine_that_dies_on_every_point_marks_none(tmp_path, fault):
    """Protects: an engine that dies inside the sampler on whatever point it is given (a lost GPU
    context, by an abort or by the memory error ILE re-raises) is reported as not working, and
    no point is marked failed.  Oracle: analytic."""
    cmd, env = _stub_command(tmp_path / "w")
    env[fault] = "all"
    for _ in range(2):
        assert run_bounded(cmd, env=env, cwd=str(tmp_path / "w")).returncode == 6
    run = controller.Run(str(tmp_path / "w" / "ledger"))
    assert run.ledger()[0] == {}
    leases = [json.loads(x) for x in open(run.p("ctl", "leases.jsonl"))]
    assert len(leases) == 6 and all(x.get("not_working") for x in leases)


def test_a_device_lost_in_mid_run_fails_no_point(tmp_path):
    """Protects: when the device goes after some points of a lease, the engine dies on every
    point from then on, the run ends with exit 6 at each start, and no point is marked failed:
    a strike needs a row from the same launch.  With the device back every point is evaluated.
    Oracle: analytic (7 rows OK and none FAILED while it is lost; 20 OK after)."""
    cmd, env = _stub_command(tmp_path / "w")
    env.update(STUB_LOST_AFTER="7", STUB_COUNT_FILE=str(tmp_path / "count"))
    run = None
    for _ in range(2):
        assert run_bounded(cmd, env=env, cwd=str(tmp_path / "w")).returncode == 6
        run = controller.Run(str(tmp_path / "w" / "ledger"))
        assert sorted(r["status"] for r in run.ledger()[0].values()) == ["OK"] * 7
    leases = [json.loads(x) for x in open(run.p("ctl", "leases.jsonl"))]
    assert sum("strike" in x for x in leases) == 1 and not any(x.get("recorded_failed") for x in leases)
    del env["STUB_LOST_AFTER"]
    assert run_bounded(cmd, env=env, cwd=str(tmp_path / "w")).returncode == 4
    assert sorted(r["status"] for r in run.ledger()[0].values()) == ["OK"] * 20


@pytest.fixture(scope="module")
def changed_run(tmp_path_factory):
    """A certified run whose engine file was edited between two starts, with some rows marked
    collapsed.  Returns the directory and the exit status and output of the refused start."""
    run_dir = str(tmp_path_factory.mktemp("ledger") / "changed")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_COLLAPSED"] = "0.05"
    assert run_bounded(cmd + ["--budget", "1"], env=env).returncode == 3
    path = os.path.join(run_dir, "engine.json")
    spec = json.load(open(path))
    open(path, "w").write(json.dumps(dict(spec, command=spec["command"] + " ")))
    refused = run_bounded(cmd, env=env, stderr=subprocess.PIPE, text=True)
    assert run_bounded(cmd + ["--accept-engine-change"], env=env).returncode == 0
    return run_dir, refused.returncode, refused.stderr


def test_a_run_does_not_change_its_engine_unnoticed(changed_run, tmp_path):
    """Protects: rows do not name the command that made them, so a start refuses an engine file
    that changed since the last start; a change the user accepts is listed in the certificate;
    and a configuration edited after the first start is refused.  Oracle: analytic."""
    run_dir, status, message = changed_run
    assert status not in (0, 3) and "--accept-engine-change" in message
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    assert cert["certified"] and len(cert["engine_history"]) == 2 and cert["engine_history"][1] == cert["engine_sha256"]
    assert controller.Run(run_dir).ledger()[0], "the refused start ran no engine, the accepted one did"
    copy = str(tmp_path / "copy")
    shutil.copytree(run_dir, copy)
    cfg = json.load(open(os.path.join(copy, "config.json")))
    open(os.path.join(copy, "config.json"), "w").write(json.dumps(dict(cfg, n_max_samples=1000), indent=1, sort_keys=True))
    with pytest.raises(SystemExit) as err:
        controller.Run(copy)
    assert "edited after the run began" in str(err.value)
    with pytest.raises(ValueError):
        controller.init(str(tmp_path / "new"), Box.from_json(fake_engine.BOX), min_extension=0)


def test_the_certificate_counts_collapsed_rows_of_the_frozen_round(changed_run):
    """Protects: the certificate's count of collapsed rows and their share of the weight are
    those of the frozen round's rows.  Oracle: differential, against a count and a weight sum
    made here from the ledger and the plan."""
    run_dir = changed_run[0]
    run = controller.Run(run_dir)
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    rows, pl = run.ledger()[0], run.plan(cert["version"])
    ln_w, marked = [], []
    for j in np.flatnonzero(pl["ok"]):
        r = rows[(cert["version"], int(pl["stream"][j]), int(pl["index"][j]))]
        ln_w.append(r["lnL"] - run.cfg["lnl_offset"] + pl["ln_pq"][j])
        marked.append(bool(r.get("collapsed")))
    w, marked = np.exp(np.array(ln_w) - max(ln_w)), np.array(marked)
    assert cert["collapsed"]["rows"] == marked.sum() > 5
    assert 0 < cert["collapsed"]["weight_share"] < 0.5
    assert abs(cert["collapsed"]["weight_share"] / (w[marked].sum() / w.sum()) - 1) < 1e-9


def test_verify_reads_an_older_certificate_and_refuses_a_damaged_run(clean_run, tmp_path):
    """Protects: `rift-run verify` passes a certificate written before fields were added, on
    the fields it holds, and still fails it when one of those is wrong; it fails a certificate
    of the current format with a field too many or too few, and a finished run with no
    certificate; a plan with bytes missing from its last number, or with one row in place of
    another, is refused by name.  Oracle: analytic."""
    run_dir = str(tmp_path / "copy")
    shutil.copytree(clean_run, run_dir)
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    verify = [sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", run_dir]
    path = os.path.join(run_dir, "certificate.json")
    cert = json.load(open(path))

    def check(edited):
        open(path, "w").write(json.dumps(edited))
        out = run_bounded(verify, env=env, stdout=subprocess.PIPE, text=True)
        open(path, "w").write(json.dumps(cert))
        return out.returncode, json.loads(out.stdout)["certificate"]

    assert check(cert)[0] == 0
    old = {k: v for k, v in cert.items() if k not in ("format", "engine_history", "engine_sha256", "collapsed")}
    old.update(reading="an earlier wording", products={k: v for k, v in cert["products"].items() if k != "sha256"})
    status, said = check(old)
    assert status == 0 and said["format"] == 1 and "engine_history" in said["not_compared"]
    assert check(dict(old, draws=old["draws"] + 4))[0] == 1
    assert check(dict(old, estimate=dict(old["estimate"], lnZ=old["estimate"]["lnZ"] + 0.01)))[0] == 1
    assert check(dict(cert, extra=1))[0] == 1
    assert check({k: v for k, v in cert.items() if k != "collapsed"})[0] == 1
    os.rename(path, path + ".away")
    assert run_bounded(verify, env=env, stdout=subprocess.DEVNULL).returncode == 1, "a finished run with no certificate"
    os.rename(path + ".away", path)
    plan = os.path.join(run_dir, "plans", sorted(cert["plans"])[-1])
    text = open(plan).read()
    for damaged, hashed in ((text[:-9] + "\n", True), (text[:-40], True), (text[:-40], False)):
        open(plan, "w").write(damaged)
        if not hashed:                                     # as in a run made before plan hashes were recorded
            os.rename(plan + ".sha256", plan + ".away")
        with pytest.raises(SystemExit) as err:
            controller.Run(run_dir).plan(cert["version"])
        assert "cut or edited" in str(err.value), (len(damaged), hashed)
        if not hashed:
            os.rename(plan + ".away", plan + ".sha256")
    lines = text.split("\n")                 # one row in place of another, in a run made before plan hashes
    open(plan, "w").write("\n".join(lines[:3] + [lines[2]] + lines[4:]))
    os.rename(plan + ".sha256", plan + ".away")
    with pytest.raises(SystemExit) as err:
        controller.Run(run_dir).plan(cert["version"])
    assert "cut or edited" in str(err.value)


def test_reported_parameters_and_the_prior_density():
    """Protects: chi_eff, chi_p, q and mc are the standard definitions, and the prior density is
    normalised on its stated support, including an eta range that ends below 0.25.
    Oracle: analytic (one hand-computed binary; the density integrates to 1, estimated with draws
    from a wide proposal that does not come from the prior code)."""
    g = np.array([[30.0, 20.0, 0.3, 0.4, 0.1, 0.0, -0.6, -0.2]])
    out = summaries(g)
    assert out["q"][0] == pytest.approx(2 / 3) and out["mc"][0] == pytest.approx(600 ** 0.6 / 50 ** 0.2)
    assert out["chi_eff"][0] == pytest.approx((30 * 0.1 - 20 * 0.2) / 50)
    assert out["chi_p"][0] == pytest.approx(max(0.5, (4 * 2 / 3 + 3) / (4 + 3 * 2 / 3) * (2 / 3) * 0.6))
    box = Box([25.0, 35.0], [0.12, 0.24], 0.8)
    sd = np.array([4.0, 0.25, 0.5, 0.5])
    wide = proposal.BlockProposal.from_covariances([1.0], [[30.0, 0.4, 0.0, 0.0]], [np.diag(sd ** 2)],
                                                   [30.0, 0.4, 0.0, 0.0], np.diag((2 * sd) ** 2), a=0.3, seed=2)
    a = np.array([wide.draw(0, i)[0] for i in range(60000)])
    val = np.exp(box.ln_prior_A(a) - wide.ln_q(a))
    err = val.std(ddof=1) / np.sqrt(len(val))
    assert err < 0.03 and abs(val.mean() - 1.0) < 4 * err
    edge = np.array([[30.0, box.delta_min - 1e-3, 0.3, 0.3], [30.0, box.delta_max + 1e-3, 0.3, 0.3], [30.0, 0.5, 0.81, 0.3],
                     [24.9, 0.5, 0.3, 0.3], [35.1, 0.5, 0.3, 0.3], [30.0, 0.5, 0.3, 0.0]])
    assert np.all(np.isneginf(box.ln_prior_A(edge))) and np.isfinite(box.ln_prior_A([[30.0, 0.5, 0.3, 0.3]])[0])


REFUSED = ["--auto-logarithm-offset", "--zero-likelihood", "--rom-integrate-intrinsic", "--pin-distance-to-sim",
           "--save-eccentricity", "--export-eos-index", "--calibration-burn-in-neff", "--sampler-warmstart-retry-neff",
           "--mc-error-replicas", "--sampler-sequential-warmstart", "--no-adapt-after-first", "--sampler-load-state",
           "--sampler-save-state", "--sampler-warmstart-samples", "--internal-soft-fail-on-cuda-error",
           "--internal-make-empty-file-on-error", "--check-good-enough", "--log-noise-evidence-only",
           "--glitch-basis", "--glitch-basis-file"]


def test_the_refused_list_is_the_one_written_here():
    assert sorted(REFUSED) == sorted(engine.ILE_REFUSED)


@pytest.mark.parametrize("name", REFUSED)
def test_every_refused_ile_option_is_refused(name):
    """Protects: each option in engine.ILE_REFUSED is an option ILE declares, and is refused by
    the engine and by rift-run under its full name.  Oracle: ILE's own option list."""
    assert name in engine.option_names(ILE_EXE)
    for check in (lambda t: engine.check_ile_arguments(t, ILE_EXE), lambda t: rundir.check_ile_tokens(t, ILE_EXE)):
        with pytest.raises(SystemExit) as err:
            check(ILE.split() + [name, "1"])
        assert name in str(err.value)


def test_the_builder_accepts_zero_iterations_only_for_terminal_stages(tmp_path):
    """Protects: `--n-iterations 0` builds terminal stages alone and is refused without them,
    with terminal evidence, or below zero.  Oracle: analytic."""
    builder = os.path.join(CODE, "bin", "create_eos_posterior_pipeline")
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]), RIFT_DAG_BACKEND="local")
    (tmp_path / "grid.dat").write_text("\n".join(controller.GRID_HEADER) + "\n0 0 30 20 0 0 0 0 0 0\n")
    (tmp_path / "stages.json").write_text(json.dumps(dict(version=1, stages=[dict(
        name="only", kind="command-v1", exe="/bin/true", args="", initial_dir=str(tmp_path), log_dir=str(tmp_path))])))
    base = [sys.executable, builder, "--input-grid", str(tmp_path / "grid.dat"), "--working-directory", str(tmp_path)]
    for extra, named in ((["--n-iterations", "0"], "builds terminal stages only"),
                         (["--n-iterations", "0", "--terminal-stage-spec-file", str(tmp_path / "stages.json"),
                           "--terminal-evidence"], "--terminal-evidence needs a posterior iteration"),
                         (["--n-iterations", "-1"], "must not be negative")):
        out = run_bounded(base + extra, cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT)
        assert out.returncode != 0 and named in out.stdout, out.stdout[-800:]


# ---- the spool transport: pilots that share the run directory ----------------------------------------

def _pilots(run_dir, n, extra=(), env_each=None, command=None):
    """Start n pilots on one directory.  env_each: one dict of extra environment per pilot."""
    cmd, env = command or _command(run_dir, ["--transport", "spool", "--fleet", str(n), "--poll", "0.2"] + list(extra))
    return [subprocess.Popen(cmd, env=dict(env, **((env_each or [{}] * n)[k])), stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL) for k in range(n)]


def _engines_of(run_dir):
    """{process id: lease} of the engines of this run that are alive, from the claim lines of
    its pilots' logs.  It does not read `ps`, whose output differs between systems."""
    live = {}
    for path in glob.glob(os.path.join(run_dir, "ctl", "pilots", "*.jsonl")):
        for line in open(path):
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("event") == "claim":
                try:
                    os.kill(ev["pid"], 0)
                except OSError:
                    continue
                live[ev["pid"]] = ev["lease"]
    return live


def _pilot_logs(run_dir):
    """What each pilot did, for a failure message."""
    out = {}
    for path in glob.glob(os.path.join(run_dir, "ctl", "pilots", "*.jsonl")):
        out[os.path.basename(path)[:-6]] = [json.loads(x).get("event") for x in open(path) if x.strip()][:12]
    return out


def _records(run_dir):
    done = os.path.join(run_dir, "spool", "done")
    return [json.load(open(os.path.join(done, f))) for f in sorted(os.listdir(done))]


def test_pilots_sharing_a_directory_give_the_one_host_certificate(clean_run, tmp_path):
    """Protects: a run divided among pilots has the proposals and the estimate of the same run
    in one process; every lease is run once, by one pilot, and no key is written twice.
    Oracle: metamorphic, against the one-process run with the same seed."""
    run_dir = str(tmp_path / "three")
    pilots = _pilots(run_dir, 3, env_each=[dict(LEDGER_FAKE_SLEEP="0.004")] * 3)
    assert [p.wait(timeout=400) for p in pilots] == [0, 0, 0]
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["proposals"] == b["proposals"] and a["estimate"] == b["estimate"]
    assert b["ledger"]["repeats"] == 0
    recs = _records(run_dir)
    leases = [f for f in os.listdir(os.path.join(run_dir, "leases")) if f.endswith(".json")]
    assert len(recs) == len(leases) == b["ledger"]["shards"] and not any(r["killed"] or r["missing"] for r in recs)
    assert len(set(r["pilot"] for r in recs)) >= 2
    assert os.listdir(os.path.join(run_dir, "spool", "open")) == os.listdir(os.path.join(run_dir, "spool", "claimed")) == []
    assert not os.path.exists(os.path.join(run_dir, "ctl", "tick.lock"))


def test_a_pilot_that_vanishes_costs_no_point(clean_run, tmp_path):
    """Protects: a pilot killed alone takes its engine with it; it leaves no record and is found
    by its heartbeat; its lease is closed as stopped, no point gets a strike or a FAILED line
    (this engine names no key in flight), its rows are kept, and the other pilot finishes the
    run with the same estimate.  Oracle: metamorphic, against the one-process run with the same seed."""
    run_dir = str(tmp_path / "vanish")
    victim, other = _pilots(run_dir, 2, ["--stale-after", "4"],
                            env_each=[dict(LEDGER_FAKE_SLEEP="0.05"), dict(LEDGER_FAKE_SLEEP="0.002")])
    mine = "-%d-" % victim.pid
    for _ in range(600):                                   # until the slow pilot has claimed a lease
        time.sleep(0.1)
        claimed = os.path.join(run_dir, "spool", "claimed")
        held = [f for f in (os.listdir(claimed) if os.path.isdir(claimed) else []) if mine in f]
        if held and _engines_of(run_dir):
            break
    else:
        pytest.fail("the slow pilot never claimed a lease: its exit status is %r, pilots did %r" % (
            victim.poll(), _pilot_logs(run_dir)))
    lease = held[0].split(".")[0]
    time.sleep(0.5)
    engines = [pid for pid, name in _engines_of(run_dir).items() if name == lease]
    assert len(engines) == 1
    victim.send_signal(signal.SIGKILL)                     # the pilot alone: nothing here signals its engine
    victim.wait()
    for _ in range(100):
        try:
            os.killpg(engines[0], 0)
        except OSError:
            break
        time.sleep(0.1)
    else:
        pytest.fail("the engine of a pilot that was killed ran on for 10 s")
    assert other.wait(timeout=400) == 0
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"] and b["failed_rows"] == 0
    recs = _records(run_dir)
    assert [r["lease"] for r in recs if r.get("stale")] == [lease] and all(r["killed"] for r in recs if r.get("stale"))
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {} and not state.get("defer")
    assert all(r["status"] == "OK" for r in controller.Run(run_dir).ledger()[0].values())


def test_a_lease_is_judged_by_its_pilots_counter_and_never_by_a_file_time(tmp_path):
    """Protects: a pilot on another host is judged by the content of its card.  With every file
    time a day old, as when an NFS client keeps the times it sets to itself, a lease is live
    while the card names it under a counter that advances.  It is closed once the watcher has
    seen the counter stop, the card stop naming the lease, or no card, for stale_after seconds
    of the watcher's own clock, and not before.  Oracle: analytic."""
    run_dir, t = str(tmp_path / "run"), [5000.0]
    watcher = spool.Spool(run_dir, "w", 90.0)
    watcher.clock = lambda: t[0]
    worker = spool.Spool(run_dir, "p", 90.0, card=dict(slots=3))
    day_old = time.time() - 86400

    def claimed(lease, pilot):
        path = watcher.p("claimed", "%s.%s.json" % (lease, pilot))
        open(path, "w").write("{}")
        os.utime(path, (day_old, day_old))

    def beat(leases, seconds):
        worker.beat(leases)
        os.utime(worker.card, (day_old, day_old))
        t[0] += seconds

    claimed("lease-a", "p")
    for _ in range(40):                                    # 600 s of a live pilot whose file times stand still
        beat(["lease-a"], 15.0)
        assert not watcher.worth_a_tick(set())
    assert watcher.live_slots() == 3
    t[0] += 89.0                                           # the counter stops; the watcher has seen it still for 89 s
    assert not watcher.worth_a_tick(set()) and watcher.live_slots() == 3
    t[0] += 2.0
    assert watcher.worth_a_tick(set()) and watcher.live_slots() == 0
    assert watcher.idle(watcher.outstanding()[0]) == {"lease-a": 91.0}
    beat(["lease-a"], 0.0)                                 # it moves again: live again
    assert not watcher.worth_a_tick(set()) and watcher.live_slots() == 3

    claimed("lease-b", "p")                                # a ticket its pilot's card never names
    for _ in range(6):
        beat(["lease-a"], 15.0)
        assert not watcher.worth_a_tick(set())
    beat(["lease-a"], 16.0)
    idle = watcher.idle(watcher.outstanding()[0])
    assert idle == {"lease-a": 0.0, "lease-b": 91.0} and watcher.worth_a_tick(set())

    newcomer = spool.Spool(run_dir, "n", 90.0)             # a pilot that has just started has seen nothing
    newcomer.clock = lambda: t[0]
    claimed("lease-c", "gone")                             # a ticket of a pilot with no card
    assert not newcomer.worth_a_tick(set())
    t[0] += 91.0
    assert newcomer.idle(newcomer.outstanding()[0]) == {"lease-a": 91.0, "lease-b": 91.0, "lease-c": 91.0}


def test_a_lease_longer_than_stale_after_stays_with_its_living_pilot(tmp_path):
    """Protects: a pilot whose engine runs keeps its card's counter moving and its lease named,
    so that a free pilot that watches it for several times stale_after does not close the
    lease.  Oracle: analytic (two leases, two records, none stale, no row twice)."""
    run_dir = str(tmp_path / "long")
    pilots = _pilots(run_dir, 2, ["--stale-after", "2"],
                     env_each=[dict(LEDGER_FAKE_SLEEP="0.003"), dict(LEDGER_FAKE_SLEEP="0.016")])
    done = os.path.join(run_dir, "spool", "done")
    for _ in range(1200):
        time.sleep(0.1)
        if os.path.isdir(done) and len(os.listdir(done)) >= 2:
            break
    else:
        pytest.fail("two leases did not end: pilots did %r" % _pilot_logs(run_dir))
    for p in pilots:
        p.send_signal(signal.SIGTERM)
    for p in pilots:
        p.wait(timeout=60)
    recs = sorted(_records(run_dir), key=lambda r: r["lease"])[:2]
    assert [r["lease"] for r in recs] == ["lease-v01-n0000", "lease-v01-n0001"]
    assert not any(r.get("stale") or r["killed"] or r["missing"] for r in recs), recs
    assert max(r["wall"] for r in recs) > 3 * 2.0 and len(set(r["pilot"] for r in recs)) == 2
    assert controller.Run(run_dir).ledger()[1]["repeats"] == 0


def test_a_pilot_told_to_stop_says_so_and_any_pilot_resumes(clean_run, tmp_path):
    """Protects: on SIGTERM, which a scheduler sends before it removes a job, a pilot stops its
    engine, records that it did, and exits with status 3; a later pilot finishes the run with
    the same estimate, and the stop counted against no point.  Oracle: metamorphic."""
    run_dir = str(tmp_path / "term")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.02")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    pilot.send_signal(signal.SIGTERM)
    assert pilot.wait(timeout=60) == 3
    time.sleep(0.2)
    assert _engines_of(run_dir) == {}
    recs = _records(run_dir)
    assert [r["killed"] for r in recs if r["missing"]] == [True] and not any(r.get("stale") for r in recs)
    (pilot,) = _pilots(run_dir, 1)
    assert pilot.wait(timeout=400) == 0
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"]
    assert json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))["strikes"] == {}


def test_a_pilot_whose_engine_cannot_start_leaves_and_the_other_finishes(clean_run, tmp_path):
    """Protects: a pilot on a node where the engine cannot start takes three leases at most and
    leaves with status 6; it marks no point failed, its leases are given out again, and the
    other pilot finishes the run.  A stale tick lock and a stale start lock left by dead
    pilots do not stop a run.  Oracle: metamorphic, and analytic for the lease count."""
    run_dir = str(tmp_path / "bad")
    os.makedirs(os.path.join(run_dir, "ctl"))
    for lock in (os.path.join(run_dir, "ctl", "tick.lock"), os.path.join(run_dir, "start.lock")):
        open(lock, "w").write("a-dead-pilot")
        os.utime(lock, (time.time() - 3600, time.time() - 3600))
    bad, good = _pilots(run_dir, 2, env_each=[dict(LEDGER_FAKE_BROKEN="1"), dict(LEDGER_FAKE_SLEEP="0.003")])
    assert bad.wait(timeout=400) == 6 and good.wait(timeout=400) == 0
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"] and b["failed_rows"] == 0
    recs = _records(run_dir)
    assert sum(r["status"] == 7 for r in recs) == inproc.BARREN_LIMIT
    assert json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))["strikes"] == {}


def test_an_engine_off_the_noloop_path_ends_every_pilot(tmp_path):
    """Protects: under the spool transport too, an engine log line off the NoLoop path ends the
    run for every pilot with exit status 5.  Oracle: analytic."""
    run_dir = str(tmp_path / "off")
    pilots = _pilots(run_dir, 2, env_each=[dict(LEDGER_FAKE_OFF_NOLOOP="1")] * 2)
    assert [p.wait(timeout=120) for p in pilots] == [5, 5]
    assert controller.Run(run_dir).head()["state"] == "FAILED"


def test_a_tick_gives_no_second_lease_to_a_row_that_is_coming(tmp_path):
    """Protects: a tick called while leases run writes leases only for rows no running lease
    will write, and waits when there are none; a lease name is never given two contents; no
    lease is cut below the stated size.  Oracle: analytic."""
    run_dir = str(tmp_path / "run")
    controller.init(run_dir, Box.from_json(fake_engine.BOX), seed=3, learn_per_stream=40)
    run = controller.Run(run_dir)
    assert controller.tick(run)["action"] == "again"
    pl = run.plan(1, proposal.PriorProposal(run.box, 3), 40)
    keys = [(1, int(s), int(i)) for s, i, ok in zip(pl["stream"], pl["index"], pl["ok"]) if ok]
    assert controller.tick(run, 4, busy=keys)["action"] == "wait"
    assert not [f for f in os.listdir(os.path.join(run_dir, "leases")) if f.endswith(".json")]
    taken = os.path.join(run_dir, "leases", "lease-v01-n0000.dat")          # a name another tick took
    open(taken, "w").write("another tick's lease\n")
    act = controller.tick(run, 4, busy=keys[::2], min_lease_rows=30)
    assert act["action"] == "run" and open(taken).read() == "another tick's lease\n"
    got = [(1, s, i) for lease in act["leases"] for s, i in json.load(open(lease["keys"]))["keys"]]
    assert sorted(got) == sorted(keys[1::2])
    assert len(act["leases"]) == len(keys[1::2]) // 30 and all("n0000" not in lease["lease"] for lease in act["leases"])


def test_a_point_that_breaks_the_engine_is_failed_under_pilots_too(tmp_path):
    """Protects: with the real engine under two pilots, one point that kills the engine is
    failed after two strikes, each with a row from the same launch, and the other points are
    all evaluated.  Oracle: analytic (19 rows OK, that one FAILED)."""
    cmd, env = _stub_command(tmp_path / "w")
    assert run_bounded(cmd + ["--budget", "1"], env=env, cwd=str(tmp_path / "w")).returncode == 3     # plan only
    command = _stub_command(tmp_path / "w", ["--transport", "spool", "--fleet", "2", "--min-lease-rows", "5", "--poll", "0.2"])
    run = controller.Run(str(tmp_path / "w" / "ledger"))
    pl = run.plan(1)
    command[1]["STUB_ABORT_PRE"] = repr(float(pl["grid"][7, 0]))
    pilots = [subprocess.Popen(command[0], env=command[1], cwd=str(tmp_path / "w"), stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL) for _ in range(2)]
    assert [p.wait(timeout=400) for p in pilots] == [4, 4]          # the run stops by design after version 1
    rows, _ = run.ledger()
    bad = (1, int(pl["stream"][7]), int(pl["index"][7]))
    assert len(rows) == 20 and rows[bad]["status"] == "FAILED"
    assert sum(r["status"] == "OK" for r in rows.values()) == 19
    assert sum("strike" in r for r in (json.loads(x) for x in open(run.p("ctl", "leases.jsonl")))) == 2


# ---- review of 2026-11-27: records, the NoLoop stop, files of other hosts, stops, locks ----

def _two_leases(tmp_path):
    """A run whose first version is out as two open tickets, and two pilots that have started no engine."""
    run_dir = str(tmp_path / "run")
    controller.init(run_dir, Box.from_json(fake_engine.BOX), seed=3, learn_per_stream=40)
    a, b = (spool.Spool(run_dir, name, 90.0, card=dict(slots=1)) for name in ("a", "b"))
    a.beat()
    b.beat()
    assert a.tick(2, 32) == "run" and len(a.names("open")) == 2
    return run_dir, a, b


def _engine_here(run_dir, ticket, off_noloop=False):
    """fake_engine on one lease, in this process; what it prints is the engine's log."""
    logf = os.path.join(run_dir, "logs", ticket["base"] + ".log")
    argv, env = sys.argv, dict(os.environ)
    sys.argv = ["fake_engine.py", ticket["lease"], ticket["keys"], ticket["shard"]]
    os.environ.pop("LEDGER_FAKE_OFF_NOLOOP", None)
    if off_noloop:
        os.environ["LEDGER_FAKE_OFF_NOLOOP"] = "1"
    try:
        with open(logf, "w") as log, contextlib.redirect_stdout(log):
            fake_engine.main()
    finally:
        sys.argv = argv
        os.environ.clear()
        os.environ.update(env)
    return logf


def _record(sp, run_dir, ticket, status=0, killed=False):
    """What a pilot writes when its engine ends (spool.run)."""
    logf = os.path.join(run_dir, "logs", ticket["base"] + ".log")
    rec = dict(inproc.lease_record(ticket, ticket["base"], logf, status, killed, 1.0), pilot=sp.me)
    assert spool.create_exclusive(sp.p("done", ticket["base"] + ".json"), json.dumps(rec))
    return rec


def test_a_stopped_launch_is_evidence_of_nothing():
    """Protects: a launch that its supervisor or pilot stopped charges no strike and puts no
    key last, whatever it left behind; the same launch ended by itself charges one strike.
    Oracle: analytic."""
    rec = dict(killed=True, missing=3, rows=5, in_flight=[1, 0, 7], shard="shard-x.jsonl")
    state = dict(strikes={})
    assert inproc.settle(state, dict(rec)) is None and state == dict(strikes={})
    assert inproc.settle(state, dict(rec, killed=False)) == "worked" and state["strikes"] == {"1/0/7": 1}


def test_a_lost_pilot_charges_its_point_nothing_on_any_number_of_hosts(tmp_path):
    """Protects: a launch whose pilot was lost puts the key in flight last and lists the host
    under the key, and it charges no strike and writes no FAILED line, with a row first or
    without, on one host or on three: a scheduler may end a job with no signal.  The same
    launch ended by the engine alone does charge one.  Oracle: analytic."""
    shard = str(tmp_path / "shard-v01-n0000.jsonl")
    lost = dict(killed=True, stale=True, missing=3, rows=5, in_flight=[1, 0, 7], shard=shard, host="n1")
    state = dict(strikes={})
    assert inproc.settle(state, dict(lost, in_flight=None)) is None and state == dict(strikes={})
    for host, rows in (("n1", 0), ("n1", 5), ("n2", 5), ("n1", 5), ("n3", 5)):
        assert inproc.settle(state, dict(lost, host=host, rows=rows)) is None
        assert state["strikes"] == {} and state["defer"] == [[1, 0, 7]]
    assert state["lost_on"] == {"1/0/7": ["n1", "n2", "n3"]}
    assert not os.path.exists(shard[:-6] + "-ctl.jsonl")
    assert inproc.settle(state, dict(lost, stale=False, killed=False)) == "worked" and state["strikes"] == {"1/0/7": 1}


def test_a_lease_closed_as_stale_carries_the_key_in_flight_and_its_pilots_host(tmp_path):
    """Protects: the tick that closes a lost pilot's lease records the key that was in flight
    and the host of the lost pilot, charges no strike, and puts the key last in the lease that
    covers the missing rows.  Oracle: analytic (three rows and one key in flight are written here)."""
    run_dir, a, b = _two_leases(tmp_path)
    t = [1000.0]
    a.clock = lambda: t[0]
    ticket, _ = b.claim()
    b.beat([ticket["base"]])
    _engine_here(run_dir, ticket)
    rows = open(ticket["shard"]).read().split("\n")
    open(ticket["shard"], "w").write("\n".join(rows[:3]) + "\n")
    s, i = json.load(open(ticket["keys"]))["keys"][3]
    json.dump(dict(key=[ticket["version"], s, i], phase="sampler"), open(ticket["shard"] + ".inflight", "w"))
    assert a.tick(2, 32) is None                           # a has now seen b's card
    t[0] += 91.0
    assert a.tick(2, 32) == "run"
    (rec,) = [r for r in _records(run_dir) if r.get("stale")]
    name = "%d/%d/%d" % (ticket["version"], s, i)
    assert (rec["rows"], rec["in_flight"], rec["host"]) == (3, [ticket["version"], s, i], "b")
    state = spool.read_json(os.path.join(run_dir, "ctl", "supervisor_state.json"))
    assert state["strikes"] == {} and state["defer"] == [[ticket["version"], s, i]]
    assert state["lost_on"] == {name: ["b"]}
    again = [json.load(open(json.load(open(a.p("open", n)))["keys"]))["keys"] for n in a.names("open")]
    assert sum([s, i] in keys for keys in again) == 1 and all(keys[-1] == [s, i] for keys in again if [s, i] in keys)


def _publish_fits_again(run_dir, change, rename=True):
    """Rewrite every fitted artifact of a certified run with `change` applied, as its host would
    have published it: under the name of its hash, with the certificate's copy of the fit
    records and its list of artifacts following.  With rename False the old name is kept."""
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    cert["fits"] = []
    for f in sorted(glob.glob(os.path.join(run_dir, "artifacts", "proposal-v??-*.json"))):
        art = json.load(open(f))
        if art["fit"] is None:
            continue
        change(art)
        text = controller.canonical(art)
        os.remove(f)
        sha = hashlib.sha256(text.encode()).hexdigest()[:16]
        open(os.path.join(os.path.dirname(f), "proposal-v%02d-%s.json" % (art["version"], sha)) if rename else f, "w").write(text)
        cert["fits"].append(art["fit"])
    cert["proposals"] = sorted(os.listdir(os.path.join(run_dir, "artifacts")))
    json.dump(cert, open(os.path.join(run_dir, "certificate.json"), "w"))


def test_verify_compares_a_fit_only_on_the_cpu_model_that_made_it(clean_run, tmp_path):
    """Protects: a fit names the CPU model of the host that made it.  `rift-run verify` refits
    and compares a fit of this host's model and a fit that names none; it exits 1 for a fit
    that differs and for an artifact that is not the file its name says; and it exits 2, with
    the fit listed as not compared, for a fit that another model made.  Oracle: analytic (the
    artifacts are edited here).  Why: at CIT on 2026-12-01 an AMD EPYC 9554 refitted to other
    bytes a fit made on a Xeon E5-2670."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    here, other, n = controller.cpu_model(), "x86_64 a CPU model that is not this one", [0]

    def check(change=None, rename=True):
        n[0] += 1
        run_dir = str(tmp_path / ("copy%d" % n[0]))
        shutil.copytree(clean_run, run_dir)
        if change:
            _publish_fits_again(run_dir, change, rename)
        out = run_bounded([sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", run_dir], env=env,
                          stdout=subprocess.PIPE, text=True)
        said = json.loads(out.stdout)
        assert said["verified_on"] == here and said["certificate"]["same_result"]
        return out.returncode, said["fits"]

    assert here.startswith(platform.machine() + " ") and len(here) > len(platform.machine()) + 1
    status, fits = check()
    assert status == 0 and len(fits) >= 2
    assert all(f["compared"] and f["same_bytes"] and f["name_is_hash"] and f["fitted_on"] == here for f in fits)
    status, fits = check(lambda art: art["fit"].pop("fitted_on"))        # a run made before the model was recorded
    assert status == 0 and all(f["compared"] and f["same_bytes"] and f["fitted_on"] is None for f in fits)
    status, fits = check(lambda art: art["fit"].update(fitted_on=other))
    assert status == 2 and all(f["name_is_hash"] and f["fitted_on"] == other for f in fits)
    assert not any(f["compared"] for f in fits) and all(f["same_bytes"] is None for f in fits)
    status, fits = check(lambda art: art["fit"].update(n_fit=art["fit"]["n_fit"] * (1 + 1e-12)))
    assert status == 1 and not any(f["same_bytes"] for f in fits) and all(f["compared"] and f["name_is_hash"] for f in fits)
    status, fits = check(lambda art: art["fit"].update(fitted_on=other), rename=False)
    assert status == 1 and not any(f["name_is_hash"] for f in fits)


def test_verify_compares_a_certificate_bit_for_bit_only_on_the_cpu_model_that_wrote_it(clean_run, tmp_path):
    """Protects: a certificate names the CPU model of the host that wrote it.  On that model
    `rift-run verify` compares every field bit for bit.  On another it exits 2 when nothing else
    differs: it does not compare the floating-point numbers, and reports the largest difference
    among them.  There it still exits 1 for a count, a flag or a set of fields that differs, for a
    nan against a number, for a ledger row changed since the stop, and for a table of samples
    that is not the file the certificate records.  A certificate of format 2 names no model and is compared on any host.
    Oracle: analytic (the certificate and the files are edited here)."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    here, other, n = controller.cpu_model(), "x86_64 a CPU model that is not this one", [0]
    weighted, drawn = "posterior_weighted.dat", "posterior_samples.dat"

    def check(change=None, on=other):
        n[0] += 1
        run_dir = str(tmp_path / ("copy%d" % n[0]))
        shutil.copytree(clean_run, run_dir)
        cert = json.load(open(os.path.join(run_dir, "certificate.json")))
        cert["certified_on"] = on
        cert = (change(cert, run_dir) if change else None) or cert
        json.dump(cert, open(os.path.join(run_dir, "certificate.json"), "w"))
        out = run_bounded([sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", run_dir], env=env,
                          stdout=subprocess.PIPE, text=True)
        said = json.loads(out.stdout)
        assert all(f["compared"] and f["same_bytes"] for f in said["fits"])
        return out.returncode, said["certificate"]

    def more_n_eff(cert, run_dir):
        return dict(cert, estimate=dict(cert["estimate"], n_eff=cert["estimate"]["n_eff"] * (1 + 1e-6)))

    def other_row(cert, run_dir):                  # one row of the frozen round, changed after the stop
        for f in sorted(glob.glob(os.path.join(run_dir, "ledger", "shard-*.jsonl"))):
            lines = open(f).read().split("\n")
            for k, line in enumerate(lines):
                r = json.loads(line) if line else {}
                if r.get("v") == cert["version"] and isinstance(r.get("lnL"), float) and np.isfinite(r["lnL"]):
                    lines[k] = json.dumps(dict(r, lnL=r["lnL"] * (1 + 1e-9)))
                    return open(f, "w").write("\n".join(lines)) and None
        raise AssertionError("no row of the frozen round")

    def other_draw(cert, run_dir):                 # another draw of samples, recorded as the host's own
        path = os.path.join(run_dir, drawn)
        lines = open(path).read().split("\n")
        lines[-2] = [x for x in lines[:-2] if x != lines[-2]][-1]
        open(path, "w").write("\n".join(lines))
        cert["products"]["sha256"][drawn] = controller.sha256_file(path)

    def longer_table(cert, run_dir):
        open(os.path.join(run_dir, drawn), "a").write("\n")

    made = json.load(open(os.path.join(clean_run, "certificate.json")))
    assert made["format"] == 3 and made["certified_on"] == here
    status, said = check(on=here)
    assert status == 0 and said["exact"] and said["certified_on"] == here and said["not_compared"] == []
    assert check(more_n_eff, on=here)[0] == 1
    assert check(other_draw, on=here)[0] == 1

    status, said = check()
    assert status == 2 and said["same_result"] and not said["exact"] and said["certified_on"] == other
    assert said["largest_float_difference"] == 0.0 and all(said["tables_match"].values())
    assert {"estimate", "groups", "efficiency", drawn} <= set(said["not_compared"])
    assert not {"draws", "checks", "plans", "certified", "proposals"} & set(said["not_compared"])
    status, said = check(more_n_eff)
    assert status == 2 and 0.9e-6 < said["largest_float_difference"] < 1.1e-6 and said["n_eff_difference"] != 0
    status, said = check(other_draw)
    assert status == 2 and said["same_result"] and all(said["tables_match"].values())

    status, said = check(lambda c, d: dict(c, draws=c["draws"] + 4))
    assert status == 1 and said["differs"] == ["draws"]
    status, said = check(lambda c, d: dict(c, checks=dict(c["checks"], tail=not c["checks"]["tail"])))
    assert status == 1 and said["differs"] == ["checks"]
    assert check(lambda c, d: dict(c, checks=dict(c["checks"], more=True)))[0] == 1
    assert check(lambda c, d: dict(c, groups=c["groups"][:-1]))[0] == 1
    status, said = check(lambda c, d: dict(c, estimate=dict(c["estimate"], lnZ_err=float("nan"))))
    assert status == 1 and said["differs"] == ["estimate"] and said["largest_float_difference"] == float("inf")
    assert check(lambda c, d: dict(c, extra=1))[0] == 1
    assert check(lambda c, d: {k: v for k, v in c.items() if k != "collapsed"})[0] == 1
    status, said = check(other_row)
    assert status == 1 and not said["tables_match"][weighted] and said["tables_match"][drawn]
    status, said = check(longer_table)
    assert status == 1 and said["same_result"] and not said["tables_match"][drawn] and said["tables_match"][weighted]

    def format_2(cert, run_dir):
        return {k: v for k, v in dict(cert, format=2).items() if k != "certified_on"}

    status, said = check(format_2)
    assert status == 0 and said["format"] == 2 and said["exact"] and "certified_on" in said["not_compared"]
    assert check(lambda c, d: format_2(more_n_eff(c, d), d))[0] == 1
    assert check(lambda c, d: {k: v for k, v in c.items() if k != "certified_on"})[0] == 1, "format 3 with no model"


@pytest.mark.parametrize("case", ["stopped", "landing", "settled"])
def test_a_line_off_the_noloop_path_stops_the_run_whichever_tick_reads_it(tmp_path, monkeypatch, case):
    """Protects: no version closes on the rows of an engine off the NoLoop path.  The record that
    carries the line may be of a launch that was stopped; it may land while a tick runs, after
    that tick listed the records; or a ticker may have died after it wrote the record as
    settled and before it stopped the run.  Each time the run is FAILED with one proposal
    version, and a tick that cannot yet read a record closes nothing.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    (ta, _), (tb, _) = a.claim(), b.claim()
    a.beat([ta["base"]])
    b.beat([tb["base"]])
    _engine_here(run_dir, ta)
    _engine_here(run_dir, tb, off_noloop=True)             # every row of version 1 is in; b's log has the line
    _record(a, run_dir, ta)
    a.beat([])
    state_file = os.path.join(run_dir, "ctl", "supervisor_state.json")
    if case == "stopped":
        assert _record(b, run_dir, tb, status=-9, killed=True)["off_noloop"] == 1
    elif case == "settled":
        _record(b, run_dir, tb)
        controller.write_atomic(state_file, json.dumps(dict(launches=0, strikes={}, settled=[ta["base"], tb["base"]])))
    else:
        write = controller.write_atomic

        def landing(path, text):                           # the state is written between the two listings of done/
            if path == state_file and tb["base"] + ".json" not in os.listdir(b.p("done")):
                _record(b, run_dir, tb)
            return write(path, text)
        monkeypatch.setattr(controller, "write_atomic", landing)
    acts = [a.tick(2, 32)]
    if case == "landing":
        assert acts == ["wait"]
        acts.append(a.tick(2, 32))
    assert acts[-1] == "over" and controller.Run(run_dir).head()["state"] == "FAILED"
    assert len(os.listdir(os.path.join(run_dir, "artifacts"))) == 1


def test_a_tick_settles_a_record_once_and_leases_no_row_of_an_open_ticket(tmp_path, monkeypatch):
    """Protects: a pilot that read the state before another pilot's tick settles nothing that
    tick settled; and the rows of a ticket nobody has claimed are not leased again.
    Oracle: analytic (one line for the record, one strike, every missing row in one open ticket)."""
    run_dir, a, b = _two_leases(tmp_path)
    ta, _ = a.claim()                                       # the other ticket stays open
    (other,) = [spool.read_json(a.p("open", n)) for n in a.names("open")]
    a.beat([ta["base"]])
    keys = [tuple(k) for k in json.load(open(ta["keys"]))["keys"]]
    _engine_here(run_dir, ta)
    lines = open(ta["shard"]).read().split("\n")
    open(ta["shard"], "w").write("\n".join(lines[:5]) + "\n")       # the engine died on its sixth point
    json.dump(dict(key=[1] + list(keys[5])), open(ta["shard"] + ".inflight", "w"))
    assert _record(a, run_dir, ta, status=1)["in_flight"] == [1] + list(keys[5])
    a.beat([])
    worth = a.worth_a_tick

    def b_ticks_first(settled):                             # after a read the state and before it has the lock
        assert b.tick(2, 32) == "run"
        return worth(settled)
    monkeypatch.setattr(a, "worth_a_tick", b_ticks_first)
    assert a.tick(2, 32) == "wait"
    assert len(open(os.path.join(run_dir, "ctl", "leases.jsonl")).read().splitlines()) == 1
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {"1/%d/%d" % keys[5]: 1}
    out = [tuple(k) for n in a.names("open") for k in json.load(open(spool.read_json(a.p("open", n))["keys"]))["keys"]]
    assert len(out) == len(set(out))
    assert set(out) == (set(keys[5:]) | set(tuple(k) for k in json.load(open(other["keys"]))["keys"]))


def test_head_is_looked_for_in_a_listing_and_never_taken_as_absent(tmp_path, monkeypatch):
    """Protects: a host that is told HEAD.json does not exist, as an NFS client is for most of
    a minute when it asked for the name before another host wrote the file, neither writes
    HEAD again over a run that was stopped nor loses the version when it stops the run; and a
    HEAD that is listed and cannot be read ends the tick with nothing written.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    run = controller.Run(run_dir)
    head_file, exists = run.p("HEAD.json"), os.path.exists
    monkeypatch.setattr(os.path, "exists", lambda path: False if path == head_file else exists(path))
    inproc._stop_off_noloop(run_dir, 1)
    stopped = json.load(open(head_file))
    assert stopped["state"] == "FAILED" and stopped["version"] == 1
    for name in a.names("open"):
        os.remove(a.p("open", name))                        # nothing outstanding: a free pilot takes the tick
    assert a.tick(2, 32) == "failed" and json.load(open(head_file)) == stopped
    read = spool.read_json
    monkeypatch.setattr(spool, "read_json", lambda path: None if path == head_file else read(path))
    assert a.tick(2, 32) is None and json.load(open(head_file)) == stopped
    assert "tick.lock" not in os.listdir(os.path.join(run_dir, "ctl"))


def test_a_pilot_reads_old_logs_at_its_start_and_makes_a_failed_pass_again(tmp_path, monkeypatch):
    """Protects: a pilot that starts on a run whose logs hold a line off the NoLoop path stops
    the run with status 5, whether or not a record carries the line; and a pass of a pilot's
    loop that ends on an OSError, as a listing on a shared filesystem can, is made again, a
    stated number of times at most.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    run = controller.Run(run_dir)
    run.set_head(**dict(run.head(), state="DONE"))
    names, fails, floor = spool.Spool.names, [2], [0]

    def flaky(self, d):
        if fails[0]:
            fails[0] -= 1
            assert fails[0] >= floor[0], "a pilot made a failed pass again without limit"
            raise OSError("Stale file handle")
        return names(self, d)
    monkeypatch.setattr(spool.Spool, "names", flaky)
    assert spool.run(run_dir, "false", poll=0.01) == inproc.EXIT_DONE and fails == [0]
    fails[0], floor[0] = 10 ** 6, 10 ** 6 - 3 * spool.IO_ERRORS
    with pytest.raises(OSError):
        spool.run(run_dir, "false", poll=0.01)
    assert fails[0] == 10 ** 6 - spool.IO_ERRORS
    monkeypatch.setattr(spool.Spool, "names", names)
    run.set_head(**dict(run.head(), state="LEARN"))
    open(os.path.join(run_dir, "logs", "lease-of-a-dead-pilot.log"), "w").write(" %s\n" % inproc.OFF_NOLOOP[0])
    assert spool.run(run_dir, "false", poll=0.01) == inproc.EXIT_REDLINE and run.head()["state"] == "FAILED"


def test_a_stop_that_reaches_the_engine_first_is_still_a_stop(tmp_path):
    """Protects: when the SIGTERM that stops a job reaches the engine before its pilot has been
    told, as when a scheduler signals every process of the job, the launch is recorded as
    stopped and counts against no point and no pilot.  Oracle: analytic."""
    run_dir = str(tmp_path / "job")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.05")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    (pid,) = _engines_of(run_dir)
    os.killpg(pid, signal.SIGTERM)                          # the engine is its own process group
    time.sleep(1.0)                                         # the pilot finds it ended, in a pass in which nobody told it to stop
    pilot.send_signal(signal.SIGTERM)
    assert pilot.wait(timeout=60) == 3
    recs = _records(run_dir)
    assert recs and all(r["killed"] for r in recs), recs
    assert any(r["status"] in (-signal.SIGTERM, 128 + signal.SIGTERM) for r in recs), recs
    state = spool.read_json(os.path.join(run_dir, "ctl", "supervisor_state.json")) or {}
    assert state.get("strikes", {}) == {} and not state.get("defer")


def test_a_lock_goes_to_one_pilot_and_a_name_never_shows_without_its_content(tmp_path, monkeypatch):
    """Protects: of two pilots that both found a lock stale, one takes it; a holder that
    releases its lock removes no lock that is another's, also when its own was broken while
    it looked; and a record or lock is linked into place whole.  Oracle: analytic."""
    path, hour_ago = str(tmp_path / "tick.lock"), time.time() - 3600
    open(path, "w").write("a-dead-pilot")
    os.utime(path, (hour_ago, hour_ago))
    b, c = spool.Lock(path, "B"), spool.Lock(path, "C")
    age, first = c.age, []

    def b_breaks_it_meanwhile(p=None):                      # C has measured the age and has not acted on it yet
        measured = age(p)
        if not first:
            first.append(b.take())
        return measured
    monkeypatch.setattr(c, "age", b_breaks_it_meanwhile)
    assert not c.take() and first == [True] and open(path).read() == "B"
    c.release()
    assert open(path).read() == "B"                         # C does not hold it and leaves it

    monkeypatch.setattr(c, "age", age)
    held, took = b.held, []

    def c_breaks_it_meanwhile():                            # B has read its own name in the lock and not yet removed it
        mine = held()
        os.utime(path, (hour_ago, hour_ago))
        took.append(c.take())
        return mine
    monkeypatch.setattr(b, "held", c_breaks_it_meanwhile)
    b.release()
    assert took == [False] and not os.path.exists(path) and sorted(os.listdir(str(tmp_path))) == []

    record, link, seen = str(tmp_path / "lease.json"), os.link, []

    def linked(src, dst):
        seen.append((open(src).read(), os.path.exists(dst)))
        return link(src, dst)
    monkeypatch.setattr(os, "link", linked)
    assert spool.create_exclusive(record, "whole") and not spool.create_exclusive(record, "another")
    assert seen == [("whole", False), ("another", True)] and open(record).read() == "whole"
    assert os.listdir(str(tmp_path)) == ["lease.json"]


def test_an_engine_is_hung_when_its_watcher_has_seen_nothing_change(tmp_path):
    """Protects: an engine's signs of work are the sizes of its shard and log and the content of
    its in-flight file, and no file time; the time an engine has stood still is counted on the
    watcher's clock, and starts again when the watcher itself did not look for `gap` seconds,
    as after a job was suspended with its engines.  Oracle: analytic."""
    shard, logf, t = str(tmp_path / "shard.jsonl"), str(tmp_path / "e.log"), [0.0]
    still = inproc.Still(50.0, clock=lambda: t[0])

    def look(seconds):
        t[0] += seconds
        return still.seconds("e", inproc.engine_signs(shard, logf))

    assert look(0.0) == 0.0 and look(30.0) == 30.0
    for path, text in ((shard, "{}\n"), (logf, "x"), (shard + ".inflight", '{"key": [1, 0, 1]}'),
                       (shard + ".inflight", '{"key": [1, 0, 2]}')):          # the last: same size, other content
        open(path, "a" if path != shard + ".inflight" else "w").write(text)
        assert look(30.0) == 0.0 and look(30.0) == 30.0
    os.utime(shard, (1.0, 1.0))                            # a file time is not a sign
    assert look(30.0) == 60.0 and look(40.0) == 100.0
    assert look(51.0) == 0.0 and look(40.0) == 40.0        # the watcher was away for more than `gap`


@pytest.mark.parametrize("transport", ["inproc", "spool"])
def test_an_engine_that_hangs_on_a_point_is_closed_and_the_point_is_failed(clean_run, tmp_path, transport):
    """Protects: an engine that stops making progress on one point is killed after
    --engine-idle seconds and its end is judged as its own death: the point gets two strikes
    and a FAILED line, no other point does, and the run goes on to its certificate.
    Oracle: analytic (the test names the point)."""
    v, s, i = sorted(k for k in controller.Run(clean_run).ledger()[0] if k[0] == 1)[3]
    run_dir = str(tmp_path / "hang")
    extra = ["--engine-idle", "1.5"] + (["--transport", "spool", "--poll", "0.2"] if transport == "spool" else [])
    cmd, env = _command(run_dir, extra)
    assert run_bounded(cmd, env=dict(env, LEDGER_FAKE_HANG="%d/%d/%d" % (v, s, i)), timeout=200).returncode == 0
    rows = controller.Run(run_dir).ledger()[0]
    assert [k for k, r in rows.items() if r["status"] != "OK"] == [(v, s, i)]
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {"%d/%d/%d" % (v, s, i): 2}
    recs = [json.loads(x) for x in open(os.path.join(run_dir, "ctl", "leases.jsonl"))]
    hung = [r for r in recs if r.get("hung")]
    assert len(hung) >= 2 and not any(r["killed"] for r in hung) and all(r["in_flight"] == [v, s, i] for r in hung)
    assert json.load(open(os.path.join(run_dir, "certificate.json")))["failed_rows"] == 0   # the point was of a learning version


def test_a_pilot_stops_the_engine_of_a_lease_another_pilot_closed(tmp_path):
    """Protects: when a record of its lease appears that it did not write, a pilot kills that
    lease's engine and leaves the record as it is.  Oracle: analytic."""
    run_dir = str(tmp_path / "closed")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.05")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    ((pid, lease),) = _engines_of(run_dir).items()
    other = spool.Spool(run_dir, "other", 90.0)
    (name,) = [n for n in other.names("claimed") if n.startswith(lease + ".")]
    rec = _record(other, run_dir, json.load(open(other.p("claimed", name))), status=None, killed=True)
    try:
        for _ in range(100):
            try:
                os.killpg(pid, 0)
            except OSError:
                break
            time.sleep(0.1)
        else:
            pytest.fail("the engine of a closed lease ran on for 10 s: pilots did %r" % _pilot_logs(run_dir))
    finally:
        pilot.send_signal(signal.SIGTERM)
        assert pilot.wait(timeout=60) == 3
    assert json.load(open(other.p("done", lease + ".json"))) == json.loads(json.dumps(rec))


def test_an_engine_under_its_leash_ends_with_its_pilot_and_keeps_its_status(tmp_path):
    """Protects: the program a pilot starts an engine under ends with the engine's status or
    signal; it ends the engine's whole process group when the pilot's end of the pipe closes,
    and when it alone is told to stop.  Oracle: analytic."""
    up = str(tmp_path / "up")

    def leashed(command):
        r, w = os.pipe()
        p = subprocess.Popen([sys.executable, "-c", spool.LEASH, str(r), command], start_new_session=True, pass_fds=(r,))
        os.close(r)
        return p, w

    def running(command):
        if os.path.exists(up):
            os.remove(up)
        p, w = leashed("echo up > %s; %s" % (shlex.quote(up), command))
        for _ in range(300):
            if os.path.exists(up):
                return p, w
            time.sleep(0.1)
        pytest.fail("the leashed command did not start")

    def group_gone(pid):
        for _ in range(100):
            try:
                os.killpg(pid, 0)
            except OSError:
                return True
            time.sleep(0.1)
        return False

    for command, status in (("exit 7", 7), ("kill -9 $$", -signal.SIGKILL)):
        p, w = leashed(command)
        assert p.wait(timeout=60) == status
        os.close(w)
    p, w = running("sleep 60")
    os.close(w)                                            # the pilot is gone
    assert p.wait(timeout=60) == -signal.SIGKILL and group_gone(p.pid)
    p, w = running("sleep 60")
    p.send_signal(signal.SIGTERM)                          # the leash alone is told to stop
    assert p.wait(timeout=60) == -signal.SIGTERM and group_gone(p.pid)
    os.close(w)

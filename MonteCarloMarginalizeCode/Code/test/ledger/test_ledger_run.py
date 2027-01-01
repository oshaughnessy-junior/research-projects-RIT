"""Ledger runs (RIFT/ledger) on one host, driven through bin/rift-run with a known-answer engine:
the controller, the estimator and its stop rule, the proposals, the refusals, and the real
engine with stub_ile.py in ILE's place.  The spool transport and `rift-run verify` are in
test_ledger_spool.py; shared paths and commands are in ledger_common.py, fixtures in conftest.py.

fake_engine.py evaluates ln L = ln N(A; MU, COV) - ln p(A): the posterior of block A is
that Gaussian and the evidence is 1.  No real likelihood is involved.
"""
import fcntl
import glob
import gzip
import json
import os
import shutil
import signal
import subprocess
import sys
import time

import numpy as np
import pytest

from ledger_common import (CODE, FINAL_CIP, HERE, ILE, ILE_EXE, RIFT_RUN, SIZES, _command, _stub_command, run_bounded,
                           verify_as)
import fake_engine
import stub_ile
from RIFT.ledger import controller, engine, estimator, inproc, proposal, rundir
from RIFT.ledger.space import Box, summaries, to_grid


@pytest.mark.parametrize("run_name", ["clean_run", "mu_own_run"])
def test_certified_estimate_matches_the_known_posterior(run_name, request):
    """Protects: a certified run reports ln Z and a posterior mean within their stated errors, with
    the default settings and with block A in mu coordinates and the out-of-sample freeze check.
    Oracle: analytic.  The fake likelihood has ln Z = 0 and a block-A posterior N(MU, COV)."""
    clean_run = request.getfixturevalue(run_name)
    if run_name == "mu_own_run":
        arts = controller.Run(clean_run).artifacts()
        assert all(a["proposal"]["family"] == proposal.MuBlockProposal.family for a in arts[1:])
        assert all("k_hat_own" in a["fit"] for a in arts[1:]) and arts[-1]["fit"]["k_hat_own"] < 0.7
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
    cmd, env = _command(run_dir, ["--chaos", "engine=2,rows=30", "--engines", "2"])      # far below the smallest lease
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
    assert len(kills) == 2 and all(k["rows_kept"] >= 30 and k["in_flight"] is not None for k in kills)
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


def _mu_proposal(a0=(8.49, 0.25, 0.07, 0.10)):
    """A proposal in mu coordinates: the u-image of a broad block-A Gaussian about a0 (by default
    a GW191129-like point), widened, with its tail."""
    from RIFT.ledger import mu_coords
    a0 = np.array(a0)
    sd = np.array([0.04 * a0[0] / 8.49, 0.15, 0.15, 0.25])
    rng = np.random.default_rng(3)
    a = a0 + sd * rng.standard_normal((20000, 4))
    a[:, 1] = np.minimum(np.abs(a[:, 1]), 0.95)
    u = mu_coords.to_u(a)
    cu = np.cov(u.T)
    return a0, sd, proposal.MuBlockProposal.from_covariances([1.0], [u.mean(axis=0)], [2.0 * cu], u.mean(axis=0),
                                                            4.0 * cu, a=0.2, seed=9)


@pytest.mark.parametrize("kind", ["prior", "block shape", "block tail", "block fold", "mu coordinates",
                                  "mu coordinates, mu1 < 0"])
def test_a_proposal_density_is_the_density_of_its_draws(kind):
    """Protects: importance weights p L / q are valid, since q is the density the points were
    drawn from.  Oracle: calibration.  E_q[g / q] = 1 for a normalised test density g inside
    the support; the g probe the prior's normalisation, the correlations of a component,
    the Student-t tail, the fold in delta, and the Jacobian of a mixture in (mu1, mu2) mapped to
    block A (MuBlockProposal; without the Jacobian the mean is off by about its value, ~1e4), and
    the inverse map where mu1 < 0 (mc 30, negative aligned spins: 13% of g; a map without a
    preimage there reads 0.87)."""
    box = Box.from_json(fake_engine.BOX)
    mu, sd, block = _correlated_proposal()
    cov = block.chols[0] @ block.chols[0].T
    if kind.startswith("mu coordinates"):
        from RIFT.ledger import mu_coords
        a0, sd_a, prop = _mu_proposal() if kind == "mu coordinates" else _mu_proposal((30.0, 0.4, -0.5, -0.5))
        n = 40000
        chol = np.linalg.cholesky(np.diag((0.8 * sd_a) ** 2))
        if kind != "mu coordinates":
            g = a0 + 0.8 * sd_a * np.random.default_rng(4).standard_normal((20000, 4))
            assert (mu_coords.to_u(g)[:, 0] < 0).mean() > 0.05, "g must put mass where mu1 < 0"

        def ln_g(a):       # a block-A Gaussian folded in delta
            return np.logaddexp(proposal.ln_normal(a, a0, chol), proposal.ln_normal(a * [1, -1, 1, 1], a0, chol))
    elif kind == "prior":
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
    has = np.isfinite(a).all(axis=1)                          # a mu draw may lack a preimage: g is 0 there
    assert has.mean() > 0.95
    val = np.zeros(n)
    val[has] = np.exp(ln_g(a[has]) - prop.ln_q(a[has]))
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
    # Each full name in engine.ILE_REFUSED is refused in test_every_refused_ile_option_is_refused.
    (("--distance-marginalization", "--auto-logarithm-off"), "--auto-logarithm-offset"),       # optparse abbreviation
    (("--distance-marginalization", "--calibration-n-realizations 50"), "--calibration-n-realizations"),  # any --calibration*
    (("--distance-marginalization", "-k map.fits"), "--skymap-file"),                          # its short name
    (("--distance-marginalization", "-dkmap.fits"), "--skymap-file"),                          # behind a flag, value attached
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


def _start_fake(run_dir, extra=(), out=None):
    """One start of a fake-engine run whose budget ends it before any engine runs (exit 3).
    Returns (exit status, lease files it wrote, its output).  The tick cuts the missing rows
    of a version into one lease per engine, so the lease files count the start's engines."""
    box = fake_engine.BOX
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]), OMP_NUM_THREADS="1")
    before = len(glob.glob(os.path.join(run_dir, "leases", "*.dat")))
    cmd = [sys.executable, "-B", RIFT_RUN, "--run-dir", run_dir, "--resident-backend", "fake",
           "--mc-range", json.dumps(box["mc_range"]), "--eta-range", json.dumps(box["eta_range"]),
           "--chi-max", str(box["chi_max"]), "--budget", "1"] + SIZES + list(extra)
    res = run_bounded(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    return res.returncode, len(glob.glob(os.path.join(run_dir, "leases", "*.dat"))) - before, res.stdout


def _record(run_dir):
    return json.load(open(os.path.join(run_dir, "ctl", "engine_count.json")))


def test_a_resumed_run_keeps_the_engine_count_of_its_last_start(tmp_path):
    """Protects: a start without --engines runs as many engines as the run's last start, a
    given --engines replaces that count, and a new run without it runs one engine (73 of 101
    catalog segments ran one engine after a resume that omitted it).  A start without
    --engine-gpus that runs the recorded count reuses the recorded GPUs, and says so in one
    line.  Oracle: lease files count the engines (_start_fake); the record is written by
    inproc.run from the GPUs it was given."""
    run_dir = str(tmp_path / "resumed")
    assert _start_fake(run_dir, ["--engines", "2", "--engine-gpus", "5,7"])[:2] == (3, 2)
    status, leases, out = _start_fake(run_dir)
    assert (status, leases) == (3, 2) and _record(run_dir) == dict(engines=2, engine_gpus=["5", "7"])
    assert "from the run's last start (ctl/engine_count.json): 2 engines, --engine-gpus 5,7" in out
    assert _start_fake(run_dir, ["--engines", "3"])[:2] == (3, 3)
    assert _record(run_dir) == dict(engines=3, engine_gpus=[])          # a new count does not take 2 GPUs for 3
    assert _start_fake(run_dir)[:2] == (3, 3)
    assert _start_fake(str(tmp_path / "fresh"))[:2] == (3, 1)
    assert "engines" not in json.load(open(os.path.join(run_dir, "engine.json")))


def test_a_refused_start_leaves_the_engine_count_record(tmp_path):
    """Protects: a start refused because another supervisor holds the run's lock does not
    change ctl/engine_count.json, so the next bare start runs the count of the start that ran.
    Oracle: the record's bytes, and lease files count the engines (_start_fake)."""
    run_dir = str(tmp_path / "run")
    assert _start_fake(run_dir, ["--engines", "2"])[:2] == (3, 2)
    path = os.path.join(run_dir, "ctl", "engine_count.json")
    before = open(path, "rb").read()
    with open(os.path.join(run_dir, "ctl", "lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        status, leases, out = _start_fake(run_dir, ["--engines", "1"])
        assert status == 1 and leases == 0 and "another supervisor" in out, out[-2000:]
    assert open(path, "rb").read() == before
    assert _start_fake(run_dir)[:2] == (3, 2)


@pytest.mark.parametrize("given", [None, 2])
def test_a_bad_engine_count_record_falls_back(tmp_path, given):
    """Protects: an unreadable ctl/engine_count.json does not stop a start: it prints one line
    and runs the given --engines, else 1, and the start writes a good record.  Oracle: lease
    files count the engines (_start_fake)."""
    run_dir = str(tmp_path / "run")
    extra = [] if given is None else ["--engines", str(given)]
    assert _start_fake(run_dir)[:2] == (3, 1)
    path = os.path.join(run_dir, "ctl", "engine_count.json")
    bad = ["", "{", "{}", "[2]", '{"engines": null}', '{"engines": "x"}', '{"engines": -2}', '{"engines": 0}',
           '{"engines": 2, "engine_gpus": "0,1"}']
    for text in bad:
        open(path, "w").write(text)
        status, leases, out = _start_fake(run_dir, extra)
        assert (status, leases) == (3, given or 1), (text, out[-2000:])
        assert "Traceback" not in out and sum("ignoring" in x for x in out.splitlines()) == 1, (text, out[-2000:])
        assert _record(run_dir)["engines"] == (given or 1)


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


@pytest.mark.parametrize("scale, frozen", [(0.5, False), (1.5, True)])
def test_the_freeze_waits_for_the_newest_versions_own_rows(scale, frozen):
    """Protects: with freeze_check "own" a proposal narrower than the posterior is not frozen even
    when the mixture psi passes, and a run's fit weighs the newest version's rows against that
    version alone.  Oracle: analytic.  Rows drawn from N(m, s^2 C) for a target N(m, C) have
    weights of infinite variance for s^2 < 1/2, and bounded weights for s > 1; the run's mixture
    of this version with one at s = 1.5 has bounded weights either way; a version with no usable
    row has no tail to judge."""
    import types
    from RIFT.ledger import adapt
    mu, sd, block = _correlated_proposal()
    cov = block.chols[0] @ block.chols[0].T
    target = np.linalg.cholesky(cov)
    q = proposal.BlockProposal.from_covariances([1.0], [mu], [scale ** 2 * cov], mu, 4 * cov, a=1e-9, seed=11)
    a = np.array([q.draw(0, i)[0] for i in range(20000)])
    ln_pl = np.logaddexp(proposal.ln_normal(a, mu, target), proposal.ln_normal(a * [1, -1, 1, 1], mu, target))
    own = adapt.own_tail(a, ln_pl, q)
    assert (own["k_hat_own"] < adapt.K_FREEZE) == frozen, own
    passed_psi = dict(beta=1.0, k_hat_all=0.2)
    assert adapt.frozen([passed_psi, dict(passed_psi, **own)]) == frozen
    assert adapt.frozen([passed_psi, passed_psi])           # a record without k_hat_own: the psi rule alone
    box = Box.from_json(fake_engine.BOX)
    wide = proposal.BlockProposal.from_covariances([1.0], [mu], [1.5 ** 2 * cov], mu, 4 * cov, a=1e-9, seed=12)
    hist = []
    for prop in (wide, q):
        b = np.array([prop.draw(0, i)[0] for i in range(len(a))])
        ln_p = box.ln_prior_A(b)
        ok = np.isfinite(ln_p)
        ln_t = np.logaddexp(proposal.ln_normal(b, mu, target), proposal.ln_normal(b * [1, -1, 1, 1], mu, target))
        hist.append(dict(plan=dict(a=b, ok=ok), lnl=np.where(ok, ln_t - np.where(ok, ln_p, 0.0), np.nan), prop=prop))
    run = types.SimpleNamespace(box=box, cfg=dict(controller.DEFAULTS, freeze_check="own"))
    info = controller.fit_next(run, hist)[1]
    b, ok = hist[-1]["plan"]["a"], hist[-1]["plan"]["ok"]
    ln_t = np.logaddexp(proposal.ln_normal(b, mu, target), proposal.ln_normal(b * [1, -1, 1, 1], mu, target))
    assert info["k_hat_own"] == pytest.approx(adapt.own_tail(b[ok], ln_t[ok], q)["k_hat_own"], rel=1e-9)
    assert (info["k_hat_own"] < adapt.K_FREEZE) == frozen, info
    assert info["k_hat_all"] < adapt.K_FREEZE, "the mixture alone would have frozen"
    if frozen:                                      # a newest round with no usable row does not freeze
        empty = dict(hist[-1], lnl=np.full(len(hist[-1]["lnl"]), np.nan))
        info = controller.fit_next(run, [hist[0], empty])[1]
        assert np.isnan(info["k_hat_own"]) and info["n_eff_own"] == 0.0
        assert not adapt.frozen([passed_psi, dict(passed_psi, **info)])


def test_a_refit_on_a_frozen_round_weighs_each_version_by_its_draws():
    """Protects: a fit on rows of versions that made unequal draws (a refit on a final stage's frozen
    round, make_final `refit_from`) weighs them by p L / psi with psi the draw-weighted mixture, so
    the weighted rows represent the target.  Oracle: analytic.  The target is the fake engine's
    N(MU, COV); 1500 rows come from a wide proposal about MU and 20000 from a narrow one 0.7 sd high in
    mc.  The fit's weighted mean of mc (t_loc) must lie within 0.1 sd of MU; psi with equal version
    weights puts it 0.30 sd high (measured on 6 seeds; the scatter with counts is 0.015 sd)."""
    import types
    box = Box.from_json(fake_engine.BOX)
    mu, cov = fake_engine.MU, fake_engine.COV
    sd, chol = np.sqrt(np.diag(cov)), np.linalg.cholesky(fake_engine.COV)
    high = mu + [0.7 * sd[0], 0, 0, 0]
    wide = proposal.BlockProposal.from_covariances([1.0], [mu], [4 * cov], mu, 4 * cov, a=0.1, seed=100)
    narrow = proposal.BlockProposal.from_covariances([1.0], [high], [0.36 * cov], high, 4 * cov, a=0.1, seed=200)
    hist = []
    for prop, n, kind in ((wide, 1500, "learn"), (narrow, 20000, "frozen")):
        b = np.array([prop.draw(0, i)[0] for i in range(n)])
        ln_p = box.ln_prior_A(b)
        ok = np.isfinite(ln_p)
        ln_t = np.logaddexp(proposal.ln_normal(b, mu, chol), proposal.ln_normal(b * [1, -1, 1, 1], mu, chol))
        lnl = np.where(ok, ln_t - np.where(ok, ln_p, 0.0), np.nan)
        lnl[-50:] = np.nan                          # rows a killed lease left missing: out of rows and count
        lnl[:30] = -np.inf                          # failed rows: weight zero, and counted as draws
        hist.append(dict(plan=dict(a=b, ok=ok), lnl=lnl, prop=prop, kind=kind))
    run = types.SimpleNamespace(box=box, cfg=dict(controller.DEFAULTS))
    seen = []
    real = adapt_next = controller.adapt.next_version

    def spy(*args, **kw):
        seen.append(kw.get("counts"))
        return real(*args, **kw)
    controller.adapt.next_version = spy
    try:
        refit = controller.fit_next(run, hist)[0]
        learning = controller.fit_next(run, [dict(h, kind="learn") for h in hist])[0]
    finally:
        controller.adapt.next_version = adapt_next
    assert seen == [[1450, 19950], None]
    assert abs(refit.t_loc[0] - mu[0]) < 0.1 * sd[0], (refit.t_loc[0] - mu[0]) / sd[0]
    assert (learning.t_loc[0] - mu[0]) > 0.2 * sd[0]     # equal weights: the bias the counts remove


def test_each_line_of_the_stop_rule_can_refuse():
    """Protects: the stop needs each of n_eff, the ln Z error, the tail index, the stream check, the
    smallest bin count and the failed-row limit, each at its stated threshold.  Oracle: analytic.  One threshold at a
    time is moved just past the round's own value."""
    pl, lnl = _synthetic_round(n_per=5000, tail=0.3)
    cfg = dict(controller.DEFAULTS, target_n_eff=100.0)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    est = res["estimate"]
    assert res["stop"] and all(res["checks"].values())
    moved = dict(n_eff=dict(target_n_eff=est["n_eff"] * 1.001), lnZ_err=dict(lnz_tol=est["lnZ_err"] * 0.999),
                 tail=dict(k_max=est["k_hat"] - 1e-6), groups=dict(chi2_max=max(res["group_chi2"].values()) - 1e-6),
                 bins=dict(min_bin_n_eff=min(est["bin_n_eff"].values()) * 1.001))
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


def test_a_marginal_bin_resting_on_few_rows_blocks_the_stop():
    """Protects: the bin check counts effective rows per equal-probability bin of each marginal,
    refuses a round whose a1 tail rests on a few heavy rows while n_eff passes, and forecasts the
    draws that would raise the count to the line.  Oracle: analytic.  Equal weights put n / 20 rows
    in each bin; a row heavier than a bin leaves a bin empty."""
    n = 2000
    x = np.random.default_rng(3).permutation(n).astype(float)
    assert estimator.bin_n_eff(np.ones(n), x) == pytest.approx(n / estimator.BINS, rel=1e-12)
    w = np.ones(n)
    w[x == n - 1] = 0.3 * n                          # 23% of the weight on the largest x
    assert estimator.bin_n_eff(w, x) == 0.0
    w = np.ones(n)
    top = x >= n - 30                                # the top 30 rows of x carry one bin's weight unevenly
    w[top] = np.where(x[top] == n - 1, 40.0, 1.0)
    got = estimator.bin_n_eff(w, x)
    assert 1.0 < got < 10.0
    from RIFT.ledger.space import GRID_COLUMNS      # the spin magnitudes, by column name
    g = np.random.default_rng(5).uniform(0.1, 0.5, (50, len(GRID_COLUMNS)))
    col = {c: g[:, i] for i, c in enumerate(GRID_COLUMNS)}
    got = estimator.marginals(g)
    for k in ("a1", "a2"):
        assert got[k] == pytest.approx(np.sqrt(col[k + "x"] ** 2 + col[k + "y"] ** 2 + col[k + "z"] ** 2), rel=1e-12)
    pl, lnl = _synthetic_round(n_per=5000, tail=0.3)
    cfg = dict(controller.DEFAULTS, target_n_eff=100.0)
    assert estimator.frozen_estimate(cfg, pl, lnl)["stop"]
    a1 = np.linalg.norm(pl["grid"][:, 2:5], axis=1)
    heavy = np.argsort(a1)[-5:]                      # five rows at the largest a1 carry a twentieth of the weight
    lnl = lnl.copy()
    lnl[heavy] = np.log(np.exp(lnl).sum() / 20 / 5)
    res = estimator.frozen_estimate(cfg, pl, lnl)
    est = res["estimate"]
    assert est["n_eff"] > 10 * cfg["target_n_eff"] and est["bin_n_eff"]["a1"] < cfg["min_bin_n_eff"]
    assert [k for k, v in res["checks"].items() if not v] == ["bins"] and not res["stop"]
    worst = min(est["bin_n_eff"].values())
    assert res["forecast_more"] == pytest.approx(est["n_total"] * (cfg["min_bin_n_eff"] / worst - 1.0), rel=1e-12)
    assert estimator.frozen_estimate(dict(cfg, min_bin_n_eff=0.0), pl, lnl)["stop"]
    old = {k: v for k, v in cfg.items() if k != "min_bin_n_eff"}      # a run made before the setting
    assert estimator.frozen_estimate(old, pl, lnl)["checks"]["bins"]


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
    code's own prior density, so the end-to-end tests cannot see an error in it).  The in-plane
    components, magnitudes and relative azimuth are compared too: chi_p reads magnitudes only,
    so an azimuth drawn wrongly in block B leaves the four summaries unchanged."""
    from scipy import stats
    box = Box([25.0, 35.0], [0.12, 0.24], 0.8)
    prop = proposal.PriorProposal(box, 3)
    a, u = zip(*(prop.draw(0, i) for i in range(40000)))
    grid = to_grid(np.array(a), box.draw_B(np.array(a), np.array(u)))
    mine = summaries(grid)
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
    ref_grid = np.column_stack([m1, m2, s1[0], s1[1], s1[2], s2[0], s2[1], s2[2]])
    ref = summaries(ref_grid)

    def spin_view(g):
        phi1, phi2 = np.arctan2(g[:, 3], g[:, 2]), np.arctan2(g[:, 6], g[:, 5])
        return dict(a1x=g[:, 2], a1y=g[:, 3], a2y=g[:, 6], chi1=np.linalg.norm(g[:, 2:5], axis=1),
                    chi2=np.linalg.norm(g[:, 5:8], axis=1), dphi=(phi1 - phi2) % (2 * np.pi))

    mine.update(spin_view(grid))
    ref.update(spin_view(ref_grid))
    assert n > 20000
    for name in ("mc", "q", "chi_eff", "chi_p", "a1x", "a1y", "a2y", "chi1", "chi2", "dphi"):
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
    assert run_bounded(cmd, env=env).returncode == 4, "a second start reports an uncertified close as certified"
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
    (work / "args_ile.txt").write_text("X --manual-logarithm-offset 3.5 --time-marginalization --vectorized --gpu "
                                       "--force-xpy --sampler-method AV --n-chunk 2000\n")
    earlier = FINAL_CIP.replace("[21.418182160215295,", "[25.0,")        # the prior is the last line's
    (work / "args_cip_list.txt").write_text(earlier + "\n" + FINAL_CIP + "\n")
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
    run to the lease's sample count, and a fresh process returns the same rows bit for bit; the
    run takes its prior box from the final posterior line and its ln L offset from the ILE line.
    Oracle: analytic (ln L of stub_ile.py; the ranges and offset written in the two files) and
    metamorphic (replay)."""
    run_dir, env, work = stub_run
    run = controller.Run(run_dir)
    assert run.cfg["lnl_offset"] == 3.5                  # ln Z is reported as the integral plus this
    assert run.box.to_json() == dict(mc_range=[21.418182160215295, 41.97447913941358],
                                     eta_range=[0.045351473922902494, 0.25], chi_max=0.99)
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
                    "--ledger-run-args", "--resident-backend none"], "--ledger-run with --add-extrinsic requires a CuPy"),
            ("r3", ["--pipeline-builder", "Hyperpipe", "--ile-sampler-method", "AV", "--use-osg",
                    "--ledger-run-args", "--resident-backend none"], "--ledger-run with --use-osg requires a resident"),
            ("r4", ["--pipeline-builder", "AlternateIteration", "--ile-sampler-method", "AV"],
             "--ledger-run requires --pipeline-builder BasicIteration or Hyperpipe")):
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
    collapsed.  Returns the directory and the exit status and output of the refused start, once
    for each transport."""
    run_dir = str(tmp_path_factory.mktemp("ledger") / "changed")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_COLLAPSED"] = "0.05"
    assert run_bounded(cmd + ["--budget", "1"], env=env).returncode == 3
    path = os.path.join(run_dir, "engine.json")
    spec = json.load(open(path))
    open(path, "w").write(json.dumps(dict(spec, command=spec["command"] + " ")))
    refused = [run_bounded(cmd + extra, env=env, stderr=subprocess.PIPE, text=True) for extra in ([], ["--transport", "spool"])]
    assert run_bounded(cmd + ["--accept-engine-change"], env=env).returncode == 0
    return run_dir, [r.returncode for r in refused], [r.stderr for r in refused]


def test_a_run_does_not_change_its_engine_unnoticed(changed_run, tmp_path):
    """Protects: rows do not name the command that made them, so a start refuses an engine file
    that changed since the last start, as a pilot of either transport; a change the user accepts
    is listed in the certificate; and a configuration edited after the first start is refused.
    Oracle: analytic."""
    run_dir, statuses, messages = changed_run
    for status, message in zip(statuses, messages):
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


def test_extrinsic_samples_are_the_frozen_rows_joined_with_their_own_draws(tmp_path):
    """Protects: with extrinsic sidecars in the ledger, the certificate writes
    extrinsic_posterior_samples.dat in the production extrinsic file's columns, drawn from the
    frozen round's rows by weight, each sample carrying a draw of its own row; `verify` rebuilds it;
    and a sidecar whose ln L is not its row's withholds the table.
    Oracle: analytic.  The fake engine's posterior of mc is N(MU, COV) and its draws give distance
    N(100 mc, 30) given the row, so E[mc] = MU_mc and distance - 100 mc has mean 0 and sd 30, while a
    draw joined to another row has sd near 145."""
    run_dir = str(tmp_path / "extr")
    cmd, env = _command(run_dir)
    env["LEDGER_FAKE_EXTRINSIC"] = "3"
    assert run_bounded(cmd, env=env).returncode == 0
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    info = cert["products"]["extrinsic"]
    assert info["draws_per_row"] == 3 and not (info["missing"] or info["lnL_mismatch"] or info["failed"]), info
    path = os.path.join(run_dir, "extrinsic_posterior_samples.dat")
    assert controller.sha256_file(path) == cert["products"]["sha256"]["extrinsic_posterior_samples.dat"]
    header = open(path).readline().split()[1:]
    from RIFT.ledger.extrinsic import POSTERIOR_HEADER
    assert header == POSTERIOR_HEADER.split()
    dat = np.genfromtxt(path, names=True)
    assert len(dat) == info["samples"] == 3 * cert["products"]["posterior_samples"]
    n_eff = cert["estimate"]["n_eff"]
    resid = dat["distance"] - fake_engine.EXTR_SLOPE * dat["mc"]
    assert abs(dat["mc"].mean() - fake_engine.MU[0]) < 4 * fake_engine.SD[0] / np.sqrt(n_eff)
    assert abs(resid.mean()) < 4 * fake_engine.EXTR_SD / np.sqrt(n_eff)
    assert abs(resid.std() / fake_engine.EXTR_SD - 1) < 0.1, resid.std()
    assert np.allclose(dat["time"], fake_engine.EXTR_TREF, atol=0.01)
    status, out = verify_as(run_dir, "cli")
    assert status == 0 and out["certificate"]["tables_match"]["extrinsic_posterior_samples.dat"], out["certificate"]

    side = sorted(f for f in os.listdir(os.path.join(run_dir, "ledger")) if f.startswith("extr-v%02d" % cert["version"]))[0]
    lines = open(os.path.join(run_dir, "ledger", side)).read().splitlines()
    first = json.loads(lines[0])
    lines[0] = json.dumps(dict(first, lnL=first["lnL"] + 1.0))
    open(os.path.join(run_dir, "ledger", side), "w").write("\n".join(lines) + "\n")
    run = controller.Run(run_dir)
    arts, (rows, stat) = run.artifacts(), run.ledger()
    res, tables = controller.certificate(run, controller.load_history(run, arts, rows), rows, stat)
    assert res["products"]["extrinsic"]["lnL_mismatch"] == 1 and "error" in res["products"]["extrinsic"]
    assert "extrinsic_posterior_samples.dat" not in tables


def test_a_final_stage_extends_the_frozen_round_with_extrinsic_draws_and_leaves_the_run(tmp_path):
    """Protects: `rift-run final` copies a certified run made without extrinsic draws, leases the
    frozen rows again for their draws (the same rows), extends the same frozen round to the larger
    target, and certifies it with extrinsic_posterior_samples.dat and not without that table; it
    refuses settings that do not steer how the round grows; the first run's files and its
    `verify` do not change.
    Oracle: analytic, as in the test above (E[mc] = MU_mc; distance - 100 mc has sd 30); and
    differential: the final round's first rows are the first run's, bit for bit."""
    parent, child = str(tmp_path / "run"), str(tmp_path / "final")
    cmd, env = _command(parent)
    assert run_bounded(cmd, env=env).returncode == 0
    before = {f: controller.sha256_file(os.path.join(parent, f))
              for f in ("certificate.json", "posterior_samples.dat", "HEAD.json", "config.json")}
    first = json.load(open(os.path.join(parent, "certificate.json")))
    env = dict(env, LEDGER_FAKE_EXTRINSIC="3")
    # As if the run's last start had two engines: the stage's first start takes that count, not 1.
    inproc.write_engine_record(parent, 2, [])
    final = [sys.executable, "-B", RIFT_RUN, "final", "--run-dir", parent, "--final-dir", child, "--target-n-eff", "1500"]
    out = run_bounded(final, env=env, stdout=subprocess.PIPE, text=True)
    assert out.returncode == 0 and "from the run's last start (ctl/engine_count.json): 2 engines" in out.stdout
    assert _record(child) == dict(engines=2, engine_gpus=[])
    assert before == {f: controller.sha256_file(os.path.join(parent, f)) for f in before}
    assert not any(f.startswith("extr-") for f in os.listdir(os.path.join(parent, "ledger")))
    assert verify_as(parent, "cli")[0] == 0

    cert = json.load(open(os.path.join(child, "certificate.json")))
    assert cert["certified"] and cert["estimate"]["n_eff"] >= 1500 and cert["version"] == first["version"]
    assert cert["per_stream"] > first["per_stream"]
    assert cert["config"]["final_of"]["certificate_sha256"] == before["certificate.json"]
    info = cert["products"]["extrinsic"]
    assert not (info["missing"] or info["lnL_mismatch"] or info["failed"]), info
    rows_p, rows_c = controller.Run(parent).ledger()[0], controller.Run(child).ledger()[0]
    assert all(rows_c[k]["lnL"] == r["lnL"] for k, r in rows_p.items())
    dat = np.genfromtxt(os.path.join(child, "extrinsic_posterior_samples.dat"), names=True)
    n_eff = cert["estimate"]["n_eff"]
    resid = dat["distance"] - fake_engine.EXTR_SLOPE * dat["mc"]
    assert abs(dat["mc"].mean() - fake_engine.MU[0]) < 4 * fake_engine.SD[0] / np.sqrt(n_eff)
    assert abs(resid.std() / fake_engine.EXTR_SD - 1) < 0.1, resid.std()
    status, out = verify_as(child, "cli")
    assert status == 0, out["certificate"]
    refused = run_bounded(final + ["--set", "seed=3"], env=env, stderr=subprocess.PIPE, text=True)
    assert refused.returncode != 0 and "fixed" in refused.stderr

    # One row's draws not those of its ln L: the same round is no longer certified.
    side = sorted(glob.glob(os.path.join(child, "ledger", "extr-*.jsonl")))[0]
    lines = open(side).read().split("\n")
    rec = json.loads(lines[0])
    open(side, "w").write("\n".join([json.dumps(dict(rec, lnL=rec["lnL"] + 1.0))] + lines[1:]))
    assert verify_as(child, "cli")[0] == 1
    run = controller.Run(child)
    arts, (rows, stat) = run.artifacts(), run.ledger()
    res, _ = controller.certificate(run, controller.load_history(run, arts, rows), rows, stat)
    assert res["stop"] and not res["certified"]

    # A setting that is not about how the round grows is refused before the directory is made:
    # lnl_offset would move ln Z on the same rows.
    bare = str(tmp_path / "final_bare")
    base = [sys.executable, "-B", RIFT_RUN, "final", "--run-dir", parent, "--final-dir", bare, "--target-n-eff", "1500"]
    for key in sorted(set(controller.DEFAULTS) - set(controller.FINAL_SETTINGS)):
        with pytest.raises(SystemExit, match=key):
            controller.make_final(parent, bare, 1500.0, {key: "1"})
    out = run_bounded(base + ["--set", "lnl_offset=5"], env=env, stderr=subprocess.PIPE, text=True)
    assert out.returncode != 0 and "lnl_offset" in out.stderr and not os.path.exists(bare)

    # An engine that writes no draws: each copied frozen row is leased once more, not without end,
    # and the stage fails there, before it extends the round.
    env.pop("LEDGER_FAKE_EXTRINSIC")
    out = run_bounded(base + ["--set", "extension_factor=2", "--budget", "120"], env=env, capture_output=True, text=True)
    assert out.returncode == inproc.EXIT_FAILED, out.stdout[-2000:] + out.stderr[-2000:]
    cert = json.load(open(os.path.join(bare, "certificate.json")))
    assert not cert["certified"] and "error" in cert["products"]["extrinsic"] and cert["per_stream"] == first["per_stream"]
    assert cert["config"]["extension_factor"] == 2.0 and cert["config"]["lnl_offset"] == first["config"]["lnl_offset"]
    assert "extrinsic draws" in json.load(open(os.path.join(bare, "HEAD.json")))["reason"]
    assert not os.path.exists(os.path.join(bare, "extrinsic_posterior_samples.dat"))
    frozen = sum(1 for k in rows_p if k[0] == first["version"])
    assert controller.Run(bare).ledger()[1]["repeats"] <= frozen


def test_a_refit_final_stage_fits_on_a_stopped_stage_and_runs_a_new_frozen_round(tmp_path, monkeypatch):
    """Protects: `rift-run final --refit-from STAGE` copies STAGE's rows, fits one more version on
    all of them, certifies a new frozen round drawn from that version alone, and leaves the run and
    STAGE unchanged; `verify` refits the new version from the copied rows (a changed copied row fails
    it); a directory that is not a final stage of the run, or a stage that has refitted, is refused.
    Oracle: analytic (E[mc] = MU_mc; distance - 100 mc has sd 30); and differential: every copied
    row is STAGE's, bit for bit."""
    parent, stage, refit = str(tmp_path / "run"), str(tmp_path / "final"), str(tmp_path / "refit")
    cmd, env = _command(parent)
    assert run_bounded(cmd, env=env).returncode == 0
    env = dict(env, LEDGER_FAKE_EXTRINSIC="3")
    final = [sys.executable, "-B", RIFT_RUN, "final", "--run-dir", parent, "--target-n-eff", "1500"]
    assert run_bounded(final + ["--final-dir", stage], env=env).returncode == 0
    lost = sorted(glob.glob(os.path.join(stage, "ledger", "shard-*.jsonl")))[-1] + ".inflight"
    open(lost, "w").write("{}\n")                  # a lease the source lost: its marker is not copied

    def tree(d):
        return {os.path.relpath(os.path.join(r, f), d): controller.sha256_file(os.path.join(r, f))
                for r, _, fs in os.walk(d) for f in fs}
    before = {d: tree(d) for d in (parent, stage)}
    old = json.load(open(os.path.join(stage, "certificate.json")))

    out = run_bounded(final + ["--final-dir", refit, "--refit-from", stage], env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-2000:]
    assert before == {d: tree(d) for d in before}                # the run and the source are unchanged
    made = str(tmp_path / "made_only")              # as made, before a supervisor runs on it
    controller.make_final(parent, made, 1500.0, {}, refit_from=stage)
    assert os.path.exists(lost) and not glob.glob(os.path.join(made, "ledger", "*.inflight"))
    cert = json.load(open(os.path.join(refit, "certificate.json")))
    v = old["version"] + 1
    assert cert["certified"] and cert["version"] == v and cert["estimate"]["n_eff"] >= 1500
    assert cert["config"]["refit_of"]["stage"] == os.path.abspath(stage)
    assert cert["config"]["final_of"]["certificate_sha256"] == old["config"]["final_of"]["certificate_sha256"]
    art = controller.Run(refit).artifacts()[-1]
    assert art["version"] == v and art["kind"] == "frozen"
    rows_s, rows_r = controller.Run(stage).ledger()[0], controller.Run(refit).ledger()[0]
    assert all(rows_r[k] == r for k, r in rows_s.items())
    assert {k[0] for k in set(rows_r) - set(rows_s)} == {v}
    dat = np.genfromtxt(os.path.join(refit, "extrinsic_posterior_samples.dat"), names=True)
    n_eff = cert["estimate"]["n_eff"]
    assert abs(dat["mc"].mean() - fake_engine.MU[0]) < 4 * fake_engine.SD[0] / np.sqrt(n_eff)
    resid = dat["distance"] - fake_engine.EXTR_SLOPE * dat["mc"]
    assert abs(resid.std() / fake_engine.EXTR_SD - 1) < 0.1, resid.std()
    status, res = verify_as(refit, "cli")
    assert status == 0 and [f["same_bytes"] for f in res["fits"]][-1] is True, res

    off, off_log = str(tmp_path / "final_off"), str(tmp_path / "final_off_log")
    shutil.copytree(stage, off)
    head = json.load(open(os.path.join(off, "HEAD.json")))
    open(os.path.join(off, "HEAD.json"), "w").write(json.dumps(dict(head, state="FAILED", reason=controller.OFF_REASON)))
    shutil.copytree(stage, off_log)                 # the same, found only in a log no supervisor read
    with open(sorted(glob.glob(os.path.join(off_log, "logs", "*.log*")))[-1], "a") as f:
        f.write(inproc.OFF_NOLOOP[0] + "\n")
    for source, why in ((parent, "not a final stage"), (refit, "refitted already"), (off, "NoLoop"),
                        (off_log, "NoLoop")):
        bad = str(tmp_path / ("bad_" + os.path.basename(source)))
        with pytest.raises(SystemExit, match=why):
            controller.make_final(parent, bad, 1500.0, {}, refit_from=source)
        assert not os.path.exists(bad)
    with open(os.path.join(stage, "ctl", "lock"), "a") as lock:     # the source's supervisor is running
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(SystemExit, match="is running"):
            controller.make_final(parent, str(tmp_path / "bad_running"), 1500.0, {}, refit_from=stage)
    assert not os.path.exists(str(tmp_path / "bad_running"))
    ticket = os.path.join(stage, "spool", "open", "lease-v99-n0000.json")   # a spool pilot's lease is open
    os.makedirs(os.path.dirname(ticket))
    open(ticket, "w").write("{}")
    with pytest.raises(SystemExit, match="spool leases"):
        controller.make_final(parent, str(tmp_path / "bad_spool"), 1500.0, {}, refit_from=stage)
    os.remove(ticket)

    # A supervisor killed hard: its record of engines stays, and one engine is still running here.
    import socket
    recs = os.path.join(stage, "ctl", "engines.json")
    lease = os.path.join(stage, "leases", "lease-v99-n0001.dat")
    engine = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)", lease], start_new_session=True)
    monkeypatch.setenv("COLUMNS", "80")            # Linux ps cuts its lines at COLUMNS, and the lease path is past it
    try:
        open(recs, "w").write(json.dumps([dict(host=socket.gethostname(), pgid=engine.pid, lease=lease)]))
        with pytest.raises(SystemExit, match="engines its supervisor left are alive"):
            controller.make_final(parent, str(tmp_path / "bad_orphan"), 1500.0, {}, refit_from=stage)
        open(recs, "w").write(json.dumps([dict(host="another-host", pgid=1, lease=lease)]))
        with pytest.raises(SystemExit, match="cannot be checked from here"):
            controller.make_final(parent, str(tmp_path / "bad_away"), 1500.0, {}, refit_from=stage)
    finally:
        engine.kill()
        engine.wait()
    open(recs, "w").write(json.dumps([dict(host=socket.gethostname(), pgid=engine.pid, lease=lease)]))
    controller.make_final(parent, str(tmp_path / "orphan_gone"), 1500.0, {}, refit_from=stage)   # it has stopped
    os.remove(recs)

    # A copied row of the frozen round changed: version v is no longer the fit of the rows in hand.
    shard = sorted(glob.glob(os.path.join(refit, "ledger", "shard-v%02d-*.jsonl" % old["version"])))[0]
    lines = open(shard).read().split("\n")
    rec = json.loads(lines[0])
    open(shard, "w").write("\n".join([json.dumps(dict(rec, lnL=rec["lnL"] + 3.0))] + lines[1:]))
    status, res = verify_as(refit, "cli")
    assert status == 1 and res["fits"][-1]["same_bytes"] is False


def test_refit_due_names_the_rounds_that_cannot_pass():
    """Protects: a frozen round is closed at its limit, or when its forecast lies beyond twice the limit, only
    while `max_refits` allows another, never when it passes; and never in a run made before the setting."""
    class R:
        cfg = dict(controller.DEFAULTS, max_refits=1, max_frozen_per_stream=1000, n_streams=4)
    one, two = [dict(kind="learn"), dict(kind="frozen")], [dict(kind="frozen"), dict(kind="frozen")]

    def due(per, more, hist=one, stop=False):
        return controller.refit_due(R, hist, dict(per_stream=per), dict(stop=stop, forecast_more=more))
    assert due(1000, 10.0) and due(500, 4 * 1501.0)
    R.cfg["max_learn_versions"] = 4                                # no room for three more versions
    assert not due(1000, 10.0)
    R.cfg["max_learn_versions"] = 12
    assert not due(500, 4 * 1499.0) and not due(1000, 0.0, stop=True) and not due(1000, 10.0, two)
    R.cfg = {k: v for k, v in R.cfg.items() if k != "max_refits"}
    assert not due(1000, 10.0)
    with pytest.raises(ValueError, match="max_refits"):
        controller.configure(controller.Box(**fake_engine.BOX), max_refits=-1)


def test_a_run_closes_a_frozen_round_and_starts_another(tmp_path):
    """Protects: with `max_refits` a round that cannot pass becomes learning rows of a new frozen version, whose own
    draws alone make the estimate; the certificate lists the closed round, `verify` agrees, and a round after
    the last refit ends the run.  Oracle: differential, against the same run without refits."""
    plain, run = str(tmp_path / "plain"), str(tmp_path / "run")
    extra = ["--set", "target_n_eff=1500", "--set", "max_frozen_per_stream=300"]
    for d, more in ((plain, []), (run, ["--set", "max_refits=1"])):
        cmd, env = _command(d, extra + more)
        assert run_bounded(cmd, env=env).returncode == inproc.EXIT_FAILED
    old, new = (json.load(open(os.path.join(d, "certificate.json"))) for d in (plain, run))
    assert "abandoned" not in old and new["version"] == old["version"] + 1 and not new["certified"]
    (gone,) = new["abandoned"]
    # the forecast lay beyond twice the limit after the first 250 draws per stream: the round went no further
    assert gone["version"] == old["version"] and gone["draws"] == 1000 < old["draws"] and not gone["checks"]["n_eff"]
    assert abs(gone["lnZ"]) < 4 * gone["lnZ_err"]
    assert new["draws"] == 1200 and abs(new["estimate"]["lnZ"]) < 4 * new["estimate"]["lnZ_err"]
    weighted = np.genfromtxt(os.path.join(run, "posterior_weighted.dat"), skip_header=1, names=True)
    assert len(weighted) == new["draws"] - new["outside_support"]
    assert verify_as(run, "cli")[0] == 0
    r = controller.Run(run)
    assert controller.make_final(run, str(tmp_path / "made"), 3000.0, {}, refit_from=run)["max_refits"] == 0
    assert [a["kind"] for a in r.artifacts()][-2:] == ["frozen", "frozen"]
    assert controller.status(r)["certificate"]["abandoned"] == 1 and np.isfinite(gone["lnZ_gap_sigma"])


def test_a_closed_round_obeys_the_freeze_rule_and_a_hopeless_one_is_not_closed(tmp_path, monkeypatch):
    """Protects: the version after a closed round is a learning version when the freeze rule says no, and a round
    with too many failed rows ends the run although a refit is left.  Oracle: the tick's own state."""
    done = str(tmp_path / "done")
    cmd, env = _command(done, ["--set", "target_n_eff=1500", "--set", "max_frozen_per_stream=300"])
    assert run_bounded(cmd, env=env).returncode == inproc.EXIT_FAILED
    os.remove(os.path.join(done, "certificate.json"))
    cfg = dict(json.load(open(os.path.join(done, "config.json"))), max_refits=1)
    open(os.path.join(done, "config.json"), "w").write(json.dumps(cfg))
    open(os.path.join(done, "config.sha256"), "w").write(controller.sha256_file(os.path.join(done, "config.json")) + "\n")
    r = controller.Run(done)
    n = len(r.artifacts())
    r.set_head(**dict({k: v for k, v in r.head().items() if k != "reason"}, state="FROZEN"))
    ill = str(tmp_path / "ill")
    shutil.copytree(done, ill)
    with monkeypatch.context() as m:
        m.setattr(controller, "is_frozen", lambda *a: False)
        assert controller.tick(r)["action"] == "again"
        assert [a["kind"] for a in r.artifacts()][n - 1:] == ["frozen", "learn"] and r.head()["state"] == "LEARN"
    real = controller.estimator.frozen_estimate
    monkeypatch.setattr(controller.estimator, "frozen_estimate", lambda *a: dict(real(*a), failed_rows=500))
    r = controller.Run(ill)
    assert controller.tick(r)["action"] == "failed" and len(r.artifacts()) == n and r.head()["state"] == "FAILED"


@pytest.mark.parametrize("held", [False, True])
def test_a_refit_locks_its_source_where_flock_needs_a_writable_file(tmp_path, monkeypatch, held):
    """NFS refuses an exclusive flock on a file opened read-only (EBADF)."""
    import errno
    import fcntl
    import types
    (tmp_path / "ctl").mkdir()
    (tmp_path / "ctl" / "lock").write_text("before")
    real = fcntl.flock

    def nfs(f, op):
        if not f.writable():
            raise OSError(errno.EBADF, "Bad file descriptor")
        return real(f, op)

    monkeypatch.setattr(controller.fcntl, "flock", nfs)
    source = types.SimpleNamespace(path=str(tmp_path), p=lambda *x: os.path.join(str(tmp_path), *x), head=lambda: dict(state="DONE"))
    with open(tmp_path / "ctl" / "lock", "a") as other:
        if held:
            real(other, fcntl.LOCK_EX)
            with pytest.raises(SystemExit, match="is running"):
                controller._hold_stopped_source(source)
        else:
            files = controller._hold_stopped_source(source)
            with pytest.raises(BlockingIOError):
                real(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for f in files:
                f.close()
    assert (tmp_path / "ctl" / "lock").read_text() == "before"


def test_a_run_that_reached_its_draw_limit_is_refitted_and_other_failures_are_refused(tmp_path):
    """Protects: `rift-run final --refit-from RUN --run-dir RUN` starts from a run whose frozen round
    reached its draw limit uncertified, fits one more version on its rows, and certifies a new round
    on that version's rows alone, with the failure on record and RUN unchanged.  The draw limit is
    RUN's times the ratio of the targets, and at least the first round.  A run at its limit is accepted whichever check failed.
    Refused: such a run without a refit or as another run's parent, a target below its own, a run
    that stopped before its limit, one whose evaluations failed or whose engine left NoLoop, and a
    failed refit stage as --run-dir.
    Oracle: analytic (E[mc] = MU_mc, ln Z = 0); and differential: every copied row is RUN's."""
    failed, refit, short = str(tmp_path / "run"), str(tmp_path / "refit"), str(tmp_path / "short")
    cmd, env = _command(failed, ["--set", "target_n_eff=1500", "--set", "max_frozen_per_stream=300"])
    assert run_bounded(cmd, env=env).returncode == inproc.EXIT_FAILED
    old = json.load(open(os.path.join(failed, "certificate.json")))
    assert not old["certified"] and old["checks"]["failed"] and old["per_stream"] == 300

    def tree(d):
        return {os.path.relpath(os.path.join(r, f), d): controller.sha256_file(os.path.join(r, f))
                for r, _, fs in os.walk(d) for f in fs}
    before = tree(failed)
    env = dict(env, LEDGER_FAKE_EXTRINSIC="3")
    final = [sys.executable, "-B", RIFT_RUN, "final", "--run-dir", failed, "--target-n-eff", "1500", "--refit-from", failed]
    out = run_bounded(final + ["--final-dir", refit, "--set", "max_frozen_per_stream=4000"], env=env,
                      capture_output=True, text=True)
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-2000:]
    cert = json.load(open(os.path.join(refit, "certificate.json")))
    v = old["version"] + 1
    assert cert["certified"] and cert["version"] == v and cert["estimate"]["n_eff"] >= 1500
    assert cert["config"]["final_of"]["certified"] is False and "n_eff" in cert["config"]["final_of"]["failed_checks"]
    assert cert["config"]["final_of"]["certificate_sha256"] == before["certificate.json"]
    assert cert["config"]["refit_of"]["stage"] == failed
    est = cert["estimate"]
    assert abs(est["lnZ"]) < 4 * est["lnZ_err"], est
    weighted = np.genfromtxt(os.path.join(refit, "posterior_weighted.dat"), skip_header=1, names=True)
    assert len(weighted) == cert["draws"] - cert["outside_support"]          # the new version's rows, no others
    dat = np.genfromtxt(os.path.join(refit, "extrinsic_posterior_samples.dat"), names=True)
    assert abs(dat["mc"].mean() - fake_engine.MU[0]) < 4 * fake_engine.SD[0] / np.sqrt(est["n_eff"])
    rows_f, rows_r = controller.Run(failed).ledger()[0], controller.Run(refit).ledger()[0]
    assert all(rows_r[k] == r for k, r in rows_f.items())
    assert {k[0] for k in set(rows_r) - set(rows_f)} == {v}
    assert verify_as(refit, "cli")[0] == 0

    # At the limit the run had, the new round is too short as well: closed uncertified, and not a run to refit.
    assert run_bounded(final + ["--final-dir", short], env=env).returncode == inproc.EXIT_FAILED
    cert = json.load(open(os.path.join(short, "certificate.json")))
    assert not cert["certified"] and cert["per_stream"] == 300
    made = str(tmp_path / "made")
    assert controller.make_final(failed, made, 3000.0, {}, refit_from=failed)["max_frozen_per_stream"] == 600
    assert before == tree(failed)

    bad_rows, off, early, tail = (str(tmp_path / d) for d in ("bad_rows", "off", "early", "tail"))
    passed = {k: True for k in old["checks"]}
    for d, change in ((bad_rows, dict(checks=dict(old["checks"], failed=False), failed_rows=90)), (off, {}),
                      (early, dict(per_stream=299)), (tail, dict(checks=dict(passed, tail=False)))):
        shutil.copytree(failed, d)
        open(os.path.join(d, "certificate.json"), "w").write(json.dumps(dict(old, **change)))
    low = os.path.join(tail, "config.json")                                  # a limit below the first round's 250
    open(low, "w").write(json.dumps(dict(old["config"], max_frozen_per_stream=200)))
    open(os.path.join(tail, "config.sha256"), "w").write(controller.sha256_file(low) + "\n")
    cfg = controller.make_final(tail, str(tmp_path / "made_tail"), 1500.0, {}, refit_from=tail)
    assert cfg["final_of"]["failed_checks"] == ["tail"] and cfg["max_frozen_per_stream"] == 250
    with open(sorted(glob.glob(os.path.join(off, "logs", "*.log*")))[-1], "a") as f:
        f.write(inproc.OFF_NOLOOP[0] + "\n")
    bad_refit = str(tmp_path / "bad_refit")                                  # more draws would not help it either
    shutil.copytree(short, bad_refit)
    open(os.path.join(bad_refit, "certificate.json"), "w").write(
        json.dumps(dict(cert, checks=dict(cert["checks"], failed=False), failed_rows=90)))
    for run, source, target, why in (
            (failed, None, 1500.0, "only a refit can start from it"), (failed, refit, 1500.0, "only a refit can start"),
            (failed, failed, 1499.0, "is below the 1500"), (bad_rows, bad_rows, 1500.0, "90 of 1200 evaluations failed"),
            (off, off, 1500.0, "NoLoop"), (early, early, 1500.0, "before its draw limit of 300"),
            (short, short, 1500.0, "--run-dir %s --refit-from %s and a larger" % (failed, failed)),
            (bad_refit, bad_refit, 1500.0, "90 of 1200 evaluations failed")):
        bad = str(tmp_path / "refused")
        with pytest.raises(SystemExit, match=why):
            controller.make_final(run, bad, target, {}, refit_from=source)
        assert not os.path.exists(bad)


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
           "--sampler-save-state", "--sampler-warmstart-samples", "--skymap-file", "--extrinsic-proposal-field",
           "--internal-soft-fail-on-cuda-error",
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

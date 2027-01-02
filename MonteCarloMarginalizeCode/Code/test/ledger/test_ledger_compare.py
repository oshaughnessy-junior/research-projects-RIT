"""`rift-run compare`: two runs of different seeds against each other (RIFT/ledger/compare.py)."""
import json
import os
import shutil
import subprocess
import sys
from types import SimpleNamespace

import numpy as np
import pytest
from scipy.stats import norm

from ledger_common import RIFT_RUN, _command, controller, run_bounded
from RIFT.ledger import compare


@pytest.fixture(scope="module")
def other_run(tmp_path_factory):
    run_dir = str(tmp_path_factory.mktemp("ledger") / "other")
    cmd, env = _command(run_dir, ["--set", "seed=8"])
    assert run_bounded(cmd, env=env).returncode == 0
    return run_dir


@pytest.fixture(scope="module")
def offset_run(tmp_path_factory):
    """A third seed whose ln L are all 3 higher, which its weights cannot tell."""
    run_dir = str(tmp_path_factory.mktemp("ledger") / "offset")
    cmd, env = _command(run_dir, ["--set", "seed=9", "--set", "lnl_offset=3"])
    assert run_bounded(cmd, env=env).returncode == 0
    return run_dir


def _cli(a, b, *extra):
    env = _command(a)[1]
    return run_bounded([sys.executable, "-B", RIFT_RUN, "compare", "--run-dir", a, "--other", b] + list(extra), env=env,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def _files(path):
    return {os.path.join(d, f): os.stat(os.path.join(d, f)).st_mtime_ns for d, _, fs in os.walk(path) for f in fs}


def test_two_good_runs_agree_and_keep_their_files(clean_run, other_run, tmp_path, monkeypatch):
    before = _files(clean_run), _files(other_run)
    got = _cli(clean_run, other_run, "--out", str(tmp_path / "out.json"))
    out = json.loads(got.stdout)
    assert json.load(open(tmp_path / "out.json")) == out
    assert (_files(clean_run), _files(other_run)) == before
    n_eff = [r["n_eff"] for r in out["runs"]]
    assert min(n_eff) < compare.MIN_N_EFF and out["verdict"] == "no power" and got.returncode == 2    # rounds of 500
    for r, path in zip(out["runs"], (clean_run, other_run)):
        cert = json.load(open(os.path.join(path, "certificate.json")))["estimate"]
        assert np.isclose(r["lnZ"], cert["lnZ"], atol=1e-9) and np.isclose(r["n_eff"], cert["n_eff"], rtol=1e-9)
        assert r["missed"]["mass"] < compare.LIMIT and r["missed"]["at_most"] > 2.9 / max(n_eff)
    assert out["pooled"]["n_eff"] > 1.5 * min(n_eff)
    assert abs(out["pooled"]["lnZ"]) < 4 * out["pooled"]["lnZ_err"]                       # ln Z is 0 here
    monkeypatch.setattr(compare, "MIN_N_EFF", 100.0)
    out = compare.compare(clean_run, other_run)
    assert out["verdict"] == "agree" and compare.status(out) == 0


def test_offsets_are_added_and_a_gap_in_ln_z_is_no_agreement(clean_run, offset_run, monkeypatch):
    run = compare.load(offset_run)                        # p L and p L / q of one row differ by its own density
    np.testing.assert_allclose(run["ln_pl"] - run["ln_pq"], run["prop"].ln_q(run["a"]), atol=1e-9)
    monkeypatch.setattr(compare, "MIN_N_EFF", 100.0)
    out = compare.compare(clean_run, offset_run)
    assert abs(out["runs"][1]["lnZ"] - 3.0) < 0.3 and all(r["missed"]["mass"] < compare.LIMIT for r in out["runs"])
    assert out["verdict"] == "not comparable" and "ln Z differs" in out["not_comparable"][0]


@pytest.mark.parametrize("cut_first", [True, False])
def test_a_region_that_one_run_avoids_is_named(clean_run, other_run, monkeypatch, cut_first):
    """One run's density is cut by 1000 in the upper part of delta: the other run's rows there say so."""
    if not cut_first:
        clean_run, other_run = other_run, clean_run
    monkeypatch.setattr(compare, "MIN_N_EFF", 100.0)
    load, good = compare.load, compare.load(other_run)
    edge = np.median(good["a"][:, 1])

    def cut(path):
        run = load(path)
        if path == clean_run:
            ln_q = run["prop"].ln_q
            run["prop"] = SimpleNamespace(ln_q=lambda a: ln_q(a) - np.log(depth) * (a[:, 1] > edge))
        return run

    monkeypatch.setattr(compare, "load", cut)
    depth = 50.0                                                # not deep enough to count
    assert compare.compare(clean_run, other_run)["verdict"] == "agree"
    depth = 1000.0
    a, b = (clean_run, other_run) if cut_first else (other_run, clean_run)
    out = compare.compare(a, b)
    if not cut_first:
        out["runs"].reverse()
    w = np.exp(good["ln_pq"] - good["ln_pq"].max())
    share = w[good["a"][:, 1] > edge].sum() / w.sum()
    hole = out["runs"][0]["missed"]
    assert abs(hole["mass"] - share) < 0.1 and hole["where"]["delta"] > edge and hole["error"] < 0.1
    assert out["runs"][1]["missed"]["mass"] < compare.LIMIT
    assert out["verdict"] == "missed mass" and compare.status(out) == 1
    sizes = {r["path"]: r["n_eff"] for r in out["runs"]}                # one direction needs only the other run's rows
    seen_n = sizes[os.path.abspath(other_run)]
    monkeypatch.setattr(compare, "MIN_N_EFF", seen_n)
    assert compare.compare(a, b)["verdict"] == "missed mass"
    monkeypatch.setattr(compare, "MIN_N_EFF", seen_n + 1)
    assert compare.compare(a, b)["verdict"] == "no power"


def test_runs_that_do_not_share_a_posterior_are_refused(clean_run, other_run, tmp_path, monkeypatch):
    out = compare.compare(clean_run, clean_run)
    assert out["verdict"] == "not comparable" and "same seed" in out["not_comparable"][0] and compare.status(out) == 2
    a, b = compare.load(clean_run), compare.load(other_run)
    assert compare.differences(a, b) == ([], [])
    for key, val in (("box", dict(a["cfg"]["box"], chi_max=0.5)), ("inplane_block", "adaptive")):
        no, _ = compare.differences(a, dict(b, cfg=dict(b["cfg"], **{key: val})))
        assert len(no) == 1 and no[0].startswith(key)
    assert compare.differences(dict(a, engine={}), dict(b, engine=dict(command="other")))[0] == ["the engine's command"]
    args = ["X", "--seed", "1", "--psd-file", "H1=/a/H1-psd.xml.gz", "--cache=/a/x.cache", "--approx", "IMRPhenomXPHM",
            "--manual-logarithm-offset", "620"]
    same = ["X", "--seed=5", "--psd-file", "H1=/b/H1-psd.xml.gz", "--cache=/b/x.cache", "--approx", "IMRPhenomXPHM",
            "--manual-logarithm-offset=600"]
    from RIFT.ledger.backends import engine_settings
    gpu = dict(engine_settings("cupy-noloop-2dsky", environ={}), backend="cupy-noloop-2dsky", protocol_version=1)
    first = dict(a, engine=dict(gpu, ile_args=args, cwd="/a", command="x /a/run", resident_command="y /a/run"))
    second = dict(gpu, ile_args=same, cwd="/b", command="x /b/run", resident_command="y /b/run")
    assert compare.differences(first, dict(b, engine=second)) == ([], [])
    assert compare.differences(first, dict(b, engine=dict(second, cupy_tile=77))) == ([], ["cupy_tile"])
    assert compare.differences(first, dict(b, engine=dict(second, precompute="lean-gpu"))) == ([], ["precompute"])
    for key in ("precompute", "time_quadrature", "backend"):
        assert compare.differences(first, dict(b, engine=dict(second, **{key: "other"})))[0][0].startswith("engine " + key)
    for bad in (same[:6] + ["IMRPhenomXP"] + same[7:], same[:3] + ["H1=/b/other.xml.gz"] + same[4:]):
        assert "ile_args" in compare.differences(first, dict(b, engine=dict(second, ile_args=bad)))[0][0]
    def stock(exe, run, tokens):                        # an engine.json as rift-run writes it without a resident backend
        return dict(ile_args=tokens, cwd=run, command=" ".join(
            ["py", "-m", "RIFT.ledger.engine", "--lease-keys", "{keys}", "--", exe] + tokens + ["--output-file=%s/{base}" % run]))
    one = dict(a, engine=stock("/v1/ile", "/a", args))
    assert compare.differences(one, dict(b, engine=stock("/v1/ile", "/b", same))) == ([], [])
    assert compare.differences(one, dict(b, engine=stock("/v2/ile", "/b", same)))[0] == ["the ILE executable (command)"]
    part = str(tmp_path / "part")
    shutil.copytree(clean_run, part)
    os.remove(os.path.join(part, "certificate.json"))
    got = _cli(part, other_run)
    assert got.returncode == 2 and "the run is not over" in got.stderr
    assert _cli(str(tmp_path / "none"), other_run).returncode == 2
    assert _cli(clean_run, other_run, "--out", str(tmp_path / "none" / "x.json")).returncode == 2
    with open(os.path.join(part, "config.json"), "a") as f:                     # a damaged run: SystemExit from Run
        f.write(" ")
    assert _cli(part, other_run).returncode == 2
    monkeypatch.setattr(controller, "off_noloop", lambda head: True)
    with pytest.raises(ValueError, match="NoLoop"):
        compare.load(clean_run)


def _mock(rng, mean, n, weights=(0.9, 0.1)):
    """A round of n draws from N(mean, 1) for a posterior with peaks at 0 and 6; ln Z = 0."""
    x = rng.normal(mean, 1.0, (n, 1))
    ln_pl = np.logaddexp(np.log(weights[0]) + norm.logpdf(x[:, 0]), np.log(weights[1]) + norm.logpdf(x[:, 0], 6.0))
    prop = SimpleNamespace(ln_q=lambda a: norm.logpdf(a[:, 0], mean))
    return dict(a=x, ln_pl=ln_pl, ln_pq=ln_pl - prop.ln_q(x), draws=n, prop=prop, box=SimpleNamespace(a_columns=("x",)))


def test_the_pooled_estimate_needs_only_one_run_that_covers_a_peak():
    rng = np.random.default_rng(4)
    one = _mock(rng, 0.0, 4000)                                    # never reaches the peak at 6
    wide = _mock(rng, 0.0, 4000)
    wide["a"] = np.where(rng.random((4000, 1)) < 0.5, rng.normal(0, 1, (4000, 1)), rng.normal(6, 1, (4000, 1)))
    wide["prop"] = SimpleNamespace(ln_q=lambda a: np.logaddexp(norm.logpdf(a[:, 0]), norm.logpdf(a[:, 0], 6.0)) - np.log(2))
    wide["ln_pl"] = np.logaddexp(np.log(0.9) + norm.logpdf(wide["a"][:, 0]), np.log(0.1) + norm.logpdf(wide["a"][:, 0], 6.0))
    wide["ln_pq"] = wide["ln_pl"] - wide["prop"].ln_q(wide["a"])
    alone = compare._estimate(one["ln_pq"], one["draws"])
    assert alone["lnZ"] < -0.08 and alone["lnZ_err"] < 0.01                     # low by ln 0.9, and sure of it
    both = compare.pooled(one, wide)
    assert abs(both["lnZ"]) < 4 * both["lnZ_err"] < 0.06
    hole = compare.missed(one, wide)
    assert abs(hole["mass"] - 0.1) < 0.02 and abs(hole["where"]["x"] - 6.0) < 0.2

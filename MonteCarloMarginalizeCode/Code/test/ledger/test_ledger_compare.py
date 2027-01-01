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

from ledger_common import RIFT_RUN, _command, run_bounded
from RIFT.ledger import compare


@pytest.fixture(scope="module")
def other_run(tmp_path_factory):
    run_dir = str(tmp_path_factory.mktemp("ledger") / "other")
    cmd, env = _command(run_dir, ["--set", "seed=8"])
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
        assert r["missed"]["mass"] < compare.LIMIT
    assert out["pooled"]["n_eff"] > 1.5 * min(n_eff)
    assert abs(out["pooled"]["lnZ"]) < 4 * out["pooled"]["lnZ_err"]                       # ln Z is 0 here
    monkeypatch.setattr(compare, "MIN_N_EFF", 100.0)
    out = compare.compare(clean_run, other_run)
    assert out["verdict"] == "agree" and compare.status(out) == 0


def test_a_region_that_one_run_avoids_is_named(clean_run, other_run, monkeypatch):
    """The first run's density is cut by 1000 in the upper part of delta: the second run's rows there say so."""
    load, good = compare.load, compare.load(other_run)
    edge = np.median(good["a"][:, 1])

    def cut(path):
        run = load(path)
        if path == clean_run:
            ln_q = run["prop"].ln_q
            run["prop"] = SimpleNamespace(ln_q=lambda a: ln_q(a) - np.log(1000.0) * (a[:, 1] > edge))
        return run

    monkeypatch.setattr(compare, "load", cut)
    out = compare.compare(clean_run, other_run)
    w = np.exp(good["ln_pq"] - good["ln_pq"].max())
    share = w[good["a"][:, 1] > edge].sum() / w.sum()
    hole = out["runs"][0]["missed"]
    assert abs(hole["mass"] - share) < 0.1 and hole["where"]["delta"] > edge and hole["error"] < 0.1
    assert out["runs"][1]["missed"]["mass"] < compare.LIMIT
    assert out["verdict"] == "missed mass" and compare.status(out) == 1


def test_runs_that_do_not_share_a_posterior_are_refused(clean_run, other_run, tmp_path):
    out = compare.compare(clean_run, clean_run)
    assert out["verdict"] == "not comparable" and "same seed" in out["not_comparable"][0] and compare.status(out) == 2
    a, b = compare.load(clean_run), compare.load(other_run)
    assert compare.differences(a, b) == ([], [])
    for key, val in (("box", dict(a["cfg"]["box"], chi_max=0.5)), ("inplane_block", "adaptive")):
        no, _ = compare.differences(a, dict(b, cfg=dict(b["cfg"], **{key: val})))
        assert len(no) == 1 and no[0].startswith(key)
    args = ["X", "--seed", "1", "--psd-file", "H1=/a/H1-psd.xml.gz", "--cache=/a/x.cache", "--approx", "IMRPhenomXPHM"]
    same = ["X", "--seed=5", "--psd-file", "H1=/b/H1-psd.xml.gz", "--cache=/b/x.cache", "--approx", "IMRPhenomXPHM"]
    a["engine"] = dict(ile_args=args, cwd="/a", cupy_tile=2048)
    assert compare.differences(a, dict(b, engine=dict(ile_args=same, cwd="/b", cupy_tile=8192))) == ([], ["cupy_tile"])
    for bad in (same[:-1] + ["IMRPhenomXP"], same[:3] + ["H1=/b/other.xml.gz"] + same[4:]):
        assert "ile_args" in compare.differences(a, dict(b, engine=dict(ile_args=bad)))[0][0]
    part = str(tmp_path / "part")
    shutil.copytree(clean_run, part)
    os.remove(os.path.join(part, "certificate.json"))
    got = _cli(part, other_run)
    assert got.returncode == 1 and "the run is not over" in got.stderr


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

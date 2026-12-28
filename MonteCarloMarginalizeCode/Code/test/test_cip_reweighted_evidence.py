"""CIP's _withpriorchange evidence, and precessing runs with the default sampler.

util_CIPDirSummarizeEvidence.py reads _withpriorchange+annotation.dat, so that file is the evidence a
DAG reports.  Subprocess runs on a likelihood exactly quadratic in chirp mass: ln Z has a closed form.
"""
import os
import subprocess
import sys

import numpy as np
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.abspath(os.path.join(HERE, ".."))
DRIVER = os.path.join(CODE, "bin", "util_ConstructIntrinsicPosterior_GenericCoordinates.py")
MC0, MC_W, MC_LO, MC_HI, PEAK = 28.0, 0.5, 24.0, 32.0, 60.0
ETA_RANGE = (0.15, 0.2499999)
SEEDED = ("import sys, runpy, numpy; numpy.random.seed(5); sys.argv = sys.argv[1:]; "
          "runpy.run_path(sys.argv[0], run_name='__main__')")


def _ln_evidence():
    """All priors are normalized over the sampled box, so only mc contributes."""
    mc = np.linspace(MC_LO, MC_HI, 100001)
    y = 2 * mc / (MC_HI**2 - MC_LO**2) * np.exp(-0.5 * ((mc - MC0) / MC_W) ** 2)
    return PEAK + np.log(np.sum(0.5 * (y[1:] + y[:-1])) * (mc[1] - mc[0]))


def _cip(cwd, sampler, *extra, **kwargs):
    """Run the driver; return (ln Z of the sampler, ln Z with the prior change)."""
    cwd.mkdir(exist_ok=True)
    n, rng = 300, np.random.default_rng(7)
    mc = rng.uniform(MC_LO + 1, MC_HI - 1, n)
    mc[0] = MC0
    eta = rng.uniform(ETA_RANGE[0], 0.249, n)
    mtot, delta = mc * eta**-0.6, np.sqrt(1 - 4 * eta)
    spins = rng.uniform(-0.5, 0.5, (n, 6)) if kwargs.get("precessing") else np.zeros((n, 6))
    lnL = PEAK - 0.5 * ((mc - MC0) / MC_W) ** 2
    np.savetxt(str(cwd / "ile.dat"), np.column_stack(
        [np.arange(n), mtot * (1 + delta) / 2, mtot * (1 - delta) / 2, spins, lnL,
         np.full(n, 0.01), np.full(n, 1000.), np.full(n, 100.)]))
    env = dict(os.environ, OMP_NUM_THREADS="1", MPLBACKEND="Agg", MPLCONFIGDIR=str(cwd / "mpl"),
               XDG_CACHE_HOME=str(cwd / "cache"))
    env["PYTHONPATH"] = os.pathsep.join(p for p in (CODE, env.get("PYTHONPATH")) if p)
    args = ["--fname", "ile.dat", "--parameter", "mc", "--parameter", "delta_mc",
            "--mc-range", "[%s,%s]" % (MC_LO, MC_HI), "--eta-range", "[%s,%s]" % ETA_RANGE,
            "--fit-method", "quadratic", "--sampler-method", sampler, "--n-chunk", "10000",
            "--n-max", "200000", "--n-eff", "1000", "--n-output-samples", "50",
            "--fname-output-samples", "out", "--fname-output-integral", "int", "--no-plots"]
    proc = subprocess.run([sys.executable, "-c", SEEDED, DRIVER] + args + list(extra), cwd=str(cwd),
                          env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=600)
    assert proc.returncode == 0, proc.stdout[-3000:]
    out = [float(np.atleast_1d(np.genfromtxt(str(cwd / name))).ravel()[0]) for name in
           ("int.dat", "int_withpriorchange.dat", "int_withpriorchange+annotation.dat")]
    assert out[1] == out[2]
    return out[0], out[1]


@pytest.mark.parametrize("sampler,extra", [
    ("adaptive_cartesian", ()),
    ("adaptive_cartesian", ("--internal-use-lnL",)),   # it integrates lnL: ln Z comes from the rows
    ("adaptive_cartesian_gpu", ()),
    ("GMM", ()),
    ("AV", ()),
    ("portfolio", ("--sampler-portfolio", "AV", "--sampler-portfolio", "GMM")),
    ("AV", ("--lnL-offset", "3")),
], ids=["adaptive_cartesian", "adaptive_cartesian_lnL", "adaptive_cartesian_gpu", "GMM", "AV", "portfolio", "AV_lnL_offset"])
def test_no_prior_change_reproduces_the_integral(tmp_path, sampler, extra):
    """Rows dropped after the integral (threshold_p, --lnL-offset) must not raise the evidence."""
    lnZ, reweighted = _cip(tmp_path / "run", sampler, *extra)
    assert abs(lnZ - _ln_evidence()) < 0.15, (lnZ, _ln_evidence())
    assert abs(reweighted - lnZ) < 1e-6, (reweighted, lnZ)


def test_prior_change_agrees_between_samplers(tmp_path):
    """A real prior change moves ln Z by the same amount for the default sampler as for AV."""
    prior = ("--pseudo-gaussian-mass-prior", "--pseudo-gaussian-mass-prior-mean", "32",
             "--pseudo-gaussian-mass-prior-std", "4")
    old, reference = _cip(tmp_path / "AV", "AV", *prior)
    _, reweighted = _cip(tmp_path / "ac", "adaptive_cartesian", *prior)
    assert abs(reference - old) > 0.3   # the option acts
    assert abs(reweighted - reference) < 0.2, (reweighted, reference)


@pytest.mark.parametrize("sampler,extra", [("adaptive_cartesian", ()), ("AV", ()),
                                           ("adaptive_cartesian", ("--internal-use-lnL",))])
def test_prior_integral_is_one(tmp_path, sampler, extra):
    """The DAG divides by this L=1 integral to normalize the evidence, and reuses the last CIP arguments."""
    _, reweighted = _cip(tmp_path / "run", sampler, "--integrate-prior", *extra)
    assert abs(reweighted) < 0.1


@pytest.mark.parametrize("spins", [
    ("chi1", "chi2", "cos_theta1", "cos_theta2", "phi1", "phi2"),
    ("s1z_bar", "s2z_bar", "chi1_perp_u", "chi2_perp_u", "phi1", "phi2"),
], ids=["spherical", "bar"])
def test_default_sampler_runs_precessing_coordinates(tmp_path, spins):
    """It passed object arrays to the coordinate conversion, which raised TypeError in np.cos."""
    args = ["--use-precessing", "--parameter-implied", "s1x", "--parameter-implied", "s1y"]
    for name in spins:
        args += ["--parameter-nofit", name]
    lnZ, reweighted = _cip(tmp_path / "run", "adaptive_cartesian", *args, precessing=True)
    assert abs(lnZ - _ln_evidence()) < 0.3, (lnZ, _ln_evidence())
    assert abs(reweighted - lnZ) < 1e-6

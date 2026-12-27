"""CIP --lnL-protect-overflow: the shift is applied before the fit and restored in every output.

helper_LDG_Events.py passes this flag for SNR>25, and the driver never read it.  Subprocess runs
on a likelihood that is exactly quadratic in chirp mass, so the evidence has a closed form.
"""
import os
import subprocess
import sys

import numpy as np
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.abspath(os.path.join(HERE, ".."))
DRIVER = os.path.join(CODE, "bin", "util_ConstructIntrinsicPosterior_GenericCoordinates.py")
FLAG = "--lnL-protect-overflow"
MC0, MC_W, MC_LO, MC_HI = 28.0, 0.5, 24.0, 32.0
ETA_RANGE = (0.15, 0.2499999)
# np.random is the only generator the driver and these samplers use; seed it, then run the driver.
SEEDED = ("import sys, runpy, numpy; numpy.random.seed(5); sys.argv = sys.argv[1:]; "
          "runpy.run_path(sys.argv[0], run_name='__main__')")


def _lnL(mc, peak):
    return peak - 0.5 * ((np.asarray(mc, dtype=float) - MC0) / MC_W) ** 2


def _ln_evidence(peak, lo=MC_LO, hi=MC_HI):
    """The mc and delta_mc priors are normalized over the sampled box, so only mc contributes."""
    mc = np.linspace(lo, hi, 100001)
    y = 2 * mc / (hi**2 - lo**2) * np.exp(_lnL(mc, 0.0))
    return peak + np.log(np.sum(0.5 * (y[1:] + y[:-1])) * (mc[1] - mc[0]))


def _write_ile(path, peak, outlier=None, n=300):
    rng = np.random.default_rng(7)
    mc = rng.uniform(MC_LO + 1, MC_HI - 1, n)
    mc[0] = MC0
    eta = rng.uniform(ETA_RANGE[0], 0.249, n)
    lnL = _lnL(mc, peak)
    sigma = np.full(n, 0.01)
    if outlier:   # one high row: (eta, lnL).  Its error keeps it from bending the quadratic fit.
        sigma[1] = 0.5
        mc[1], (eta[1], lnL[1]) = MC0 + 2, outlier
    mtot, delta = mc * eta**-0.6, np.sqrt(1 - 4 * eta)
    z = np.zeros(n)
    np.savetxt(path, np.column_stack([np.arange(n), mtot * (1 + delta) / 2, mtot * (1 - delta) / 2,
                                      z, z, z, z, z, z, lnL, sigma, z + 1000, z + 100]))


def _cip(cwd, peak, *extra, **kwargs):
    cwd.mkdir(exist_ok=True)
    _write_ile(str(cwd / "ile.dat"), peak, **kwargs)
    env = dict(os.environ, OMP_NUM_THREADS="1", MPLBACKEND="Agg", MPLCONFIGDIR=str(cwd / "mpl"),
               XDG_CACHE_HOME=str(cwd / "cache"))
    env["PYTHONPATH"] = os.pathsep.join(p for p in (CODE, env.get("PYTHONPATH")) if p)
    args = ["--fname", "ile.dat", "--parameter", "mc", "--parameter", "delta_mc",
            "--mc-range", "[%s,%s]" % (MC_LO, MC_HI), "--eta-range", "[%s,%s]" % ETA_RANGE,
            "--fit-method", "quadratic", "--sampler-method", "AV", "--n-chunk", "10000",
            "--n-max", "100000", "--n-eff", "1000", "--n-output-samples", "50",
            "--fname-output-samples", "out", "--fname-output-integral", "int", "--no-plots"]
    proc = subprocess.run([sys.executable, "-c", SEEDED, DRIVER] + args + list(extra), cwd=str(cwd),
                          env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=600)
    return proc


def _first(path):
    return float(np.atleast_1d(np.genfromtxt(str(path))).ravel()[0])


def _check_flag_changes_nothing(tmp_path, peak, *extra):
    for name, flag in (("off", ()), ("on", (FLAG,))):
        proc = _cip(tmp_path / name, peak, *(extra + flag))
        assert proc.returncode == 0, proc.stdout[-3000:]
    for name in EVIDENCE + ("out_lnL.dat",):
        assert (tmp_path / "off" / name).read_bytes() == (tmp_path / "on" / name).read_bytes(), name


EVIDENCE = ("int.dat", "int+annotation.dat", "int+annotation_ESS.dat", "int_withpriorchange.dat",
            "int_withpriorchange+annotation.dat")


def _check_outputs(cwd, peak, exact=True):
    """Every evidence file, and the exported lnL row by row, on the absolute scale."""
    import lal
    import RIFT.lalsimutils as lalsimutils
    lnZ = {name: _first(cwd / name) for name in EVIDENCE}
    assert all(abs(v - _ln_evidence(peak)) < (0.2 if exact else 8) for v in lnZ.values()), (_ln_evidence(peak), lnZ)
    points = lalsimutils.xml_to_ChooseWaveformParams_array(str(cwd / "out.xml.gz"))
    m1, m2 = np.array([[P.m1, P.m2] for P in points]).T / lal.MSUN_SI
    exported = np.loadtxt(str(cwd / "out_lnL.dat"))[:len(points)]
    np.testing.assert_allclose(exported, _lnL((m1 * m2)**0.6 / (m1 + m2)**0.2, peak), rtol=0,
                               atol=2e-2 if exact else 8)
    if exact:
        assert abs(_first(cwd / "lnL_peakval.dat") - peak) < 2e-2


# exp(800) is inf in float64: the rf arm needs the shift to finish at all.  (The quadratic fit returns
# a wider float, which hides the overflow.)  rf is only a rough fit here; a lost shift is 700.
# The last arm is the pre-existing static option, whose exports also lost the shift.
@pytest.mark.parametrize("peak,extra", [
    (800.0, (FLAG, "--fit-method", "rf", "--sampler-method", "adaptive_cartesian_gpu")),
    (3300.0, (FLAG, "--sampler-method", "GMM")),
    (400.0, ("--lnL-shift-prevent-overflow", "250")),
], ids=["linear_overflow", "GMM_dynamic", "AV_static"])
def test_shift_is_restored_in_every_output(tmp_path, peak, extra):
    proc = _cip(tmp_path / "run", peak, *extra)
    assert proc.returncode == 0, proc.stdout[-3000:]
    if FLAG in extra:
        lines = [x for x in proc.stdout.splitlines() if x.startswith(" %s:" % FLAG)]
        assert len(lines) == 1 and abs(float(lines[0].split()[-1]) - (peak - 100)) < 1e-2, lines
    _check_outputs(tmp_path / "run", peak, exact="rf" not in extra)


def test_quiet_data_is_unchanged(tmp_path):
    """lnLmax < 100: same seed, same bytes, with and without the flag."""
    _check_flag_changes_nothing(tmp_path, 60.0, "--sampler-method", "GMM")


@pytest.mark.parametrize("extra", [
    ("--fit-method", "gp", "--lnL-offset", "20", "--n-eff", "300"),
    ("--fit-method", "rf"),
    ("--sampler-method", "GMM", "--internal-use-lnL"),
    ("--sampler-method", "portfolio", "--sampler-portfolio", "AV", "--sampler-portfolio", "GMM"),
], ids=["AV_gp", "AV_rf", "GMM_lnL", "portfolio"])
def test_log_integrators_are_unchanged(tmp_path, extra):
    """Integrators that work in lnL cannot overflow, and a shift changes a zero-mean GP fit."""
    _check_flag_changes_nothing(tmp_path, 400.0, *extra)


def test_high_row_outside_the_sampled_box_does_not_set_the_shift(tmp_path):
    """--eta-range limits the sampler, not the input rows.  Shifting by such a row leaves the peak no weight,
    or below the 0 that a GP relaxes to."""
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--sampler-method", "GMM",
                outlier=(0.08, 2000.0))
    assert " lnL_shift  300.0\n" in proc.stdout, proc.stdout[-3000:]
    assert proc.returncode == 0, proc.stdout[-3000:]
    assert abs(_first(tmp_path / "run" / "int.dat") - _ln_evidence(400.0)) < 1
    assert "SUSPECT OUTLIER" not in proc.stdout


def test_high_row_inside_the_sampled_box_is_reported(tmp_path):
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--sampler-method", "GMM", outlier=(0.2, 1200.0))
    assert "SUSPECT OUTLIER" in proc.stdout, proc.stdout[-3000:]


def test_prior_normalization_ignores_the_flag(tmp_path):
    """The DAG reuses the last CIP arguments, flag included, for the L=1 integral."""
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--integrate-prior")
    assert proc.returncode == 0, proc.stdout[-3000:]
    assert abs(_first(tmp_path / "run" / "int_withpriorchange+annotation.dat")) < 0.1


@pytest.mark.parametrize("recorded", [True, False], ids=["recorded", "older_pickle"])
def test_shared_gp_fit_keeps_the_scale(tmp_path, recorded):
    """--cip-explode-jobs: one job saves the GP and the workers load it.

    An older pickle has no shift record and holds unshifted lnL (the flag did nothing then).
    """
    import joblib
    gp = ("--sampler-method", "GMM", "--fit-method", "gp", "--lnL-offset", "20", "--n-eff", "300")
    saved = _cip(tmp_path / "fit", 400.0, *(gp + ("--fit-save-gp", "shared") + ((FLAG,) if recorded else ())))
    assert saved.returncode == 0, saved.stdout[-3000:]
    path = tmp_path / "fit" / "shared.pkl"
    model = joblib.load(str(path))
    assert abs(model.rift_lnL_shift - (300 if recorded else 0)) < 1e-2
    if not recorded:
        del model.rift_lnL_shift
        joblib.dump(model, str(path))
    worker = _cip(tmp_path / "worker", 400.0, *(gp + (FLAG, "--fit-load-gp", str(path))))
    assert worker.returncode == 0, worker.stdout[-3000:]
    for name in EVIDENCE:
        assert abs(_first(tmp_path / "worker" / name) - _first(tmp_path / "fit" / name)) < 0.2, name
    # The GP itself is good to ~1 nat here; a lost shift is 300.
    assert abs(_first(tmp_path / "worker" / "int.dat") - _ln_evidence(400.0)) < 5


def test_fit_that_cannot_be_shifted_says_so(tmp_path):
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--sampler-method", "GMM", "--fit-method", "kde")
    assert "WARNING: --lnL-protect-overflow has no effect with this fit" in proc.stdout, proc.stdout[-3000:]
    assert " lnL_shift  0\n" in proc.stdout


def test_source_frame_mass_range_is_converted(tmp_path):
    """With --source-redshift the mass limits are source frame, the input rows detector frame."""
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--sampler-method", "GMM", "--source-redshift", "0.1",
                "--mc-range", "[24.0,26.8]")   # detector frame 26.4 to 29.48; the unconverted range misses the peak
    assert proc.returncode == 0, proc.stdout[-3000:]
    assert " lnL_shift  300.0\n" in proc.stdout, proc.stdout[-3000:]
    assert abs(_first(tmp_path / "run" / "int.dat") - _ln_evidence(400.0, 26.4, 29.48)) < 0.2


def test_sampler_that_ignores_use_lnL_is_named(tmp_path):
    """adaptive_cartesian integrates lnL as L under --internal-use-lnL (older bug): do not call that safe."""
    proc = _cip(tmp_path / "run", 400.0, FLAG, "--sampler-method", "adaptive_cartesian", "--internal-use-lnL")
    assert "adaptive_cartesian does NOT support --internal-use-lnL" in proc.stdout, proc.stdout[-3000:]
    assert "the integrator works in lnL" not in proc.stdout
    assert " lnL_shift  0\n" in proc.stdout

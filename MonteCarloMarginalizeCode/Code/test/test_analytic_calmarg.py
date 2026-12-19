"""Exercise the FD precompute and NoLoop reduction against direct quadrature."""
from types import SimpleNamespace
import lal
import lalsimulation as lalsim
import numpy as np
import pytest
from scipy.special import roots_hermitenorm
import RIFT.lalsimutils as lsu
import RIFT.likelihood.factored_likelihood as fl
from RIFT.calmarg.analytic import response_basis, marginal
from RIFT.calmarg.generate_realizations import build_realizations_from_nodes


def test_dense_covariance():
    rng = np.random.default_rng(45)
    data = rng.normal(size=(8, 15))
    B = rng.normal(size=(8, 5))
    gram = B.T @ B
    upper = gram[np.triu_indices(5)]
    actual = marginal((B.T @ data)[None], upper[:, None])
    C = np.eye(8) + B[:, 1:] @ B[:, 1:].T
    r = data - B[:, :1]
    expected = 0.5 * ((data**2 - r * np.linalg.solve(C, r)).sum(0) - np.linalg.slogdet(C)[1])
    np.testing.assert_allclose(actual[0], expected, atol=1e-12)


def test_spline_derivatives():
    nodes = np.linspace(np.log10(30), np.log10(450), 4)
    mean = np.linspace(.95, 1.05, 4).tolist() + [.02, -.04, .01, .06]
    prior = dict(node_log_f=nodes, mean=np.array(mean), sigma=np.linspace(.01, .05, 8))
    basis = response_basis(prior, 2, 1/1024, 30, 450)

    def evaluate(z):
        a, p = np.split(prior["mean"][:, None] + z * prior["sigma"][:, None], 2)
        return build_realizations_from_nodes(a, p, 2, 1/1024, 30, 450, nodes)

    step = np.eye(8) * 1e-4
    np.testing.assert_allclose(basis[:, :1], evaluate(0), atol=1e-14)
    np.testing.assert_allclose(basis[:, 1:], (evaluate(step)-evaluate(-step))/2e-4, atol=1e-10)


def fixture(half_window=4, copies=1):
    t = 1e9
    dt = 1/2048
    P = lsu.ChooseWaveformParams(fmin=30, radec=True, incl=0., phiref=0., theta=.2,
                                 phi=0., psi=0., m1=30*lal.MSUN_SI, m2=30*lal.MSUN_SI,
                                 detector='H1', dist=500e6*lal.PC_SI, deltaT=dt,
                                 tref=t, deltaF=.25)
    data = {'H1': lsu.non_herm_hoff(P)}
    psd = {'H1': lalsim.SimNoisePSDaLIGOZeroDetHighPower}
    vec = SimpleNamespace(tref=t, deltaT=dt, dist=P.dist*np.array([1., 1.05]),
                          **{k: np.array([getattr(P, k), getattr(P, k)+.01])
                             for k in ('phi', 'theta', 'psi', 'incl', 'phiref')})
    for name in ('phi', 'theta', 'psi', 'incl', 'phiref', 'dist'):
        setattr(vec, name, np.tile(getattr(vec, name), copies))

    def prepare(columns, analytic, correction=None):
        _, u, v, q, _, _, uc, vc = fl.PrecomputeLikelihoodTerms(
            t, .1, P, data, psd, 2, 900, analyticPSD_Q=True, verbose=False,
            quiet=True, skip_interpolation=True, calibration_realizations={'H1': columns},
            return_calibration_crossterms=True, analytic_calibration=analytic, cal_correction=correction)
        keys = list(q['H1'])
        nk, kn, _, U, V, Q, _, epoch = fl.PackLikelihoodDataStructuresAsArrays(
            keys, None, q['H1'], u['H1'], v['H1'])
        A, B = fl.PackCalCrossTermsAsArrays(keys, kn, uc['H1'], vc['H1'])

        def run(xpy=np, times=None, **kwargs):
            params = SimpleNamespace(**{key: xpy.asarray(v) if isinstance(v, np.ndarray) else v
                                        for key, v in vars(vec).items()})
            if times is None:
                times = np.arange(-half_window, half_window+1)*dt
            return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
                xpy.asarray(times), params, *[{'H1': xpy.asarray(x)} for x in (nk, Q, U, V, epoch)], xpy=xpy,
                n_cal=columns.shape[1], cal_method='analytic' if analytic else 'loop',
                cal_correction=correction, ctUArrayDict_cal={'H1': xpy.asarray(A)}, ctVArrayDict_cal={'H1': xpy.asarray(B)}, **kwargs)
        return run

    return prepare


def test_noloop():
    prepare = fixture()
    dt = 1/2048
    prior = dict(node_log_f=np.linspace(np.log10(30), np.log10(900), 3),
                 mean=np.array([1., .99, 1., .01, 0., .02]),
                 sigma=np.array([.012, 0., 0., 0., .013, 0.]))
    basis = response_basis(prior, 4, dt, 30, 900)

    analytic = prepare(basis, True)
    z, w = roots_hermitenorm(10)
    draws = np.array(np.meshgrid(z, z)).reshape(2, -1)
    direct = prepare(basis[:, :1] + basis[:, [1, 5]] @ draws, False)
    weights = np.outer(w, w).ravel() / (2*np.pi)
    for series in (True, False):
        for interp in ('nearest', 'cubic'):
            opts = dict(return_lnLt=series, time_interp=interp)
            ref = direct(cal_log_weights=np.log(weights*weights.size), **opts)
            np.testing.assert_allclose(analytic(**opts), ref, atol=1e-7, rtol=0)
    series = analytic(return_lnLt=True, time_interp="sinc")
    from scipy.integrate import trapezoid
    peak = series.max(axis=1)
    expected = peak + np.log(trapezoid(np.exp(series-peak[:, None]), dx=dt, axis=1))
    np.testing.assert_allclose(analytic(time_interp="sinc", time_quadrature="trapezoid"), expected,
                               atol=1e-10, rtol=0)
    with pytest.raises(NotImplementedError):
        analytic(time_quadrature="bandlimited")
    with pytest.raises(NotImplementedError):
        analytic(phase_marginalization=True)


@pytest.mark.parametrize("interp", ["nearest", "cubic", "sinc"])
def test_conditional_correction(interp):
    from RIFT.calmarg.analytic import ExponentialCorrection
    from scipy.special import ndtri
    from scipy.stats import qmc
    prepare = fixture(half_window=1)
    nodes = np.linspace(np.log10(30), np.log10(900), 3)
    prior = dict(node_log_f=nodes, mean=np.array([1., .99, 1., .01, 0., .02]),
                 sigma=np.array([.02, 0., 0., 0., .035, 0.]))
    args = prior, 4, 1/2048, 30, 900
    basis = response_basis(*args)
    correction = ExponentialCorrection(*args, 256, np.random.default_rng(93))
    correction.normals[[0, 4]] = ndtri(qmc.Sobol(2, seed=41).random_base2(8)).T
    run = prepare(basis, True, {'H1': correction})
    actual = run(return_lnLt=True, time_interp=interp)
    np.testing.assert_array_equal(actual, run(return_lnLt=True, time_interp=interp))
    z, w = roots_hermitenorm(14)
    draws = np.array(np.meshgrid(z, z)).reshape(2, -1)
    x = np.repeat(prior['mean'][:, None], draws.shape[1], axis=1)
    x[[0, 4]] += prior['sigma'][[0, 4], None] * draws
    full = build_realizations_from_nodes(x[:3], x[3:], 4, 1/2048, 30, 900, nodes)
    weights = np.outer(w, w).ravel() / (2*np.pi)
    ref = prepare(full, False)(cal_log_weights=np.log(weights*weights.size), return_lnLt=True, time_interp=interp)
    base = prepare(basis, True)(return_lnLt=True, time_interp=interp)
    print('tangent',base-ref,'corrected',actual-ref)
    assert np.max(abs(base-ref)) > 1.e-3
    assert np.max(abs(actual-ref)) < np.max(abs(base-ref)) * .1
    assert correction.evaluations == 12


@pytest.mark.parametrize("correct", [False, True])
def test_driver(tmp_path, correct):
    from test_calexport_multievent import _make_fixture, _run_driver
    d = _make_fixture(tmp_path)
    flags = (["--calibration-analytic-correction", "8"] if correct
             else ["--calibration-analytic-only"])
    proc = _run_driver(d, *flags, "--n-events-to-analyze", "1", "--n-max", "128",
                       "--n-chunk", "128", "--data-integration-window-half", ".002",
                       "--time-posterior-export", "grid", "--interpolate-time", "nearest",
                       export=False)
    assert proc.returncode == 0, proc.stdout[-3500:]
    assert "[calmarg analytic]" in proc.stdout
    assert ("[calmarg conditional]" in proc.stdout) == correct
    assert "[calmarg adapt]" not in proc.stdout and "[calmarg error]" not in proc.stdout
    assert "NOT APPLIED" not in proc.stdout
    files = list(tmp_path.glob("out*.dat"))
    assert files, proc.stdout[-2000:]
    assert np.isfinite(np.loadtxt(files[0])).all()
    assert (tmp_path / "out.xml_0_.xml.gz").exists()


def test_defensive_phase_tails():
    """With zero data the full norm ignores phase, even for a loud template."""
    from RIFT.calmarg.analytic import ExponentialCorrection
    prior = dict(node_log_f=np.log10([1., 3.]), sigma=np.array([0., 0., .1, .1]))
    # One active phase direction with rho*sigma = 20. The conditional
    # posterior alone misses most of the true unit-normal phase mass.
    gram = np.diag([40000., 0., 0., 400., 0.])
    q = np.zeros((1, 5, 1))
    upper = gram[np.triu_indices(5)][:, None]
    assert marginal(q, upper).item() < -20002
    errors = []
    for seed in range(4):
        c = ExponentialCorrection(prior, 1., .125, 1., 3., 8192, np.random.default_rng(seed))
        c.spectra = {(2, 2): np.zeros(6)}
        c.window = 1
        projection = (np.ones((1, 1)), [(2, 2)], [0])
        errors.append(marginal(q, upper, c, projection).item() + 20000.)
        assert c.min_ess > 500
    assert max(np.abs(errors)) < .05, errors


@pytest.mark.parametrize("bad", ["calibration_bank_per_point",
                                  "calibration_global_norm", "distance_marginalization",
                                  "calibration_fused_kernel", "zero_likelihood"])
def test_incompatible_options(bad):
    from RIFT.calmarg.option_compat import validate_analytic_options
    class Options:
        def __getattr__(self, name):
            return False
    opts = Options()
    opts.calibration_envelope_directory = "cal"
    opts.calibration_analytic_correction = None
    opts.calibration_analytic_only = True
    opts.internal_ile_inner_product = "fd-diagonal"
    opts.calibration_spline_count = 10
    setattr(opts, bad, True)
    with pytest.raises(ValueError, match=bad.replace("_", "-")):
        validate_analytic_options(opts)


def test_mixed_term_and_proposal_density():
    """One active frequency, both perturbations large, independent density calculation."""
    from RIFT.calmarg.analytic import ExponentialCorrection
    from scipy.stats import multivariate_normal
    from scipy.special import logsumexp
    prior = dict(node_log_f=np.log10([1., 3.]), sigma=np.array([.12, 0., .18, 0.]))
    c = ExponentialCorrection(prior, 1., .125, 1., 3., 32, np.random.default_rng(12))
    c.window, c.shift = 1, 0
    c.spectra = {(2, 2): np.zeros(6, dtype=complex)}
    idx = 2  # packed frequency +1
    cross = 40 + 20j
    c.spectra[(2, 2)][idx] = cross
    c.amplitude = np.zeros((6, 3), dtype=complex)
    c.amplitude[idx] = [1., .12, 0.]
    # h=5, data=8-4i. Project in the real two-dimensional noise metric.
    B = np.array([[5., .6, 0., 0., 0.], [0., 0., 0., .9, 0.]])
    d = np.array([8., -4.])
    H = B.T @ B
    score = B[:, 1:].T @ (d-B[:, 0])
    cov = np.linalg.inv(np.eye(4)+H[1:, 1:])
    mu = cov @ score
    samples = mu[:, None] + np.sqrt(cov.diagonal())[:, None]*c.normals
    samples[:, :4] = c.normals[:, :4]
    response = (1 + .12*samples[0])*np.exp(1j*.18*samples[2])
    log_full = (cross*response).real - 12.5*abs(response)**2
    lp = multivariate_normal.logpdf(samples.T, np.zeros(4), np.eye(4))
    lq = multivariate_normal.logpdf(samples.T, mu, cov)
    mix = np.logaddexp(np.log(.125)+lp, np.log(.875)+lq)
    ref = logsumexp(log_full+lp-mix) - np.log(32)
    got = marginal((B.T @ d)[None, :, None], H[np.triu_indices(5)][:, None],
                   c, (np.ones((1, 1)), [(2, 2)], [0]))
    np.testing.assert_allclose(got.item(), ref, atol=1e-12, rtol=0)
    # The exported draw uses the same full likelihood and proposal as the integral.
    rng = np.random.default_rng(92)
    ref_rng = np.random.default_rng(92)
    prob = np.exp(log_full + lp - mix - logsumexp(log_full + lp - mix))
    for _ in range(20):
        selected = marginal((B.T @ d)[None, :, None], H[np.triu_indices(5)][:, None],
                            c, (np.ones((1, 1)), [(2, 2)], [0]), draw_rng=rng)
        np.testing.assert_allclose(selected[0], samples[:, ref_rng.choice(32, p=prob)], atol=1e-12)


@pytest.mark.parametrize("correct", [False, True])
def test_analytic_export(tmp_path, correct):
    from test_calexport_multievent import _make_fixture, _run_driver, _check_exports
    d = _make_fixture(tmp_path)
    flags = (["--calibration-analytic-correction", "16"] if correct
             else ["--calibration-analytic-only"])
    proc = _run_driver(d, *flags, "--n-max", "128", "--n-chunk", "128",
                       "--data-integration-window-half", ".002", "--time-posterior-export", "grid",
                       "--interpolate-time", "nearest" if correct else "cubic")
    assert proc.returncode == 0, proc.stdout[-3500:]
    _check_exports(tmp_path, proc)


@pytest.mark.parametrize('interp', ['nearest', 'cubic', 'sinc'])
@pytest.mark.parametrize("continuous", [False, True])
def test_draw_at_selected_bin(interp, continuous):
    """Recover the scalar conditional by differencing three single-response likelihoods."""
    prior = dict(node_log_f=np.linspace(np.log10(30), np.log10(900), 3),
                 mean=np.array([1., .99, 1., .01, 0., .02]),
                 sigma=np.array([0., 0., 0., 0., .035, 0.]))
    basis = response_basis(prior, 4, 1/2048, 30, 900)
    prepare = fixture()
    bins = np.array([0, 7])
    times = (np.arange(-4, 5)+.37)/2048
    opts = dict(times=times, explicit_time_values=True) if continuous else {}
    def evaluate(z):
        return prepare(basis[:, :1]+z*basis[:, 5:6], False)(return_lnLt=True, time_interp=interp, **opts)
    lower, middle, upper = map(evaluate, (-1., 0., 1.))
    score = (upper-lower)/2
    precision = 1 + 2*middle - upper - lower
    assert np.max(abs(score[:, 0]-score[:, 7])) > .01
    run = prepare(basis, True)
    rng = np.random.default_rng(73)
    ref = np.random.default_rng(73)
    for selection in (bins, bins[::-1]):
        draw = dict(cal_draw_offsets=times[selection]) if continuous else dict(cal_draw_indices=selection)
        z = run(**draw, cal_draw_rng=rng, time_interp=interp)['H1']
        noise = ref.standard_normal((2, 6))
        entry = (np.arange(2), selection)
        noise[:, 4] = score[entry]/precision[entry] + noise[:, 4]/np.sqrt(precision[entry])
        np.testing.assert_allclose(z, noise, atol=1e-10, rtol=0)
    with pytest.raises(ValueError):
        run(cal_draw_indices=[0, 9], cal_draw_rng=rng)


def test_physical_node_order_and_fixed_widths():
    from RIFT.calmarg.analytic import physical_nodes, store_nodes
    prior = dict(dets=['L1', 'H1'], prior_mean=np.array([1., .02, .98, -.01]),
                 prior_sigma=np.array([.03, 0., 0., .01]))
    nodes = physical_nodes(dict(H1=np.array([[3., 4.]]), L1=np.array([[1., 2.]])), prior)
    samples = {}
    store_nodes(samples, nodes, prior['dets'], 1)
    np.testing.assert_allclose([samples[key][0] for key in
                                ['cal_L1_amp_0', 'cal_L1_phase_0', 'cal_H1_amp_0', 'cal_H1_phase_0']],
                               [1.03, .02, .98, .03])


@pytest.mark.parametrize("correct", [False, True])
@pytest.mark.parametrize("interp", ["nearest", "cubic", "sinc"])
def test_device_parity(correct, interp):
    import os
    from RIFT.calmarg.analytic import ExponentialCorrection
    if not os.getenv("RIFT_TEST_CUDA"):
        pytest.skip("set RIFT_TEST_CUDA=1 on a GPU worker")
    import cupy as cp
    prior = dict(node_log_f=np.linspace(np.log10(30), np.log10(900), 3),
                 mean=np.array([1., .99, 1., .01, 0., .02]), sigma=np.full(6, .02))
    args = prior, 4, 1/2048, 30, 900
    corr = {"H1": ExponentialCorrection(*args, 8, np.random.default_rng(123))} if correct else None
    run = fixture(half_window=2)(response_basis(*args), True, corr)
    for kw in ({}, dict(time_quadrature="trapezoid"), dict(return_lnLt=True), dict(return_lnLt=True, explicit_time_values=True,
                                                times=np.array([-.6, .1, .8])/2048),
               dict(cal_draw_indices=[1, 3]), dict(cal_draw_offsets=np.array([-.6, .8])/2048)):
        def evaluate(xp):
            rng = np.random.default_rng(12) if any(k.startswith("cal_draw") for k in kw) else None
            out = run(xpy=xp, time_interp=interp, cal_draw_rng=rng, **kw)
            return out["H1"] if rng else out
        ref = evaluate(np)
        gpu = evaluate(cp)
        assert isinstance(gpu, cp.ndarray)
        np.testing.assert_allclose(cp.asnumpy(gpu), ref, rtol=2e-9, atol=2e-8)


@pytest.mark.parametrize("correct", [False, True])
def test_continuous_calibration_export(tmp_path, correct):
    import os
    from test_calexport_multievent import _make_fixture, _run_driver, _check_exports
    flags = ["--calibration-analytic-correction", "4"] if correct else ["--calibration-analytic-only"]
    if os.getenv("RIFT_TEST_CUDA"):
        flags.append("--force-gpu-only")
    proc = _run_driver(_make_fixture(tmp_path), *flags, "--n-max", "32", "--n-chunk", "32",
                       "--data-integration-window-half", ".002", "--time-posterior-export", "continuous",
                       "--interpolate-time", "cubic", "--time-marginalization-quadrature", "trapezoid")
    assert proc.returncode == 0, proc.stdout[-3500:]
    _check_exports(tmp_path, proc)


@pytest.mark.parametrize("rule,weights", [("simpson", [1, 4, 1]), ("trapezoid", [1, 2, 1])])
def test_grid_draw_measure(rule, weights):
    from RIFT.calmarg.analytic import grid_probabilities
    values = np.array([[1., 1., 1.], [10., 2., 1.]])
    raw = np.log(values) + 1000.
    mass = grid_probabilities(raw, 1/2048, rule)
    expected = values * weights
    np.testing.assert_allclose(mass, expected/expected.sum(axis=1, keepdims=True))
    np.testing.assert_array_equal(raw, np.log(values) + 1000.)


def test_refuse_nearest_continuous(tmp_path):
    from test_calexport_multievent import _make_fixture, _run_driver
    proc = _run_driver(_make_fixture(tmp_path), "--calibration-analytic-only",
                       "--interpolate-time", "nearest", "--time-posterior-export", "continuous")
    assert proc.returncode != 0 and "requires cubic or sinc" in proc.stdout, proc.stdout[-2000:]


def test_device_parity_batch_and_invalid_precision():
    import os
    if not os.getenv("RIFT_TEST_CUDA"):
        pytest.skip("set RIFT_TEST_CUDA=1 on a GPU worker")
    import cupy as cp
    prior = dict(node_log_f=np.linspace(np.log10(30), np.log10(900), 3),
                 mean=np.array([1., .99, 1., .01, 0., .02]), sigma=np.full(6, .02))
    run = fixture(half_window=3, copies=513)(response_basis(prior, 4, 1/2048, 30, 900), True)
    actual = run(xpy=cp, time_interp="cubic")
    assert actual.shape == (1026,)
    np.testing.assert_allclose(cp.asnumpy(actual), run(time_interp="cubic"), rtol=2e-9, atol=2e-8)
    with pytest.raises(np.linalg.LinAlgError):
        marginal(cp.zeros((1, 2, 1)), cp.asarray([[1.], [0.], [-2.]]), xp=cp)


def test_grid_upsampling_refused_before_integration(tmp_path):
    from test_calexport_multievent import _make_fixture, _run_driver
    proc = _run_driver(_make_fixture(tmp_path), "--calibration-analytic-only",
                       "--time-posterior-export", "grid", "--srate-resample-time-marginalization", "4096")
    assert proc.returncode != 0 and "requires the native time grid" in proc.stdout, proc.stdout[-2000:]


def test_failed_analytic_export_is_fatal(tmp_path):
    from test_calexport_multievent import _make_fixture, _run_driver
    d = _make_fixture(tmp_path)
    (tmp_path/"out.xml_0_cal.dat").mkdir()
    proc = _run_driver(d, "--calibration-analytic-only", "--time-posterior-export", "grid",
                       "--n-max", "128", "--n-chunk", "128", "--data-integration-window-half", ".002")
    assert proc.returncode != 0 and "IsADirectoryError" in proc.stdout, proc.stdout[-2000:]


def test_reparam_export_uses_physical_distance(tmp_path):
    from test_calexport_multievent import _make_fixture, _run_driver, _check_exports
    proc = _run_driver(_make_fixture(tmp_path), "--calibration-analytic-only",
                       "--internal-reparam-dl-incl", "--d-min", "100", "--d-max", "300",
                       "--time-posterior-export", "grid", "--n-max", "256", "--n-chunk", "256",
                       "--data-integration-window-half", ".002")
    assert proc.returncode == 0, proc.stdout[-2000:]
    _check_exports(tmp_path, proc)
    for i in range(2):
        data = np.genfromtxt(tmp_path/("out.xml_%d_cal.dat" % i), names=True)
        assert np.all((data["distance"] >= 100) & (data["distance"] <= 300))

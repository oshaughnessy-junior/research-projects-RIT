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

    def prepare(columns, analytic):
        _, u, v, q, _, _, uc, vc = fl.PrecomputeLikelihoodTerms(
            t, .1, P, data, psd, 2, 900, analyticPSD_Q=True, verbose=False,
            quiet=True, skip_interpolation=True, calibration_realizations={'H1': columns},
            return_calibration_crossterms=True, analytic_calibration=analytic)
        keys = list(q['H1'])
        nk, kn, _, U, V, Q, _, epoch = fl.PackLikelihoodDataStructuresAsArrays(
            keys, None, q['H1'], u['H1'], v['H1'])
        A, B = fl.PackCalCrossTermsAsArrays(keys, kn, uc['H1'], vc['H1'])

        def run(**kwargs):
            return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
                np.arange(-half_window, half_window+1)*dt, vec, *[{'H1': x} for x in (nk, Q, U, V, epoch)],
                n_cal=columns.shape[1], cal_method='analytic' if analytic else 'loop',
                ctUArrayDict_cal={'H1': A}, ctVArrayDict_cal={'H1': B}, **kwargs)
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
    with pytest.raises(NotImplementedError):
        analytic(phase_marginalization=True)

"""Regression tests for Issue #413: no import-bound ``xpy=xpy_default`` defaults.

PR #408 fixed ``mcsamplerGPU`` so its signatures no longer bind ``xpy_default`` at
import time.  Issue #413 tracked the remaining samplers and likelihood helpers that
still bound ``xpy=xpy_default`` / ``xpy_here=xpy_default`` in their signatures:

- ``mcsamplerAdaptiveVolume``: ``get_likelihood_threshold``,
  ``update_sampling_prior_selfish``, ``integrate_log``
- ``mcsamplerPortfolio``: ``portfolio_default_weights``, ``integrate``, ``integrate_log``
- ``mcsamplerNFlow``: ``update_sampling_prior``, ``integrate_log``
- ``mcsampler_generic``: ``integrate``, ``integrate_log``
- ``factored_likelihood``: ``DiscreteFactoredLogLikelihoodViaArrayVector``
- ``vectorized_lal_tools``: all 6 functions

Only the device parity test requires a usable CuPy device.
"""
import ast
import inspect
import os
import pathlib

import numpy as np
import pytest

import RIFT.integrators.mcsamplerAdaptiveVolume as mcsamplerAV
import RIFT.integrators.mcsamplerPortfolio as mcsamplerPortfolio
import RIFT.integrators.mcsampler_generic as mcsampler_generic
import RIFT.likelihood.vectorized_lal_tools as vlt

CODE_ROOT = pathlib.Path(__file__).resolve().parents[2]

MODULE_PATHS = [
    "RIFT/integrators/mcsamplerGPU.py",
    "RIFT/integrators/mcsamplerAdaptiveVolume.py",
    "RIFT/integrators/mcsamplerPortfolio.py",
    "RIFT/integrators/mcsamplerNFlow.py",
    "RIFT/integrators/mcsampler_generic.py",
    "RIFT/likelihood/factored_likelihood.py",
    "RIFT/likelihood/vectorized_lal_tools.py",
]


@pytest.mark.parametrize("relpath", MODULE_PATHS, ids=[os.path.basename(p) for p in MODULE_PATHS])
def test_no_signature_binds_xpy_default(relpath):
    """AST pin: no function or lambda parameter in ``relpath`` defaults to ``xpy_default``."""
    src = (CODE_ROOT / relpath).read_text()
    tree = ast.parse(src)
    bad = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.Lambda)):
            args = node.args
            pairs = list(zip(args.args[len(args.args) - len(args.defaults):], args.defaults))
            pairs += [(a, d) for a, d in zip(args.kwonlyargs, args.kw_defaults) if d is not None]
            for a, d in pairs:
                if isinstance(d, ast.Name) and d.id == "xpy_default":
                    bad.append("%s(%s=xpy_default) line %d" % (
                        getattr(node, "name", "<lambda>"), a.arg, node.lineno))
    assert not bad, "%s still binds xpy_default at import: %r" % (relpath, bad)


class _RecordingBackend:
    """Stand-in array module distinct from numpy and cupy; records called attributes."""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        self.calls.append(name)
        return getattr(np, name)


class _BrokenSentinel:
    def __getattr__(self, name):
        raise AssertionError("forbidden backend was accessed: .%s" % name)


def test_get_likelihood_threshold_infers_numpy_and_honors_explicit_backend(monkeypatch):
    monkeypatch.setattr(mcsamplerAV, "xpy_default", _BrokenSentinel())
    lkl = np.linspace(-10.0, 0.0, 64)

    thr_default, p_default = mcsamplerAV.get_likelihood_threshold(lkl, -np.inf, 16, 1e-3)
    assert np.isfinite(thr_default) and 0.0 <= p_default <= 1.0

    backend = _RecordingBackend()
    thr_rec, p_rec = mcsamplerAV.get_likelihood_threshold(
        lkl, -np.inf, 16, 1e-3, xpy_here=backend
    )
    assert thr_rec == thr_default
    assert p_rec == p_default
    for op in ("exp", "max", "sum", "argsort", "cumsum", "linspace", "min", "flip", "sort"):
        assert op in backend.calls, "expected %s via xpy_here, got %r" % (op, backend.calls)


def test_vectorized_lal_tools_infers_numpy_when_xpy_default_is_not_numpy(monkeypatch):
    """On a cupy host where xpy_default != numpy, host arrays still stay on numpy."""
    monkeypatch.setattr(vlt, "xpy_default", _BrokenSentinel())
    rng = np.random.RandomState(413)
    ra = rng.uniform(0.0, 2.0 * np.pi, 16)
    dec = np.arcsin(rng.uniform(-1.0, 1.0, 16))
    psi = rng.uniform(0.0, np.pi, 16)
    gmst = 4.123
    loc = np.array([-2.16e6, -3.83e6, 4.60e6])
    resp = np.array([[0.1, 0.2, 0.0], [0.2, -0.1, 0.0], [0.0, 0.0, 0.0]])

    ehat = vlt.SourcePropagationDirection(ra, dec, gmst)
    dt_split = vlt.TimeDelayFromEarthCenterPrecomputed(loc, ehat)
    dt_wrap = vlt.TimeDelayFromEarthCenter(loc, ra, dec, gmst)
    assert isinstance(dt_wrap, np.ndarray)
    assert np.array_equal(dt_split, dt_wrap)
    assert np.array_equal(dt_wrap, vlt.TimeDelayFromEarthCenter(loc, ra, dec, gmst, xpy=np))

    X, Y = vlt.SourcePolarizationBasis(ra, dec, psi, gmst)
    F_split = vlt.ComputeDetAMResponsePrecomputed(resp, X, Y)
    F_wrap = vlt.ComputeDetAMResponse(resp, ra, dec, psi, gmst)
    assert isinstance(F_wrap, np.ndarray)
    assert np.array_equal(F_split, F_wrap)
    assert np.array_equal(F_wrap, vlt.ComputeDetAMResponse(resp, ra, dec, psi, gmst, xpy=np))


def test_vectorized_lal_tools_honors_explicit_backend():
    rng = np.random.RandomState(414)
    ra = rng.uniform(0.0, 2.0 * np.pi, 8)
    dec = np.arcsin(rng.uniform(-1.0, 1.0, 8))
    psi = rng.uniform(0.0, np.pi, 8)
    gmst = 2.5
    loc = np.array([1.0e6, -2.0e6, 3.0e6])
    resp = np.array([[0.3, -0.1, 0.0], [-0.1, -0.3, 0.0], [0.0, 0.0, 0.0]])

    b1 = _RecordingBackend()
    dt = vlt.TimeDelayFromEarthCenter(loc, ra, dec, gmst, xpy=b1)
    assert np.array_equal(dt, vlt.TimeDelayFromEarthCenter(loc, ra, dec, gmst, xpy=np))
    assert "inner" in b1.calls and "cos" in b1.calls

    b2 = _RecordingBackend()
    F = vlt.ComputeDetAMResponse(resp, ra, dec, psi, gmst, xpy=b2)
    assert np.array_equal(F, vlt.ComputeDetAMResponse(resp, ra, dec, psi, gmst, xpy=np))
    assert "inner" in b2.calls and "sin" in b2.calls


def test_sampler_signatures_default_xpy_to_none():
    """Verify runtime signature defaults (not only AST) across AV, Portfolio, generic."""
    checks = [
        (mcsamplerAV.get_likelihood_threshold, "xpy_here"),
        (mcsamplerAV.MCSampler.update_sampling_prior_selfish, "xpy"),
        (mcsamplerAV.MCSampler.integrate_log, "xpy"),
        (mcsamplerPortfolio.portfolio_default_weights, "xpy"),
        (mcsamplerPortfolio.MCSampler.integrate, "xpy"),
        (mcsamplerPortfolio.MCSampler.integrate_log, "xpy"),
        (mcsampler_generic.MCSamplerGeneric.integrate, "xpy"),
        (mcsampler_generic.MCSamplerGeneric.integrate_log, "xpy"),
    ]
    for fn, param in checks:
        sig = inspect.signature(fn)
        assert sig.parameters[param].default is None, (fn, param, sig.parameters[param].default)


def test_portfolio_default_weights_works_with_default_xpy(monkeypatch):
    monkeypatch.setattr(mcsamplerPortfolio, "xpy_default", _BrokenSentinel())
    wt = mcsamplerPortfolio.portfolio_default_weights(
        np.array([10.0, 30.0]), np.array([0.5, 0.5])
    )
    assert np.isclose(np.sum(wt), 1.0)
    assert wt[1] > wt[0]


@pytest.mark.parametrize("method", ["integrate_log", "update_sampling_prior_selfish"])
def test_host_av_keeps_instance_backend_with_conflicting_kwarg(monkeypatch, method):
    """A shared driver kwarg must not switch just the math on a host AV member."""
    other = mcsamplerAV.cupy if mcsamplerAV.cupy_ok else _BrokenSentinel()
    monkeypatch.setattr(mcsamplerAV, "cupy_ok", False)
    monkeypatch.setattr(mcsamplerAV, "xpy_default", np)
    monkeypatch.setattr(mcsamplerAV, "identity_convert", lambda x: x)
    monkeypatch.setattr(mcsamplerAV, "identity_convert_togpu", lambda x: x)
    sampler = mcsamplerAV.MCSampler(n_chunk=2000)
    sampler.xpy = np
    names = ("a", "b")
    for name in names:
        sampler.add_parameter(name, pdf=None, left_limit=0., right_limit=1.,
                              prior_pdf=np.ones_like, adaptive_sampling=True)
    sampler.setup()

    def lnL(a, b):
        return 10. - 20. * ((a - .5)**2 + (b - .5)**2)

    state = np.random.get_state()
    try:
        np.random.seed(413)
        if method == "integrate_log":
            result = sampler.integrate_log(lnL, *names, xpy=other, nmax=4000,
                                           n=2000, neff=10, no_protect_names=True)
            assert np.isfinite(result[0])
        else:
            sampler.update_sampling_prior_selfish(lnL, xpy=other)
            assert 0. < sampler.V < 1.
    finally:
        np.random.set_state(state)


@pytest.mark.skipif(not mcsamplerAV.cupy_ok, reason="requires a usable CuPy device")
def test_inferred_device_geometry_and_threshold_match_host():
    cp = mcsamplerAV.cupy
    ra, dec, psi = np.random.default_rng(413).uniform(-1., 1., (3, 64))
    loc = np.array([-2.16e6, -3.83e6, 4.60e6])
    resp = np.diag([.5, -.5, 0.])
    for fn, args in [(vlt.TimeDelayFromEarthCenter, (loc, ra, dec)),
                     (vlt.ComputeDetAMResponse, (resp, ra, dec, psi))]:
        expected = fn(*args, 4.123, xpy=np)
        actual = fn(*(cp.asarray(x) for x in args), 4.123)
        assert isinstance(actual, cp.ndarray)
        np.testing.assert_allclose(cp.asnumpy(actual), expected, atol=1e-12, rtol=1e-12)

    for values in [np.linspace(-10., 0., 64), np.array([42.])]:
        expected = mcsamplerAV.get_likelihood_threshold(values, -np.inf, 16, .001)
        actual = mcsamplerAV.get_likelihood_threshold(cp.asarray(values), -np.inf, 16, .001)
        np.testing.assert_allclose(actual, expected, atol=1e-12, rtol=1e-12)
        assert actual[0] < values.max()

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

All tests here run unconditionally on CPU and GPU hosts.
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
        raise AssertionError("import-time xpy_default sentinel was accessed: .%s" % name)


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

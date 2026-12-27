"""Regression tests for Issue #253: flowMC sampling paths must enforce the
angle-marginalization buffer cap up front instead of launching an unbounded
vmapped chain batch that OOMs during sampling.
"""
import sys
import types

import pytest

from RIFT.likelihood.jax_ile import samplers


class _FakeData:
    def __init__(self, npts):
        self.npts = npts


class _FakeLike:
    def __init__(self, scheme, npts=1024, n_x=256, n_phi=64, phi_chunk=16):
        self.angle_marg_scheme = scheme
        self.data = _FakeData(npts)
        self.n_x = n_x
        self.n_phi = n_phi
        self.phi_chunk = phi_chunk
        self.ANGULAR_PARAM_ORDER = ("ra", "dec", "incl")


class _StubFlowMCStop(RuntimeError):
    """Sentinel raised by the stub RQSpline_MALA_Bundle to confirm preflight passed."""


def _install_stub_flowmc(monkeypatch, calls):
    mod_root = types.ModuleType("flowMC")
    mod_sampler = types.ModuleType("flowMC.Sampler")
    mod_rsb = types.ModuleType("flowMC.resource_strategy_bundle")
    mod_mala = types.ModuleType("flowMC.resource_strategy_bundle.RQSpline_MALA")

    class _Sampler:
        def __init__(self, *a, **kw):
            calls.append(("Sampler", kw))

    class _Bundle:
        def __init__(self, *a, **kw):
            calls.append(("RQSpline_MALA_Bundle", kw))
            raise _StubFlowMCStop("preflight passed")

    mod_sampler.Sampler = _Sampler
    mod_mala.RQSpline_MALA_Bundle = _Bundle
    monkeypatch.setitem(sys.modules, "flowMC", mod_root)
    monkeypatch.setitem(sys.modules, "flowMC.Sampler", mod_sampler)
    monkeypatch.setitem(sys.modules, "flowMC.resource_strategy_bundle", mod_rsb)
    monkeypatch.setitem(sys.modules, "flowMC.resource_strategy_bundle.RQSpline_MALA", mod_mala)


@pytest.mark.parametrize("scheme", ["laplace", "exact", "peak-local"])
def test_flowmc_phimarg_refuses_n_chains_above_cap_before_touching_flowmc(monkeypatch, scheme):
    # Allow ~2 samples for laplace/exact (and <=1 for peak-local), so n_chains=20 must fail closed.
    like = _FakeLike(scheme=scheme, npts=1024)
    per_sample = samplers._ANGLE_MARG_BYTES_PER_SAMPLE_PT * 1024
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", str(2 * per_sample))
    calls = []
    _install_stub_flowmc(monkeypatch, calls)

    with pytest.raises(MemoryError) as exc:
        samplers.flowmc_sample_phimarg(like, 10.0, 1000.0, n_chains=20)
    assert scheme in str(exc.value)
    assert calls == [], "flowMC must not be constructed when preflight refuses"


def test_flowmc_phimarg_allows_n_chains_within_cap(monkeypatch):
    like = _FakeLike(scheme="laplace", npts=1024)
    per_sample = samplers._ANGLE_MARG_BYTES_PER_SAMPLE_PT * 1024
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", str(10 * per_sample))
    assert samplers.check_flowmc_angle_marg_budget(like, 8) == 8


def test_flowmc_phimarg_grid_scheme_bypasses_cap(monkeypatch):
    like = _FakeLike(scheme="grid", npts=65536)
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", "1")
    assert samplers.check_flowmc_angle_marg_budget(like, 64) == 64


def test_flowmc_5d_without_angle_marg_scheme_bypasses_cap(monkeypatch):
    like = types.SimpleNamespace(data=_FakeData(65536))
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", "1")
    calls = []
    _install_stub_flowmc(monkeypatch, calls)
    with pytest.raises(_StubFlowMCStop):
        samplers.flowmc_sample(like, 10.0, 1000.0, n_chains=32)
    assert len(calls) == 1 and calls[0][0] == "RQSpline_MALA_Bundle"


def test_flowmc_5d_with_capped_scheme_refuses_above_cap(monkeypatch):
    like = _FakeLike(scheme="laplace", npts=1024)
    per_sample = samplers._ANGLE_MARG_BYTES_PER_SAMPLE_PT * 1024
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", str(3 * per_sample))
    calls = []
    _install_stub_flowmc(monkeypatch, calls)
    with pytest.raises(MemoryError) as exc:
        samplers.flowmc_sample(like, 10.0, 1000.0, n_chains=16)
    assert "n_chains=16" in str(exc.value)
    assert "maximum allowed chunk is 3" in str(exc.value)
    assert calls == []

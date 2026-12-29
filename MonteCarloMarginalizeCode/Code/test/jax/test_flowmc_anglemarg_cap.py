"""Regression tests for Issue #253: flowMC sampling paths must enforce the
angle-marginalization buffer cap up front instead of launching an unbounded
vmapped chain batch that OOMs during sampling.
"""
import sys
import types

import numpy as np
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


# --- the flow (global) step: n_global_steps proposals per chain at once --------

@pytest.mark.parametrize("sampler,cap,expected", [
    # whole step fits: the argument is not passed at all, so nothing changes
    ("phimarg", 160, None),
    # one short of fitting -> split; the batch 8*19=152 is under the cap
    ("phimarg", 159, 19),
    ("phimarg", 30, 3),
    ("phimarg", 8, 1),
    ("5d", 160, None),
    ("5d", 30, 3),
])
def test_flowmc_global_step_batch_is_bounded_by_cap(monkeypatch, sampler, cap, expected):
    like = _FakeLike(scheme="laplace", npts=1024)
    per_sample = samplers._ANGLE_MARG_BYTES_PER_SAMPLE_PT * 1024
    monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES", str(cap * per_sample))
    calls = []
    _install_stub_flowmc(monkeypatch, calls)
    if sampler == "5d":
        fn = samplers.flowmc_sample
    else:
        fn = samplers.flowmc_sample_phimarg
        # everything ahead of the bundle constructor needs a real likelihood
        monkeypatch.setattr(samplers, "_warmup_compile", lambda *a, **k: None)
        monkeypatch.setattr(samplers, "eval_lnL_3",
                            lambda like, th, **k: np.zeros(len(th)))
    with pytest.raises(_StubFlowMCStop):
        fn(like, 10.0, 1000.0, n_chains=8, n_global_steps=20, n_prior_pilot=16)
    assert calls[0][1].get("n_NFproposal_batch_size") == expected


def test_flowmc_split_global_step_gives_identical_samples(monkeypatch, tmp_path):
    """Runs flowMC: batch shapes seen by the target, and samples at fixed seed.

    Needs flowMC >= 0.5.0; deselected in .travis/test-jax.sh, which has no flowMC.
    """
    pytest.importorskip("flowMC")
    monkeypatch.chdir(tmp_path)                    # flowMC writes ./outdir
    import jax
    import jax.numpy as jnp

    n_chains, n_global = 4, 6
    batches = set()

    def _record(x):
        batches.add(int(np.prod(x.shape[:-1])))
        return np.zeros(x.shape[:-1])

    @jax.custom_jvp
    def tap(x):
        return jax.pure_callback(_record, jax.ShapeDtypeStruct((), x.dtype), x,
                                 vmap_method="broadcast_all")
    tap.defjvp(lambda p, t: (tap(p[0]), jnp.zeros((), p[0].dtype)))

    class _Gaussian(_FakeLike):
        def _scalar(self, th):
            mu, sig = jnp.array([1.2, -0.4, 0.9]), jnp.array([0.3, 0.2, 0.3])
            return -0.5 * jnp.sum(((th - mu) / sig) ** 2) + tap(th)

    like = _Gaussian(scheme="laplace", npts=1024)
    monkeypatch.setattr(samplers, "_warmup_compile", lambda *a, **k: None)
    monkeypatch.setattr(samplers, "eval_lnL_3", lambda like, th, **k: -np.sum(th ** 2, axis=1))

    def run(cap):
        batches.clear()
        monkeypatch.setenv("RIFT_ANGLEMARG_BUFFER_BYTES",
                           str(cap * samplers._ANGLE_MARG_BYTES_PER_SAMPLE_PT * 1024))
        res = samplers.flowmc_sample_phimarg(
            like, 10.0, 1000.0, n_chains=n_chains, n_local_steps=3, n_global_steps=n_global,
            n_training_loops=1, n_production_loops=2, n_epochs=2, n_prior_pilot=16, seed=5)
        return res["theta"], max(batches)

    whole, largest = run(n_chains * n_global)
    assert largest == n_chains * n_global          # the axis the old preflight missed
    split, largest = run(10)                       # 2 per chain
    assert largest == 8
    np.testing.assert_array_equal(split, whole)

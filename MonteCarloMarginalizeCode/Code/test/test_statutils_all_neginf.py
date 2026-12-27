#!/usr/bin/env python
"""Regression tests for issue #416: statutils.init_log/update_log must not produce NaN on
all -inf chunks, and mcsamplerGPU/mcsamplerPortfolio/mcsamplerNFlow must survive an all -inf
first chunk without raising NanOrInf('Effective samples = nan')."""

import numpy as np
import pytest

from RIFT.integrators.statutils import init_log, update_log, finalize_log


def test_init_log_all_neginf_is_neginf_not_nan():
    agg = init_log(np.full(5, -np.inf))
    assert agg[0] == 5
    assert agg[1] == -np.inf
    assert agg[2] == -np.inf
    assert agg[3] == -np.inf
    ln_mean, ln_var = finalize_log(agg)
    assert ln_mean == -np.inf
    assert ln_var == -np.inf


def test_update_log_recovers_after_all_neginf_first_chunk():
    c1 = np.full(5, -np.inf)
    c2 = np.log(np.full(5, 0.5))
    agg = update_log(init_log(c1), c2)
    ln_mean, ln_var = finalize_log(agg)
    ref_mean, ref_var = finalize_log(init_log(np.concatenate([c1, c2])))
    assert np.isfinite(ln_mean) and np.isfinite(ln_var)
    assert ln_mean == pytest.approx(ref_mean, rel=0, abs=1e-13)
    assert ln_var == pytest.approx(ref_var, rel=0, abs=1e-13)


def test_update_log_all_neginf_after_finite_chunk_matches_combined():
    rng = np.random.default_rng(42)
    c1 = rng.normal(-3.0, 1.5, size=12)
    c2 = np.full(7, -np.inf)
    agg = update_log(init_log(c1), c2)
    ln_mean, ln_var = finalize_log(agg)
    ref_mean, ref_var = finalize_log(init_log(np.concatenate([c1, c2])))
    assert ln_mean == pytest.approx(ref_mean, rel=0, abs=1e-13)
    assert ln_var == pytest.approx(ref_var, rel=0, abs=1e-13)


def test_update_log_multiple_neginf_chunks_then_single_finite_then_neginf():
    c1 = np.full(4, -np.inf)
    c2 = np.full(6, -np.inf)
    c3 = np.array([-2.0])
    c4 = np.full(3, -np.inf)
    c5 = np.array([-1.0, -4.0, -np.inf])
    agg = init_log(c1)
    agg = update_log(agg, c2)
    assert finalize_log(agg) == (-np.inf, -np.inf)
    agg = update_log(agg, c3)
    agg = update_log(agg, c4)
    agg = update_log(agg, c5)
    ln_mean, ln_var = finalize_log(agg)
    ref_mean, ref_var = finalize_log(init_log(np.concatenate([c1, c2, c3, c4, c5])))
    assert ln_mean == pytest.approx(ref_mean, rel=0, abs=1e-13)
    assert ln_var == pytest.approx(ref_var, rel=0, abs=1e-13)


def test_real_nan_is_not_masked():
    agg = init_log(np.array([-np.inf, np.nan, -np.inf]))
    assert np.isnan(agg[3])
    ln_mean, ln_var = finalize_log(agg)
    assert np.isnan(ln_mean) and np.isnan(ln_var)


def test_finite_chunks_agree_exactly_with_direct_moments():
    rng = np.random.default_rng(7)
    chunks = [rng.normal(200.0, 2.0, size=15) for _ in range(4)]
    agg = init_log(chunks[0])
    for ch in chunks[1:]:
        agg = update_log(agg, ch)
    ln_mean, ln_var = finalize_log(agg)
    ref_mean, ref_var = finalize_log(init_log(np.concatenate(chunks)))
    assert ln_mean == pytest.approx(ref_mean, rel=0, abs=1e-13)
    assert ln_var == pytest.approx(ref_var, rel=0, abs=1e-13)


def test_mcsampler_gpu_survives_all_neginf_first_chunk():
    """Chunk 1 returns all -inf; chunk 2+ returns a known Gaussian log-integrand."""
    from RIFT.integrators import mcsamplerGPU

    s = mcsamplerGPU.MCSampler()
    lo, hi = -2.0, 2.0
    s.add_parameter(
        "x",
        pdf=np.vectorize(lambda x: 1.0 / (hi - lo)),
        prior_pdf=np.vectorize(lambda x: 1.0 / (hi - lo)),
        left_limit=lo,
        right_limit=hi,
        adaptive_sampling=True,
    )
    calls = {"n": 0}

    def ln_fn(x):
        calls["n"] += 1
        arr = np.asarray(x, dtype=float)
        if calls["n"] == 1:
            return np.full(arr.shape, -np.inf)
        return np.zeros(arr.shape)  # L = 1 everywhere on chunks >= 2

    np.random.seed(11)
    lnZ, lnZ_var, eff_samp, _ = s.integrate_log(
        ln_fn, "x", neff=50, n=200, nmax=1000, save_intg=True, verbose=False
    )
    # Chunk 1 (200 zeros) + chunk 2 (200 ones) => mean = 0.5, eff_samp = 200
    assert calls["n"] >= 2
    assert np.isfinite(float(lnZ))
    assert float(lnZ) == pytest.approx(np.log(0.5), abs=1e-6)
    assert float(eff_samp) == pytest.approx(200.0, rel=1e-5)


def test_mcsampler_portfolio_survives_all_neginf_first_chunk():
    import RIFT.integrators.mcsamplerPortfolio as mcsP
    import RIFT.integrators.mcsamplerAdaptiveVolume as mcsAV
    import RIFT.integrators.mcsamplerEnsemble as mcsGMM

    s = mcsP.MCSampler(portfolio=[mcsAV, mcsGMM])
    lo, hi = -2.0, 2.0
    s.add_parameter(
        "x",
        pdf=np.vectorize(lambda x: 1.0 / (hi - lo)),
        prior_pdf=np.vectorize(lambda x: 1.0 / (hi - lo)),
        left_limit=lo,
        right_limit=hi,
        adaptive_sampling=True,
    )
    s.setup()
    calls = {"n": 0}

    def ln_fn(x):
        calls["n"] += 1
        arr = np.asarray(x, dtype=float)
        if calls["n"] == 1:
            return np.full(arr.shape, -np.inf)
        return np.zeros(arr.shape)

    np.random.seed(13)
    lnZ, lnZ_var, eff_samp, _ = s.integrate_log(
        ln_fn, "x", neff=50, n=200, nmax=1000, save_intg=True, verbose=False
    )
    assert calls["n"] >= 2
    assert np.isfinite(float(lnZ))
    assert float(eff_samp) > 0.0

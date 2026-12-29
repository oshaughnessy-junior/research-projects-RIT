"""Tests for opt-in selective pruning in band-limited time marginalization."""
from __future__ import annotations

import math
from types import SimpleNamespace

import numpy as np
import pytest
from scipy.special import logsumexp

from RIFT.likelihood import time_marginalization_quadrature as tmq
from RIFT.ledger.backends import OPTIONAL_ENGINE_SETTINGS, engine_settings
from RIFT.ledger.backends.cupy_noloop import cupy_settings
from RIFT.ledger.backends import fused_row


def _bandlimited_kappa(npts, deltaT, t_peaks, amps, f_lo=40.0, f_hi=400.0, n_freqs=64):
    """Build exact band-limited complex overlap timeseries below Nyquist."""
    t = np.arange(npts, dtype=np.float64) * float(deltaT)
    freqs = np.linspace(f_lo, f_hi, n_freqs, dtype=np.float64)
    # Sum of cosines centered at each t_peak -> sharp peak of amplitude `amp` at t_peak.
    phases = 2.0 * np.pi * freqs[None, None, :] * (t[None, :, None] - np.asarray(t_peaks)[:, None, None])
    unit = np.mean(np.exp(1j * phases), axis=-1)
    return np.asarray(amps, dtype=np.float64)[:, None] * unit


def _gaussian_lnL(kappa_term, rho_sq):
    # Matched-filter log likelihood: lnL = kappa - 0.5 * rho_sq
    return kappa_term - 0.5 * rho_sq


def test_default_no_pruning_is_bit_identical():
    deltaT = 1.0 / 4096.0
    npts = 256
    t_mid = (npts // 2) * deltaT
    amps = np.array([800.0, 200.0, 100.0, 50.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.3 * deltaT] * len(amps), amps)
    rho_sq = np.broadcast_to(amps[:, None], kappa.shape).copy()

    base = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _gaussian_lnL)
    rep_base = tmq.last_report()
    explicit_none = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL,
        min_refine_lnL=None, refine_floor_delta_lnL=None,
    )
    rep_none = tmq.last_report()

    assert np.array_equal(base, explicit_none)
    assert rep_base["n_pruned_rows"] == 0
    assert rep_none["n_pruned_rows"] == 0


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"min_refine_lnL": 10.0, "refine_floor_delta_lnL": 30.0}, "mutually exclusive"),
        ({"min_refine_lnL": float("nan")}, "finite"),
        ({"min_refine_lnL": float("inf")}, "finite"),
        ({"min_refine_lnL": float("-inf")}, "finite"),
        ({"refine_floor_delta_lnL": 0.0}, "positive"),
        ({"refine_floor_delta_lnL": -10.0}, "positive"),
        ({"refine_floor_delta_lnL": float("nan")}, "positive"),
        ({"refine_floor_delta_lnL": float("inf")}, "positive"),
    ],
)
def test_validation_refuses_invalid_and_conflicting_arguments(kwargs, match):
    deltaT = 1.0 / 4096.0
    kappa = _bandlimited_kappa(64, deltaT, [32 * deltaT], [100.0])
    rho_sq = np.full(kappa.shape, 100.0)
    with pytest.raises(ValueError, match=match):
        tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _gaussian_lnL, **kwargs)


def test_off_peak_rows_pruned_while_near_peak_rows_bit_identical():
    deltaT = 1.0 / 4096.0
    npts = 256
    t_mid = (npts // 2) * deltaT
    # 4 loud near-peak rows (peak lnL = 400..410) + 16 quieter off-peak rows
    # that still need refinement (peak lnL = 80..120, > 280 nats below the peak).
    near_amps = np.array([820.0, 816.0, 810.0, 800.0])
    far_amps = np.linspace(160.0, 240.0, 16)
    amps = np.concatenate([near_amps, far_amps])
    offsets = np.linspace(0.15, 0.45, len(amps)) * deltaT
    kappa = _bandlimited_kappa(npts, deltaT, t_mid + offsets, amps)
    rho_sq = np.broadcast_to(amps[:, None], kappa.shape).copy()

    unpruned = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _gaussian_lnL)
    rep_unpruned = tmq.last_report()
    assert rep_unpruned["n_refined_rows"] == len(amps)
    assert rep_unpruned["n_pruned_rows"] == 0

    pruned_abs = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, min_refine_lnL=350.0,
    )
    rep_abs = tmq.last_report()
    assert rep_abs["n_refined_rows"] == len(near_amps)
    assert rep_abs["n_pruned_rows"] == len(far_amps)
    assert np.array_equal(pruned_abs[:len(near_amps)], unpruned[:len(near_amps)])

    pruned_rel = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, refine_floor_delta_lnL=40.0,
    )
    rep_rel = tmq.last_report()
    assert rep_rel["n_refined_rows"] == len(near_amps)
    assert rep_rel["n_pruned_rows"] == len(far_amps)
    assert np.array_equal(pruned_rel[:len(near_amps)], unpruned[:len(near_amps)])

    # Combined Monte Carlo integral lnZ must match unpruned to machine precision.
    lnZ_unpruned = float(logsumexp(unpruned) - math.log(len(amps)))
    lnZ_pruned = float(logsumexp(pruned_abs) - math.log(len(amps)))
    assert abs(lnZ_pruned - lnZ_unpruned) < 1e-12


def test_midpoint_miss_bound_protects_sharp_offgrid_peak_from_false_pruning():
    """An extremely sharp peak placed halfway between two coarse grid knots reads
    low on the coarse grid; the conservative 0.25 * (deltaT / sigma)**2 bound must
    protect it from being pruned when min_refine_lnL sits between coarse and true peak."""
    deltaT = 1.0 / 4096.0
    npts = 256
    t_half = (npts // 2 + 0.5) * deltaT
    # High-frequency narrow peak so sigma_t << deltaT and midpoint coarse peak reads tens of nats low.
    amp = 8000.0
    kappa = _bandlimited_kappa(npts, deltaT, [t_half], [amp], f_lo=100.0, f_hi=1500.0, n_freqs=96)
    rho_sq = np.full(kappa.shape, amp)
    lnL_coarse = _gaussian_lnL(kappa.real, rho_sq)
    coarse_peak = float(np.max(lnL_coarse))
    true_peak = 0.5 * amp  # 4000.0
    assert true_peak - coarse_peak > 30.0, f"expected large off-grid dip, got {true_peak - coarse_peak}"

    # Place min_refine_lnL strictly ABOVE coarse_peak (would wrongly prune without miss_bound),
    # yet below true_peak.
    threshold = coarse_peak + 0.5 * (true_peak - coarse_peak)
    unpruned = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _gaussian_lnL)
    protected = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, min_refine_lnL=threshold,
    )
    rep = tmq.last_report()
    assert rep["n_pruned_rows"] == 0
    assert rep["n_refined_rows"] == 1
    assert np.array_equal(protected, unpruned)


def test_return_time_draw_with_selective_pruning():
    deltaT = 1.0 / 4096.0
    npts = 256
    t_mid = (npts // 2) * deltaT
    amps = np.array([800.0, 780.0, 180.0, 160.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.25 * deltaT] * 4, amps)
    rho_sq = np.broadcast_to(amps[:, None], kappa.shape).copy()
    u = np.array([[0.3, 0.4], [0.6, 0.2], [0.5, 0.5], [0.2, 0.8]], dtype=np.float64)

    ln_u, t_u, l_u = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, return_time_draw=True, draw_uniforms=u, t0=-0.03,
    )
    ln_p, t_p, l_p = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, return_time_draw=True, draw_uniforms=u, t0=-0.03,
        min_refine_lnL=350.0,
    )
    assert tmq.last_report()["n_pruned_rows"] == 2
    assert np.array_equal(ln_p[:2], ln_u[:2])
    assert np.array_equal(t_p[:2], t_u[:2])
    assert np.array_equal(l_p[:2], l_u[:2])
    assert np.all(np.isfinite(t_p)) and np.all(np.isfinite(l_p))
    assert np.all((t_p >= -0.03) & (t_p <= -0.03 + (npts - 1) * deltaT))


def test_batch_size_invariance_with_min_refine_lnL():
    deltaT = 1.0 / 4096.0
    npts = 256
    t_mid = (npts // 2) * deltaT
    amps = np.array([820.0, 200.0, 810.0, 180.0, 790.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.3 * deltaT] * len(amps), amps)
    rho_sq = np.broadcast_to(amps[:, None], kappa.shape).copy()

    batched = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _gaussian_lnL, min_refine_lnL=350.0,
    )
    singles = np.array([
        float(tmq.time_marginalize_bandlimited(
            kappa[i:i + 1], rho_sq[i:i + 1], deltaT, _gaussian_lnL, min_refine_lnL=350.0,
        )[0])
        for i in range(len(amps))
    ])
    assert np.array_equal(batched, singles)


def test_cupy_settings_bandlimited_prune_nats_validation():
    assert "bandlimited_prune_nats" in OPTIONAL_ENGINE_SETTINGS
    default_cfg = cupy_settings({})
    assert default_cfg["bandlimited_prune_nats"] is None

    ok = engine_settings(
        "cupy-noloop-2dsky",
        {"integrator": "fused", "time_quadrature": "bandlimited", "bandlimited_prune_nats": 40.0},
    )
    assert ok["bandlimited_prune_nats"] == 40.0

    for bad in (
        {"integrator": "fused", "time_quadrature": "bandlimited", "bandlimited_prune_nats": 19.9},
        {"integrator": "fused", "time_quadrature": "bandlimited", "bandlimited_prune_nats": float("nan")},
        {"integrator": "fused", "time_quadrature": "bandlimited", "bandlimited_prune_nats": float("inf")},
        {"integrator": "fused", "time_quadrature": "bandlimited", "bandlimited_prune_nats": True},
        {"integrator": "fused", "time_quadrature": "simpson", "bandlimited_prune_nats": 40.0},
        {"time_quadrature": "bandlimited", "bandlimited_prune_nats": 40.0},
    ):
        with pytest.raises(ValueError, match="bandlimited_prune_nats"):
            cupy_settings(bad)


def test_fused_row_prune_floor_replay_and_version0_unpruned():
    fr_off = SimpleNamespace(_prune_nats=None)
    fr_on = SimpleNamespace(_prune_nats=35.0)
    be = SimpleNamespace(
        _event_cfg={"manual_logarithm_offset": 100.0},
        _version_reference=lambda v: None if v == 0 else 250.0 + 10.0 * v,
    )
    # Disabled -> always None
    assert fused_row._row_prune_floor(be, fr_off, (1, 0, 0)) is None
    # Version 0 has no reference -> unpruned
    assert fused_row._row_prune_floor(be, fr_on, (0, 0, 0)) is None
    # Version >= 1 -> exact deterministic floor independent of batch/tile
    assert fused_row._row_prune_floor(be, fr_on, (1, 0, 0)) == pytest.approx(260.0 + 100.0 - 35.0)
    assert fused_row._row_prune_floor(be, fr_on, (2, 3, 7)) == pytest.approx(270.0 + 100.0 - 35.0)


def test_fused_row_prune_floor_works_without_depth_rule(tmp_path):
    """Selective pruning must not silently become inert when target_depth is unset."""
    import json
    from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend

    shards = tmp_path / "ledger"
    shards.mkdir()
    (shards / "shard-000.jsonl").write_text(
        json.dumps({"v": 1, "s": 0, "i": 0, "status": "OK", "lnL": 180.0}) + "\n"
        + json.dumps({"v": 1, "s": 0, "i": 1, "status": "OK", "lnL": 212.5}) + "\n",
        encoding="utf-8",
    )
    be = CupyNoLoop2DSkyBackend.__new__(CupyNoLoop2DSkyBackend)
    be._run_dir = str(tmp_path)
    be._target_sigma = None
    be._target_depth = None
    be._target_refs = {}
    be._event_cfg = {"manual_logarithm_offset": 50.0}

    assert not be._depth_rule_on()
    assert be._target_reference(2) is None
    assert be._version_reference(1) is None
    assert be._version_reference(2) == pytest.approx(212.5)

    fr_on = SimpleNamespace(_prune_nats=30.0)
    assert fused_row._row_prune_floor(be, fr_on, (1, 0, 0)) is None
    assert fused_row._row_prune_floor(be, fr_on, (2, 0, 0)) == pytest.approx(212.5 + 50.0 - 30.0)

"""Tests for opt-in Bernstein selective pruning in band-limited time marginalization
and the fused resident ledger integrator."""
from __future__ import annotations

import json
import math
from types import SimpleNamespace
import warnings

import numpy as np
import pytest

from RIFT.ledger.backends import OPTIONAL_ENGINE_SETTINGS, engine_settings
from RIFT.ledger.backends import fused_row
from RIFT.ledger.backends._sky_proposal import verify_target_refs
from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend, cupy_settings
from RIFT.likelihood import time_marginalization_quadrature as tmq


def _bandlimited_kappa(npts, deltaT, t_peaks, amplitudes, f_lo=50.0, f_hi=1000.0, n_freq=40):
    t = np.arange(npts, dtype=np.float64) * deltaT
    freqs = np.linspace(f_lo, f_hi, n_freq)
    out = np.empty((len(t_peaks), npts), dtype=np.complex128)
    for r, (tp, amp) in enumerate(zip(t_peaks, amplitudes)):
        out[r] = amp * np.mean(np.exp(2j * np.pi * freqs[:, None] * (t[None, :] - tp)), axis=0)
    return out


def _linear_lnL(kappa_term, rho_sq):
    return kappa_term - 0.5 * rho_sq


def _dist_like_lnL(kappa_term, rho_sq):
    """Distance-marginalized-like quadratic likelihood floored at kappa <= 0."""
    pos = np.maximum(kappa_term, 0.0)
    return np.where(kappa_term > 0.0, 0.5 * (pos ** 2) / rho_sq - 29.0, -29.0)


def test_default_no_pruning_is_bit_identical():
    npts, deltaT = 614, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    amps = np.array([800.0, 400.0, 120.0, 50.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.37 * deltaT] * len(amps), amps)
    rho_sq = np.broadcast_to(amps[:, None], kappa.shape).copy()

    ref = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _linear_lnL)
    rep_ref = tmq.last_report()
    got = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _linear_lnL, min_refine_lnL=None
    )
    rep_got = tmq.last_report()

    assert np.array_equal(ref, got)
    assert rep_ref["n_pruned_rows"] == 0
    assert rep_got["n_pruned_rows"] == 0


@pytest.mark.parametrize("bad_val", [float("nan"), float("inf"), float("-inf"), True, False])
def test_validation_refuses_invalid_min_refine_lnL(bad_val):
    npts, deltaT = 64, 1.0 / 4096.0
    kappa = np.ones((1, npts), dtype=np.complex128)
    rho_sq = np.ones((1, npts), dtype=np.float64)
    with pytest.raises(ValueError, match="min_refine_lnL"):
        tmq.time_marginalize_bandlimited(
            kappa, rho_sq, deltaT, _linear_lnL, min_refine_lnL=bad_val
        )


@pytest.mark.parametrize("phase_marg", [False, True])
def test_off_peak_rows_pruned_while_near_peak_rows_bit_identical(phase_marg):
    npts, deltaT = 614, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    # Row 0: strong peak (SNR~40, lnL~771); Rows 1-3: cold off-peak draws
    rhos = np.array([40.0, 12.0, 10.0, 8.0])
    rho_sq = np.broadcast_to((rhos ** 2)[:, None], (len(rhos), npts)).copy()
    kappa = _bandlimited_kappa(
        npts, deltaT, [t_mid + 0.35 * deltaT] * len(rhos), rhos ** 2
    )

    ref = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL, phase_marginalization=phase_marg
    )
    rep_ref = tmq.last_report()
    assert rep_ref["n_refined_rows"] == len(rhos)

    # Threshold 40 nats below the peak row's integrated lnI
    thr = float(ref[0]) - 40.0
    got = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL,
        phase_marginalization=phase_marg, min_refine_lnL=thr,
    )
    rep_got = tmq.last_report()

    # Peak row is bit-identical; cold rows are pruned cleanly
    assert got[0] == ref[0]
    assert rep_got["n_pruned_rows"] >= 2
    assert rep_got["n_refined_rows"] + rep_got["n_pruned_rows"] == rep_ref["n_refined_rows"]

    # Integrated Z error is negligible (<< 1e-10 nats)
    lnZ_ref = float(np.log(np.mean(np.exp(ref - np.max(ref)))) + np.max(ref))
    lnZ_got = float(np.log(np.mean(np.exp(got - np.max(got)))) + np.max(got))
    assert abs(lnZ_got - lnZ_ref) < 1e-10


def test_adversarial_midpoint_dist_lut_peak_is_never_falsely_pruned():
    """Adversarial Counterexample 1: quadratic distance-like likelihood floored
    at kappa <= 0, srate=2048 Hz, f in [40, 800] Hz, SNR=25 at midpoint.
    A coarse-curvature bound falsely pruned this by -179 nats; the Bernstein
    reflected bound protects it completely."""
    srate, npts = 2048.0, 307
    deltaT = 1.0 / srate
    t_mid = (npts // 2 + 0.5) * deltaT
    rho_sq_val = 625.0  # SNR = 25
    kappa = _bandlimited_kappa(
        npts, deltaT, [t_mid], [rho_sq_val], f_lo=40.0, f_hi=800.0, n_freq=100
    )
    rho_sq = np.full((1, npts), rho_sq_val)

    unpruned = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _dist_like_lnL)
    pruned_call = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL, min_refine_lnL=float(unpruned[0]) - 20.0
    )
    rep = tmq.last_report()
    assert rep["n_pruned_rows"] == 0
    assert rep["n_refined_rows"] == 1
    assert pruned_call[0] == unpruned[0]


def test_adversarial_high_freq_linear_wavepacket_is_never_falsely_pruned():
    """Adversarial Counterexample 2: smooth Gaussian-weighted band-limited
    wavepacket centred at f0=1300 Hz (< fNyq=2048 Hz) at midpoint.  A coarse-
    curvature bound falsely pruned this by -910 nats; Bernstein protects it."""
    srate, npts = 4096.0, 614
    deltaT = 1.0 / srate
    t = np.arange(npts, dtype=np.float64) * deltaT
    t0 = (npts // 2 + 0.5) * deltaT
    f = np.linspace(900.0, 1700.0, 81)
    w = np.exp(-0.5 * ((f - 1300.0) / 400.0) ** 2)
    w /= w.sum()
    kappa = (2000.0 * np.sum(w[:, None] * np.exp(2j * np.pi * f[:, None] * (t[None, :] - t0)), axis=0))[None, :]
    rho_sq = np.full((1, npts), 2000.0)

    unpruned = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _linear_lnL)
    pruned_call = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _linear_lnL, min_refine_lnL=float(unpruned[0]) - 20.0
    )
    rep = tmq.last_report()
    assert rep["n_pruned_rows"] == 0
    assert rep["n_refined_rows"] == 1
    assert pruned_call[0] == unpruned[0]


def test_all_neginf_row_in_batch_emits_no_runtime_warning():
    """Production batches routinely contain all -inf rows (outside distance LUT).
    Selective pruning must not emit RuntimeWarning: invalid value in add."""
    npts, deltaT = 307, 1.0 / 2048.0
    t_mid = (npts // 2 + 0.3) * deltaT
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid, t_mid, t_mid], [1600.0, 100.0, 100.0])
    rho_sq = np.array([[1600.0], [100.0], [100.0]]) * np.ones((1, npts))
    lnL_coarse = _dist_like_lnL(kappa.real, rho_sq)
    lnL_coarse[2, :] = -np.inf  # outside distance LUT

    with warnings.catch_warnings():
        warnings.filterwarnings("error", message=".*invalid value.*", category=RuntimeWarning)
        warnings.filterwarnings("error", message=".*overflow.*", category=RuntimeWarning)
        out = tmq.time_marginalize_bandlimited(
            kappa, rho_sq, deltaT, _dist_like_lnL,
            lnL_coarse=lnL_coarse, min_refine_lnL=600.0,
        )
    assert np.isfinite(out[0])
    assert out[2] == -np.inf


def test_non_monotone_callback_guard_prevents_false_pruning():
    """If a non-monotone callback returns lnL_upper < max_t(lnL_coarse), the
    row must not be pruned."""
    npts, deltaT = 307, 1.0 / 2048.0
    t_mid = (npts // 2 + 0.25) * deltaT
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid], [900.0])
    rho_sq = np.full((1, npts), 900.0)

    def _non_monotone(k, r):
        # Decreasing for large k (> 1000) so k_upper evaluates LOWER than coarse peak
        return np.where(k > 950.0, -1000.0, k - 0.5 * r)

    unpruned = tmq.time_marginalize_bandlimited(kappa, rho_sq, deltaT, _non_monotone)
    guarded = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _non_monotone, min_refine_lnL=1e6
    )
    assert tmq.last_report()["n_pruned_rows"] == 0
    assert guarded[0] == unpruned[0]


def test_pathological_row_above_upsample_max_still_raises():
    """Selective pruning must never silence the UPSAMPLE_FACTOR_MAX fail-closed guard."""
    npts, deltaT = 128, 1.0 / 4096.0
    kappa = np.zeros((1, npts), dtype=np.complex128)
    kappa[0, 64] = 1e9  # extreme spike -> sigma tiny -> factor > UPSAMPLE_FACTOR_MAX
    rho_sq = np.full((1, npts), 1e9)
    with pytest.raises(RuntimeError, match="UPSAMPLE_FACTOR_MAX"):
        tmq.time_marginalize_bandlimited(
            kappa, rho_sq, deltaT, _linear_lnL, min_refine_lnL=1e12
        )


def test_return_time_draw_with_selective_pruning():
    npts, deltaT = 614, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    rhos = np.array([40.0, 10.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.25 * deltaT] * 2, rhos ** 2)
    rho_sq = np.broadcast_to((rhos ** 2)[:, None], kappa.shape).copy()
    uniforms = np.array([[0.3, 0.7], [0.4, 0.6]])

    ref_lnL, ref_t, ref_at = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL,
        return_time_draw=True, draw_uniforms=uniforms, t0=-0.05,
    )
    got_lnL, got_t, got_at = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL,
        return_time_draw=True, draw_uniforms=uniforms, t0=-0.05,
        min_refine_lnL=float(ref_lnL[0]) - 40.0,
    )
    assert tmq.last_report()["n_pruned_rows"] == 1
    assert got_lnL[0] == ref_lnL[0]
    assert got_t[0] == ref_t[0]
    assert got_at[0] == ref_at[0]
    assert np.isfinite(got_t[1]) and -0.05 <= got_t[1] <= -0.05 + (npts - 1) * deltaT
    assert np.isfinite(got_at[1])


def test_batch_size_invariance_with_min_refine_lnL():
    npts, deltaT = 614, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    rhos = np.array([40.0, 11.0, 38.0, 9.0, 36.0])
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid + 0.3 * deltaT] * len(rhos), rhos ** 2)
    rho_sq = np.broadcast_to((rhos ** 2)[:, None], kappa.shape).copy()

    batched = tmq.time_marginalize_bandlimited(
        kappa, rho_sq, deltaT, _dist_like_lnL, min_refine_lnL=600.0,
    )
    singles = np.array([
        float(tmq.time_marginalize_bandlimited(
            kappa[i:i + 1], rho_sq[i:i + 1], deltaT, _dist_like_lnL, min_refine_lnL=600.0,
        )[0])
        for i in range(len(rhos))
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


def test_fused_row_prune_floor_headroom_and_first_version_unpruned(tmp_path):
    """Selective pruning must activate independently of target_depth, account
    for sky defensive w_prior headroom, fail safe on invalid w_prior, and leave
    version 1 (no earlier OK rows) unpruned."""
    shards = tmp_path / "ledger"
    shards.mkdir()
    (shards / "shard-000.jsonl").write_text(
        json.dumps({"v": 1, "s": 0, "i": 0, "status": "OK", "lnL": 180.0}) + "\n"
        + json.dumps({"v": 1, "s": 0, "i": 1, "status": "OK", "lnL": 212.5}) + "\n",
        encoding="utf-8",
    )
    be = CupyNoLoop2DSkyBackend()
    be._run_dir = str(tmp_path)
    be._target_sigma = None
    be._target_depth = None
    assert not be._uses_version_ref()
    be._fused = SimpleNamespace(_prune_nats=None, _angle_proposal=None)
    assert not be._uses_version_ref()
    be._fused._prune_nats = 30.0
    be._target_refs = {}
    be._event_cfg = {"manual_logarithm_offset": 50.0}
    be._sky_prop = SimpleNamespace(w_prior=0.05)

    assert not be._depth_rule_on()
    assert be._uses_version_ref()
    assert be._target_reference(2) is None
    assert be._version_reference(1) is None
    assert be._version_reference(2) == pytest.approx(212.5)

    fr_off = SimpleNamespace(_prune_nats=None)
    fr_on = be._fused
    assert fused_row._row_prune_floor(be, fr_off, (2, 0, 0)) is None
    assert fused_row._row_prune_floor(be, fr_on, (1, 0, 0)) is None
    expected_floor = 212.5 + 50.0 - 30.0 - (-math.log(0.05))
    assert fused_row._row_prune_floor(be, fr_on, (2, 0, 0)) == pytest.approx(expected_floor)

    # Non-positive defensive w_prior fails safe to unpruned
    be._sky_prop = SimpleNamespace(w_prior=0.0)
    assert fused_row._row_prune_floor(be, fr_on, (2, 0, 0)) is None


def test_verify_target_refs_require_all_audits_pruning_runs():
    """rift-run verify passes require_all=True when bandlimited_prune_nats is set,
    catching both missing and stale target_ref on OK rows."""
    good_rows = {
        (1, 0, 0): {"status": "OK", "lnL": 100.0, "target_ref": None},
        (2, 0, 0): {"status": "OK", "lnL": 110.0, "target_ref": 100.0},
    }
    assert verify_target_refs(good_rows, require_all=True)["ok"] is True

    missing_ref = {
        (1, 0, 0): {"status": "OK", "lnL": 100.0, "target_ref": None},
        (2, 0, 0): {"status": "OK", "lnL": 110.0},  # missing target_ref
    }
    assert verify_target_refs(missing_ref, require_all=True)["ok"] is False

    stale_ref = {
        (1, 0, 0): {"status": "OK", "lnL": 100.0, "target_ref": None},
        (2, 0, 0): {"status": "OK", "lnL": 110.0, "target_ref": 95.0},
    }
    assert verify_target_refs(stale_ref, require_all=True)["ok"] is False


def test_fused_rows_validation_and_floor_propagation():
    """FusedRows.__init__, begin(), and evaluate() fail closed on invalid
    pruning arguments or mismatched min_refine_lnLs length, and propagate
    per-row floors cleanly across >4-row splitting and finish() extensions."""
    fr = fused_row.FusedRows.__new__(fused_row.FusedRows)
    fr._bandlimited = True
    fr._deltaT = 1.0 / 4096.0
    fr.detectors = ("H1",)
    fr.xp = np

    # Fail-closed init checks
    with pytest.raises(ValueError, match="bandlimited=True"):
        fused_row.FusedRows.__init__(
            fused_row.FusedRows.__new__(fused_row.FusedRows),
            None, (), {}, {}, None, 0.0, 0.0, np.zeros(2), 1.0, 1.0, np.ones(2),
            1.0, 1, bandlimited=False, bandlimited_prune_nats=30.0,
        )
    with pytest.raises(ValueError, match="bandlimited_prune_nats"):
        fused_row.FusedRows.__init__(
            fused_row.FusedRows.__new__(fused_row.FusedRows),
            None, (), {}, {}, None, 0.0, 0.0, np.zeros(2), 1.0, 1.0, np.ones(2),
            1.0, 1, bandlimited=True, bandlimited_prune_nats=10.0,
        )

    # Mismatched min_refine_lnLs length raises in begin()
    pk = {"H1": (np.zeros((1, 4)), np.zeros((1, 1)), np.zeros((1, 1)), 0.0, [(2, 2)])}
    with pytest.raises(ValueError, match="min_refine_lnLs length"):
        fr.begin([pk, pk], [1, 2], 4, min_refine_lnLs=[100.0])

    # >4-row batch splitting preserves exact per-row floors into state and finish()
    seen_calls = []
    fr.upload = lambda packs: {"nrow": len(packs), "dt": np.zeros((len(packs), 1)),
                               "Q": np.zeros((len(packs), 1)), "U": np.zeros((len(packs), 1)),
                               "V": np.zeros((len(packs), 1))}

    def _fake_eval(up, seeds, i0, n, min_refine_lnLs=None, **_kw):
        seen_calls.append((up["nrow"], list(seeds), i0, n, list(min_refine_lnLs) if min_refine_lnLs else None))
        return np.zeros((up["nrow"], n)), np.zeros((up["nrow"], n)), np.zeros((up["nrow"] * n, 5))

    fr.evaluate = _fake_eval
    packs = [pk] * 5
    seeds = [10, 20, 30, 40, 50]
    floors = [101.0, 102.0, 103.0, 104.0, 105.0]
    states = fr.begin(packs, seeds, 8, min_refine_lnLs=floors)
    assert len(states) == 5
    assert [s["min_refine_lnL"] for s in states] == floors
    assert seen_calls[0][4] == [101.0, 102.0, 103.0, 104.0]
    assert seen_calls[1][4] == [105.0]

    # finish() extension passes the row's own floor to evaluate()
    seen_calls.clear()
    fr.finish(states[4], 16, 8)
    assert seen_calls == [(1, [50], 8, 8, [105.0])]

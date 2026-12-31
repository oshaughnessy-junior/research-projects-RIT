"""Tests for fused integrator peak-local time quadrature and shared Bernstein pruning.

Covers:
1. ``time_marginalize_peak_local(..., min_refine_lnL=...)`` Bernstein pre-screen,
   zero false pruning on hot/midpoint peaks, ``return_peaks`` contract, batch-size
   invariance, validation, and fail-closed over-ceiling enforcement.
2. ``FusedRows(..., time_quadrature="peak-local")`` parity against NoLoop tiled
   ``peak-local`` and ``bandlimited`` on high-SNR rows where the peak-local branch
   genuinely executes (``n_peak_local_rows > 0``), plus ``pregrid=2`` / long window
   and ``kappa_rho`` bit-identity.
3. Multi-row replay invariance across the 4-row adaptive batch boundary and
   ``BANDLIMITED_DRAWS`` subdivision under ``target_sigma``.
4. End-to-end ``fused`` + ``peak-local`` + ``bandlimited_prune_nats`` accuracy,
   pruning activity, replay invariance, version-1 unpruned behavior, and
   ``rift-run`` / ``cupy_settings`` validation.
"""
import importlib.machinery
import importlib.util
import json
import math
import os
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

lal = pytest.importorskip("lal")

import test_fused_row as F
import RIFT.likelihood.factored_likelihood as fl
from RIFT.likelihood import time_marginalization_peak_local as tmpl
from RIFT.likelihood import time_marginalization_quadrature as tmq
from RIFT.ledger.backends import cupy_noloop, engine_settings, fused_row
from RIFT.ledger.backends._sky_proposal import verify_target_refs

world = F.world


def _bandlimited_kappa(npts, deltaT, t_peaks, amps, f_carrier=180.0, width=0.0018):
    """Band-limited complex correlation rows with sharp narrow peaks."""
    t = np.arange(npts, dtype=np.float64) * deltaT
    rows = []
    for t0, amp in zip(t_peaks, amps):
        env = np.exp(-0.5 * ((t - t0) / width) ** 2)
        raw = amp * env * np.exp(2j * np.pi * f_carrier * (t - t0))
        spec = np.fft.fft(raw)
        freqs = np.fft.fftfreq(npts, d=deltaT)
        spec[np.abs(freqs) > 0.42 / deltaT] = 0.0
        rows.append(np.fft.ifft(spec))
    return np.asarray(rows, dtype=np.complex128)


def _dist_like_lnL(k_real, rho_sq):
    """Monotone, convex distance-like log-likelihood proxy matching RIFT scaling."""
    k = np.asarray(k_real, dtype=np.float64)
    r = np.asarray(rho_sq, dtype=np.float64)
    snr = np.maximum(k, 0.0) / np.sqrt(np.maximum(r, 1e-12))
    return 0.5 * snr * snr - 3.0 * np.log1p(snr)


def _fused_peak_local(world, interp="sinc", pregrid=1, half=0.05, rows_per_call=1,
                      bandlimited_prune_nats=None):
    cfg, lut = dict(world[0], time_interp=interp), world[1]
    tv = fl.marginalization_time_grid(half, 1.0 / F.SRATE, xpy=np)
    w = fl._simps_weights(fl.time_quadrature_rule("simpson", np), len(tv), 1.0 / F.SRATE, np)
    fr = fused_row.FusedRows(
        F._kernels(), F.DETS, {d: fl._detector_geometry(d, np) for d in F.DETS}, cfg, lut,
        F.TREF, lal.GreenwichMeanSiderealTime(F.TREF), tv, 1.0 / F.SRATE,
        1.0 / F.SRATE / pregrid, w, fl.distMpcRef, fl.SINC_HALFWIDTH_DEFAULT,
        rows_per_call=rows_per_call, time_quadrature="peak-local",
        bandlimited_prune_nats=bandlimited_prune_nats,
    )
    prop = F._prop()
    fr.set_sky(prop, prop.R, prop.gmst)
    return fr


def _high_snr_packed(seed, scale=10.0, n_time=400):
    """High-SNR packed point whose time peaks are sharp enough to trigger peak-local."""
    pk = F._packed(seed, n_time=n_time)
    return {d: (scale * v[0], *v[1:]) for d, v in pk.items()}


def _load_rift_run_module():
    script = Path(fused_row.__file__).resolve().parents[3] / "bin" / "rift-run"
    loader = importlib.machinery.SourceFileLoader("rift_run_cli_fused_pl", str(script))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def test_peak_local_min_refine_lnL_prunes_cold_preserves_hot_and_peaks():
    """Bernstein pre-screen inside time_marginalize_peak_local skips refinement only
    on provably cold rows, leaves hot (including midpoint-crested) peak-local rows
    bit-identical, preserves return_peaks, and is batch-size invariant."""
    npts, deltaT = 614, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    # Row 0: hot sharp peak on grid; Row 1: hot sharp peak midway between coarse samples;
    # Row 2 & 3: cold sharp peaks (well below threshold); Row 4: very weak resolved row.
    rhos = np.array([180.0, 175.0, 22.0, 18.0, 1.5])
    t_peaks = [
        t_mid,
        t_mid + 0.5 * deltaT,
        t_mid + 0.35 * deltaT,
        t_mid - 0.45 * deltaT,
        t_mid + 0.1 * deltaT,
    ]
    kappa = _bandlimited_kappa(npts, deltaT, t_peaks, rhos ** 2, f_carrier=420.0, width=0.0012)
    rho_sq = np.broadcast_to((rhos ** 2)[:, None], kappa.shape).copy()

    unpruned, peaks_unpruned = tmpl.time_marginalize_peak_local(
        kappa, rho_sq, deltaT, _dist_like_lnL, return_peaks=True,
    )
    rep_unpruned = tmpl.last_report()
    assert rep_unpruned["n_pruned_rows"] == 0
    assert rep_unpruned["n_peak_local_rows"] >= 2

    # Explicitly passing None must match default bit-for-bit.
    unpruned_explicit = tmpl.time_marginalize_peak_local(
        kappa, rho_sq, deltaT, _dist_like_lnL, min_refine_lnL=None,
    )
    assert np.array_equal(unpruned, unpruned_explicit)

    # Threshold sits far above the cold rows (~240 nats) and far below the hot rows (~15k nats).
    thresh = 5000.0
    pruned_out, peaks_pruned = tmpl.time_marginalize_peak_local(
        kappa, rho_sq, deltaT, _dist_like_lnL, return_peaks=True, min_refine_lnL=thresh,
    )
    rep_pruned = tmpl.last_report()
    assert rep_pruned["n_pruned_rows"] == 2
    assert rep_pruned["n_peak_local_rows"] == 2

    # Hot rows (0 and 1, including midpoint crest) and resolved row (4) are preserved
    # identically here (cold rows 2 and 3 fall back before localise_peaks in both calls,
    # and peak tuples are compared with np.array_equal to support multi-peak rows).
    for idx in (0, 1, 4):
        assert pruned_out[idx] == unpruned[idx], idx
        if peaks_unpruned[idx] is None:
            assert peaks_pruned[idx] is None
        else:
            assert len(peaks_pruned[idx]) == len(peaks_unpruned[idx])
            for a, b in zip(peaks_pruned[idx], peaks_unpruned[idx]):
                assert np.array_equal(a, b)

    # Cold rows (2 and 3) are genuinely pruned: returned coarse Simpson, peaks=None,
    # and true unpruned lnI is strictly below threshold (zero false pruning).
    lnL_coarse = _dist_like_lnL(kappa.real, rho_sq)
    coarse_simps = tmpl._log_simps_rows(lnL_coarse, deltaT, fl.time_quadrature_rule("simpson", np), xpy=np)
    for idx in (2, 3):
        assert peaks_pruned[idx] is None
        assert pruned_out[idx] == coarse_simps[idx]
        assert unpruned[idx] < thresh

    # Batch-size invariance: pruned and unrefined rows are bit-identical, and hot
    # peak-local rows match row-by-row calls to roundoff (<= 1e-14 relative,
    # matching unpruned bucket padding).
    singles = np.array([
        float(tmpl.time_marginalize_peak_local(
            kappa[i:i + 1], rho_sq[i:i + 1], deltaT, _dist_like_lnL, min_refine_lnL=thresh,
        )[0])
        for i in range(len(rhos))
    ])
    assert np.array_equal(pruned_out[2:], singles[2:])
    np.testing.assert_allclose(pruned_out, singles, rtol=1e-14, atol=1e-11)


def test_peak_local_min_refine_lnL_validation_and_ceiling_fail_closed():
    """Invalid min_refine_lnL raises ValueError; rows exceeding UPSAMPLE_FACTOR_MAX
    are never pruned and still raise RuntimeError via the dense backstop."""
    npts, deltaT = 256, 1.0 / 4096.0
    t_mid = (npts // 2) * deltaT
    kappa = _bandlimited_kappa(npts, deltaT, [t_mid], [100.0])
    rho_sq = np.full_like(kappa.real, 100.0)

    for bad in (True, False, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="min_refine_lnL"):
            tmpl.time_marginalize_peak_local(
                kappa, rho_sq, deltaT, _dist_like_lnL, min_refine_lnL=bad,
            )

    # Pathological peak sharper than UPSAMPLE_FACTOR_MAX must still raise even with a
    # huge pruning floor.
    rho_extreme = np.array([1.0e5])
    kappa_ext = _bandlimited_kappa(npts, deltaT, [t_mid], rho_extreme ** 2, f_carrier=900.0, width=0.0008)
    rho_sq_ext = np.broadcast_to((rho_extreme ** 2)[:, None], kappa_ext.shape).copy()
    with pytest.raises(RuntimeError, match="UPSAMPLE_FACTOR_MAX"):
        tmpl.time_marginalize_peak_local(
            kappa_ext, rho_sq_ext, deltaT, _dist_like_lnL, min_refine_lnL=1.0e12,
        )


def test_fused_peak_local_matches_noloop_and_exercises_peak_local_path(world):
    """Fused peak-local agrees with NoLoop tiled peak-local to < 1e-9 nat and with
    bandlimited to < 1e-4 nat on high-SNR rows where peak-local actually fires,
    covering both sinc and pregrid=2 long-window cubic stencils plus kappa_rho."""
    pk = _high_snr_packed(7, scale=12.0)
    ang = F._angles(256, 19)

    be_coarse = F._tiled(world, "sinc")
    coarse = F._tiled_lnL(be_coarse, pk, ang)

    be_bl = F._tiled(world, "sinc")
    be_bl._time_quadrature = "bandlimited"
    want_bl = F._tiled_lnL(be_bl, pk, ang)

    be_pl = F._tiled(world, "sinc")
    be_pl._time_quadrature = "peak-local"
    want_pl = F._tiled_lnL(be_pl, pk, ang)

    fr = _fused_peak_local(world, interp="sinc")
    got = F._given(fr, pk, ang)
    rep = tmpl.last_report()
    assert rep["n_peak_local_rows"] > 0, f"expected peak-local branch to fire, got {rep}"

    fin = np.isfinite(want_pl)
    assert fin.sum() > 200
    assert np.max(np.abs(want_pl[fin] - coarse[fin])) > 1e-2
    assert np.array_equal(fin, np.isfinite(got))
    np.testing.assert_allclose(got[fin], want_pl[fin], rtol=0, atol=1e-9)
    np.testing.assert_allclose(got[fin], want_bl[fin], rtol=0, atol=1e-4)

    # Long zero-extended window with Q pregrid=2 cubic stencil and kappa_rho parity.
    fine = {
        d: (np.ascontiguousarray(fl.build_reflected_q_pregrid(v[0].T, factor=2, xpy=np)[0].T), *v[1:])
        for d, v in pk.items()
    }
    ang_small = F._angles(48, 23)
    be_fine = F._tiled(world, "cubic", 2, half=0.32)
    be_fine._time_quadrature = "peak-local"
    want_fine = F._tiled_lnL(be_fine, fine, ang_small)
    fr_fine = _fused_peak_local(world, interp="cubic", pregrid=2, half=0.32)
    got_fine = F._given(fr_fine, fine, ang_small)
    fin2 = np.isfinite(want_fine)
    assert np.array_equal(fin2, np.isfinite(got_fine))
    np.testing.assert_allclose(got_fine[fin2], want_fine[fin2], rtol=0, atol=1e-9)

    fixed = F._fused(world, "cubic", 2, half=0.32)
    slots = dict(zip(("ra", "dec", "phiorb", "incl", "psi"), ang_small.T))
    for x, y in zip(
        fr_fine.kappa_rho(fr_fine.upload([fine]), [slots]),
        fixed.kappa_rho(fixed.upload([fine]), [slots]),
    ):
        np.testing.assert_array_equal(fr_fine.k.host(x), fixed.k.host(y))


def test_fused_peak_local_replay_and_target_sigma_subdivision(world, monkeypatch):
    """Peak-local fused rows replay bit-identically across the 4-row batch boundary
    and reversed order, and respect BANDLIMITED_DRAWS subdivision under target_sigma."""
    fr = _fused_peak_local(world, interp="sinc", rows_per_call=5)
    packs = [_high_snr_packed(i, scale=8.0) for i in range(5)]
    seeds = list(range(31, 36))
    alone = [F._rows(fr, [pk], [seed], 129)[0] for pk, seed in zip(packs, seeds)]
    assert F._rows(fr, packs, seeds, 129) == alone
    assert F._rows(fr, packs[::-1], seeds[::-1], 129) == alone[::-1]

    # Subdivision test with monkeypatched BANDLIMITED_DRAWS
    fr_sub = _fused_peak_local(world, interp="sinc")
    pk = packs[0]
    tile = 129
    orig_eval = fr_sub.evaluate
    calls = []

    def record(up, s, i0, n, **kwargs):
        calls.append((i0, n))
        return orig_eval(up, s, i0, n, **kwargs)

    monkeypatch.setattr(fr_sub, "evaluate", record)
    monkeypatch.setattr(fused_row, "BANDLIMITED_DRAWS", 64)
    state = fr_sub.begin([pk], [41], tile)[0]
    got = fr_sub.finish(state, 3 * tile, tile, stop=lambda sw, sw2, m, n: n == 2 * tile)
    assert calls == [(0, 64), (64, 64), (128, 1), (129, 64), (193, 64), (257, 1)]
    expected = F._rows(fr_sub, [pk], [41], 2 * tile, tile)[0]
    np.testing.assert_allclose(got, expected, rtol=1e-12, atol=1e-12)


def test_fused_peak_local_selective_pruning_end_to_end(world, tmp_path, monkeypatch):
    """End-to-end fused + peak-local + bandlimited_prune_nats prunes cold draws,
    preserves hot peak-local ln Z accurately, replays bit-identically across batch
    sizes, leaves version 1 unpruned, and enforces verify_target_refs(require_all=True)."""
    pk_hot = _high_snr_packed(5, scale=12.0)
    pk_mid = _high_snr_packed(6, scale=4.0)
    pk_cold = _high_snr_packed(7, scale=1.5)
    packs = [pk_hot, pk_mid, pk_cold, pk_hot, pk_cold]
    seeds = [101, 102, 103, 104, 105]

    fr_unpruned = _fused_peak_local(world, interp="sinc", rows_per_call=5)
    fr_pruned = _fused_peak_local(world, interp="sinc", rows_per_call=5, bandlimited_prune_nats=25.0)

    # First evaluate unpruned to obtain the true hot row ln Z as our reference.
    ref_hot = F._rows(fr_unpruned, [pk_hot], [101], 256)[0]
    ref_lnZ = float(ref_hot[0])
    # Per-row floor mimics target_reference(v) - prune_nats - max_lpq.
    max_lpq = -math.log(F._prop().w_prior)
    floor = ref_lnZ - 25.0 - max_lpq

    # Track peak-local and pruned counts across all rows.
    orig_pl = tmpl.time_marginalize_peak_local
    totals = {"peak_local": 0, "pruned": 0}

    def spy_pl(*args, **kwargs):
        res = orig_pl(*args, **kwargs)
        rep = tmpl.last_report()
        totals["peak_local"] += rep["n_peak_local_rows"]
        totals["pruned"] += rep["n_pruned_rows"]
        return res

    monkeypatch.setattr(tmpl, "time_marginalize_peak_local", spy_pl)

    floors = [floor] * len(packs)
    st_batch = fr_pruned.begin(packs, seeds, 256, min_refine_lnLs=floors)
    out_batch = [fr_pruned.finish(st, 256, 256) for st in st_batch]
    assert totals["peak_local"] > 0, totals
    assert totals["pruned"] > 0, totals

    # Hot row ln Z with pruning matches unpruned within tight tolerance.
    assert abs(out_batch[0][0] - ref_lnZ) < 1e-6

    # Replay invariance: 5-row batch == 1-row calls == reversed order.
    alone = [
        fr_pruned.finish(fr_pruned.begin([pk], [sd], 256, min_refine_lnLs=[flr])[0], 256, 256)
        for pk, sd, flr in zip(packs, seeds, floors)
    ]
    assert out_batch == alone
    st_rev = fr_pruned.begin(packs[::-1], seeds[::-1], 256, min_refine_lnLs=floors[::-1])
    out_rev = [fr_pruned.finish(st, 256, 256) for st in st_rev]
    assert out_rev == alone[::-1]

    # Backend wiring: for_backend carries peak-local + bandlimited_prune_nats,
    # version 1 is unpruned, version 2 computes floor with w_prior headroom, and
    # verify_target_refs(require_all=True) checks every OK row.
    kernels = F._kernels()
    monkeypatch.setattr(fused_row, "CudaKernels", lambda _cp: kernels)
    be = F._tiled(world, "sinc")
    be._time_quadrature = "peak-local"
    be._run_dir = str(tmp_path)
    be._target_sigma = None
    be._target_depth = None
    be._target_refs = {}
    be._sky_prop = SimpleNamespace(w_prior=0.05)
    be._event_cfg = dict(be._event_cfg, manual_logarithm_offset=40.0)
    shards = tmp_path / "ledger"
    shards.mkdir()
    (shards / "shard-000.jsonl").write_text(
        json.dumps({"v": 1, "s": 0, "i": 0, "status": "OK", "lnL": 300.0}) + "\n",
        encoding="utf-8",
    )
    be._fused = fused_row.for_backend(be, world[1], 1, bandlimited_prune_nats=25.0)
    assert be._fused._time_quadrature == "peak-local"
    assert be._fused._prune_nats == 25.0
    assert be._uses_version_ref() is True
    assert fused_row._row_prune_floor(be, be._fused, (1, 0, 0)) is None
    expected_floor = 300.0 + 40.0 - 25.0 - (-math.log(0.05))
    assert fused_row._row_prune_floor(be, be._fused, (2, 0, 0)) == pytest.approx(expected_floor)

    fr_ridge = fused_row.for_backend(
        be, world[1], 1, bandlimited_prune_nats=25.0, angle_proposal="ridge"
    )
    assert fr_ridge._time_quadrature == "peak-local"
    assert fused_row._row_prune_floor(be, fr_ridge, (2, 0, 0)) == pytest.approx(
        expected_floor - (-math.log(fused_row.ANGLE_UNIFORM))
    )

    rows_ok = {
        (1, 0, 0): {"status": "OK", "lnL": 300.0, "target_ref": None},
        (2, 0, 0): {"status": "OK", "lnL": 305.0, "target_ref": 300.0},
    }
    assert verify_target_refs(rows_ok, require_all=True)["ok"] is True


def test_fused_peak_local_settings_validation_and_cli(monkeypatch):
    """cupy_settings, FusedRows.__init__, and bin/rift-run accept fused peak-local
    with and without bandlimited_prune_nats and fail closed on invalid combinations."""
    ok_plain = engine_settings(
        "cupy-noloop-2dsky",
        {"integrator": "fused", "time_quadrature": "peak-local"},
    )
    assert ok_plain["integrator"] == "fused"
    assert ok_plain["time_quadrature"] == "peak-local"
    assert ok_plain["bandlimited_prune_nats"] is None

    ok_pruned = engine_settings(
        "cupy-noloop-2dsky",
        {"integrator": "fused", "time_quadrature": "peak-local", "bandlimited_prune_nats": 30.0},
    )
    assert ok_pruned["bandlimited_prune_nats"] == 30.0

    for bad in (
        {"time_quadrature": "peak-local", "bandlimited_prune_nats": 30.0},
        {"integrator": "fused", "time_quadrature": "peak-local", "bandlimited_prune_nats": 19.5},
        {"integrator": "fused", "time_quadrature": "peak-local", "bandlimited_prune_nats": True},
        {"integrator": "fused", "time_quadrature": "trapezoid", "bandlimited_prune_nats": 30.0},
    ):
        with pytest.raises(ValueError, match="bandlimited_prune_nats"):
            cupy_noloop.cupy_settings(bad)

    # FusedRows.__init__ conflict and unknown quadrature refusals.
    with pytest.raises(ValueError, match="conflicting bandlimited=True"):
        fused_row.FusedRows.__init__(
            fused_row.FusedRows.__new__(fused_row.FusedRows),
            None, (), {}, {}, None, 0.0, 0.0, np.zeros(2), 1.0, 1.0, np.ones(2),
            1.0, 1, bandlimited=True, time_quadrature="peak-local",
        )
    with pytest.raises(ValueError, match="fail-closed"):
        fused_row.FusedRows.__init__(
            fused_row.FusedRows.__new__(fused_row.FusedRows),
            None, (), {}, {}, None, 0.0, 0.0, np.zeros(2), 1.0, 1.0, np.ones(2),
            1.0, 1, time_quadrature="gauss",
        )
    with pytest.raises(ValueError, match="bandlimited_prune_nats"):
        fused_row.FusedRows.__init__(
            fused_row.FusedRows.__new__(fused_row.FusedRows),
            None, (), {}, {}, None, 0.0, 0.0, np.zeros(2), 1.0, 1.0, np.ones(2),
            1.0, 1, time_quadrature="simpson", bandlimited_prune_nats=30.0,
        )

    # bin/rift-run CLI argument parsing and resident settings extraction.
    cli = _load_rift_run_module()
    monkeypatch.setattr(
        "sys.argv",
        [
            "rift-run", "run", "--run-dir", "/tmp/unused",
            "--resident-integrator", "fused",
            "--resident-time-quadrature", "peak-local",
            "--resident-bandlimited-prune-nats", "30",
        ],
    )
    args = cli.parse()
    settings = cli.resident_setting_opts(args)
    assert settings["integrator"] == "fused"
    assert settings["time_quadrature"] == "peak-local"
    assert settings["bandlimited_prune_nats"] == 30.0
    checked = engine_settings("cupy-noloop-2dsky", settings)
    checked_first = cupy_noloop.cupy_settings(settings, first_start=True)
    assert all(checked[k] == v for k, v in checked_first.items())
    assert checked["time_quadrature"] == "peak-local"
    assert checked["bandlimited_prune_nats"] == 30.0
    cli.check_resident_settings(args, dict(checked, mode="resident"))

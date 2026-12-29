"""Tests for opt-in per-version auto-ref, multi-reference medoid bank, and error-gated fallback
in aligned-spin / tidal heterodyned precompute (RIFT/ledger/backends/hetero_precompute.py).

CPU only, no frames, no GPU.
"""
from __future__ import annotations

import importlib.machinery
import importlib.util
import json
from collections import deque
from pathlib import Path
from unittest import mock

import numpy as np
import pytest

lal = pytest.importorskip("lal")
lalsim = pytest.importorskip("lalsimulation")

import RIFT.lalsimutils as lsu
import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_precompute as hetero
from RIFT.ledger.backends import OPTIONAL_ENGINE_SETTINGS, engine_settings
from RIFT.ledger.backends.cupy_noloop import (
    CupyNoLoop2DSkyBackend,
    _precompute_pool_setup,
    cupy_settings,
)

EVENT_TIME = 1400000000.0
PSD_TILT = {"H1": lambda x: 1.0, "L1": lambda x: 1.3 * x ** 0.5}
SEGLEN, SRATE, FMIN, FMAX = 8.0, 2048.0, 30.0, 900.0
REF_ROW = (14.0, 12.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
ALT_ROW = (24.0, 16.0, 0.0, 0.0, 0.55, 0.0, 0.0, 0.25)

TIDAL_FMIN, TIDAL_SRATE, TIDAL_FMAX = 80.0, 4096.0, 2000.0
TIDAL_REF0 = (1.62, 1.40, 0.0, 0.0, 0.02, 0.0, 0.0, -0.01, 400.0, 600.0)
TIDAL_REF1 = (1.42, 1.28, 0.0, 0.0, -0.02, 0.0, 0.0, 0.01, 800.0, 1200.0)


def _make_event(ref_row, fmin, srate, approx):
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = ref_row[0] * lal.MSUN_SI, ref_row[1] * lal.MSUN_SI
    P.s1z, P.s2z = ref_row[4], ref_row[7]
    P.fmin, P.fref = fmin, fmin
    P.deltaT, P.deltaF = 1.0 / srate, 1.0 / SEGLEN
    P.approx = lalsim.GetApproximantFromString(approx)
    P.lambda1, P.lambda2 = (tuple(ref_row[8:]) or (0.0, 0.0))
    P.tref = EVENT_TIME
    P.theta, P.phi = 0.3, 1.1
    P.incl, P.psi, P.phiref = 0.6, 0.4, 0.2
    P.dist = 400.0 * 1e6 * lsu.lsu_PC
    N = int(SEGLEN * srate)
    fv = np.arange(N // 2 + 1) * P.deltaF
    grid = np.unique(np.concatenate([np.geomspace(5.0, fv[-1], 2000), [fv[-1]]]))
    vals = np.array([lalsim.SimNoisePSDaLIGOZeroDetHighPower(x) for x in grid])
    data, psd = {}, {}
    for det in ("H1", "L1"):
        Pd = P.manual_copy()
        Pd.detector = det
        Pd.radec = True
        data[det] = lsu.non_herm_hoff(Pd)
        s = lal.CreateREAL8FrequencySeries("psd", lal.LIGOTimeGPS(0), 0.0, P.deltaF, lal.DimensionlessUnit, N // 2 + 1)
        s.data.data[:] = np.exp(np.interp(np.log(np.maximum(fv, 5.0)), np.log(grid), np.log(vals)))
        s.data.data[:] *= PSD_TILT[det](np.maximum(fv, 5.0) / 100.0)
        psd[det] = s
    return data, psd


@pytest.fixture(scope="module")
def bbh_event():
    return _make_event(REF_ROW, FMIN, SRATE, "IMRPhenomD")


@pytest.fixture(scope="module")
def tidal_event():
    return _make_event(TIDAL_REF0, TIDAL_FMIN, TIDAL_SRATE, "IMRPhenomD_NRTidalv2")


def _base_cfg(approx="IMRPhenomD", fmin=FMIN, n_bins=500):
    return dict(
        approx=approx, ampO=-1, phaseO=-1, taper="TAPER_START", fmin_template=fmin, reference_freq=fmin,
        event_time=EVENT_TIME, inv_spec_trunc_time=0.0, internal_data_storage_window_half=0.1, l_max=2,
        data_start_time=EVENT_TIME - SEGLEN + 2.0, data_end_time=EVENT_TIME + 2.0,
        hetero_ref_row="version", hetero_n_bins=n_bins, hetero_n_refs=1,
        extra_waveform_kwargs={"fd_alignment_postevent_time": 2},
    )


@pytest.fixture
def bbh_workers(bbh_event, monkeypatch):
    data, psd = bbh_event
    cfg = _base_cfg("IMRPhenomD", FMIN, n_bins=400)
    for name, val in (("_W_CFG", dict(cfg)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(hetero, "_CFG", dict(cfg))
    monkeypatch.setattr(hetero, "_EVS", {})
    monkeypatch.setattr(hetero, "_BANKS", {})
    return cpre._worker_precompute_row, hetero.worker, cfg


@pytest.fixture
def tidal_workers(tidal_event, monkeypatch):
    data, psd = tidal_event
    cfg = _base_cfg("IMRPhenomD_NRTidalv2", TIDAL_FMIN, n_bins=1500)
    for name, val in (("_W_CFG", dict(cfg)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / TIDAL_SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", TIDAL_FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(hetero, "_CFG", dict(cfg))
    monkeypatch.setattr(hetero, "_EVS", {})
    monkeypatch.setattr(hetero, "_BANKS", {})
    return cpre._worker_precompute_row, hetero.worker, cfg


def _tmarg_lnl(packed):
    x = 0.0
    for det in ("H1", "L1"):
        q_t, u, _v, _ep, lms = packed[det]
        idx = lms.index((2, -2))
        x = x + (np.abs(q_t[:, idx]) ** 2) / (2.0 * float(np.real(u[idx, idx])))
    m = float(np.max(x))
    return m + float(np.log(np.mean(np.exp(x - m))))


def _load_rift_run():
    path = Path(__file__).resolve().parents[2] / "bin" / "rift-run"
    loader = importlib.machinery.SourceFileLoader("rift_run_cli_aligned_test", str(path))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def _parse_rift_run(cli, argv):
    with mock.patch("sys.argv", ["rift-run"] + [str(a) for a in argv]):
        return cli.parse()


def test_aligned_coords_and_canonical_sig_invariants():
    """Coordinates and dedup signatures are swap-symmetric and ignore in-plane spins and tides."""
    p = (18.0, 11.0, 0.4, -0.3, 0.35, -0.2, 0.5, -0.15, 300.0, 900.0)
    p_swap = (11.0, 18.0, 0.0, 0.0, -0.15, 0.0, 0.0, 0.35, 0.0, 0.0)
    assert hetero._aligned_coords(p) == pytest.approx(hetero._aligned_coords(p_swap), rel=1e-14, abs=1e-15)
    assert hetero._canonical_aligned_sig(p) == hetero._canonical_aligned_sig(p_swap)

    # Equal-mass rows have delta_chi_a == 0 and swap-invariant signatures.
    eq1 = (1.4, 1.4, 0.2, 0.0, 0.05, 0.0, 0.1, -0.02, 500.0, 100.0)
    eq2 = (1.4, 1.4, 0.0, 0.0, -0.02, 0.0, 0.0, 0.05, 0.0, 0.0)
    assert hetero._aligned_coords(eq1)[3] == 0.0
    assert hetero._aligned_coords(eq1) == pytest.approx(hetero._aligned_coords(eq2), rel=1e-14, abs=1e-15)
    assert hetero._canonical_aligned_sig(eq1) == hetero._canonical_aligned_sig(eq2)

    with pytest.raises(ValueError):
        hetero._aligned_coords((0.0, 10.0, 0, 0, 0, 0, 0, 0))
    with pytest.raises(ValueError):
        hetero._aligned_coords((10.0, float("nan"), 0, 0, 0, 0, 0, 0))


def test_select_references_deterministic_zero_tide_and_equal_mass():
    """select_references keeps q=1, strips tides/in-plane spins, deduplicates, and is permutation-invariant."""
    rows = [
        # Equal-mass BNS peak (must be kept, unlike precessing heterodyne-modes!)
        {"v": 1, "s": 0, "i": 0, "status": "OK", "lnL": 90.0, "point": [1.40, 1.40, 0.2, -0.1, 0.02, 0.1, 0.3, 0.02, 500.0, 600.0]},
        # Duplicate aligned point differing only in tides + in-plane spin: must not waste a slot
        {"v": 1, "s": 0, "i": 1, "status": "OK", "lnL": 89.5, "point": [1.40, 1.40, 0.0, 0.0, 0.02, 0.0, 0.0, 0.02, 1800.0, 100.0]},
        # Distinct medoids within delta_lnL=15
        {"v": 1, "s": 0, "i": 2, "status": "OK", "lnL": 85.0, "point": [1.70, 1.20, 0.0, 0.0, 0.15, 0.0, 0.0, -0.05, 200.0, 800.0]},
        {"v": 1, "s": 0, "i": 3, "status": "OK", "lnL": 84.0, "point": [1.28, 1.24, 0.0, 0.0, -0.10, 0.0, 0.0, -0.05, 900.0, 900.0]},
        {"v": 1, "s": 0, "i": 4, "status": "OK", "lnL": 82.0, "point": [1.55, 1.35, 0.0, 0.0, 0.05, 0.0, 0.0, 0.01, 400.0, 400.0]},
        # Far below delta_lnL: excluded when pool has enough candidates
        {"v": 1, "s": 0, "i": 5, "status": "OK", "lnL": 40.0, "point": [2.20, 1.00, 0.0, 0.0, 0.40, 0.0, 0.0, -0.40, 10.0, 10.0]},
        # Invalid / non-OK rows safely ignored
        {"v": 1, "s": 0, "i": 6, "status": "FAILED", "lnL": 120.0, "point": [1.50, 1.30, 0, 0, 0, 0, 0, 0]},
        {"v": 1, "s": 0, "i": 7, "status": "OK", "lnL": float("nan"), "point": [1.50, 1.30, 0, 0, 0, 0, 0, 0]},
    ]
    refs1 = hetero.select_references(rows, n_refs=1)
    assert refs1 == [hetero._best_row(rows)]
    assert refs1[0][0] == (1, 0, 0)
    assert refs1[0][1] == [1.40, 1.40, 0.0, 0.0, 0.02, 0.0, 0.0, 0.02]

    refs3, scales = hetero.select_references(rows, n_refs=3, return_scales=True)
    assert len(refs3) == 3 and len(scales) == 4 and all(s > 0 for s in scales)
    assert refs3[0][0] == (1, 0, 0)
    keys3 = [k for k, _ in refs3]
    assert (1, 0, 1) not in keys3 and (1, 0, 5) not in keys3
    # Every selected reference is zero-tide 8-column aligned.
    for _k, pt in refs3:
        assert len(pt) == 8 and pt[2] == 0.0 and pt[3] == 0.0 and pt[5] == 0.0 and pt[6] == 0.0

    # Permutation invariance.
    rng = np.random.default_rng(7)
    for _ in range(5):
        perm = [rows[idx] for idx in rng.permutation(len(rows))]
        assert hetero.select_references(perm, n_refs=3, return_scales=True) == (refs3, scales)

    # Tie-break by lowest (v, s, i) key when lnL is identical.
    tied = [
        {"v": 1, "s": 1, "i": 2, "status": "OK", "lnL": 50.0, "point": [14.0, 12.0, 0, 0, 0, 0, 0, 0]},
        {"v": 1, "s": 0, "i": 9, "status": "OK", "lnL": 50.0, "point": [15.0, 11.0, 0, 0, 0, 0, 0, 0]},
    ]
    assert hetero._best_row(tied)[0] == (1, 0, 9)
    assert hetero.select_references(tied, n_refs=1)[0][0] == (1, 0, 9)


def test_node_error_properties_and_edge_cases(bbh_workers):
    """node_error vanishes on constant ratios, detects curvature, and rejects non-finite / zero ratios."""
    _, _, cfg = bbh_workers
    ev = hetero._event_for(dict(cfg, hetero_ref_row=list(REF_ROW)))
    n1 = ev.bins.n_nodes // 2
    assert ev.node_error(np.ones(n1, dtype=complex)) < 1e-14
    assert ev.node_error(np.full(n1, 2.5 * np.exp(1j * 0.7), dtype=complex)) < 1e-14
    assert ev.node_error(np.zeros(n1, dtype=complex)) == float("inf")
    bad = np.ones(n1, dtype=complex)
    bad[10] = np.nan
    assert ev.node_error(bad) == float("inf")
    assert ev.node_error(np.ones(n1 - 1, dtype=complex)) == float("inf")

    # Alternating sign across adjacent nodes produces O(1) residual -> well above MAX_NODE_ERROR.
    osc = np.where(np.arange(n1) % 2 == 0, 1.0, -1.0).astype(complex)
    assert ev.node_error(osc) > 1.0

    # Even n1 case: verify final bin error is detected too.
    ev_even = hetero._event_for(dict(cfg, hetero_ref_row=list(REF_ROW), hetero_n_bins=401))
    n1_e = ev_even.bins.n_nodes // 2
    if n1_e % 2 == 0:
        assert ev_even._last_even_node == n1_e - 2
        rho_e = np.ones(n1_e, dtype=complex)
        rho_e[n1_e - 2] = 5.0
        assert ev_even.node_error(rho_e) > 0.0


def test_aligned_bank_trial_reuse_and_support_fallthrough(bbh_workers):
    """Bank builds lazily, evaluates trial sequence once per row, and falls through on ReferenceSupportError."""
    _, _, cfg_bbh = bbh_workers
    base_bbh = dict(cfg_bbh, grid_columns=None)
    make_bbh = lambda r: cpre._make_waveform_params(r, base_bbh, 1.0 / SRATE, 1.0 / SEGLEN)
    kw = dict(no_memory=False, skip_interpolation=True, extra_waveform_kwargs=cfg_bbh["extra_waveform_kwargs"])
    bank = hetero.AlignedSummaryBank(
        [REF_ROW, ALT_ROW], make_bbh, cpre._W_DATA, cpre._W_PSD, 2, FMAX, EVENT_TIME, 0.1,
        n_bins=400, ignore_threshold=0.0, hlm_kwargs=kw,
    )
    assert bank.stats()["built"] == 0

    # Far trial near ALT_ROW ranks index 1 first and lazily builds only member 1.
    near_alt = (24.05, 15.95, 0.0, 0.0, 0.54, 0.0, 0.0, 0.24)
    assert bank.rank_references(near_alt)[0] == 1
    P_alt = make_bbh(near_alt)
    calls = {"trial": 0}
    orig_seq = hetero.lal_sequence_22

    def counting_seq(P, freqs):
        if abs(P.m1 / lal.MSUN_SI - near_alt[0]) < 1e-6:
            calls["trial"] += 1
        return orig_seq(P, freqs)

    arrays, _ev_hit, ref_idx, err = bank.evaluate_row(near_alt, P_alt, generator=counting_seq)
    assert arrays is not None and ref_idx == 1 and err <= hetero.MAX_NODE_ERROR
    assert bank.stats()["built"] == 1 and bank.stats()["hits"] == [0, 1] and calls["trial"] == 1

    # Support fallthrough: heavy ref 0 cuts off below trial's frequency, lighter ref 1 covers it;
    # trial sequence is STILL evaluated only once across both bank members!
    heavy_ref = (14.5, 12.5, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
    light_ref = (13.7, 11.7, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
    mid_trial = (14.2, 12.2, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)  # closer to heavy_ref, but lighter than it
    cut_calls = {"trial": 0}

    def cut_gen(P, freqs):
        if abs(P.m1 / lal.MSUN_SI - mid_trial[0]) < 1e-6:
            cut_calls["trial"] += 1
        cut = 700.0 * (heavy_ref[0] + heavy_ref[1]) * lal.MSUN_SI / (P.m1 + P.m2)
        return np.where(np.asarray(freqs) < cut, orig_seq(P, freqs), 0.0)

    bank_cut = hetero.AlignedSummaryBank(
        [heavy_ref, light_ref], make_bbh, cpre._W_DATA, cpre._W_PSD, 2, FMAX, EVENT_TIME, 0.1,
        n_bins=400, ignore_threshold=0.0, hlm_kwargs=kw,
    )
    assert bank_cut.rank_references(mid_trial) == [0, 1]
    res_cut, _, idx_cut, _ = bank_cut.evaluate_row(mid_trial, make_bbh(mid_trial), generator=cut_gen, max_node_error=0.05)
    assert res_cut is not None and idx_cut == 1 and cut_calls["trial"] == 1


def test_tidal_bns_multiref_bank_reduces_fallback_and_matches_stock(tidal_workers):
    """Tidal IMRPhenomD_NRTidalv2 trial near medoid 1 fails single-ref medoid 0 error gate,
    passes 2-ref zero-tide bank via medoid 1, and matches stock time-marginalized ln L."""
    stock_t, het_t, _ = tidal_workers
    trial_near_1 = (1.421, 1.279, 0.0, 0.0, -0.02, 0.0, 0.0, 0.01, 600.0, 1000.0)
    single_out = het_t((trial_near_1, {"hetero_ref_row": list(TIDAL_REF0[:8]), "hetero_n_refs": 1}))[0]
    assert single_out["_route"] == "stock"

    multi_out = het_t((trial_near_1, {
        "hetero_ref_row": list(TIDAL_REF0[:8]),
        "hetero_ref_rows": [list(TIDAL_REF0[:8]), list(TIDAL_REF1[:8])],
        "hetero_n_refs": 2,
    }))[0]
    assert multi_out["_route"] == "heterodyne" and multi_out["_hetero_ref_idx"] == 1
    truth_t = stock_t((trial_near_1, {}))[0]
    assert abs(_tmarg_lnl(multi_out) - _tmarg_lnl(truth_t)) < 5e-3


def test_worker_per_version_routes_error_gate_and_legacy_compat(bbh_workers, monkeypatch):
    """Verify legacy fixed-ref compat, version-1 stock fallback, fail-closed checks, and bank routing."""
    stock, het, cfg = bbh_workers

    # Unresolved "version" fails closed.
    err_unres = het((REF_ROW, {}))[0]
    assert "_error" in err_unres and "without its version's reference" in err_unres["_error"]

    # Version 1 (hetero_ref_row=None): takes stock route and still enforces check_config fail-closed.
    v1_out = het((REF_ROW, {"hetero_ref_row": None}))[0]
    assert v1_out["_route"] == "stock" and "_hetero_ref_idx" not in v1_out
    assert "_error" in het((REF_ROW, {"hetero_ref_row": None, "inv_spec_trunc_time": 4.0}))[0]

    # Single-ref per-version: near row takes heterodyne, far row falls back to stock via MAX_NODE_ERROR.
    near_out = het((REF_ROW, {"hetero_ref_row": list(REF_ROW), "hetero_n_refs": 1}))[0]
    assert near_out["_route"] == "heterodyne" and "_hetero_ref_idx" not in near_out
    far_row = (24.0, 16.0, 0.0, 0.0, 0.55, 0.0, 0.0, 0.25)
    far_out = het((far_row, {"hetero_ref_row": list(REF_ROW), "hetero_n_refs": 1}))[0]
    assert far_out["_route"] == "stock"

    # Multi-ref bank: both REF_ROW (ref 0) and far_row (ref 1) take heterodyne; very far row falls back.
    bank_over = {"hetero_ref_row": list(REF_ROW), "hetero_ref_rows": [list(REF_ROW), list(ALT_ROW)], "hetero_n_refs": 2}
    r0 = het((REF_ROW, bank_over))[0]
    r1 = het((far_row, bank_over))[0]
    assert r0["_route"] == "heterodyne" and r0["_hetero_ref_idx"] == 0
    assert r1["_route"] == "heterodyne" and r1["_hetero_ref_idx"] == 1
    very_far = (6.5, 5.5, 0.0, 0.0, -0.8, 0.0, 0.0, -0.8)
    r_fb = het((very_far, bank_over))[0]
    assert r_fb["_route"] == "stock" and "_hetero_ref_idx" not in r_fb
    assert np.array_equal(r_fb["H1"][0], stock((very_far, {}))[0]["H1"][0])

    # Legacy fixed-ref mode (no hetero_n_refs, no hetero_ref_rows, fixed list): no _route key emitted.
    legacy_cfg = {k: v for k, v in cfg.items() if k != "hetero_n_refs"}
    legacy_cfg["hetero_ref_row"] = list(REF_ROW)
    monkeypatch.setattr(hetero, "_CFG", legacy_cfg)
    leg_out = het((REF_ROW, {}))[0]
    assert "_route" not in leg_out and "_hetero_ref_idx" not in leg_out


def test_cupy_settings_and_rift_run_cli_heterodyne_multiref(tmp_path):
    """cupy_settings, _precompute_pool_setup, and bin/rift-run validate and persist heterodyne
    per-version / multi-ref settings while preserving legacy fixed-ref behavior."""
    assert "hetero_n_refs" in OPTIONAL_ENGINE_SETTINGS

    # Opt-in per-version via hetero_ref_row="version" or hetero_n_refs=K.
    st_v1 = cupy_settings({"precompute": "heterodyne", "hetero_ref_row": "version"})
    assert st_v1["hetero_ref_row"] == "version" and st_v1["hetero_n_refs"] == 1 and st_v1["hetero_n_bins"] == 5000
    st_k4 = cupy_settings({"precompute": "heterodyne", "hetero_n_refs": 4})
    assert st_k4["hetero_ref_row"] == "version" and st_k4["hetero_n_refs"] == 4
    base = {"l_max": 2, "approx": "IMRPhenomD_NRTidalv2"}
    cfg4, kw4 = _precompute_pool_setup(st_k4, base)
    assert cfg4["hetero_ref_row"] == "version" and cfg4["hetero_n_refs"] == 4
    assert kw4 == {"worker_fn": hetero.worker, "worker_init_fn": hetero.worker_init}

    # Fixed-ref legacy stays exact (hetero_n_refs stays None and omitted from worker cfg).
    st_fix = cupy_settings({"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW)})
    assert st_fix["hetero_n_refs"] is None
    cfg_fix, _ = _precompute_pool_setup(st_fix, base)
    assert "hetero_n_refs" not in cfg_fix

    # Fixed-ref with explicit hetero_n_refs=1 allowed, >1 refused; bare heterodyne still refused.
    assert cupy_settings({"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW), "hetero_n_refs": 1})["hetero_n_refs"] == 1
    for bad in (
        {"precompute": "heterodyne"},
        {"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW), "hetero_n_refs": 2},
        {"precompute": "heterodyne", "hetero_n_refs": 0},
        {"precompute": "heterodyne", "hetero_n_refs": 17},
        {"precompute": "heterodyne", "hetero_n_refs": True},
        {"precompute": "heterodyne", "hetero_n_refs": 2.5},
        {"precompute": "lean", "hetero_n_refs": 4},
        {"hetero_n_refs": 4},
    ):
        with pytest.raises(ValueError):
            cupy_settings(bad)
    with pytest.raises(ValueError):
        engine_settings("jax-distmarg-2dsky", {"hetero_n_refs": 4})

    # CLI integration with bin/rift-run (including tidal IMRPhenomD_NRTidalv2).
    cli = _load_rift_run()
    ile = tmp_path / "args_ile.txt"
    ile.write_text("X --time-marginalization --vectorized --gpu --force-xpy --sampler-method AV "
                   "--approximant IMRPhenomD_NRTidalv2 --fmin-template 30 --fmax 2000 "
                   "--event-time 1400000000 --channel-name H1=FAKE --cache-file c.cache --psd-file H1=p.xml.gz\n")
    grid = tmp_path / "grid.dat"
    grid.write_text("# RIFT_HYPERPIPELINE_V1\n# lnL sigma_lnL m1 m2 a1x a1y a1z a2x a2y a2z lambda1 lambda2\n")
    common = ["--ile-args-file", ile, "--grid-template", grid,
              "--mc-range", "[1.1,1.6]", "--eta-range", "[0.2,0.25]", "--chi-max", "0.4",
              "--lambda1-range", "[0,4000]", "--lambda2-range", "[0,4000]"]

    run_dir = tmp_path / "run_bns_k4"
    cli.first_start(_parse_rift_run(cli, [
        "--run-dir", run_dir, "--resident-backend", "cupy-noloop-2dsky",
        "--resident-precompute", "heterodyne", "--resident-hetero-n-refs", "4",
        "--resident-time-quadrature", "bandlimited",
    ] + common))
    eng = json.loads((run_dir / "engine.json").read_text(encoding="utf-8"))
    assert eng["precompute"] == "heterodyne" and eng["hetero_ref_row"] == "version" and eng["hetero_n_refs"] == 4
    cli.check_resident_settings(_parse_rift_run(cli, ["--run-dir", run_dir, "--resident-hetero-n-refs", "4"]), eng)
    cli.check_resident_settings(_parse_rift_run(cli, ["--run-dir", run_dir, "--resident-hetero-ref-row", "version"]), eng)
    with pytest.raises(SystemExit, match="--resident-hetero-n-refs"):
        cli.check_resident_settings(_parse_rift_run(cli, ["--run-dir", run_dir, "--resident-hetero-n-refs", "2"]), eng)

    # --resident-hetero-ref-row version alone sets hetero_n_refs=1.
    run_v = tmp_path / "run_bns_v1"
    cli.first_start(_parse_rift_run(cli, [
        "--run-dir", run_v, "--resident-backend", "cupy-noloop-2dsky",
        "--resident-precompute", "heterodyne", "--resident-hetero-ref-row", "version",
        "--resident-time-quadrature", "bandlimited",
    ] + common))
    eng_v = json.loads((run_v / "engine.json").read_text(encoding="utf-8"))
    assert eng_v["hetero_ref_row"] == "version" and eng_v["hetero_n_refs"] == 1


def _noop_init(_cfg):
    pass


def _fake_aligned_worker(args):
    row, over = args
    refs = over.get("hetero_ref_rows")
    if not refs:
        return {"_route": "stock"}, 0.0
    coords = np.array([hetero._aligned_coords(r) for r in refs], dtype=np.float64)
    scales = np.asarray(over.get("hetero_ref_scales") or hetero._coord_scales(coords), dtype=np.float64)
    c = np.array(hetero._aligned_coords(row), dtype=np.float64)
    idx = int(np.argmin(np.sum(((coords - c) / scales) ** 2, axis=1)))
    return {"_route": "heterodyne", "_hetero_ref_idx": idx}, 0.0


def test_backend_mixed_version_replay_and_verify_references(tmp_path):
    """Mixed-version tidal lease via execute_lease selects deterministic zero-tide banks per
    version, records each row's chosen bank member in hetero_ref, repeats identically on replay,
    and passes/fails hetero_precompute.verify_references."""
    import types
    from RIFT.ledger.resident import execute_lease

    (tmp_path / "ledger").mkdir()
    v1_rows = [
        {"v": 1, "s": 0, "i": 0, "status": "OK", "lnL": 80.0, "precompute": "stock",
         "point": [1.50, 1.35, 0.0, 0.0, 0.02, 0.0, 0.0, -0.01, 400.0, 600.0]},
        {"v": 1, "s": 0, "i": 1, "status": "OK", "lnL": 78.0, "precompute": "stock",
         "point": [1.80, 1.15, 0.0, 0.0, 0.20, 0.0, 0.0, -0.10, 100.0, 900.0]},
        {"v": 1, "s": 0, "i": 2, "status": "OK", "lnL": 76.0, "precompute": "stock",
         "point": [1.30, 1.28, 0.0, 0.0, -0.15, 0.0, 0.0, -0.10, 1200.0, 1100.0]},
    ]
    v2_rows = [
        {"v": 2, "s": 0, "i": 0, "status": "OK", "lnL": 95.0, "precompute": "heterodyne",
         "point": [1.45, 1.45, 0.0, 0.0, 0.01, 0.0, 0.0, 0.01, 500.0, 500.0]},
    ]
    (tmp_path / "ledger" / "shard-v01-n0000.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in v1_rows + v2_rows)
    )
    versions = [1, 2, 2, 2, 3, 2]
    grid = [
        [1.50, 1.35, 0.0, 0.0, 0.02, 0.0, 0.0, -0.01, 200.0, 200.0],  # v1 -> stock
        [1.51, 1.34, 0.0, 0.0, 0.02, 0.0, 0.0, -0.01, 300.0, 500.0],  # v2 -> [1,0,0]
        [1.79, 1.16, 0.0, 0.0, 0.19, 0.0, 0.0, -0.09, 150.0, 800.0],  # v2 -> [1,0,1]
        [1.31, 1.27, 0.0, 0.0, -0.14, 0.0, 0.0, -0.09, 900.0, 900.0], # v2 -> [1,0,2]
        [1.45, 1.45, 0.0, 0.0, 0.01, 0.0, 0.0, 0.01, 600.0, 600.0],   # v3 -> [2,0,0] (equal mass!)
        [1.81, 1.14, 0.0, 0.0, 0.21, 0.0, 0.0, -0.11, 250.0, 750.0],  # v2 -> [1,0,1]
    ]
    np.savetxt(tmp_path / "lease.dat", [[0.0, 0.0] + g for g in grid])
    (tmp_path / "lease.json").write_text(json.dumps(dict(
        version=0, versions=versions, seed=11, n_max_samples=64,
        keys=[[0, idx] for idx in range(len(versions))],
    )))

    def run_once(shard_name):
        be = CupyNoLoop2DSkyBackend()
        be._run_dir = str(tmp_path)
        be._event_cfg = {"manual_logarithm_offset": 0.0}
        be._hetero_precompute = "heterodyne"
        be._hetero_refs = {}
        be._hetero_n_refs = 3
        be._sky_proposal_mode = "none"
        be._integrate_av_tiled = lambda *_: (12.0, 0.1, 50.0, 0.0)
        be._cp = types.SimpleNamespace(cuda=types.SimpleNamespace(Stream=types.SimpleNamespace(
            null=types.SimpleNamespace(synchronize=lambda: None))))
        be._pool = cpre.SpawnPrecomputePool({}, n_workers=2, worker_init_fn=_noop_init, worker_fn=_fake_aligned_worker)
        try:
            execute_lease(be, str(tmp_path / "lease.dat"), str(tmp_path / "lease.json"), str(tmp_path / shard_name))
        finally:
            be._pool.close()
        return [json.loads(line) for line in (tmp_path / shard_name).read_text().splitlines()]

    first = run_once("rows1.jsonl")
    replay = run_once("rows2.jsonl")
    assert [(r["precompute"], r.get("hetero_ref")) for r in first] == [
        (r["precompute"], r.get("hetero_ref")) for r in replay
    ]
    assert first[0]["precompute"] == "stock" and first[0].get("hetero_ref") is None
    assert first[1]["hetero_ref"] == [1, 0, 0]
    assert first[2]["hetero_ref"] == [1, 0, 1]
    assert first[3]["hetero_ref"] == [1, 0, 2]
    assert first[4]["hetero_ref"] == [2, 0, 0]
    assert first[5]["hetero_ref"] == [1, 0, 1]

    # verify_references passes on valid ledger and rejects tampered hetero_ref.
    ledger = {(r["v"], r["s"], r["i"]): dict(r) for r in v1_rows}
    ledger[(2, 0, 0)] = dict(v2_rows[0], hetero_ref=[1, 0, 0])
    for j, r in enumerate(first[1:], start=10):
        rec = dict(r, i=j)
        ledger[(rec["v"], rec["s"], rec["i"])] = rec
    ver = hetero.verify_references(ledger, per_version=True, n_refs=3)
    assert ver["ok"] and not ver["versions_wrong"]
    assert ver["routes"]["1"]["stock"] == 3 and ver["routes"]["2"]["heterodyne"] == 5

    tampered = dict(ledger)
    k3 = next(k for k in ledger if k[0] == 3)
    tampered[k3] = dict(ledger[k3], hetero_ref=[9, 9, 9])
    ver_bad = hetero.verify_references(tampered, per_version=True, n_refs=3)
    assert not ver_bad["ok"] and "3" in ver_bad["versions_wrong"]


def test_adversarial_edge_cases_seq0_width1_broken_member_and_fifo_routes(bbh_workers, monkeypatch):
    """Covers seq0 non-poisoning & generator keying, width-1 exact bins in node_error,
    broken bank member resilience, inf n_refs ValueError, _CFG version detection, and FIFO routes."""
    _, het, cfg = bbh_workers
    ev = hetero._event_for(dict(cfg, hetero_ref_row=list(REF_ROW), hetero_n_bins=5000))
    n1 = ev.bins.n_nodes // 2
    P_ref = cpre._make_waveform_params(REF_ROW, dict(cfg, grid_columns=None), 1.0 / SRATE, 1.0 / SEGLEN)

    # 1. Zero-reference generator must NOT poison _seq0; switching generators recomputes _seq0.
    zero_gen = lambda _P, freqs: np.zeros(len(freqs), dtype=complex)
    gen_a = lambda _P, freqs: np.full(len(freqs), 2.0 + 0j)
    gen_b = lambda _P, freqs: np.full(len(freqs), 10.0 + 0j)
    with pytest.raises(ValueError, match="zero at every node"):
        ev.ratios_from_sequence(P_ref, generator=zero_gen)
    with pytest.raises(ValueError, match="zero at every node"):
        ev.ratios_from_sequence(P_ref, generator=zero_gen)
    ra, _ = ev.ratios_from_sequence(P_ref, generator=gen_a)
    rb, _ = ev.ratios_from_sequence(P_ref, generator=gen_b)
    assert np.allclose(ra[(2, -2)][n1:], 1.0) and np.allclose(rb[(2, -2)][n1:], 1.0)

    # 2. Width-1 exact bins carry zero interpolation error even if rho oscillates strictly inside them.
    widths = ev.bins.k_hi[n1 - 1:] - ev.bins.k_lo[n1 - 1:]
    assert np.any(widths == 1) and np.any(widths > 1)
    first_interp = int(np.flatnonzero(widths > 1)[0])
    assert first_interp >= 6
    rho_w1 = np.ones(n1, dtype=complex)
    rho_w1[1:first_interp - 2:2] = -1.0
    assert ev.node_error(rho_w1) == 0.0

    # 3. Broken bank member 0 falls through cleanly to healthy member 1 and is skipped thereafter.
    base_cfg = dict(cfg, grid_columns=None)
    make_p = lambda r: cpre._make_waveform_params(r, base_cfg, 1.0 / SRATE, 1.0 / SEGLEN)
    kw = dict(no_memory=False, skip_interpolation=True, extra_waveform_kwargs=cfg["extra_waveform_kwargs"])
    bank = hetero.AlignedSummaryBank(
        [REF_ROW, ALT_ROW], make_p, cpre._W_DATA, cpre._W_PSD, 2, FMAX, EVENT_TIME, 0.1,
        n_bins=400, ignore_threshold=0.0, hlm_kwargs=kw,
    )
    orig_event = bank.event
    build_attempts = {0: 0, 1: 0}

    def flaky_event(idx):
        build_attempts[idx] += 1
        if idx == 0:
            raise RuntimeError("simulated broken reference 0")
        return orig_event(idx)

    bank.event = flaky_event
    near_alt = (24.05, 15.95, 0.0, 0.0, 0.54, 0.0, 0.0, 0.24)
    # Force rank [0, 1] by testing a row closer to REF_ROW but passing with loose max_node_error on member 1.
    arrays, _, ref_idx, _ = bank.evaluate_row(REF_ROW, make_p(REF_ROW), max_node_error=1.0)
    assert arrays is not None and ref_idx == 1 and build_attempts[0] == 1
    # Subsequent row skips broken member 0 without re-attempting build.
    arrays2, _, ref_idx2, _ = bank.evaluate_row(near_alt, make_p(near_alt))
    assert arrays2 is not None and ref_idx2 == 1 and build_attempts[0] == 1

    # 4. inf/nan n_refs raises ValueError (not OverflowError).
    for bad_n in (float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ValueError):
            cupy_settings({"precompute": "heterodyne", "hetero_n_refs": bad_n})
        with pytest.raises(ValueError):
            hetero.select_references([], n_refs=bad_n)
        with pytest.raises(ValueError):
            hetero.check_config(dict(cfg, hetero_n_refs=bad_n))

    # 5. _CFG with hetero_ref_row="version" (even without hetero_n_refs) stays in per-version mode on override.
    ver_cfg = {k: v for k, v in cfg.items() if k != "hetero_n_refs"}
    ver_cfg["hetero_ref_row"] = "version"
    monkeypatch.setattr(hetero, "_CFG", ver_cfg)
    out_ver = het((REF_ROW, {"hetero_ref_row": list(REF_ROW)}))[0]
    assert out_ver["_route"] == "heterodyne"

    # 6. Duplicate point_row in a fused batch preserves FIFO (route, ref_idx) without dropping or leaking.
    be = CupyNoLoop2DSkyBackend()
    dup_key = tuple(float(x) for x in REF_ROW)
    fetched = [({"_route": "heterodyne", "_hetero_ref_idx": 1}, 0.0), ({"_route": "stock"}, 0.0)]
    be._pilot_cache = {dup_key: deque(fetched)}
    be._fetch_packed(REF_ROW)
    be._fetch_packed(REF_ROW)
    assert be._pop_route(dup_key) == ("heterodyne", 1)
    assert be._pop_route(dup_key) == ("stock", None)
    assert be._pop_route(dup_key) == (None, None)

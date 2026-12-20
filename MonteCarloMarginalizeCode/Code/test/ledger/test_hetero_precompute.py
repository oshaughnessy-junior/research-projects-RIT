"""Heterodyned row precompute against RIFT's own, through the resident worker contract.

A short synthetic aligned-spin signal in two detectors is held in memory in the stock worker's
globals.  RIFT's worker (``_cpu_precompute._worker_precompute_row``) is the reference: it is the
code the heterodyne replaces, not a copy of it.  CPU only, no frames, no GPU.
"""
from __future__ import annotations

import json

import numpy as np
import pytest

lal = pytest.importorskip("lal")
lalsim = pytest.importorskip("lalsimulation")

import RIFT.lalsimutils as lsu
import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_precompute as hetero
from RIFT.ledger.backends.cupy_noloop import _precompute_hooks_from_env

EVENT_TIME = 1400000000.0
SEGLEN, SRATE, FMIN, FMAX = 8.0, 2048.0, 30.0, 900.0
REF_ROW = (14.0, 12.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
# In-plane components are present on purpose: the heterodyned worker drops them.
NEAR_ROW = (14.01, 11.995, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02)

# Measured 2026-12-19 on SPORC (rift_O4d 5d7638f plus this change, job 22236555): 3.3e-14 at the
# reference and 1.2e-6 at NEAR_ROW.  The near line is about 15 times the measurement; the
# reference line allows for other FFT and BLAS builds.
TOL_REFERENCE = 1e-10
TOL_NEAR = 2e-5

CFG = dict(
    approx="IMRPhenomD", ampO=-1, phaseO=-1, taper="TAPER_START", fmin_template=FMIN, reference_freq=FMIN,
    event_time=EVENT_TIME, inv_spec_trunc_time=0.0, internal_data_storage_window_half=0.1, l_max=2,
    data_start_time=EVENT_TIME - SEGLEN + 2.0, data_end_time=EVENT_TIME + 2.0,
)


def _event():
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = REF_ROW[0] * lal.MSUN_SI, REF_ROW[1] * lal.MSUN_SI
    P.s1z, P.s2z = REF_ROW[4], REF_ROW[7]
    P.fmin, P.fref = FMIN, FMIN
    P.deltaT, P.deltaF = 1.0 / SRATE, 1.0 / SEGLEN
    P.approx = lalsim.GetApproximantFromString("IMRPhenomD")
    P.tref = EVENT_TIME
    P.theta, P.phi = 0.3, 1.1
    P.incl, P.psi, P.phiref = 0.6, 0.4, 0.2
    P.dist = 400.0 * 1e6 * lsu.lsu_PC
    N = int(SEGLEN * SRATE)
    fv = np.arange(N // 2 + 1) * P.deltaF
    grid = np.unique(np.concatenate([np.geomspace(5.0, fv[-1], 2000), [fv[-1]]]))
    vals = np.array([lalsim.SimNoisePSDaLIGOZeroDetHighPower(x) for x in grid])
    data, psd = {}, {}
    for det in ("H1", "L1"):
        Pd = P.manual_copy()
        Pd.detector = det
        Pd.radec = True
        data[det] = lsu.non_herm_hoff(Pd)
        assert data[det].data.length == N
        s = lal.CreateREAL8FrequencySeries("psd", lal.LIGOTimeGPS(0), 0.0, P.deltaF, lal.DimensionlessUnit, N // 2 + 1)
        s.data.data[:] = np.exp(np.interp(np.log(np.maximum(fv, 5.0)), np.log(grid), np.log(vals)))
        psd[det] = s
    return data, psd


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def workers(event, monkeypatch):
    data, psd = event
    for name, val in (("_W_CFG", dict(CFG)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(hetero, "_CFG", dict(CFG))
    monkeypatch.setattr(hetero, "_EVS", {})
    monkeypatch.setenv("RIFT_RESIDENT_HETERO_REF_ROW", json.dumps(REF_ROW))
    monkeypatch.setenv("RIFT_RESIDENT_HETERO_NBINS", "1000")
    monkeypatch.delenv("RIFT_RESIDENT_HETERO_CACHE", raising=False)
    return cpre._worker_precompute_row, hetero.worker


def _aligned(row):
    return (row[0], row[1], 0.0, 0.0, row[4], 0.0, 0.0, row[7])


def _worst_relative_error(stock, het):
    assert "_error" not in stock, stock
    assert "_error" not in het, het
    assert sorted(stock) == sorted(het)
    worst = 0.0
    for det in stock:
        q_s, u_s, v_s, ep_s, lm_s = stock[det]
        q_h, u_h, v_h, ep_h, lm_h = het[det]
        assert sorted(lm_s) == sorted(lm_h)
        assert q_s.shape == q_h.shape and u_s.shape == u_h.shape and v_s.shape == v_h.shape
        assert abs(ep_s - ep_h) < 1e-9
        order = [lm_h.index(m) for m in lm_s]
        ix = np.ix_(order, order)
        for a, b in ((q_s, q_h[:, order]), (u_s, u_h[ix]), (v_s, v_h[ix])):
            worst = max(worst, float(np.max(np.abs(a - b)) / np.max(np.abs(a))))
    return worst


def test_heterodyned_worker_reproduces_stock_worker_at_reference(workers):
    stock, het = workers
    err = _worst_relative_error(stock((REF_ROW, {}))[0], het((REF_ROW, {}))[0])
    print("reference relative error %.3e" % err)
    assert err < TOL_REFERENCE


def test_heterodyned_worker_tracks_stock_worker_near_reference(workers):
    stock, het = workers
    in_plane = (NEAR_ROW[0], NEAR_ROW[1], 0.3, -0.2, NEAR_ROW[4], 0.1, 0.4, NEAR_ROW[7])
    packed = het((in_plane, {}))[0]
    err = _worst_relative_error(stock((_aligned(NEAR_ROW), {}))[0], packed)
    print("near-reference relative error %.3e" % err)
    assert err < TOL_NEAR
    # the stock result must differ from the reference by far more than the line, or the test is blind
    moved = _worst_relative_error(stock((_aligned(NEAR_ROW), {}))[0], stock((REF_ROW, {}))[0])
    print("stock near against stock reference %.3e" % moved)
    assert moved > 0.1


def test_heterodyned_worker_summary_cache_round_trip(workers, tmp_path, monkeypatch):
    _, het = workers
    monkeypatch.setenv("RIFT_RESIDENT_HETERO_CACHE", str(tmp_path / "summary"))
    built = het((NEAR_ROW, {}))[0]
    assert len(list(tmp_path.glob("summary.*.npz"))) == 1
    monkeypatch.setattr(hetero, "_EVS", {})         # a second process: loads the file
    loaded = het((NEAR_ROW, {}))[0]
    assert _worst_relative_error(built, loaded) == 0.0


def test_heterodyned_worker_refuses_inverse_spectrum_truncation(workers):
    _, het = workers
    packed, _ = het((REF_ROW, {"inv_spec_trunc_time": 8.0}))
    assert "inverse-spectrum truncation" in packed["_error"]


def test_precompute_hooks_from_env(monkeypatch):
    monkeypatch.delenv("RIFT_RESIDENT_PRECOMPUTE_WORKER_FN", raising=False)
    monkeypatch.delenv("RIFT_RESIDENT_PRECOMPUTE_INIT_FN", raising=False)
    assert _precompute_hooks_from_env() == {}
    # RIFT's own worker named through the hook is the object the pool uses by default
    monkeypatch.setenv("RIFT_RESIDENT_PRECOMPUTE_WORKER_FN", "RIFT.ledger.backends._cpu_precompute:_worker_precompute_row")
    monkeypatch.setenv("RIFT_RESIDENT_PRECOMPUTE_INIT_FN", "RIFT.ledger.backends._cpu_precompute:_worker_init")
    hooks = _precompute_hooks_from_env()
    assert hooks == {"worker_fn": cpre._worker_precompute_row, "worker_init_fn": cpre._worker_init}
    monkeypatch.setenv("RIFT_RESIDENT_PRECOMPUTE_WORKER_FN", "RIFT.ledger.backends.hetero_precompute:worker")
    assert _precompute_hooks_from_env()["worker_fn"] is hetero.worker
    monkeypatch.setenv("RIFT_RESIDENT_PRECOMPUTE_WORKER_FN", "no_colon_here")
    with pytest.raises(ValueError):
        _precompute_hooks_from_env()

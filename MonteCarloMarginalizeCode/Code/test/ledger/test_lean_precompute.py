"""Lean row precompute against RIFT's own, through the resident worker contract.

RIFT's worker (``_cpu_precompute._worker_precompute_row``: lalsimutils.hlmoft and
PrecomputeLikelihoodTerms) is the reference; the lean one shares none of its arithmetic after the
waveform call, and for precessing IMRPhenomXPHM not the waveform call either.  CPU only.
"""
from __future__ import annotations

import ctypes
import os
import pickle
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
import pytest
import scipy.fft

lal = pytest.importorskip("lal")
pytest.importorskip("lalsimulation")

import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.lean_precompute as lean
from RIFT.ledger.backends.cupy_noloop import _precompute_pool_setup, cupy_settings
from test_hetero_precompute import CFG as HETERO_CFG, FMAX, SEGLEN, SRATE, _event, _worst_relative_error

CFG = dict(HETERO_CFG, l_max=4)
L_FRAME = {"fd_alignment_postevent_time": 2, "fd_L_frame": True}
PRECESSING = (32.0, 21.0, 0.3, 0.1, 0.2, -0.2, 0.1, -0.1)
ALIGNED = (32.0, 21.0, 0.0, 0.0, 0.4, 0.0, 0.0, -0.3)
LIGHT = (9.0, 5.0, 0.0, 0.0, 0.4, 0.0, 0.0, -0.3)       # modes reach the Nyquist frequency

# Roundoff.  Measured 2026-12-21 on ap41: at most 2e-14 over these cases.
TOL = 1e-10


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def workers(event, monkeypatch):
    data, psd = event
    for name, val in (("_W_CFG", dict(CFG)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(lean, "_EVENTS", {})
    return cpre._worker_precompute_row, lean.worker


# Every approximant once, with the other settings spread over the cases.
CASES = {
    "XPHM-precessing": (PRECESSING, "IMRPhenomXPHM", dict(extra_waveform_kwargs=L_FRAME)),
    "XPHM-J-frame-lmax3-pregrid": (PRECESSING, "IMRPhenomXPHM", dict(l_max=3, q_time_pregrid_factor=2)),
    "XPHM-aligned-threshold": (ALIGNED, "IMRPhenomXPHM", dict(extra_waveform_kwargs=L_FRAME, ignore_threshold=1e-4)),
    "XPHM-lal-args": (PRECESSING, "IMRPhenomXPHM", dict(extra_waveform_kwargs=dict(
        L_FRAME, extra_waveform_args={"PhenomXPrecVersion": 102}))),
    "XO4a-precessing-threshold": (PRECESSING, "IMRPhenomXO4a", dict(extra_waveform_kwargs=L_FRAME, ignore_threshold=1e-3)),
    "XPNR-precessing": (PRECESSING, "IMRPhenomXPNR", dict(extra_waveform_kwargs=L_FRAME)),
    "XHM-band-to-nyquist": (LIGHT, "IMRPhenomXHM", dict(inv_spec_trunc_time=1.0, fmax=SRATE / 2)),
    "HM-no-condition": (ALIGNED, "IMRPhenomHM", dict(extra_waveform_kwargs=dict(L_FRAME, no_condition=True))),
}


class HostKernels:
    """cuda_lean_row.cu built by the host's C compiler."""

    def __init__(self):
        cc = shutil.which("cc") or shutil.which("gcc") or shutil.which("clang")
        if cc is None:
            pytest.skip("no C compiler")
        src = Path(lean.__file__).resolve().parents[2] / lean.KERNEL_FILE
        with tempfile.TemporaryDirectory() as d:
            subprocess.run([cc, "-x", "c", "-O2", "-shared", "-fPIC", "-DLEAN_HOST", str(src), "-o", d + "/k.so", "-lm"], check=True)
            self._lib = ctypes.CDLL(d + "/k.so")

    def run(self, name, total, *args):
        # The GPU starts a thread for each of ``total`` elements; here the loops run by themselves.
        n = [int(a) for a in args if isinstance(a, np.int32)]
        assert total == (n[1] if name == "lean_twist" else n[4] * n[2] * n[3] if name == "lean_window" else n[4] * n[3] * n[1])
        fn = getattr(self._lib, name)
        fn.restype = None
        assert all(isinstance(a, np.int32) or a.flags.c_contiguous for a in args)
        fn(*[ctypes.c_int(int(a)) if isinstance(a, np.int32) else ctypes.c_void_p(a.ctypes.data) for a in args])


def _split_worker(xp=np, fft=scipy.fft, kernels=None):
    """The "lean-gpu" row on ``xp``: the pool's half, sent through pickle, and the engine's half."""
    def send(x):
        return pickle.loads(pickle.dumps(x))

    rows = lean.DeviceRows(xp, fft, kernels or HostKernels(), lambda args: send(lean.event_state(args)))

    def run(args):
        packed, t = rows.finish(send(lean.device_worker(args)))
        get = lambda a: a.get() if hasattr(a, "get") else a
        return {k: v if k == "_error" else (*(get(a) for a in v[:3]), *v[3:]) for k, v in packed.items()}, t
    return run


@pytest.mark.parametrize("route", ["lean", "lean-gpu"])
@pytest.mark.parametrize("case", sorted(CASES))
def test_lean_worker_reproduces_stock_worker(workers, case, route, monkeypatch):
    """Protects: Q, U, V, epoch and modes of a row.  Oracle: reference (RIFT's row precompute)."""
    stock, fast = workers
    fast = fast if route == "lean" else _split_worker()
    row, approx, over = CASES[case]
    over = dict(over, approx=approx)
    monkeypatch.setattr(cpre, "_W_FMAX", over.pop("fmax", FMAX))
    a, b = stock((row, over))[0], fast((row, over))[0]
    err = _worst_relative_error(a, b)
    print("%s relative error %.2e" % (case, err))
    assert err < TOL
    for det in a:
        assert a[det][3] == b[det][3] and a[det][4] == b[det][4]        # epoch and mode order


# LAL cannot set up the MSA angles here and switches its modes to NNLO ones.  The first row is from a
# GW150914 run, where the lean precompute once read 157 nat below RIFT's.
NO_MSA = ((50.29532514702266, 40.639531566564365, -0.0646093082779596, -0.0017592586137887172, -0.42518971361608837,
           -0.2867468437995274, 0.3179171818754111, -0.2914787811761798),
          (33.16196418295685, 21.05052416829846, -0.05954879278994479, -0.15577626120592927, 0.04034644300514885,
           -0.3404371968771927, 0.011444250292569848, -0.7671756442284531))


@pytest.mark.parametrize("route", ["lean", "lean-gpu"])
@pytest.mark.parametrize("row", NO_MSA)
def test_lean_follows_lal_where_msa_angles_fail(workers, row, route):
    """Protects: the waveform where LAL changes precession angles.  Oracle: reference (RIFT's row precompute)."""
    stock, fast = workers
    fast = fast if route == "lean" else _split_worker()
    over = dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME, reference_freq=20.0, fmin_template=20.0)
    a = stock((row, over))[0]
    nnlo = dict(over, extra_waveform_kwargs=dict(L_FRAME, extra_waveform_args={"PhenomXPrecVersion": 102}))
    assert _worst_relative_error(a, stock((row, nnlo))[0]) == 0.0     # LAL did fall back: the row tests something
    assert _worst_relative_error(a, fast((row, over))[0]) < TOL


def test_lean_follows_lal_where_an_angle_is_not_finite(workers, monkeypatch):
    """Protects: a point whose precession angles come back non-finite takes LAL's own modes instead of a
    failed or wrong row.  Oracle: reference (RIFT's row precompute, which does not call that function)."""
    import lalsimulation as lalsim

    stock, fast = workers
    real, called = lalsim.SimIMRPhenomXPMSAAngles, []

    def angles(*args):
        out = real(*args)
        out[1].data.data[7] = np.nan
        called.append(1)
        return out

    monkeypatch.setattr(lalsim, "SimIMRPhenomXPMSAAngles", angles)
    over = dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME)
    a, b = stock((PRECESSING, over))[0], fast((PRECESSING, over))[0]
    assert called and "_error" not in b and _worst_relative_error(a, b) < TOL


def _copy(series, scale=1.0, shift=0, length=None):
    """The series times ``scale`` (number or array), ``shift`` samples later, or its first ``length`` bins."""
    n = length or series.data.length
    make = lal.CreateREAL8FrequencySeries if isinstance(series, lal.REAL8FrequencySeries) else lal.CreateCOMPLEX16FrequencySeries
    out = make(series.name, series.epoch + shift / SRATE, series.f0, series.deltaF, series.sampleUnits, n)
    out.data.data = (series.data.data * scale)[:n]
    return out


@pytest.mark.parametrize("route", ["lean", "lean-gpu"])
def test_detectors_with_their_own_psd_and_start_time(workers, event, route, monkeypatch):
    """Protects: weights, data and start time are each detector's own.  Oracle: reference (RIFT's row precompute)."""
    stock, fast = workers
    fast = fast if route == "lean" else _split_worker()
    data, psd = event
    f = np.arange(psd["H1"].data.length) / SEGLEN
    line = np.where(np.abs(f - 60.0) < 1.0, 0.0, 1.0)                  # bins without weight inside the band
    monkeypatch.setattr(cpre, "_W_DATA", {"H1": data["H1"], "L1": _copy(data["L1"], shift=37),
                                          "V1": _copy(data["H1"], 0.4 - 0.3j, shift=-190)})
    monkeypatch.setattr(cpre, "_W_PSD", {"H1": psd["H1"], "L1": _copy(psd["L1"], 1.0 + (f / 100.0) ** 2),
                                         "V1": _copy(psd["H1"], 3.0 * line * (f >= 45.0))})
    over = dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME)
    # one process, one cache: a later row under other settings must not reuse the first one's weights or tapers
    for more in ({}, {"fmin_template": 45.0}, {"extra_waveform_kwargs": dict(L_FRAME, fd_standoff_factor=0.7)}):
        a, b = stock((PRECESSING, dict(over, **more)))[0], fast((PRECESSING, dict(over, **more)))[0]
        assert _worst_relative_error(a, b) < TOL
        assert [a[det][3] for det in a] == [b[det][3] for det in a]


def test_backend_finishes_split_rows(workers):
    """Protects: the engine's half runs wherever the backend takes a pool result: lease rows, single points and the
    sky pilot.  Oracle: reference (the lean row)."""
    from collections import deque
    from types import SimpleNamespace
    from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend

    args = (PRECESSING, dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME))
    want = lean.worker(args)[0]
    be = object.__new__(CupyNoLoop2DSkyBackend)
    be._device_rows = lean.DeviceRows(np, scipy.fft, HostKernels(), lean.event_state)
    be._pool = SimpleNamespace(get_row=lambda i: lean.device_worker(args), precompute_one=lambda *a, **k: lean.device_worker(args))
    be._pilot_cache, be._row_overrides, be._lease_overrides, be._routes, be._route_ref_idx = {}, {}, {}, {}, {}
    be._pilot, be._run_dir, be._cancel_requested = {"pilot_points": 1}, None, False
    row = tuple(PRECESSING)
    be._row_idx_queue = {row: deque([0, 1])}
    pilot = be._pilot_items([row], 1, {})
    for got in (pilot[0][1], be._fetch_packed(row)[0], be._fetch_packed(row)[0], be._fetch_packed(row)[0]):
        assert _worst_relative_error(want, got) < TOL      # pilot, its cached row, the lease queue, a single point


def test_every_element_gets_a_thread():
    from types import SimpleNamespace

    sizes = []
    mod = SimpleNamespace(get_function=lambda name: lambda grid, block, args: sizes.append(grid[0] * block[0]))
    k = lean.CudaKernels(SimpleNamespace(RawModule=lambda code: mod))
    for total in (1, 127, 128, 129, 100000):
        k.run("lean_gram", total)
        assert total <= sizes[-1] < total + 128


@pytest.mark.parametrize("route", ["lean", "lean-gpu"])
def test_non_finite_overlaps_fail_the_row(workers, event, route, monkeypatch):
    """Protects: a NaN in the data becomes a failed row, not a number."""
    data, _ = event
    bad = np.ones(data["L1"].data.length)
    bad[len(bad) // 2 + 60 * int(SEGLEN)] = np.nan
    monkeypatch.setattr(cpre, "_W_DATA", dict(data, L1=_copy(data["L1"], bad)))
    run = workers[1] if route == "lean" else _split_worker()
    assert "on-finite" in run((PRECESSING, dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME)))[0]["_error"]


def test_a_device_failure_is_not_a_failed_point(workers, monkeypatch):
    """Protects: an error of the GPU reaches the engine; an error of the row marks the row.  A device error
    recorded as a failed row would give the point zero weight."""
    class DeviceError(RuntimeError):
        pass

    def broken(kind):
        def fail(*a, **k):
            raise kind("lost")
        return fail

    args = (PRECESSING, dict(approx="IMRPhenomXPHM", extra_waveform_kwargs=L_FRAME))
    monkeypatch.setattr(lean.DeviceRows, "_arrays", broken(ValueError))
    assert "lost" in _split_worker()(args)[0]["_error"]
    monkeypatch.setattr(lean.DeviceRows, "_arrays", broken(DeviceError))
    with pytest.raises(DeviceError):
        _split_worker()(args)
    monkeypatch.setattr(cpre, "_W_DATA", None)              # a broken pool process, not a bad point either
    with pytest.raises(RuntimeError, match="not initialized"):
        _split_worker()(args)


@pytest.mark.skipif(os.environ.get("RIFT_FUSED_ROW_TEST_GPU") != "1", reason="needs a GPU")
@pytest.mark.parametrize("case", sorted(CASES))
def test_lean_gpu_on_the_gpu(workers, case, monkeypatch):
    """Protects: the engine's half with CuPy.  Oracle: reference (RIFT's row precompute)."""
    import cupy
    import cupyx.scipy.fft

    row, approx, over = CASES[case]
    over = dict(over, approx=approx)
    monkeypatch.setattr(cpre, "_W_FMAX", over.pop("fmax", FMAX))
    a, b = workers[0]((row, over))[0], _split_worker(cupy, cupyx.scipy.fft, lean.CudaKernels(cupy))((row, over))[0]
    err = _worst_relative_error(a, b)
    print("%s relative error %.2e" % (case, err))
    assert err < TOL and [a[d][3:] for d in a] == [b[d][3:] for d in a]


def test_lean_refuses_a_sample_count_that_is_not_a_power_of_two(workers, event, monkeypatch):
    data, _ = event
    monkeypatch.setattr(cpre, "_W_DATA", {det: _copy(d, length=12288) for det, d in data.items()})
    assert "power-of-two" in lean.worker((PRECESSING, {"approx": "IMRPhenomXPHM"}))[0]["_error"]


def test_lean_refuses_what_it_does_not_reproduce(workers):
    _, fast = workers
    for approx in ("IMRPhenomD", "SEOBNRv4HM_ROM"):
        assert "covers" in fast((ALIGNED, {"approx": approx}))[0]["_error"]
    stray = dict(L_FRAME, fmin_backstop=5)
    assert "fmin_backstop" in fast((ALIGNED, {"approx": "IMRPhenomXHM", "extra_waveform_kwargs": stray}))[0]["_error"]


@pytest.mark.parametrize("row, approx", [(PRECESSING, "IMRPhenomXPHM"), (ALIGNED, "IMRPhenomXHM")])
def test_tidal_columns_are_refused_unless_zero(workers, row, approx):
    """Protects: a row's deformability is never dropped.  Oracle: reference (LAL refuses it for these models)."""
    stock, fast = workers
    over = {"approx": approx, "extra_waveform_kwargs": L_FRAME}
    for lams in ((400.0, 0.0), (0.0, 600.0)):
        assert "_error" in stock((row + lams, over))[0]
        assert "no tides" in fast((row + lams, over))[0]["_error"]
    assert _worst_relative_error(stock((row + (0.0, 0.0), over))[0], fast((row + (0.0, 0.0), over))[0]) < TOL


def test_rift_run_refuses_a_tidal_prior_with_lean(tmp_path):
    code = Path(__file__).resolve().parents[2]
    out = subprocess.run(
        [sys.executable, str(code / "bin" / "rift-run"), "run", "--run-dir", str(tmp_path / "r"), "--mc-range", "[1.1,1.3]",
         "--eta-range", "[0.2,0.25]", "--chi-max", "0.05", "--lambda1-range", "[0,1000]", "--lambda2-range", "[0,1000]",
         "--resident-backend", "cupy-noloop-2dsky", "--resident-precompute", "lean"],
        env=dict(os.environ, PYTHONPATH=str(code)), capture_output=True, text=True, timeout=120)
    assert out.returncode != 0 and "lean does not support tidal priors" in out.stderr
    assert not (tmp_path / "r").exists()


def test_precompute_setting_selects_the_lean_worker():
    settings = cupy_settings({"precompute": "lean"})
    cfg = dict(CFG, approx="IMRPhenomXPHM")
    assert _precompute_pool_setup(settings, cfg) == (cfg, {"worker_fn": lean.worker, "worker_init_fn": lean.worker_init})
    assert _precompute_pool_setup(cupy_settings({"precompute": "lean-gpu"}), cfg)[1]["worker_fn"] is lean.device_worker
    with pytest.raises(ValueError):
        _precompute_pool_setup(settings, dict(CFG, approx="SEOBNRv4PHM"))       # refused when the engine starts
    with pytest.raises(ValueError):
        cupy_settings({"precompute": "lean", "hetero_n_bins": 5000})

"""Tests of the engine setting joint_azimuth: split filters (lean_precompute.split_row) and the row averaged over the common
azimuth of the in-plane spins (fused_row.integrate_azimuths).  Zero-noise signals in two detectors, real LAL waveforms,
the kernels built for the host.  CPU, no frames.  RIFT_FUSED_ROW_TEST_GPU=1 runs the same checks with cupy."""
import importlib.util
import math
import os
from importlib.machinery import SourceFileLoader
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

lal = pytest.importorskip("lal")
lalsim = pytest.importorskip("lalsimulation")

import test_fused_row as TF
import test_sky_proposal_and_backends as T
import RIFT.lalsimutils as lsu
import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.lean_precompute as lean
import RIFT.likelihood.factored_likelihood as fl
from RIFT.ledger.backends import _sky_proposal, cupy_noloop, engine_settings, fused_row

T0, SRATE, FMAX, DETS = 1400000000.0, 2048.0, 900.0, ("H1", "L1")
TRUTH = (1.1, -0.4, 0.9, 0.7, 0.4)                          # ra, dec, phiref, incl, psi
L_FRAME = {"fd_alignment_postevent_time": 2, "fd_L_frame": True}
ON = {"integrator": "fused", "precompute": "lean", "joint_azimuth": "integrated"}


def _row(mc, delta, s1z, s2z, s1x, s1y, s2x, s2y):
    M = mc / ((1 - delta**2) / 4) ** 0.6
    return (M * (1 + delta) / 2, M * (1 - delta) / 2, s1x, s1y, s1z, s2x, s2y, s2z)


# name: (point, SNR, segment in s).  "st" has its likelihood on a tenth of the azimuths, "s60" on most of them.
EVENTS = {"st": (_row(8.24, 0.53, 0.5, 0.02, -0.29, -0.06, 0.45, 0.25), 36.0, 16.0),
          "s60": (_row(28.3, 0.2, 0.1, 0.1, 0.34, 0.0, 0.05, 0.098), 60.0, 4.0),
          "weak": (_row(28.3, 0.2, 0.1, 0.1, 0.34, 0.0, 0.05, 0.098), 9.0, 4.0)}


def _turned(row, phi):
    c, s, r = math.cos(phi), math.sin(phi), list(row)
    for i in (2, 5):
        r[i], r[i + 1] = c * row[i] - s * row[i + 1], s * row[i] + c * row[i + 1]
    return tuple(r)


def _config(seglen, approx="IMRPhenomXPHM", **kw):
    return dict(approx=approx, ampO=-1, phaseO=-1, taper="TAPER_START", fmin_template=20.0, reference_freq=20.0, event_time=T0,
                inv_spec_trunc_time=0.0, internal_data_storage_window_half=0.06, l_max=4, data_start_time=T0 - seglen + 2,
                data_end_time=T0 + 2, extra_waveform_kwargs=dict(L_FRAME), **kw)


@pytest.fixture
def event(monkeypatch):
    """Puts a signal of EVENTS in the precompute worker's globals, as worker_init does from frames."""
    def make(name, approx="IMRPhenomXPHM", extra=None):
        row, snr, seglen = EVENTS[name]
        N, psd, data = int(seglen * SRATE), {}, {}
        f = np.maximum(np.arange(N // 2 + 1) / seglen, 5.0)
        grid = np.geomspace(5.0, f[-1], 2000)
        val = [lalsim.SimNoisePSDaLIGOZeroDetHighPower(x) for x in grid]
        for d in DETS:
            psd[d] = lal.CreateREAL8FrequencySeries("psd", lal.LIGOTimeGPS(0), 0.0, 1 / seglen, lal.DimensionlessUnit, N // 2 + 1)
            psd[d].data.data[:] = np.exp(np.interp(np.log(f), np.log(grid), np.log(val)))
        cfg = _config(seglen, approx)
        if extra:
            cfg["extra_waveform_kwargs"]["extra_waveform_args"] = extra
        P = cpre._make_waveform_params(row, dict(cfg, approx="IMRPhenomXPHM"), 1 / SRATE, 1 / seglen)
        P.radec = True
        P.phi, P.theta, P.phiref, P.incl, P.psi = TRUTH
        for _ in range(2):
            for d in DETS:
                P.detector = d
                data[d] = lsu.non_herm_hoff(P)
            norm = [lsu.ComplexIP(20.0, FMAX, SRATE / 2, 1 / seglen, psd[d], False, False, 0.0).norm(data[d]) for d in DETS]
            P.dist *= math.hypot(*norm) / snr
        for key, x in (("CFG", cfg), ("DATA", data), ("PSD", psd), ("DT", 1 / SRATE), ("DF", 1 / seglen), ("FMAX", FMAX)):
            monkeypatch.setattr(cpre, "_W_" + key, x)
        monkeypatch.setattr(lean, "_EVENTS", {})
        return row
    return make


def _pack(worker, row, over=None):
    got = worker((row, over))[0]
    assert "_error" not in got, got
    return got


class FixedSky(fused_row.FusedRows):
    """Every draw at the true sky, its orientation from the ridge proposal: the sky's own draws are tested elsewhere,
    and a sky fitted to a signal of SNR 60 would take most of this file's time."""

    def evaluate(self, up, seeds, i0, n, angles=None, **kw):
        if angles is not None:
            return super().evaluate(up, seeds, i0, n, angles=angles, **kw)
        xp, tot = self.xp, up["nrow"] * n
        ang, lpq = xp.asarray(np.tile([TRUTH[0], TRUTH[1], 0.0, 0.0, 0.0], (tot, 1))), xp.zeros(tot)
        self._set(nlm=self._ylm[up["modes"]][1], nterm=self._ylm[up["modes"]][2])
        self._draw_angles(xp.asarray(self.run.view(np.uint8)), up, xp.asarray(np.asarray(seeds, dtype=np.uint64)), tot, n, i0,
                          ang, lpq)
        return super().evaluate(up, seeds, 0, n, angles=ang)[0], self.k.host(lpq).reshape(-1, n), ang


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("azimuth") / "lut.npz")
    cfg = {"distance_marginalization": True, "distance_marginalization_lookup_table": path, "d_min": 20.0, "d_max": 3000.0,
           "l_max": 4, "time_interp": "cubic", "manual_logarithm_offset": 0.0}
    T._build_synthetic_distmarg_lut(path, dmin=20.0, dmax=3000.0)
    return cfg, cupy_noloop.validate_cupy_event_config(cfg), TF._kernels()


def _rows(table, joint="integrated", angle="ridge", cls=fused_row.FusedRows, half=0.01, **kw):
    cfg, lut, kernels = table
    dt = 1.0 / SRATE
    tv = fl.marginalization_time_grid(half, dt, xpy=np)
    w = fl._simps_weights(fl.time_quadrature_rule("simpson", np), len(tv), dt, np)
    fr = cls(kernels, DETS, {d: fl._detector_geometry(d, np) for d in DETS}, cfg, lut, T0, lal.GreenwichMeanSiderealTime(T0), tv,
             dt, dt, w, fl.distMpcRef, fl.SINC_HALFWIDTH_DEFAULT, angle_proposal=angle, joint_azimuth=joint, **kw)
    return fr


def _lnmean(x):
    """(log of the mean of exp(x), its relative standard error)."""
    w = np.exp(x - x.max())
    return x.max() + math.log(w.mean()), w.std(ddof=1) / w.mean() / math.sqrt(len(w))


# ---- split filters -------------------------------------------------------------------------------

@pytest.mark.parametrize("name,approx,extra,tol", [
    ("st", "IMRPhenomXPHM", None, 1e-6), ("s60", "IMRPhenomXPHM", None, 1e-6),
    ("s60", "IMRPhenomXPHM", {"PhenomXPrecVersion": 102}, 1e-6), ("s60", "IMRPhenomXPHM", {"PhenomXPrecVersion": 320}, 0.05),
    ("s60", "IMRPhenomXPNR", None, 0.05), ("s60", "IMRPhenomXO4a", None, 0.05)])
def test_split_filters_give_the_row_at_any_azimuth(event, table, name, approx, extra, tol):
    """Protects: the row made from the split filters at an azimuth is the row of the turned spins, by the twist (no extra
    arguments) and by two waveform calls.  Oracle: reference (the lean precompute of the turned point) at three angles and
    400 draws, half of them near the signal's own; in ln L at SNR 36 and 60."""
    row = event(name, approx, extra)
    split, fr, plain = _pack(lean.azimuth_worker, row), _rows(table), _rows(table, joint=None)
    assert {d: len(split[d][4]) for d in DETS} == dict.fromkeys(DETS, 33)
    rng = np.random.default_rng(3)
    ang = TF._angles(400, 4)
    ang[:200] = np.array(TRUTH) + rng.normal(size=(200, 5)) * 0.03
    for phi in (0.0, 0.9, 4.0):
        ref = _pack(lean.worker, _turned(row, phi))
        up = fr.at_azimuths(split, [phi])
        assert list(up["modes"]) == [tuple(lm) for lm in ref["H1"][4]]
        want = np.asarray(fr.k.host(plain.eval_given(ref, *fr.xp.asarray(ang).T)))
        got = fr.evaluate(up, [0], 0, len(ang), angles=ang)[0][0]
        err = np.max(np.abs(got - want)[np.isfinite(want)])
        print("%s %s %s at %.1f: largest ln L %.1f, largest difference %.1e" % (name, approx, extra, phi, want.max(), err))
        assert np.array_equal(np.isfinite(want), np.isfinite(got)) and err < tol


def _broken(monkeypatch, size):
    """A model whose amplitude follows the primary's azimuth as 1 + size cos(2 azimuth): the same at 0 and pi."""
    good = lean.row_waveform

    def row_waveform(P, *args, **kw):
        wf, a = good(P, *args, **kw), 1.0 + size * math.cos(2.0 * math.atan2(P.s1y, P.s1x))
        if "parts" in wf:
            wf["parts"]["C"] = {k: a * c for k, c in wf["parts"]["C"].items()}
        else:
            wf["X"] = a * wf["X"]
        return wf
    monkeypatch.setattr(lean, "row_waveform", row_waveform)


@pytest.mark.parametrize("approx", lean.AZIMUTH_APPROXIMANTS)
def test_an_engine_stops_where_two_calls_do_not_give_a_third(event, monkeypatch, approx):
    """Protects: the check at engine start passes the three models and stops the engine, its pool closed, for a model whose
    waveform depends on the azimuth in a way the two calls cannot see.  Oracle: a model broken by 1% at twice the azimuth."""
    event("s60", approx)
    be, closed = cupy_noloop.CupyNoLoop2DSkyBackend(), []
    be._event_cfg, be._meta = cpre._W_CFG, {"n_max_samples": 8192}
    be._pool = SimpleNamespace(call=lambda fn, arg: fn(arg), close=lambda: closed.append(1))
    res = lean.azimuth_check()
    print("%s: residual %.1e" % (approx, res))
    assert res < 2e-4
    be._check_joint_azimuth()
    assert not closed
    _broken(monkeypatch, 0.01)
    with pytest.raises(ValueError, match="two waveform calls do not give"):
        be._check_joint_azimuth()
    assert closed == [1]


# ---- rows -----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name,nodes,n", [("st", 64, 384), ("s60", 32, 384)])
def test_row_is_the_average_over_the_azimuth(event, table, name, nodes, n):
    """Protects: a row's ln Z is the log of the likelihood's average over azimuth and orientation, and its sigma is its
    scatter.  Oracle: brute force, a waveform for each of 32 or 64 other azimuths with its own draws, within 4 standard errors."""
    row = event(name)
    split, fr, plain = _pack(lean.azimuth_worker, row), _rows(table, cls=FixedSky), _rows(table, joint=None, cls=FixedSky)
    plain._angle_scan = 1
    got = [fr.integrate_azimuths(split, seed, 8192) for seed in (5, 6, 7)]
    z, sigma = np.array([g[0] for g in got]), np.array([g[1] for g in got])
    L, s = np.empty((2, nodes))
    for k in range(nodes):
        up = plain.upload([_pack(lean.worker, _turned(row, 2 * math.pi * (k + 0.37) / nodes))])
        L[k], s[k] = _lnmean(sum(plain.evaluate(up, [900 + k], 0, n)[:2])[0])
    w = np.exp(L - L.max())
    want, err = L.max() + math.log(w.mean()), math.sqrt(np.sum((w * s) ** 2)) / w.sum()
    print("%s: brute force %.4f +- %.4f, rows %s +- %s, n_eff %s, azimuths occupied %s" % (
        name, want, err, np.round(z, 4), np.round(sigma, 4), [int(g[2]) for g in got], [round(g[4]["occupied"], 1) for g in got]))
    assert all(g[3] == 8192 for g in got) and sigma.max() < 0.05 and err < 0.06
    assert abs(z.mean() - want) < 4 * math.hypot(err, np.sqrt(np.sum(sigma**2)) / 3)
    assert np.ptp(z) < 6 * sigma.max()


def test_row_with_its_pilot_and_sky(event, table):
    """Protects: the whole path of a run: a sky proposal fitted by the pilot over the azimuth, the row's sky draws, and
    integrate_row; the row has the same bits again, in smaller pieces and for any fused_rows, and others for another
    key.  Oracle: brute force over 12 turned waveforms with the same sky proposal at SNR 9; bit for bit."""
    row = event("weak")
    be, split, calls = cupy_noloop.CupyNoLoop2DSkyBackend(), _pack(lean.azimuth_worker, row), []
    cfg, lut, kernels = table
    fr = be._fused = _rows(table, half=0.02)
    xp = fr.xp
    be._event_cfg, be._detectors, be._gmst = cfg, DETS, float(lal.GreenwichMeanSiderealTime(T0))
    be._R_net = _sky_proposal.build_network_frame(*(lalsim.DetectorPrefixToLALDetector(d).location for d in DETS))
    be._cp, be._R_net_cp = xp if xp is not np else T._NumpyAsCupy(), xp.asarray(be._R_net)
    be._pilot = dict(be._pilot, pilot_draws=6144, pilot_points=1, pilot_stages=2, sky_components=4)
    be._fetch_packed = lambda _row: calls.append(1) or (split, 0.0)
    be._fit_sky_proposal_from_pilot([(row, split)])
    assert be.fit_settings()["joint_azimuth"] == "integrated"

    def one(seed):
        return fused_row.integrate_row(be, (1, 0, 0), row, seed, 6144, cupy_noloop.target_sigma_met)
    a, b = one(5), one(6)
    fr.rows_per_call = 8
    old = fused_row.MIX_BYTES
    try:
        fused_row.MIX_BYTES = 2**21
        again = one(5)
    finally:
        fused_row.MIX_BYTES = old
    assert (again[:3], again[4]) == (a[:3], a[4]) and a[0] != b[0] and a[4] == 6144 and len(calls) == 3

    plain = _rows(table, joint=None, half=0.02)
    plain.set_sky(be._sky_prop, be._R_net, be._gmst)
    L, s = np.empty((2, 12))
    for k in range(12):
        up = plain.upload([_pack(lean.worker, _turned(row, 2 * math.pi * (k + 0.37) / 12))])
        L[k], s[k] = _lnmean(sum(plain.evaluate(up, [900 + k], 0, 1024)[:2])[0])
    want, err = np.log(np.mean(np.exp(L))), math.sqrt(np.sum((np.exp(L) * s) ** 2)) / np.sum(np.exp(L))
    z, sigma = (a[0] + b[0]) / 2, math.hypot(a[1], b[1]) / 2
    print("SNR 9: brute force %.4f +- %.4f, rows %.4f +- %.4f" % (want, err, z, sigma))
    assert abs(z - want) < 4 * math.hypot(err, sigma) and max(err, sigma) < 0.1


def test_blocks_go_where_the_error_is():
    """Protects: the allocation uses the whole budget and leaves no azimuth without draws, also where the pilot found
    nothing.  Oracle: counts by hand."""
    x = np.full((32, 64), -np.inf)
    assert fused_row.azimuth_blocks(x, 96).tolist() == [3] * 32
    x[7] = np.random.default_rng(1).normal(size=64)
    got = fused_row.azimuth_blocks(x, 96)
    assert got.sum() == 96 and got.min() == 1 and got.argmax() == 7 and got[7] > 50


# ---- what is refused -------------------------------------------------------------------------------

def test_settings_that_joint_azimuth_refuses():
    """Protects: the setting is off by default, recorded when on, and refused beside what it does not cover."""
    assert cupy_noloop.cupy_settings({})["joint_azimuth"] is None
    assert engine_settings("cupy-noloop-2dsky", ON)["joint_azimuth"] == "integrated"
    for bad in ({"joint_azimuth": "on"}, {"integrator": None}, {"precompute": None}, {"precompute": "lean-gpu"},
                {"precompute": "heterodyne-modes"}, {"precompute": "heterodyne", "hetero_ref_row": "version"},
                {"extrinsic_draws": 4}, {"target_sigma": 0.1}, {"sky_proposal": "ring-bank"}, {"sky_proposal": "none"}):
        with pytest.raises(ValueError, match="joint_azimuth"):
            cupy_noloop.cupy_settings(dict(ON, **bad))
    settings = cupy_noloop.cupy_settings(ON)
    assert cupy_noloop._precompute_pool_setup(settings, _config(4.0))[1]["worker_fn"] is lean.azimuth_worker
    for bad in ({"approx": "IMRPhenomXHM"}, {"approx": "SEOBNRv5PHM"}, {"approx": "IMRPhenomTPHM"}, {"approx": "IMRPhenomHM"},
                {"extra_waveform_kwargs": {"fd_alignment_postevent_time": 2}}, {"reference_freq": 0.0}, {"ignore_threshold": 1e-4}):
        with pytest.raises(ValueError):
            cupy_noloop._precompute_pool_setup(settings, dict(_config(4.0), **bad))


def test_backend_refuses_calibration_and_short_rows(table):
    """Protects: calibration marginalization stays refused with the setting on, and so are too few draws for a row."""
    with pytest.raises(ValueError, match="calibration"):
        cupy_noloop.validate_cupy_event_config(dict(table[0], n_cal=100))
    be = cupy_noloop.CupyNoLoop2DSkyBackend()
    be._event_cfg, be._meta = _config(4.0), {"n_max_samples": 4096}
    be._pool = SimpleNamespace(call=None, close=lambda: None)
    with pytest.raises(ValueError, match="n_max_samples"):
        be._check_joint_azimuth()
    with pytest.raises(ValueError, match="draws a row"):
        _rows(table).integrate_azimuths({}, 1, 4096)


def test_points_that_joint_azimuth_refuses(event):
    """Protects: a tidal, eccentric or aligned-spin point, or a lease for another approximant, fails its row."""
    row = event("s60")
    ecc = {"grid_columns": ("m1", "m2", "a1x", "a1y", "a1z", "a2x", "a2y", "a2z", "eccentricity")}
    aligned = row[:2] + (0.0, 0.0, 0.3, 0.0, 0.0, 0.1)
    for point, over, why in ((row + (300.0, 400.0), None, "tides"), (row + (0.1,), ecc, "eccentric"), (aligned, None, "in-plane spin"),
                             (row, {"approx": "IMRPhenomXPNR"}, "started for another"), (row, {"approx": "IMRPhenomXHM"}, "covers")):
        assert why in lean.azimuth_worker((point, over))[0]["_error"]


def test_a_worker_refuses_it_for_a_run(tmp_path):
    """Protects: a worker started without rift-run's check (replay, an OSPool pilot, a respawn after engine.json was
    edited) does not add averaged rows to a run.  Oracle: ValueError; the same record without the setting loads."""
    import json
    from RIFT.ledger import resident

    (tmp_path / "config.json").write_text(json.dumps({"seed": 1}))
    for extra, fails in (({}, False), ({"joint_azimuth": "integrated"}, True)):
        (tmp_path / "engine.json").write_text(json.dumps(dict(engine_settings("cupy-noloop-2dsky", {}), **extra)))
        if fails:
            with pytest.raises(ValueError, match="joint_azimuth"):
                resident._load_meta_and_args(str(tmp_path), [], "cupy-noloop-2dsky", "network-2d")
        else:
            resident._load_meta_and_args(str(tmp_path), [], "cupy-noloop-2dsky", "network-2d")


def test_rift_run_refuses_it():
    """Protects: no run starts or resumes with the setting while no intrinsic block samples seven numbers."""
    path = str(Path(lean.__file__).resolve().parents[3] / "bin" / "rift-run")
    spec = importlib.util.spec_from_loader("rift_run_azimuth", SourceFileLoader("rift_run_azimuth", path))
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    none = SimpleNamespace(**{flag[2:].replace("-", "_"): None for flag in cli._SETTING_OPTION.values()}, resident_sky_proposal=None,
                           run_dir="x", resident_backend="cupy-noloop-2dsky")
    asked = SimpleNamespace(**dict(vars(none), resident_joint_azimuth="integrated"))
    record = {"mode": "resident"}
    cli.check_resident_settings(none, record)
    for call in (lambda: cli.first_start(asked), lambda: cli.check_resident_settings(asked, record),
                 lambda: cli.check_resident_settings(none, dict(record, joint_azimuth="integrated"))):
        with pytest.raises(SystemExit, match="seven intrinsic numbers"):
            call()

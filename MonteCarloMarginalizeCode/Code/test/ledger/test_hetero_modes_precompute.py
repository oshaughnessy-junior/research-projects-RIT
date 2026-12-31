"""Heterodyned row precompute for precessing IMRPhenomXPHM against RIFT's own, through the resident
worker contract.  RIFT's worker is the reference.  CPU only, synthetic data in memory."""
from __future__ import annotations

import json
import types

import numpy as np
import pytest

lal = pytest.importorskip("lal")
pytest.importorskip("lalsimulation")

import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_modes_precompute as modes
import RIFT.ledger.backends.lean_precompute as lean
import RIFT.likelihood.factored_likelihood as fl
from RIFT.ledger.backends.cupy_noloop import _precompute_pool_setup, cupy_settings
import test_hetero_precompute
from test_hetero_precompute import CFG as HETERO_CFG, EVENT_TIME, FMAX, SEGLEN, SRATE, _event

REF_ROW = (14.0, 12.0, 0.1, 0.05, 0.05, -0.1, 0.0, -0.03)
CFG = dict(HETERO_CFG, approx="IMRPhenomXPHM", l_max=4, hetero_ref_row=list(REF_ROW), hetero_n_bins=256,
           extra_waveform_kwargs={"fd_alignment_postevent_time": 2, "fd_L_frame": True})
# Chirp mass within a posterior width of the reference, spins far from it; the last row is 35% off in mass.
ROWS = {"precessing": (15.5, 10.85, 0.5, -0.3, 0.1, 0.2, 0.6, -0.2),
        "no-msa-angles": (15.642, 10.802, -0.037, 0.071, -0.044, -0.184, -0.112, -0.032),    # LAL uses NNLO ones here
        "aligned": (14.1, 11.92, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02),
        # LAL's precession angle swings between two nodes here; before this row took lean it was off by 0.67 nat
        "near-equal-mass": (12.9736, 12.9443, 0.3724, 0.5234, 0.6872, 0.3405, -0.0224, -0.8197),
        "node limit": (17.533, 15.154, 0.416, -0.264, -0.639, 0.007, -0.014, 0.374),        # 0.17 nat off without it
        "unresolved": (19.0, 16.0, 0.5, -0.3, 0.1, 0.2, 0.6, -0.2)}
TOL_LNL = 0.05      # nat, the line set for the method; peak ln L here is a few hundred


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def stock(event, monkeypatch):
    data, psd = event
    for name, val in (("_W_CFG", dict(CFG)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(lean, "_EVENTS", {})
    return cpre._worker_precompute_row


def _lnl(packed, pregrid=1):
    """Time-marginalized ln L at 32 extrinsic points about the synthetic signal's, by RIFT's NoLoop."""
    assert "_error" not in packed, packed
    packed = {d: p for d, p in packed.items() if d != "_route"}
    rng = np.random.default_rng(3)
    n = 32
    P = types.SimpleNamespace(
        phi=1.1 + rng.normal(0, 0.05, n), theta=0.3 + rng.normal(0, 0.05, n), incl=0.6 + rng.normal(0, 0.3, n),
        psi=rng.uniform(0, np.pi, n), phiref=rng.uniform(0, 2 * np.pi, n), dist=np.full(n, 400e6 * lal.PC_SI),
        radec=True, tref=EVENT_TIME, deltaT=1.0 / SRATE)
    t = np.arange(-int(0.05 * SRATE), int(0.05 * SRATE) + 1) / SRATE
    arrays = [{d: np.ascontiguousarray(p[i].T) if i == 0 else np.asarray(p[i]) for d, p in packed.items()} for i in (4, 0, 1, 2, 3)]
    return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(t, P, *arrays, Lmax=4, xpy=np, array_output=True,
                                                           q_deltaT=1.0 / SRATE / pregrid,
                                                           time_interp="nearest" if pregrid == 1 else "cubic")


@pytest.mark.parametrize("name", sorted(ROWS))
def test_ln_l_of_a_row(stock, name):
    """Protects: ln L of a row from the heterodyned precompute.  Oracle: reference (RIFT's row precompute)."""
    a, b = stock((ROWS[name], {}))[0], modes.worker((ROWS[name], {}))[0]
    La, Lb = _lnl(a), _lnl(b)
    print("%s: max |d ln L| %.4f nat, ln L up to %.1f" % (name, np.max(np.abs(La - Lb)), La.max()))
    assert np.max(np.abs(La - Lb)) < TOL_LNL
    for det in a:
        assert abs(a[det][3] - b[det][3]) < 1e-9 and list(a[det][4]) == list(b[det][4])     # epoch, mode order
    # which of the three error limits a row passes, and the route it takes for that or for its mass ratio
    P = cpre._make_waveform_params(ROWS[name], CFG, 1.0 / SRATE, 1.0 / SEGLEN)
    node, taper, leak = modes._event_for(cpre, CFG).coefficients(P)[2]
    over = (node > modes.MAX_NODE_ERROR, taper > modes.MAX_TAPER_ERROR, leak > modes.MAX_LEAK_ERROR)
    if name not in ("near-equal-mass", "unresolved"):
        assert over == (name == "node limit", False, False)
    assert b["_route"] == ("lean" if any(over) or name == "near-equal-mass" else "modes")


def test_ln_l_and_modes_without_the_l_frame_and_with_an_ignore_threshold(stock):
    """Protects: the frame and the mode list of a run without --internal-waveform-fd-L-frame and with
    --internal-precompute-ignore-threshold.  Oracle: reference (RIFT's row precompute)."""
    over = dict(ignore_threshold=1e-3, extra_waveform_kwargs={"fd_alignment_postevent_time": 2})
    a, b = stock((ROWS["precessing"], over))[0], modes.worker((ROWS["precessing"], over))[0]
    assert b["_route"] == "modes"
    kept = list(a["H1"][4])
    assert 2 < len(kept) < 21 and all(list(p[4]) == kept for d, p in b.items() if d != "_route")
    err = np.max(np.abs(_lnl(a) - _lnl(b)))
    print("J frame, %d modes: max |d ln L| %.4f nat" % (len(kept), err))
    assert err < TOL_LNL


def test_a_row_whose_tapers_differ_from_the_references_takes_lean(stock, monkeypatch):
    """Protects: ln L where hlmoft's time tapers cut other frequencies of the row than of the reference (0.56 nat
    here).  From 15 Hz the higher modes are longer than the segment.  Oracle: lean's arrays."""
    row, over = (16.688, 10.462, 0.165, -0.243, 0.224, -0.075, 0.253, -0.246), dict(fmin_template=15.0, reference_freq=15.0)
    cfg = dict(CFG, **over)
    node, taper, _ = modes._event_for(cpre, cfg).coefficients(cpre._make_waveform_params(row, cfg, 1.0 / SRATE, 1.0 / SEGLEN))[2]
    assert node < modes.MAX_NODE_ERROR and taper > modes.MAX_TAPER_ERROR
    # power the start taper removes is not leakage: from 20 Hz a light reference keeps its rows
    fits = dict(CFG, fmin_template=20.0, reference_freq=20.0)
    leak = modes._event_for(cpre, fits).coefficients(cpre._make_waveform_params(ROWS["aligned"], fits, 1.0 / SRATE, 1.0 / SEGLEN))[2][2]
    assert leak < 0.6 * modes.MAX_LEAK_ERROR
    monkeypatch.setattr(modes, "MAX_LEAK_ERROR", np.inf)        # the taper limit alone must reject it
    got = modes.worker((row, over))[0]
    assert got["_route"] == "lean" and np.array_equal(got["H1"][0], lean.worker((row, over))[0]["H1"][0])


@pytest.mark.parametrize("heavy, bank, off", [((1150.0, 29.0), False, 10.0), ((1150.0, 29.0), True, 10.0),
                                              ((700.0, 50.0), False, 1.0), ((420.0, 59.0), False, 0.04)])
def test_a_reference_that_ends_near_fmin_does_not_serve_lighter_rows(monkeypatch, heavy, bank, off):
    """Protects: ln L of a row whose reference has little signal of its own above fmin, only what the tapers moved
    there from fmin.  The node and taper limits pass this row, which is then wrong by more than ``off`` nat; the last
    case has twice the leakage limit.  Oracle: reference (RIFT's row precompute)."""
    row, light = (110.0, 75.0, 0.1, 0.0, 0.05, 0.0, 0.0, -0.1), [90.0, 60.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03]
    heavy = [*heavy, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0]
    segment = 4.0                                               # its tapers are the sharper for being short
    monkeypatch.setattr(test_hetero_precompute, "SEGLEN", segment)
    data, psd = _event(REF_ROW=tuple(light), FMIN=20.0)
    for p in psd.values():
        p.data.data *= 100.0                                    # peak ln L of order 100
    cfg = dict(CFG, fmin_template=20.0, reference_freq=20.0, hetero_ref_row=heavy, data_start_time=EVENT_TIME + 2.0 - segment)
    if bank:                                                    # the row is nearest the heavy one in these scales
        cfg.update(hetero_n_refs=2, hetero_ref_rows=[heavy, light], hetero_ref_scales=[1e6, 1e6, 1e6, 0.01])
    for name, val in (("_W_CFG", cfg), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / segment), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    for name in ("_EVENTS", "_BANKS"):
        monkeypatch.setattr(modes, name, {})
    monkeypatch.setattr(lean, "_EVENTS", {})
    want, got = _lnl(cpre._worker_precompute_row((row, {}))[0]), modes.worker((row, {}))[0]
    assert (got["_route"], got.pop("_hetero_ref_idx", None)) == (("modes", 1) if bank else ("lean", None))
    assert np.max(np.abs(_lnl(got) - want)) < TOL_LNL
    monkeypatch.setattr(modes, "MAX_LEAK_ERROR", np.inf)        # the case is real: without the limit the row is wrong
    wrong = modes.worker((row, {}))[0]
    assert wrong["_route"] == "modes" and wrong.pop("_hetero_ref_idx", 0) == 0
    print("without the limit: max |d ln L| %.3f nat, ln L up to %.1f" % (np.max(np.abs(_lnl(wrong) - want)), want.max()))
    assert np.max(np.abs(_lnl(wrong) - want)) > off


def test_two_references_in_one_process(stock):
    """Protects: a row uses its own version's summary data when a worker holds two.  Oracle: reference (RIFT's
    row precompute), and the first answer again after the second reference."""
    row, refs = ROWS["precessing"], [list(REF_ROW), [15.0, 11.2, 0.3, 0.0, 0.1, 0.0, 0.2, 0.1]]
    want = _lnl(stock((row, {}))[0])
    got = [modes.worker((row, {"hetero_ref_row": ref}))[0] for ref in refs + refs[:1]]
    assert all(p["_route"] == "modes" and np.max(np.abs(_lnl(p) - want)) < TOL_LNL for p in got)
    assert not np.array_equal(got[0]["H1"][0], got[1]["H1"][0]) and np.array_equal(got[0]["H1"][0], got[2]["H1"][0])


def test_three_unequal_detectors_with_a_q_pregrid(stock, event, monkeypatch):
    """Protects: each detector keeps its own strain, PSD and first sample.  Oracle: reference (RIFT's row
    precompute) on three detectors that differ in all three, with the Q grid twice as fine."""
    data, psd = {}, {}
    for det, source, scale, slope, late in (("H1", "H1", 1.0, 0.0, 0), ("L1", "L1", 1.7, 0.4, 5), ("V1", "H1", 3.0, -0.3, 11)):
        d, p = event[0][source], event[1][source]
        data[det] = lal.CreateCOMPLEX16FrequencySeries("d", d.epoch + late / SRATE, d.f0, d.deltaF, d.sampleUnits, d.data.length)
        data[det].data.data = d.data.data * (1.0 if det != "V1" else np.exp(0.7j))
        psd[det] = lal.CreateREAL8FrequencySeries("p", p.epoch, p.f0, p.deltaF, p.sampleUnits, p.data.length)
        f = np.maximum(np.arange(p.data.length) * p.deltaF, 1.0)
        psd[det].data.data = p.data.data * scale * (f / 100.0) ** slope
    monkeypatch.setattr(cpre, "_W_DATA", data)
    monkeypatch.setattr(cpre, "_W_PSD", psd)
    over = {"q_time_pregrid_factor": 2}
    a, b = stock((ROWS["precessing"], over))[0], modes.worker((ROWS["precessing"], over))[0]
    assert b["_route"] == "modes" and [a[d][3] for d in a] == pytest.approx([b[d][3] for d in a], abs=1e-9)
    assert np.max(np.abs(_lnl(a, 2) - _lnl(b, 2))) < TOL_LNL
    for det in a:                                               # and each detector alone
        assert np.max(np.abs(_lnl({det: a[det]}, 2) - _lnl({det: b[det]}, 2))) < TOL_LNL


def test_a_failure_of_the_fast_route_takes_lean(stock, monkeypatch):
    """Protects: a row is not lost to a numerical failure of the approximation.  Oracle: lean's arrays."""
    def fail(*_):
        raise FloatingPointError("no coefficients")
    monkeypatch.setattr(modes.ModesEvent, "coefficients", fail)
    got = modes.worker((ROWS["precessing"], {}))[0]
    assert got["_route"] == "lean"
    assert np.array_equal(got["H1"][0], lean.worker((ROWS["precessing"], {}))[0]["H1"][0])


def test_a_near_equal_mass_reference_does_not_shift_the_rows(stock):
    """Protects: ln L of a version's rows against its reference's precession angles, which were once part
    of the reference phase (1.24 nat here).  Oracle: reference (RIFT's row precompute)."""
    ref = [12.9673, 12.9372, -0.3797, 0.0642, 0.715, 0.2667, 0.3921, -0.7795]
    b = modes.worker((ROWS["precessing"], {"hetero_ref_row": ref}))[0]
    assert b["_route"] == "modes"
    assert np.max(np.abs(_lnl(b) - _lnl(stock((ROWS["precessing"], {}))[0]))) < TOL_LNL


def test_reference_is_the_best_row_of_earlier_versions(tmp_path):
    """Protects: a version's reference is the same row for every engine, restart and replay, and verify
    sees a row that used another.  Oracle: the rule written out by hand on eleven rows."""
    rows = [dict(v=v, s=s, i=i, status=st, lnL=x, point=[10.0 + v, 5.0 + i] + [0.0] * 6, precompute="modes")
            for v, s, i, st, x in [(1, 0, 0, "OK", -30.0), (1, 1, 0, "OK", -12.0), (1, 0, 1, "OK", -12.0),
                                   (1, 1, 1, "FAILED", None), (2, 0, 0, "OK", 4.0), (2, 1, 0, "OK", 3.0),
                                   (2, 0, 1, "FAILED", None), (3, 0, 0, "OK", 90.0), (3, 1, 0, "OK", -5.0),
                                   (3, 0, 1, "OK", 1.0)]]
    rows.append(dict(rows[5], i=2, lnL=50.0, point=[11.0, 10.95] + [0.0] * 6))      # near equal masses: never a reference
    (tmp_path / "ledger").mkdir()
    for n, part in enumerate((rows[5:], rows[:5])):             # the order of shards and lines does not matter
        (tmp_path / "ledger" / ("shard-v01-n%04d.jsonl" % n)).write_text("".join(json.dumps(r) + "\n" for r in part))
    want = {1: None, 2: ((1, 0, 1), rows[2]["point"]), 3: ((2, 0, 0), rows[4]["point"])}
    assert {v: modes.version_reference(str(tmp_path), v) for v in want} == want
    for r in rows:
        if want[r["v"]] is not None:
            r["hetero_ref"] = list(want[r["v"]][0])
    ledger = {(r["v"], r["s"], r["i"]): r for r in rows}
    assert modes.verify_references(ledger, True) == dict(routes={"1": {"modes": 3}, "2": {"modes": 3}, "3": {"modes": 3}},
                                                         versions_wrong={}, ok=True)
    rows[8]["hetero_ref"] = [1, 0, 1]
    assert list(modes.verify_references(ledger, True)["versions_wrong"]) == ["3"]


def test_reference_reads_a_keys_first_line_as_the_ledger_does(tmp_path):
    """Protects: a key written twice (FAILED, then OK on a retry) counts by its first line in shard-name
    order, as Run.ledger keeps it, so the engine and verify agree on the reference.  Oracle: the
    ledger's first-line rule applied by hand."""
    def row(s, i, st, x):
        return dict(v=1, s=s, i=i, status=st, lnL=x, point=[11.0, 5.0 + s] + [0.0] * 6, precompute="modes")
    (tmp_path / "ledger").mkdir()
    shards = [[row(0, 0, "OK", -3.0), row(1, 0, "FAILED", None)], [row(1, 0, "OK", 7.0)]]
    for n, part in enumerate(shards):
        (tmp_path / "ledger" / ("shard-v01-n%04d.jsonl" % n)).write_text("".join(json.dumps(r) + "\n" for r in part))
    ledger = {}
    for part in shards:
        for r in part:
            ledger.setdefault((r["v"], r["s"], r["i"]), r)
    ref = modes.version_reference(str(tmp_path), 2)
    assert ref == ((1, 0, 0), shards[0][0]["point"])
    ledger[(2, 0, 0)] = dict(v=2, s=0, i=0, status="OK", lnL=1.0, point=[12.0, 5.0] + [0.0] * 6,
                             precompute="modes", hetero_ref=list(ref[0]))
    assert modes.verify_references(ledger, True)["ok"]


def _echo_reference(args):
    return {"_route": json.dumps(args[1]["hetero_ref_row"])}, 0.0


def _no_init(_cfg):
    pass


def test_rows_of_a_mixed_lease_use_and_record_their_own_versions_reference(tmp_path):
    """Protects: replay, whose lease mixes versions, repeats rows exactly.  The lease goes through
    resident.execute_lease and the real process pool, whose workers answer with the reference they were
    given.  Oracle: version_reference."""
    from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend
    from RIFT.ledger.resident import execute_lease

    (tmp_path / "ledger").mkdir()
    old = [dict(v=v, s=0, i=0, status="OK", lnL=float(v), point=[10.0 + v, 5.0] + [0.0] * 6) for v in (1, 2)]
    (tmp_path / "ledger" / "shard-v01-n0000.jsonl").write_text("".join(json.dumps(r) + "\n" for r in old))
    versions = [3, 1, 2, 3, 2, 3, 1]                            # more rows than the pool has in flight
    grid = [[20.0 + j, 10.0] + [0.0] * 6 for j in range(len(versions))]
    np.savetxt(tmp_path / "lease.dat", [[0.0, 0.0] + g for g in grid])
    (tmp_path / "lease.json").write_text(json.dumps(dict(version=0, versions=versions, seed=1, n_max_samples=64,
                                                         keys=[[0, i] for i in range(len(versions))])))
    be = CupyNoLoop2DSkyBackend()
    be._run_dir, be._event_cfg, be._hetero_refs = str(tmp_path), {"manual_logarithm_offset": 0.0}, {}
    be._sky_proposal_mode, be._integrate_av_tiled = "none", lambda *_: (1.0, 0.1, 50.0, 0.0)
    be._cp = types.SimpleNamespace(cuda=types.SimpleNamespace(Stream=types.SimpleNamespace(
        null=types.SimpleNamespace(synchronize=lambda: None))))
    be._pool = cpre.SpawnPrecomputePool({}, n_workers=2, worker_init_fn=_no_init, worker_fn=_echo_reference)
    try:
        execute_lease(be, str(tmp_path / "lease.dat"), str(tmp_path / "lease.json"), str(tmp_path / "rows.jsonl"))
        again = json.loads(be._fetch_packed(grid[2])[0]["_route"])                  # a row asked for a second time
    finally:
        be._pool.close()
    rows = [json.loads(x) for x in (tmp_path / "rows.jsonl").read_text().splitlines()]
    want = {1: None, 2: old[0], 3: old[1]}
    assert [json.loads(r["precompute"]) for r in rows] == [want[v] and want[v]["point"] for v in versions]
    assert [r.get("hetero_ref") for r in rows] == [want[v] and [want[v][k] for k in "vsi"] for v in versions]
    assert again == old[0]["point"]


def test_bins_are_bounded_for_heterodyne_modes_only():
    """Protects: heterodyne-modes' memory grows with the bins squared (3.5 GB per worker at 1000), so
    more than 1024 is refused, naming the option; the plain heterodyne keeps its 5000 default."""
    assert cupy_settings({"precompute": "heterodyne-modes", "hetero_n_bins": 1024})["hetero_n_bins"] == 1024
    with pytest.raises(ValueError, match="--resident-hetero-n-bins"):
        cupy_settings({"precompute": "heterodyne-modes", "hetero_n_bins": 1025})
    assert cupy_settings({"precompute": "heterodyne", "hetero_ref_row": REF_ROW})["hetero_n_bins"] == 5000


def test_setting_selects_the_worker_and_refuses_other_configurations(stock, monkeypatch):
    assert cupy_settings({"precompute": "heterodyne-modes"})["hetero_ref_row"] == "version"
    settings = cupy_settings({"precompute": "heterodyne-modes", "hetero_ref_row": REF_ROW})
    assert settings["hetero_n_bins"] == 256 and settings["hetero_ref_row"] == list(REF_ROW)
    assert _precompute_pool_setup(settings, CFG)[1] == {"worker_fn": modes.worker, "worker_init_fn": modes.worker_init}
    with pytest.raises(ValueError):
        cupy_settings({"precompute": "heterodyne-modes", "hetero_ref_row": REF_ROW[:7]})
    for over in (dict(approx="IMRPhenomXPNR"), dict(inv_spec_trunc_time=8.0), dict(l_max=5),
                 dict(extra_waveform_kwargs={"extra_waveform_args": {"PhenomXPrecVersion": 102}})):
        with pytest.raises(ValueError):
            _precompute_pool_setup(settings, dict(CFG, **over))
    # a row sent without its version's reference is an error; one whose version has none takes lean
    assert "without its version" in modes.worker((ROWS["precessing"], {"hetero_ref_row": "version"}))[0]["_error"]
    assert modes.worker((ROWS["precessing"], {"hetero_ref_row": None}))[0]["_route"] == "lean"
    assert "no tides" in modes.worker((ROWS["precessing"] + (400.0, 0.0), {}))[0]["_error"]
    odd = types.SimpleNamespace(data=types.SimpleNamespace(length=3 * 2 ** 12))
    monkeypatch.setattr(cpre, "_W_DATA", {"H1": odd})
    assert "power of two" in modes.worker((ROWS["precessing"], {}))[0]["_error"]

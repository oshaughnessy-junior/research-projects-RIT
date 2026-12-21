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
from test_hetero_precompute import CFG as HETERO_CFG, EVENT_TIME, FMAX, SEGLEN, SRATE, _event

REF_ROW = (14.0, 12.0, 0.1, 0.05, 0.05, -0.1, 0.0, -0.03)
CFG = dict(HETERO_CFG, approx="IMRPhenomXPHM", l_max=4, hetero_ref_row=list(REF_ROW), hetero_n_bins=256,
           extra_waveform_kwargs={"fd_alignment_postevent_time": 2, "fd_L_frame": True})
# Chirp mass within a posterior width of the reference, spins far from it; then a row 35% off in mass.
ROWS = {"precessing": (15.5, 10.85, 0.5, -0.3, 0.1, 0.2, 0.6, -0.2),
        "no-msa-angles": (15.642, 10.802, -0.037, 0.071, -0.044, -0.184, -0.112, -0.032),    # LAL uses NNLO ones here
        "aligned": (14.1, 11.92, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02),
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


def _lnl(packed):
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
    return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(t, P, *arrays, Lmax=4, xpy=np, array_output=True)


@pytest.mark.parametrize("name", sorted(ROWS))
def test_ln_l_of_a_row(stock, name):
    """Protects: ln L of a row from the heterodyned precompute.  Oracle: reference (RIFT's row precompute)."""
    a, b = stock((ROWS[name], {}))[0], modes.worker((ROWS[name], {}))[0]
    La, Lb = _lnl(a), _lnl(b)
    print("%s: max |d ln L| %.4f nat, ln L up to %.1f" % (name, np.max(np.abs(La - Lb)), La.max()))
    assert np.max(np.abs(La - Lb)) < TOL_LNL
    for det in a:
        assert abs(a[det][3] - b[det][3]) < 1e-9 and list(a[det][4]) == list(b[det][4])     # epoch, mode order
    # the last row is here to exercise the lean route, and the others must not take it
    assert b["_route"] == ("lean" if name == "unresolved" else "modes")


def test_reference_is_the_best_row_of_earlier_versions(tmp_path):
    """Protects: a version's reference is the same row for every engine, restart and replay, and verify
    sees a row that used another.  Oracle: the rule written out by hand on ten rows."""
    rows = [dict(v=v, s=s, i=i, status=st, lnL=x, point=[10.0 + v, 5.0 + i] + [0.0] * 6, precompute="modes")
            for v, s, i, st, x in [(1, 0, 0, "OK", -30.0), (1, 1, 0, "OK", -12.0), (1, 0, 1, "OK", -12.0),
                                   (1, 1, 1, "FAILED", None), (2, 0, 0, "OK", 4.0), (2, 1, 0, "OK", 3.0),
                                   (2, 0, 1, "FAILED", None), (3, 0, 0, "OK", 90.0), (3, 1, 0, "OK", -5.0),
                                   (3, 0, 1, "OK", 1.0)]]
    (tmp_path / "ledger").mkdir()
    for n, part in enumerate((rows[5:], rows[:5])):             # the order of shards and lines does not matter
        (tmp_path / "ledger" / ("shard-v01-n%04d.jsonl" % n)).write_text("".join(json.dumps(r) + "\n" for r in part))
    want = {1: None, 2: ((1, 0, 1), rows[2]["point"]), 3: ((2, 0, 0), rows[4]["point"])}
    assert {v: modes.version_reference(str(tmp_path), v) for v in want} == want
    for r in rows:
        if want[r["v"]] is not None:
            r["hetero_ref"] = list(want[r["v"]][0])
    ledger = {(r["v"], r["s"], r["i"]): r for r in rows}
    assert modes.verify_references(ledger, True) == dict(routes={"1": {"modes": 3}, "2": {"modes": 2}, "3": {"modes": 3}},
                                                         versions_wrong={}, ok=True)
    rows[8]["hetero_ref"] = [1, 0, 1]
    assert list(modes.verify_references(ledger, True)["versions_wrong"]) == ["3"]


def test_rows_of_a_mixed_lease_use_their_own_versions_reference(tmp_path):
    """Protects: replay, whose lease mixes versions, repeats rows exactly.  Oracle: version_reference."""
    from RIFT.ledger.backends.base import LEASE_PATH_KEY
    from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend

    (tmp_path / "ledger").mkdir()
    old = [dict(v=v, s=0, i=0, status="OK", lnL=float(v), point=[10.0 + v, 5.0] + [0.0] * 6) for v in (1, 2)]
    (tmp_path / "ledger" / "shard-v01-n0000.jsonl").write_text("".join(json.dumps(r) + "\n" for r in old))
    lease = tmp_path / "lease.dat"
    np.savetxt(lease, [[0.0, 0.0, 20.0 + j, 10.0] + [0.0] * 6 for j in range(4)])
    sent = {}
    be = CupyNoLoop2DSkyBackend()
    be._run_dir, be._event_cfg, be._hetero_refs, be._sky_proposal_mode = str(tmp_path), {}, {}, "none"
    be._pool = types.SimpleNamespace(start_lease=lambda rows, **kw: sent.update(kw))
    be.prepare_lease({LEASE_PATH_KEY: str(lease), "versions": [3, 1, 2, 3]})
    assert [o["hetero_ref_row"] for o in sent["row_overrides"]] == [old[1]["point"], None, old[0]["point"], old[1]["point"]]


def test_setting_selects_the_worker_and_refuses_other_configurations(stock):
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

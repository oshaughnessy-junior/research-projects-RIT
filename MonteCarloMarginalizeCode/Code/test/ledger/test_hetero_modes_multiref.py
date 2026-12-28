"""Multi-reference medoid bank for heterodyne-modes precompute (IMRPhenomXPHM).

Covers deterministic farthest-first medoid selection, single-ref (hetero_n_refs=1) bit-exact
parity, multi-ref accuracy vs lean_precompute on real LALSuite IMRPhenomXPHM waveforms, fallback
gating, bank stats, CLI/engine.json wiring, verify_references, and mixed-version replay.
CPU only, synthetic data in memory.
"""
from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import os
import types

import numpy as np
import pytest

lal = pytest.importorskip("lal")
pytest.importorskip("lalsimulation")

import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_modes_precompute as modes
import RIFT.ledger.backends.lean_precompute as lean
from RIFT.ledger.backends import OPTIONAL_ENGINE_SETTINGS, engine_settings
from RIFT.ledger.backends.cupy_noloop import (
    CupyNoLoop2DSkyBackend,
    _precompute_pool_setup,
    cupy_settings,
)
from RIFT.ledger.resident import _load_meta_and_args, execute_lease
from test_hetero_modes_precompute import CFG, REF_ROW, ROWS, TOL_LNL, _lnl
from test_hetero_precompute import EVENT_TIME, FMAX, SEGLEN, SRATE, _event


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def worker_env(event, monkeypatch):
    data, psd = event
    for name, val in (
        ("_W_CFG", dict(CFG)),
        ("_W_DATA", data),
        ("_W_PSD", psd),
        ("_W_DT", 1.0 / SRATE),
        ("_W_DF", 1.0 / SEGLEN),
        ("_W_FMAX", FMAX),
    ):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(lean, "_EVENTS", {})
    monkeypatch.setattr(modes, "_EVENTS", {})
    monkeypatch.setattr(modes, "_BANKS", {})


def _rift_run_module():
    path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "bin", "rift-run")
    )
    loader = importlib.machinery.SourceFileLoader("rift_run_cli_multiref", path)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def _parse_rift_run(cli, argv):
    old = os.sys.argv
    try:
        os.sys.argv = ["rift-run"] + [str(x) for x in argv]
        return cli.parse()
    finally:
        os.sys.argv = old


# ---- 1. Deterministic multi-reference selection -----------------------------------------------


def test_select_references_medoid0_and_farthest_first_spread():
    """Medoid 0 equals _best_row, farthest-first spreads across (mc, eta, chi_eff, chi_p),
    and selection is invariant to input permutation."""
    pts = [
        # (v, s, i, lnL, point)
        (1, 0, 0, 50.0, [14.0, 12.0, 0.1, 0.0, 0.05, 0.0, 0.0, 0.0]),       # peak (medoid 0)
        (1, 0, 1, 49.0, [14.05, 11.95, 0.1, 0.0, 0.05, 0.0, 0.0, 0.0]),     # very close to peak
        (1, 0, 2, 46.0, [19.0, 16.0, 0.1, 0.0, 0.05, 0.0, 0.0, 0.0]),       # high mc corner
        (1, 0, 3, 45.0, [11.0, 9.0, 0.1, 0.0, 0.05, 0.0, 0.0, 0.0]),        # low mc corner
        (1, 0, 4, 44.0, [14.0, 12.0, 0.85, 0.0, -0.7, 0.0, 0.0, -0.7]),     # high chi_p, low chi_eff corner
        (1, 0, 5, 43.0, [20.0, 7.0, 0.0, 0.0, 0.8, 0.0, 0.0, 0.8]),         # low eta, high chi_eff corner
        (1, 0, 6, 99.0, [14.0, 13.95, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),       # near-equal-mass: excluded
        (1, 0, 7, 10.0, [30.0, 25.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),        # outside delta_lnL=15: excluded
    ]
    rows = [
        dict(v=v, s=s, i=i, status="OK", lnL=lnl, point=pt)
        for v, s, i, lnl, pt in pts
    ]
    rows.append(dict(v=1, s=1, i=0, status="FAILED", lnL=None, point=[15.0, 10.0] + [0.0] * 6))

    refs = modes.select_references(rows, n_refs=4, delta_lnL=15.0)
    assert len(refs) == 4
    assert refs[0] == modes._best_row(rows)
    assert refs[0][0] == (1, 0, 0)
    # Near-equal-mass (1,0,6), outside delta_lnL (1,0,7), and near-duplicate (1,0,1) should not be picked.
    chosen_keys = [k for k, _ in refs]
    assert (1, 0, 6) not in chosen_keys
    assert (1, 0, 7) not in chosen_keys
    assert (1, 0, 1) not in chosen_keys

    # Exact invariance under input permutation.
    rng = np.random.default_rng(123)
    for _ in range(5):
        perm = [rows[idx] for idx in rng.permutation(len(rows))]
        assert modes.select_references(perm, n_refs=4, delta_lnL=15.0) == refs


def test_select_references_tie_breaking_and_small_pools():
    """Symmetric equidistant candidates break ties deterministically by (-lnL, key); pools smaller
    than n_refs fall back to top rows and gracefully return fewer than n_refs if needed."""
    # Exact tie on lnL for medoid 0 -> lowest key (1, 0, 1) wins over (1, 1, 0).
    # Two equidistant points at mc +/- delta with same lnL -> lowest key (1, 0, 2) wins over (1, 0, 3).
    rows = [
        dict(v=1, s=1, i=0, status="OK", lnL=20.0, point=[14.0, 10.0] + [0.0] * 6),
        dict(v=1, s=0, i=1, status="OK", lnL=20.0, point=[14.0, 10.0] + [0.0] * 6),
        dict(v=1, s=0, i=3, status="OK", lnL=15.0, point=[14.0, 10.0, 0.0, 0.0, -0.5, 0.0, 0.0, -0.5]),
        dict(v=1, s=0, i=2, status="OK", lnL=15.0, point=[14.0, 10.0, 0.0, 0.0, 0.5, 0.0, 0.0, 0.5]),
    ]
    refs = modes.select_references(rows, n_refs=2)
    assert [k for k, _ in refs] == [(1, 0, 1), (1, 0, 2)]

    # Fewer than n_refs within delta_lnL: falls back to top valid rows outside delta_lnL.
    sparse = [
        dict(v=1, s=0, i=0, status="OK", lnL=100.0, point=[14.0, 10.0] + [0.0] * 6),
        dict(v=1, s=0, i=1, status="OK", lnL=50.0, point=[18.0, 12.0] + [0.0] * 6),
        dict(v=1, s=0, i=2, status="OK", lnL=10.0, point=[11.0, 8.0] + [0.0] * 6),
    ]
    got = modes.select_references(sparse, n_refs=5, delta_lnL=15.0)
    assert len(got) == 3
    assert got[0][0] == (1, 0, 0)
    assert set(k for k, _ in got) == {(1, 0, 0), (1, 0, 1), (1, 0, 2)}

    # Empty pool returns [].
    assert modes.select_references([], n_refs=4) == []


def test_version_references_first_line_rule_and_verify(tmp_path):
    """version_references obeys the first-line-per-key shard rule and agrees with verify_references."""
    (tmp_path / "ledger").mkdir()
    shard0 = [
        dict(v=1, s=0, i=0, status="OK", lnL=10.0, point=[14.0, 11.0] + [0.0] * 6, precompute="lean"),
        dict(v=1, s=0, i=1, status="OK", lnL=8.0, point=[18.0, 14.0] + [0.0] * 6, precompute="lean"),
        dict(v=1, s=1, i=0, status="FAILED", lnL=None, point=[12.0, 9.0] + [0.0] * 6, precompute="lean"),
    ]
    shard1 = [
        # Duplicate key (1,1,0) retrying as OK in a later shard must be ignored (first line was FAILED).
        dict(v=1, s=1, i=0, status="OK", lnL=99.0, point=[12.0, 9.0] + [0.0] * 6, precompute="lean"),
        dict(v=1, s=0, i=2, status="OK", lnL=7.0, point=[11.0, 8.0] + [0.0] * 6, precompute="lean"),
    ]
    for idx, part in enumerate((shard0, shard1)):
        (tmp_path / "ledger" / f"shard-v01-n{idx:04d}.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in part)
        )
    assert modes.version_references(str(tmp_path), 1, n_refs=3) == []
    refs_v2 = modes.version_references(str(tmp_path), 2, n_refs=3)
    assert [k for k, _ in refs_v2] == [(1, 0, 0), (1, 0, 1), (1, 0, 2)] or (
        refs_v2[0][0] == (1, 0, 0) and set(k for k, _ in refs_v2) == {(1, 0, 0), (1, 0, 1), (1, 0, 2)}
    )
    assert refs_v2[0] == modes.version_reference(str(tmp_path), 2)

    # verify_references accepts any member of the v2 bank and rejects an unknown ref key.
    ledger = {}
    for part in (shard0, shard1):
        for r in part:
            ledger.setdefault((r["v"], r["s"], r["i"]), r)
    ledger[(2, 0, 0)] = dict(v=2, s=0, i=0, status="OK", lnL=11.0, point=[17.5, 13.5] + [0.0] * 6,
                             precompute="modes", hetero_ref=list(refs_v2[1][0]))
    ledger[(2, 0, 1)] = dict(v=2, s=0, i=1, status="OK", lnL=10.5, point=[14.1, 11.0] + [0.0] * 6,
                             precompute="modes", hetero_ref=list(refs_v2[0][0]))
    res = modes.verify_references(ledger, True, n_refs=3)
    assert res["ok"] and res["routes"]["2"] == {"modes": 2}
    ledger[(2, 0, 2)] = dict(v=2, s=0, i=2, status="OK", lnL=9.0, point=[14.0, 11.0] + [0.0] * 6,
                             precompute="modes", hetero_ref=[1, 1, 0])
    bad = modes.verify_references(ledger, True, n_refs=3)
    assert not bad["ok"] and "2" in bad["versions_wrong"]


# ---- 2. Exact hetero_n_refs=1 parity ----------------------------------------------------------


def test_single_ref_parity_bit_identical(worker_env):
    """hetero_n_refs=1 takes the exact single-ref path and matches default bit for bit."""
    row = ROWS["precessing"]
    base, _ = modes.worker((row, {}))
    explicit1, _ = modes.worker((row, {"hetero_n_refs": 1}))
    assert base["_route"] == "modes" and explicit1["_route"] == "modes"
    assert "_hetero_ref_idx" not in base and "_hetero_ref_idx" not in explicit1
    assert set(base) == set(explicit1)
    for det in ("H1", "L1", "V1"):
        for k in (0, 1, 2):
            assert np.array_equal(base[det][k], explicit1[det][k])
        assert base[det][3] == explicit1[det][3] and base[det][4] == explicit1[det][4]


# ---- 3. Multi-ref accuracy, shared node-mode evaluation, and fallback -------------------------


def test_multiref_recovers_single_ref_fallbacks_accurately(worker_env, monkeypatch):
    """Rows that fail single-ref REF_ROW ('node limit' and 'unresolved') pass a 3-ref bank,
    agree with lean_precompute.worker within TOL_LNL, and reuse node modes when multiple refs
    are checked."""
    ref_bank = [
        list(REF_ROW),
        [18.2, 15.4, 0.3, -0.2, -0.3, 0.0, 0.1, 0.1],
        [11.2, 9.2, -0.2, 0.3, 0.2, 0.1, -0.1, 0.0],
    ]
    over_multi = {"hetero_ref_row": ref_bank[0], "hetero_ref_rows": ref_bank, "hetero_n_refs": 3}

    for name in ("precessing", "node limit", "unresolved"):
        row = ROWS[name]
        single = modes.worker((row, {}))[0]
        multi = modes.worker((row, over_multi))[0]
        ref_lean = lean.worker((row, {}))[0]

        if name in ("node limit", "unresolved"):
            assert single["_route"] == "lean"
            assert multi["_route"] == "modes"
            assert multi["_hetero_ref_idx"] == 1
        else:
            assert multi["_route"] == "modes"
            assert multi["_hetero_ref_idx"] == 0

        packed_m = {d: p for d, p in multi.items() if not d.startswith("_")}
        packed_l = {d: p for d, p in ref_lean.items() if not d.startswith("_")}
        err = float(np.max(np.abs(_lnl(packed_m) - _lnl(packed_l))))
        assert err < TOL_LNL, f"{name}: max |d ln L| = {err:.4f} >= {TOL_LNL}"

    # Verify bank stats reflect hits across multiple bank members.
    bank = next(iter(modes._BANKS.values()))
    st = bank.stats()
    assert st["n_refs"] == 3 and st["hits"][0] == 1 and st["hits"][1] == 2 and st["fallbacks"] == 0

    # Verify second-nearest fallback reuses jframe_modes (only 1 LAL mode call even when 2 refs checked).
    calls = []
    orig_jm = modes.jframe_modes

    def counted_jm(*a, **kw):
        calls.append(1)
        return orig_jm(*a, **kw)

    monkeypatch.setattr(modes, "jframe_modes", counted_jm)
    # Force ref 2 (low mass) to rank first for "node limit" so ref 2 fails and ref 1 succeeds.
    monkeypatch.setattr(bank, "rank_references", lambda _row: [2, 1, 0])
    P = cpre._make_waveform_params(ROWS["node limit"], CFG, 1.0 / SRATE, 1.0 / SEGLEN)
    arrays, ev, idx, err = bank.evaluate_row(ROWS["node limit"], P)
    assert arrays is not None and idx == 1 and err[0] <= modes.MAX_NODE_ERROR and err[1] <= modes.MAX_TAPER_ERROR
    assert len(calls) == 1


def test_multiref_falls_back_to_lean_when_all_refs_fail_or_near_equal_mass(worker_env):
    """When no reference passes both error gates (or on near-equal-mass rows), multi-ref routes
    to lean_precompute.worker with bit-identical arrays."""
    ref_bank = [
        list(REF_ROW),
        [18.2, 15.4, 0.3, -0.2, -0.3, 0.0, 0.1, 0.1],
    ]
    over_multi = {"hetero_ref_row": ref_bank[0], "hetero_ref_rows": ref_bank, "hetero_n_refs": 2}

    far_row = (35.0, 28.0, 0.4, -0.3, 0.2, 0.1, 0.2, -0.1)
    got_far = modes.worker((far_row, over_multi))[0]
    want_far = lean.worker((far_row, {}))[0]
    assert got_far["_route"] == "lean" and "_hetero_ref_idx" not in got_far
    assert np.array_equal(got_far["H1"][0], want_far["H1"][0])
    bank = next(iter(modes._BANKS.values()))
    assert bank.stats()["fallbacks"] == 1

    # Near-equal-mass row skips bank evaluation and takes lean directly.
    eq_row = ROWS["near-equal-mass"]
    got_eq = modes.worker((eq_row, over_multi))[0]
    want_eq = lean.worker((eq_row, {}))[0]
    assert got_eq["_route"] == "lean" and "_hetero_ref_idx" not in got_eq
    assert np.array_equal(got_eq["H1"][0], want_eq["H1"][0])


# ---- 4. CLI wiring, validation, refusals, engine.json round-trip, and replay ------------------


def test_settings_validation_and_refusals():
    """cupy_settings and engine_settings validate hetero_n_refs and refuse conflicting combos."""
    assert "hetero_n_refs" in OPTIONAL_ENGINE_SETTINGS
    assert cupy_settings({})["hetero_n_refs"] is None
    assert cupy_settings({"precompute": "heterodyne-modes"})["hetero_n_refs"] == 1
    st4 = cupy_settings({"precompute": "heterodyne-modes", "hetero_n_refs": 4})
    assert st4["hetero_n_refs"] == 4 and st4["hetero_ref_row"] == "version"
    cfg4, kw4 = _precompute_pool_setup(st4, CFG)
    assert cfg4["hetero_n_refs"] == 4 and kw4 == {"worker_fn": modes.worker, "worker_init_fn": modes.worker_init}
    # Single-ref with fixed hetero_ref_row is allowed.
    st1 = cupy_settings({"precompute": "heterodyne-modes", "hetero_ref_row": REF_ROW, "hetero_n_refs": 1})
    assert st1["hetero_n_refs"] == 1
    cfg1, _ = _precompute_pool_setup(st1, CFG)
    assert "hetero_n_refs" not in cfg1

    # Conflicting / invalid settings fail closed.
    for bad in (
        {"hetero_n_refs": 4},
        {"precompute": "lean", "hetero_n_refs": 4},
        {"precompute": "heterodyne", "hetero_ref_row": REF_ROW, "hetero_n_refs": 4},
        {"precompute": "heterodyne-modes", "hetero_n_refs": 0},
        {"precompute": "heterodyne-modes", "hetero_n_refs": -2},
        {"precompute": "heterodyne-modes", "hetero_n_refs": 17},
        {"precompute": "heterodyne-modes", "hetero_n_refs": True},
        {"precompute": "heterodyne-modes", "hetero_n_refs": 2.5},
        {"precompute": "heterodyne-modes", "hetero_ref_row": REF_ROW, "hetero_n_refs": 2},
    ):
        with pytest.raises(ValueError):
            cupy_settings(bad)

    with pytest.raises(ValueError):
        engine_settings("jax-distmarg-2dsky", {"hetero_n_refs": 4})


def test_cli_round_trip_and_backwards_compat(tmp_path):
    """bin/rift-run records --resident-hetero-n-refs in engine.json, enforces it on resume,
    refuses conflict with --resident-hetero-ref-row, and loads pre-existing engine.json."""
    cli = _rift_run_module()
    ile = tmp_path / "args_ile.txt"
    ile.write_text(
        "X --time-marginalization --vectorized --gpu --force-xpy --sampler-method AV "
        "--event-time 1126259462.4 --interpolate-time sinc --approximant IMRPhenomXPHM\n"
    )
    grid = tmp_path / "grid.dat"
    grid.write_text("# RIFT_HYPERPIPELINE_V1\n# lnL sigma_lnL m1 m2 a1x a1y a1z a2x a2y a2z\n")
    common = [
        "--ile-args-file", ile, "--grid-template", grid,
        "--mc-range", "[10,20]", "--eta-range", "[0.15,0.25]", "--chi-max", "0.9",
        "--set", "seed=7",
    ]
    run_dir = tmp_path / "run_multiref"
    opts = _parse_rift_run(cli, [
        "--run-dir", run_dir, "--resident-backend", "cupy-noloop-2dsky",
        "--resident-precompute", "heterodyne-modes", "--resident-hetero-n-refs", "4",
    ] + common)
    cli.first_start(opts)
    eng = json.loads((run_dir / "engine.json").read_text(encoding="utf-8"))
    assert eng["precompute"] == "heterodyne-modes" and eng["hetero_n_refs"] == 4

    # Matching resume succeeds; changing hetero_n_refs fails closed.
    cli.check_resident_settings(_parse_rift_run(cli, ["--run-dir", run_dir, "--resident-hetero-n-refs", "4"]), eng)
    with pytest.raises(SystemExit, match="--resident-hetero-n-refs"):
        cli.check_resident_settings(_parse_rift_run(cli, ["--run-dir", run_dir, "--resident-hetero-n-refs", "2"]), eng)

    # Fixed ref row + hetero_n_refs > 1 refused at first_start.
    bad_dir = tmp_path / "run_conflict"
    with pytest.raises(SystemExit, match="hetero_n_refs|hetero-n-refs"):
        cli.first_start(_parse_rift_run(cli, [
            "--run-dir", bad_dir, "--resident-backend", "cupy-noloop-2dsky",
            "--resident-precompute", "heterodyne-modes", "--resident-hetero-n-refs", "3",
            "--resident-hetero-ref-row", "14,12,0.1,0,0,0,0,0",
        ] + common))

    # Pre-existing engine.json without hetero_n_refs loads cleanly and defaults to 1.
    legacy = {k: v for k, v in eng.items() if k != "hetero_n_refs"}
    (run_dir / "engine.json").write_text(json.dumps(legacy), encoding="utf-8")
    _, meta = _load_meta_and_args(str(run_dir), [], "cupy-noloop-2dsky", "network-2d")
    assert cupy_settings(meta)["hetero_n_refs"] == 1


def _echo_bank_worker(args):
    row, over = args
    refs = over.get("hetero_ref_rows")
    if not refs:
        return {"_route": "lean"}, 0.0
    # Deterministic nearest medoid index in standardized coordinates, matching SummaryBank.rank_references.
    coords = np.array([modes._intrinsic_coords(r) for r in refs], dtype=np.float64)
    scales = np.asarray(over.get("hetero_ref_scales") or modes._coord_scales(coords), dtype=np.float64)
    c = np.array(modes._intrinsic_coords(row), dtype=np.float64)
    idx = int(np.argmin(np.sum(((coords - c) / scales) ** 2, axis=1)))
    return {"_route": "modes", "_hetero_ref_idx": idx}, 0.0


def _noop_init(_cfg):
    pass


def test_mixed_lease_multiref_replay_and_verify(tmp_path):
    """A mixed-version replay lease with hetero_n_refs=3 selects the exact deterministic bank per
    version, records each row's chosen bank member in hetero_ref, repeats identically on replay,
    and passes verify_references."""
    (tmp_path / "ledger").mkdir()
    v1_rows = [
        dict(v=1, s=0, i=0, status="OK", lnL=50.0, point=[14.0, 11.0, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0], precompute="lean"),
        dict(v=1, s=0, i=1, status="OK", lnL=48.0, point=[19.0, 15.0, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0], precompute="lean"),
        dict(v=1, s=0, i=2, status="OK", lnL=47.0, point=[11.0, 8.0, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0], precompute="lean"),
    ]
    v2_rows = [
        dict(v=2, s=0, i=0, status="OK", lnL=60.0, point=[15.0, 12.0, 0.3, 0.0, 0.2, 0.0, 0.0, 0.0], precompute="modes"),
    ]
    (tmp_path / "ledger" / "shard-v01-n0000.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in v1_rows + v2_rows)
    )
    versions = [1, 2, 2, 2, 3, 2]
    grid = [
        [14.2, 11.1, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0],
        [14.1, 11.0, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0],  # nearest v1_rows[0]
        [18.9, 14.9, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0],  # nearest v1_rows[1]
        [11.1, 8.1, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0],   # nearest v1_rows[2]
        [15.1, 12.1, 0.3, 0.0, 0.2, 0.0, 0.0, 0.0],  # v3: nearest v2_rows[0]
        [19.1, 15.1, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0],  # v2: nearest v1_rows[1]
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
        be._hetero_refs = {}
        be._hetero_n_refs = 3
        be._sky_proposal_mode = "none"
        be._integrate_av_tiled = lambda *_: (12.0, 0.1, 50.0, 0.0)
        be._cp = types.SimpleNamespace(cuda=types.SimpleNamespace(Stream=types.SimpleNamespace(
            null=types.SimpleNamespace(synchronize=lambda: None))))
        be._pool = cpre.SpawnPrecomputePool({}, n_workers=2, worker_init_fn=_noop_init, worker_fn=_echo_bank_worker)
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
    assert first[0]["precompute"] == "lean" and first[0].get("hetero_ref") is None
    assert first[1]["hetero_ref"] == [1, 0, 0]
    assert first[2]["hetero_ref"] == [1, 0, 1]
    assert first[3]["hetero_ref"] == [1, 0, 2]
    assert first[4]["hetero_ref"] == [2, 0, 0]
    assert first[5]["hetero_ref"] == [1, 0, 1]

    # Build combined ledger and verify with n_refs=3.
    ledger = {(r["v"], r["s"], r["i"]): r for r in v1_rows}
    for j, r in enumerate(first[1:], start=10):
        rec = dict(r, i=j)
        ledger[(rec["v"], rec["s"], rec["i"])] = rec
    ledger[(2, 0, 0)] = dict(v2_rows[0], hetero_ref=[1, 0, 0])
    assert modes.verify_references(ledger, True, n_refs=3)["ok"]

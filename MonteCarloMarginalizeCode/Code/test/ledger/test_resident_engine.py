"""Tests for the backend-agnostic PersistentResidentEngine protocol."""
from __future__ import annotations

import glob
import inspect
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import ModuleType

import numpy as np

try:
    import pytest  # noqa: F401
except ImportError:
    pytest = None

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(os.path.dirname(HERE))
RIFT_RUN = os.path.join(CODE, "bin", "rift-run")
if HERE not in sys.path:
    sys.path.insert(0, HERE)
if CODE not in sys.path:
    sys.path.insert(0, CODE)

import fake_engine  # noqa: E402
from RIFT.ledger import backends, controller, inproc, spool  # noqa: E402

SCHEMA_KEYS = {
    "v", "s", "i", "lease_row", "status", "lnL", "sigma", "effsamp",
    "ntotal", "key_seed", "point", "t_pre", "t_int", "t_like",
}


def _env(extra=None):
    env = dict(os.environ)
    pp = [CODE]
    if env.get("PYTHONPATH"):
        pp.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(pp)
    if extra:
        env.update(extra)
    return env


def _base_cmd(run_dir, extra=()):
    box = fake_engine.BOX
    return [
        sys.executable, "-B", RIFT_RUN,
        "--run-dir", str(run_dir),
        "--resident-backend", "fake",
        "--mc-range", json.dumps(box["mc_range"]),
        "--eta-range", json.dumps(box["eta_range"]),
        "--chi-max", str(box["chi_max"]),
        "--set", "seed=7",
        "--set", "learn_per_stream=250",
        "--set", "frozen_per_stream=250",
        "--set", "target_n_eff=500",
    ] + list(extra)


def _run_bounded(*args, **kwargs):
    kwargs.setdefault("timeout", 240)
    return subprocess.run(*args, **kwargs)


def _lease_worker_pids(run_dir):
    pids = {}
    for path in sorted(glob.glob(os.path.join(str(run_dir), "logs", "lease-*.log"))):
        text = open(path, encoding="utf-8", errors="replace").read()
        m = re.search(r"\[ledger resident\] pid=(\d+)", text)
        if m:
            pids[os.path.basename(path)] = int(m.group(1))
    return pids


def _assert_certified_known_answer(run_dir):
    cert = json.load(open(os.path.join(str(run_dir), "certificate.json"), encoding="utf-8"))
    est = cert["estimate"]
    assert cert["certified"] and cert["open_indices"] == 0
    assert abs(est["lnZ"]) < 4 * est["lnZ_err"]
    mc = est["params"]["mc"]
    assert abs(mc["mean"] - fake_engine.MU[0]) < 4 * mc["se_mean"]
    v = _run_bounded(
        [sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", str(run_dir)],
        env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert v.returncode == 0, v.stdout + v.stderr


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_multi_lease_pid_reuse_inproc(tmp_path):
    """(1a) Same persistent worker PID executes >=3 leases in inproc, certifies, and passes verify + replay."""
    run_dir = tmp_path / "inproc_reuse"
    out = _run_bounded(_base_cmd(run_dir), env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert out.returncode == 0, out.stdout + out.stderr

    eng = json.load(open(run_dir / "engine.json", encoding="utf-8"))
    assert eng["mode"] == "resident"
    assert eng["backend"] == "fake"
    assert eng["sky_proposal"] == "network-2d"
    assert eng["protocol_version"] == 1
    assert "--oneshot" in eng["command"]
    assert "--ipc-r" in eng["resident_command"]

    leases = [json.loads(x) for x in open(run_dir / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert len(leases) >= 3
    pids = _lease_worker_pids(run_dir)
    assert len(pids) == len(leases) >= 3
    assert len(set(pids.values())) == 1, f"expected single reused PID, got {pids}"
    worker_logs = glob.glob(str(run_dir / "logs" / "worker-[0-9]*.log"))
    assert len(worker_logs) == 1

    # Verify all 14 schema fields on written shard rows
    shard_files = sorted(glob.glob(str(run_dir / "ledger" / "shard-*.jsonl")))
    assert shard_files
    sample_row = json.loads(open(shard_files[0], encoding="utf-8").readline())
    assert SCHEMA_KEYS <= set(sample_row)

    _assert_certified_known_answer(run_dir)

    rep = _run_bounded(
        [sys.executable, "-B", RIFT_RUN, "replay", "--run-dir", str(run_dir), "--replay-keys", "8"],
        env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert rep.returncode == 0, rep.stdout + rep.stderr
    assert json.loads(rep.stdout)["identical"] == 8


def test_multi_lease_pid_reuse_spool(tmp_path):
    """(1b) Same persistent worker PID executes >=3 leases in spool, certifies, and passes verify."""
    run_dir = tmp_path / "spool_reuse"
    cmd = _base_cmd(run_dir, [
        "--transport", "spool", "--fleet", "4", "--min-lease-rows", "64", "--poll", "0.05", "--engines", "1",
    ])
    out = _run_bounded(cmd, env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert out.returncode == 0, out.stdout + out.stderr

    leases = [json.loads(x) for x in open(run_dir / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert len(leases) >= 6
    pids = _lease_worker_pids(run_dir)
    assert len(pids) == len(leases) >= 6
    assert len(set(pids.values())) == 1, f"expected single reused PID in spool, got {pids}"
    assert controller.Run(str(run_dir)).ledger()[1]["repeats"] == 0
    _assert_certified_known_answer(run_dir)


def test_c_level_fd_chatter_does_not_corrupt_ipc(tmp_path):
    """(2) C-level os.write(1/2) chatter lands in logs/<base>.log and worker-<pid>.log, never corrupting IPC."""
    run_dir = tmp_path / "chatter"
    cmd = _base_cmd(run_dir, [
        "--set", "learn_per_stream=20", "--set", "max_learn_versions=1",
    ])
    out = _run_bounded(
        cmd, env=_env({"LEDGER_FAKE_FD_CHATTER": "1"}),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert out.returncode == 4, out.stdout + out.stderr  # stops at max_learn_versions=1

    run = controller.Run(str(run_dir))
    pl = run.plan(1)
    rows, stat = run.ledger()
    assert stat["rows"] == int(pl["ok"].sum()) == 80

    lease_log = (run_dir / "logs" / "lease-v01-n0000.log").read_text(encoding="utf-8")
    assert "[fake-c-stdout] prepare_lease" in lease_log
    assert "[fake-c-stderr] integrate 1/" in lease_log

    worker_logs = glob.glob(str(run_dir / "logs" / "worker-[0-9]*.log"))
    assert len(worker_logs) == 1
    wtext = open(worker_logs[0], encoding="utf-8").read()
    assert "[fake-c-stdout] initialize" in wtext
    assert "[fake-c-stderr] initialize" in wtext


def test_order_invariance_and_oneshot_replay_bit_identical(tmp_path):
    """(3) Evaluating [A,B] vs [B,A] in one persistent worker vs --oneshot gives bit-identical rows."""
    run_dir = tmp_path / "order"
    init_cmd = _base_cmd(run_dir, [
        "--set", "learn_per_stream=5", "--set", "max_learn_versions=1", "--budget", "1",
    ])
    assert _run_bounded(init_cmd, env=_env()).returncode == 3

    run = controller.Run(str(run_dir))
    pl = run.plan(1)
    ok_idx = np.flatnonzero(pl["ok"])[:6]
    assert len(ok_idx) == 6
    keys_ab = [[int(pl["stream"][j]), int(pl["index"][j])] for j in ok_idx]
    grid_ab = pl["grid"][ok_idx]
    keys_ba = list(reversed(keys_ab))
    grid_ba = grid_ab[::-1]
    keys_one = [keys_ab[5], keys_ab[0], keys_ab[3]]
    grid_one = np.array([grid_ab[5], grid_ab[0], grid_ab[3]])

    work = tmp_path / "leases_tmp"
    work.mkdir()
    for tag, ks, gr in (("ab", keys_ab, grid_ab), ("ba", keys_ba, grid_ba), ("one", keys_one, grid_one)):
        (work / f"{tag}.dat").write_text(run.lease_text(gr), encoding="utf-8")
        (work / f"{tag}.json").write_text(json.dumps(dict(
            version=1, seed=run.cfg["seed"], n_max_samples=run.cfg["n_max_samples"], keys=ks,
        )), encoding="utf-8")

    eng = json.load(open(run_dir / "engine.json", encoding="utf-8"))
    w = inproc._spawn_resident(eng["resident_command"], 0, str(run_dir), cwd=eng["cwd"])
    try:
        deadline = time.monotonic() + 10.0
        while not w.ready and time.monotonic() < deadline:
            w.drain()
            if w.pop_op("ready") is not None:
                break
            time.sleep(0.01)
        assert w.ready

        for tag in ("ab", "ba"):
            assert w.send(dict(
                op="run_lease",
                base=f"order-{tag}",
                lease=str(work / f"{tag}.dat"),
                keys=str(work / f"{tag}.json"),
                shard=str(work / f"shard-{tag}.jsonl"),
                log=str(run_dir / "logs" / f"order-{tag}.log"),
                n=len(keys_ab),
            ))
            deadline = time.monotonic() + 10.0
            msg = None
            while time.monotonic() < deadline:
                w.drain()
                msg = w.pop_op("lease_done", f"order-{tag}")
                if msg is not None:
                    break
                time.sleep(0.01)
            assert msg is not None and msg["status"] == 0 and msg["rows"] == 6 and not msg["preempted"]

        w.send({"op": "shutdown"})
        assert w.proc.wait(timeout=10.0) == 0
    finally:
        w.close_fds()

    one_cmd = [
        sys.executable, "-B", "-m", "RIFT.ledger.resident",
        "--oneshot", "--run-dir", str(run_dir), "--backend", "fake",
        "--lease", str(work / "one.dat"), "--keys", str(work / "one.json"),
        "--shard", str(work / "shard-one.jsonl"), "--log", str(run_dir / "logs" / "order-one.log"),
        "--n", "3",
    ]
    assert _run_bounded(one_cmd, env=_env()).returncode == 0

    def load_map(shard_path):
        return {
            (r["v"], r["s"], r["i"]): r
            for r in (json.loads(x) for x in open(shard_path, encoding="utf-8") if x.strip())
        }

    m_ab = load_map(work / "shard-ab.jsonl")
    m_ba = load_map(work / "shard-ba.jsonl")
    m_one = load_map(work / "shard-one.jsonl")
    fields = ("status", "lnL", "sigma", "effsamp", "ntotal", "key_seed", "point")
    for k in m_ab:
        for f in fields:
            assert m_ab[k][f] == m_ba[k][f], f"order mismatch on {k}.{f}"
    for k in m_one:
        for f in fields:
            assert m_ab[k][f] == m_one[k][f], f"oneshot mismatch on {k}.{f}"


def test_budget_expiry_and_clean_resume_zero_duplicates(tmp_path):
    """(4) Budget expiry exits EXIT_BUDGET (3) cleanly between keys, and resume finishes with zero repeats."""
    run_dir = tmp_path / "budget_resume"
    init_cmd = _base_cmd(run_dir, ["--budget", "1"])
    assert _run_bounded(init_cmd, env=_env()).returncode == 3

    eng = json.load(open(run_dir / "engine.json", encoding="utf-8"))
    old_sleep = os.environ.get("LEDGER_FAKE_SLEEP")
    os.environ["LEDGER_FAKE_SLEEP"] = "0.02"
    try:
        rc = inproc.run(
            str(run_dir), eng["command"], cwd=eng["cwd"], engines=1,
            budget=3.0, min_left=0.05, resident_command=eng["resident_command"],
            resident_cancel_grace=2.0,
        )
    finally:
        if old_sleep is None:
            os.environ.pop("LEDGER_FAKE_SLEEP", None)
        else:
            os.environ["LEDGER_FAKE_SLEEP"] = old_sleep
    assert rc == inproc.EXIT_BUDGET

    # Partial shard exists, .inflight cleared, no duplicate keys, killed=True
    run = controller.Run(str(run_dir))
    rows_partial, stat_partial = run.ledger()
    assert 0 < stat_partial["rows"] < 1000
    assert stat_partial["repeats"] == 0
    assert not glob.glob(str(run_dir / "ledger" / "*.inflight"))
    recs = [json.loads(x) for x in open(run_dir / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert recs[-1]["killed"] is True

    # Resume to completion without sleep
    res = _run_bounded(_base_cmd(run_dir), env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert res.returncode == 0, res.stdout + res.stderr
    assert controller.Run(str(run_dir)).ledger()[1]["repeats"] == 0
    _assert_certified_known_answer(run_dir)


def test_hung_worker_on_cancel_escalates_to_sigkill(tmp_path):
    """(5) Hung worker ignoring cancel escalates to SIGKILL after resident_cancel_grace."""
    run_dir = tmp_path / "cancel_kill"
    assert _run_bounded(_base_cmd(run_dir, ["--budget", "1"]), env=_env()).returncode == 3
    eng = json.load(open(run_dir / "engine.json", encoding="utf-8"))

    saved = {k: os.environ.get(k) for k in ("LEDGER_FAKE_SLEEP", "LEDGER_FAKE_HANG_ON_CANCEL")}
    os.environ["LEDGER_FAKE_SLEEP"] = "0.05"
    os.environ["LEDGER_FAKE_HANG_ON_CANCEL"] = "1"
    t0 = time.monotonic()
    try:
        rc = inproc.run(
            str(run_dir), eng["command"], cwd=eng["cwd"], engines=1,
            budget=3.0, min_left=0.05, resident_command=eng["resident_command"],
            resident_cancel_grace=0.35,
        )
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    elapsed = time.monotonic() - t0
    assert rc == inproc.EXIT_BUDGET
    assert elapsed < 7.0, f"cancel escalation took too long: {elapsed:.2f}s"

    recs = [json.loads(x) for x in open(run_dir / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert recs[-1]["killed"] is True
    assert recs[-1]["status"] == -signal.SIGKILL

    pids = _lease_worker_pids(run_dir)
    assert pids
    for pid in pids.values():
        assert not _pid_alive(pid)

    # Also verify spool SIGTERM escalation
    spool_dir = tmp_path / "spool_cancel_kill"
    assert _run_bounded(_base_cmd(spool_dir, ["--budget", "1"]), env=_env()).returncode == 3
    s_eng = json.load(open(spool_dir / "engine.json", encoding="utf-8"))
    pilot = subprocess.Popen(
        _base_cmd(spool_dir, [
            "--transport", "spool", "--poll", "0.05", "--resident-cancel-grace", "0.3",
        ]),
        env=_env({"LEDGER_FAKE_SLEEP": "0.05", "LEDGER_FAKE_HANG_ON_CANCEL": "1"}),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(100):
        if glob.glob(str(spool_dir / "logs" / "lease-*.log")):
            break
        time.sleep(0.05)
    time.sleep(0.15)
    pilot.send_signal(signal.SIGTERM)
    assert pilot.wait(timeout=15) == 3
    for pid in _lease_worker_pids(spool_dir).values():
        assert not _pid_alive(pid)
    s_recs = [json.load(open(f, encoding="utf-8")) for f in sorted(glob.glob(str(spool_dir / "spool" / "done" / "*.json")))]
    assert s_recs and s_recs[-1]["killed"] is True
    assert s_recs[-1]["status"] in (-signal.SIGKILL, 128 + signal.SIGKILL)


def test_engine_idle_kills_hung_worker_defers_inflight_zero_strike_respawns(tmp_path):
    """(6) engine_idle kills hung worker, defers .inflight key, charges zero strikes, and respawns slot."""
    run_dir = tmp_path / "idle_hang"
    init_cmd = _base_cmd(run_dir, [
        "--set", "learn_per_stream=5", "--set", "max_learn_versions=1", "--budget", "1",
    ])
    assert _run_bounded(init_cmd, env=_env()).returncode == 3

    run = controller.Run(str(run_dir))
    pl = run.plan(1)
    first_ok = int(np.flatnonzero(pl["ok"])[0])
    s0, i0 = int(pl["stream"][first_ok]), int(pl["index"][first_ok])
    hang_key = f"1/{s0}/{i0}"
    once_file = str(tmp_path / "hang_once")

    out = _run_bounded(
        _base_cmd(run_dir, ["--set", "learn_per_stream=5", "--set", "max_learn_versions=1", "--engine-idle", "2.5"]),
        env=_env({"LEDGER_FAKE_HANG": hang_key, "LEDGER_FAKE_ONCE_FILE": once_file}),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert out.returncode == 4, out.stdout + out.stderr  # stopped at max_learn_versions=1

    leases = [json.loads(x) for x in open(run_dir / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert len(leases) >= 2
    assert leases[0].get("hung") is True
    assert leases[0]["killed"] is False
    assert leases[0]["rows"] == 0
    assert leases[0]["in_flight"] == [1, s0, i0]

    second_lease = leases[1]["lease"]
    second_keys = json.load(open(run_dir / "leases" / f"{second_lease}.json", encoding="utf-8"))["keys"]
    assert second_keys[-1] == [s0, i0], f"deferred key not moved last: {second_keys}"

    state = json.load(open(run_dir / "ctl" / "supervisor_state.json", encoding="utf-8"))
    assert state["strikes"] == {}
    worker_logs = glob.glob(str(run_dir / "logs" / "worker-[0-9]*.log"))
    assert len(worker_logs) >= 2, "slot should have respawned with a new worker PID"

    rows, _ = run.ledger()
    assert len(rows) == 20 and all(r["status"] == "OK" for r in rows.values())


def test_crash_on_key_strikes_and_barren_limit(tmp_path):
    """(7) Crash on one key charges _strike (>=2 -> FAILED); persistent 0-row crash hits BARREN_LIMIT -> 6."""
    # Part A: single key crash after writing >= 1 row
    run_a = tmp_path / "crash_one"
    init_a = _base_cmd(run_a, ["--set", "learn_per_stream=5", "--set", "max_learn_versions=1", "--budget", "1"])
    assert _run_bounded(init_a, env=_env()).returncode == 3

    run = controller.Run(str(run_a))
    pl = run.plan(1)
    bad_idx = int(np.flatnonzero(pl["ok"])[3])
    bad_s, bad_i = int(pl["stream"][bad_idx]), int(pl["index"][bad_idx])
    crash_key = f"1/{bad_s}/{bad_i}"

    cmd_a = _base_cmd(run_a, ["--set", "learn_per_stream=5", "--set", "max_learn_versions=1"])
    res_a = _run_bounded(
        cmd_a, env=_env({"LEDGER_FAKE_CRASH_KEY": crash_key}),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert res_a.returncode == 4, res_a.stdout + res_a.stderr

    rows_a, _ = run.ledger()
    assert len(rows_a) == 20
    assert rows_a[(1, bad_s, bad_i)]["status"] == "FAILED"
    assert sum(r["status"] == "OK" for r in rows_a.values()) == 19
    state_a = json.load(open(run_a / "ctl" / "supervisor_state.json", encoding="utf-8"))
    assert state_a["strikes"][crash_key] == 2

    # Part B: persistent 0-row crash hits BARREN_LIMIT -> EXIT_ENGINE (6)
    run_b = tmp_path / "crash_barren"
    cmd_b = _base_cmd(run_b, ["--set", "learn_per_stream=5", "--set", "max_learn_versions=1"])
    res_b = _run_bounded(
        cmd_b, env=_env({"LEDGER_FAKE_CRASH_KEY": "all"}),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert res_b.returncode == 6, res_b.stdout + res_b.stderr
    assert controller.Run(str(run_b)).ledger()[0] == {}
    leases_b = [json.loads(x) for x in open(run_b / "ctl" / "leases.jsonl", encoding="utf-8")]
    assert len(leases_b) == inproc.BARREN_LIMIT
    state_b = json.load(open(run_b / "ctl" / "supervisor_state.json", encoding="utf-8"))
    assert state_b["strikes"] == {}


def test_redline_off_noloop_returns_exit_5(tmp_path):
    """(8) OFF_NOLOOP line in lease log returns EXIT_REDLINE (5) and keeps run FAILED."""
    run_dir = tmp_path / "redline"
    cmd = _base_cmd(run_dir, ["--set", "learn_per_stream=10", "--set", "max_learn_versions=1"])
    out = _run_bounded(
        cmd, env=_env({"LEDGER_FAKE_OFF_NOLOOP": "1"}),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert out.returncode == 5, out.stdout + out.stderr
    assert controller.Run(str(run_dir)).head()["state"] == "FAILED"
    # Remains stopped even after env var removed
    out2 = _run_bounded(cmd, env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert out2.returncode == 5


def test_spool_peer_revocation_cancels_and_escalates(tmp_path):
    """(9) spool peer revocation (done/<base>) cancels resident lease and escalates to SIGKILL if hung."""
    # Part A: graceful peer revocation
    run_a = tmp_path / "revoke_graceful"
    assert _run_bounded(_base_cmd(run_a, ["--budget", "1"]), env=_env()).returncode == 3
    pilot_a = subprocess.Popen(
        _base_cmd(run_a, ["--transport", "spool", "--poll", "0.05", "--resident-cancel-grace", "2.0"]),
        env=_env({"LEDGER_FAKE_SLEEP": "0.05"}),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    claimed_base = None
    try:
        for _ in range(150):
            claimed = glob.glob(str(run_a / "spool" / "claimed" / "*.json"))
            if claimed and glob.glob(str(run_a / "logs" / "lease-*.log")):
                claimed_base = os.path.basename(claimed[0]).split(".")[0]
                break
            time.sleep(0.05)
        assert claimed_base is not None
        time.sleep(0.15)
        peer = spool.Spool(str(run_a), "peer", 90.0)
        ticket = json.load(open(glob.glob(str(run_a / "spool" / "claimed" / f"{claimed_base}.*.json"))[0]))
        peer_rec = dict(inproc.lease_record(ticket, claimed_base, str(run_a / "logs" / f"{claimed_base}.log"), None, True, 1.0), pilot="peer")
        assert spool.create_exclusive(peer.p("done", claimed_base + ".json"), json.dumps(peer_rec))
        # Wait for pilot to claim next lease or observe revocation cleanly
        time.sleep(0.6)
        assert json.load(open(peer.p("done", claimed_base + ".json")))["pilot"] == "peer"
    finally:
        pilot_a.send_signal(signal.SIGTERM)
        assert pilot_a.wait(timeout=15) == 3

    # Part B: peer revocation when worker hangs on cancel -> escalates to SIGKILL
    run_b = tmp_path / "revoke_kill"
    assert _run_bounded(_base_cmd(run_b, ["--budget", "1"]), env=_env()).returncode == 3
    pilot_b = subprocess.Popen(
        _base_cmd(run_b, ["--transport", "spool", "--poll", "0.05", "--resident-cancel-grace", "0.3"]),
        env=_env({"LEDGER_FAKE_SLEEP": "0.05", "LEDGER_FAKE_HANG_ON_CANCEL": "1"}),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    claimed_base_b = None
    try:
        for _ in range(150):
            claimed = glob.glob(str(run_b / "spool" / "claimed" / "*.json"))
            if claimed and _lease_worker_pids(run_b):
                claimed_base_b = os.path.basename(claimed[0]).split(".")[0]
                break
            time.sleep(0.05)
        assert claimed_base_b is not None
        worker_pid = list(_lease_worker_pids(run_b).values())[0]
        time.sleep(0.1)
        peer_b = spool.Spool(str(run_b), "peer", 90.0)
        ticket_b = json.load(open(glob.glob(str(run_b / "spool" / "claimed" / f"{claimed_base_b}.*.json"))[0]))
        peer_rec_b = dict(inproc.lease_record(ticket_b, claimed_base_b, str(run_b / "logs" / f"{claimed_base_b}.log"), None, True, 1.0), pilot="peer")
        assert spool.create_exclusive(peer_b.p("done", claimed_base_b + ".json"), json.dumps(peer_rec_b))
        for _ in range(100):
            if not _pid_alive(worker_pid):
                break
            time.sleep(0.05)
        assert not _pid_alive(worker_pid), "hung resident worker should have been SIGKILLed after grace"
    finally:
        pilot_b.send_signal(signal.SIGTERM)
        assert pilot_b.wait(timeout=15) == 3


def test_verify_rejects_silent_engine_backend_swap(tmp_path):
    """(10) Silent engine.json swap is rejected on resume/verify unless --accept-engine-change."""
    run_dir = tmp_path / "swap"
    assert _run_bounded(_base_cmd(run_dir, ["--budget", "1"]), env=_env()).returncode == 3

    eng_path = run_dir / "engine.json"
    orig = json.loads(eng_path.read_text(encoding="utf-8"))
    # Mid-run swap (same runnable backend, changed sky_proposal/backend metadata)
    swapped = dict(orig, sky_proposal="none", resident_command=orig["resident_command"] + " ")
    eng_path.write_text(json.dumps(swapped, indent=1, sort_keys=True), encoding="utf-8")

    refused = _run_bounded(_base_cmd(run_dir), env=_env(), stderr=subprocess.PIPE, text=True)
    assert refused.returncode != 0
    assert "--accept-engine-change" in refused.stderr

    accepted = _run_bounded(
        _base_cmd(run_dir, ["--accept-engine-change"]),
        env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert accepted.returncode == 0, accepted.stdout + accepted.stderr
    cert = json.load(open(run_dir / "certificate.json", encoding="utf-8"))
    assert len(cert["engine_history"]) == 2
    _assert_certified_known_answer(run_dir)

    # Post-certification silent backend swap -> verify() must reject
    eng_path.write_text(json.dumps(dict(swapped, backend="cupy-noloop-2dsky"), indent=1, sort_keys=True), encoding="utf-8")
    check = controller.verify(controller.Run(str(run_dir)))
    assert check["certificate"]["same_result"] is False
    assert "engine_sha256" in check["certificate"]["differs"]
    v = _run_bounded([sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", str(run_dir)], env=_env(), stdout=subprocess.PIPE)
    assert v.returncode == 1


def test_assert_single_gpu_stack_and_lazy_import_guard(tmp_path):
    """(11) assert_single_gpu_stack enforces cupy vs jax exclusion; importing backends does not import GPU libs."""
    assert "cupy" not in sys.modules
    assert "jax" not in sys.modules
    assert "fake" in backends.list_backends()
    assert "cupy" not in sys.modules and "jax" not in sys.modules

    saved = {k: sys.modules.get(k) for k in ("cupy", "jax", "jax.numpy") if k in sys.modules}
    try:
        for k in ("cupy", "jax", "jax.numpy"):
            sys.modules.pop(k, None)

        # Only cupy present
        sys.modules["cupy"] = ModuleType("cupy")
        backends.assert_single_gpu_stack("cupy")
        for disallowed in ("jax", "none", "cpu"):
            try:
                backends.assert_single_gpu_stack(disallowed)
                raise AssertionError(f"expected RuntimeError for {disallowed} when cupy loaded")
            except RuntimeError:
                pass

        # Dual cupy + jax present -> always raises
        sys.modules["jax"] = ModuleType("jax")
        for allowed in ("cupy", "jax", "none"):
            try:
                backends.assert_single_gpu_stack(allowed)
                raise AssertionError(f"expected RuntimeError for {allowed} on dual cupy+jax")
            except RuntimeError:
                pass

        # Only jax (or jax submodule) present
        sys.modules.pop("cupy", None)
        backends.assert_single_gpu_stack("jax")
        sys.modules.pop("jax", None)
        sys.modules["jax.numpy"] = ModuleType("jax.numpy")
        try:
            backends.assert_single_gpu_stack("cupy")
            raise AssertionError("expected RuntimeError for cupy when jax.numpy loaded")
        except RuntimeError:
            pass

        try:
            backends.assert_single_gpu_stack("vulkan")
            raise AssertionError("expected ValueError for unknown GPU stack")
        except ValueError:
            pass
    finally:
        for k in ("cupy", "jax", "jax.numpy"):
            sys.modules.pop(k, None)
        sys.modules.update(saved)


def test_default_rift_run_unchanged(tmp_path):
    """Default rift-run (omitted or --resident-backend none) writes legacy engine.json unchanged."""
    fake_cmd = f"{sys.executable} -B {os.path.join(HERE, 'fake_engine.py')} {{lease}} {{keys}} {{shard}}"
    box = fake_engine.BOX

    def run_legacy(sub, extra=()):
        rd = tmp_path / sub
        cmd = [
            sys.executable, "-B", RIFT_RUN, "--run-dir", str(rd),
            "--engine-command", fake_cmd,
            "--mc-range", json.dumps(box["mc_range"]),
            "--eta-range", json.dumps(box["eta_range"]),
            "--chi-max", str(box["chi_max"]),
            "--budget", "1",
        ] + list(extra)
        assert _run_bounded(cmd, env=_env()).returncode == 3
        return json.loads((rd / "engine.json").read_text(encoding="utf-8"))

    a = run_legacy("omit")
    b = run_legacy("none", ["--resident-backend", "none"])
    assert a == b
    assert set(a) == {"command", "cwd"}


def test_orphan_resident_worker_reaped_on_restart(tmp_path):
    """Orphaned persistent worker left by SIGKILLed supervisor is reaped via ctl/engines.json on restart."""
    run_dir = tmp_path / "orphan"
    cmd = _base_cmd(run_dir, ["--set", "learn_per_stream=40", "--set", "max_learn_versions=1"])
    proc = subprocess.Popen(
        cmd, env=_env({"LEDGER_FAKE_SLEEP": "0.05"}),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    eng_file = run_dir / "ctl" / "engines.json"
    pgid = None
    for _ in range(150):
        if eng_file.exists():
            try:
                recs = json.loads(eng_file.read_text(encoding="utf-8"))
                if recs and recs[0].get("resident") and recs[0].get("run_dir") == str(run_dir):
                    pgid = recs[0]["pgid"]
                    break
            except ValueError:
                pass
        time.sleep(0.05)
    assert pgid is not None
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    assert _pid_alive(pgid), "resident worker should still be alive right after supervisor SIGKILL"

    res = _run_bounded(cmd, env=_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert res.returncode == 4, res.stdout + res.stderr  # max_learn_versions=1
    assert not _pid_alive(pgid), "orphaned resident worker should have been reaped by _reap_orphans"
    assert controller.Run(str(run_dir)).ledger()[1]["repeats"] == 0


def main():
    tests = [
        (name, obj)
        for name, obj in globals().items()
        if name.startswith("test_") and callable(obj)
    ]
    passed, failed = 0, 0
    for name, fn in tests:
        sig = inspect.signature(fn)
        t0 = time.monotonic()
        with tempfile.TemporaryDirectory(prefix=f"rift_res_{name}_") as td:
            try:
                if "tmp_path" in sig.parameters:
                    fn(Path(td))
                else:
                    fn()
                passed += 1
                print(f"[PASS] {name} ({time.monotonic() - t0:.2f}s)", flush=True)
            except Exception as exc:
                failed += 1
                import traceback
                print(f"[FAIL] {name} ({time.monotonic() - t0:.2f}s): {exc}", flush=True)
                traceback.print_exc()
    print(f"\nSummary: {passed} passed, {failed} failed (total {passed + failed})", flush=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())

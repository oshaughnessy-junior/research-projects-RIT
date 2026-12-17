"""Ledger runs (RIFT/ledger) under the spool transport, where pilots share one run directory,
and `rift-run verify`.  Runs on one host are in test_ledger_run.py; shared paths and commands
are in ledger_common.py, fixtures in conftest.py.

fake_engine.py evaluates ln L = ln N(A; MU, COV) - ln p(A): the posterior of block A is
that Gaussian and the evidence is 1.  No real likelihood is involved.
"""
import contextlib
import glob
import hashlib
import json
import os
import platform
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time

import numpy as np
import pytest

from ledger_common import CODE, RIFT_RUN, _command, _stub_command, run_bounded, verify_as
import fake_engine
from RIFT.ledger import controller, inproc, proposal, spool
from RIFT.ledger.space import Box


# ---- the spool transport: pilots that share the run directory ----------------------------------------

def _pilots(run_dir, n, extra=(), env_each=None, command=None):
    """Start n pilots on one directory.  env_each: one dict of extra environment per pilot."""
    cmd, env = command or _command(run_dir, ["--transport", "spool", "--fleet", str(n), "--poll", "0.2"] + list(extra))
    return [subprocess.Popen(cmd, env=dict(env, **((env_each or [{}] * n)[k])), stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL) for k in range(n)]


def _engines_of(run_dir):
    """{process id: lease} of the engines of this run that are alive, from the claim lines of
    its pilots' logs.  It does not read `ps`, whose output differs between systems."""
    live = {}
    for path in glob.glob(os.path.join(run_dir, "ctl", "pilots", "*.jsonl")):
        for line in open(path):
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("event") == "claim":
                try:
                    os.kill(ev["pid"], 0)
                except OSError:
                    continue
                live[ev["pid"]] = ev["lease"]
    return live


def _pilot_logs(run_dir):
    """What each pilot did, for a failure message."""
    out = {}
    for path in glob.glob(os.path.join(run_dir, "ctl", "pilots", "*.jsonl")):
        out[os.path.basename(path)[:-6]] = [json.loads(x).get("event") for x in open(path) if x.strip()][:12]
    return out


def _records(run_dir):
    done = os.path.join(run_dir, "spool", "done")
    return [json.load(open(os.path.join(done, f))) for f in sorted(os.listdir(done))]


def test_pilots_sharing_a_directory_give_the_one_host_certificate(clean_run, tmp_path):
    """Protects: a run divided among pilots has the proposals and the estimate of the same run
    in one process; every lease is run once, by one pilot, and no key is written twice.
    Oracle: metamorphic, against the one-process run with the same seed."""
    run_dir = str(tmp_path / "three")
    pilots = _pilots(run_dir, 3, env_each=[dict(LEDGER_FAKE_SLEEP="0.004")] * 3)
    assert [p.wait(timeout=400) for p in pilots] == [0, 0, 0]
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["proposals"] == b["proposals"] and a["estimate"] == b["estimate"]
    assert b["ledger"]["repeats"] == 0
    recs = _records(run_dir)
    leases = [f for f in os.listdir(os.path.join(run_dir, "leases")) if f.endswith(".json")]
    assert len(recs) == len(leases) == b["ledger"]["shards"] and not any(r["killed"] or r["missing"] for r in recs)
    assert len(set(r["pilot"] for r in recs)) >= 2
    assert os.listdir(os.path.join(run_dir, "spool", "open")) == os.listdir(os.path.join(run_dir, "spool", "claimed")) == []
    for d, name in ((os.path.join(run_dir, "ctl"), "tick.lock"), (run_dir, "start.lock")):
        assert spool.Lock(os.path.join(d, name), "the test").take()             # every pilot marked its turns free


def test_a_pilot_that_vanishes_costs_no_point(clean_run, tmp_path):
    """Protects: a pilot killed alone takes its engine with it; it leaves no record and is found
    by its heartbeat; its lease is closed as stopped, no point gets a strike or a FAILED line
    (this engine names no key in flight), its rows are kept, and the other pilot finishes the
    run with the same estimate.  Oracle: metamorphic, against the one-process run with the same seed."""
    run_dir = str(tmp_path / "vanish")
    victim, other = _pilots(run_dir, 2, ["--stale-after", "4"],
                            env_each=[dict(LEDGER_FAKE_SLEEP="0.05"), dict(LEDGER_FAKE_SLEEP="0.002")])
    mine = "-%d-" % victim.pid
    for _ in range(600):                                   # until the slow pilot has claimed a lease
        time.sleep(0.1)
        claimed = os.path.join(run_dir, "spool", "claimed")
        held = [f for f in (os.listdir(claimed) if os.path.isdir(claimed) else []) if mine in f]
        if held and _engines_of(run_dir):
            break
    else:
        pytest.fail("the slow pilot never claimed a lease: its exit status is %r, pilots did %r" % (
            victim.poll(), _pilot_logs(run_dir)))
    lease = held[0].split(".")[0]
    time.sleep(0.5)
    engines = [pid for pid, name in _engines_of(run_dir).items() if name == lease]
    assert len(engines) == 1
    victim.send_signal(signal.SIGKILL)                     # the pilot alone: nothing here signals its engine
    victim.wait()
    for _ in range(100):
        try:
            os.killpg(engines[0], 0)
        except OSError:
            break
        time.sleep(0.1)
    else:
        pytest.fail("the engine of a pilot that was killed ran on for 10 s")
    assert other.wait(timeout=400) == 0
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"] and b["failed_rows"] == 0
    recs = _records(run_dir)
    assert [r["lease"] for r in recs if r.get("stale")] == [lease] and all(r["killed"] for r in recs if r.get("stale"))
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {} and not state.get("defer")
    assert all(r["status"] == "OK" for r in controller.Run(run_dir).ledger()[0].values())


def test_a_lease_is_judged_by_its_pilots_counter_and_never_by_a_file_time(tmp_path):
    """Protects: a pilot on another host is judged by the content of its card.  With every file
    time a day old, as when an NFS client keeps the times it sets to itself, a lease is live
    while the card names it under a counter that advances.  It is closed once the watcher has
    seen the counter stop, the card stop naming the lease, or no card, for stale_after seconds
    of the watcher's own clock, and not before.  Oracle: analytic."""
    run_dir, t = str(tmp_path / "run"), [5000.0]
    watcher = spool.Spool(run_dir, "w", 90.0)
    watcher.clock = lambda: t[0]
    worker = spool.Spool(run_dir, "p", 90.0, card=dict(slots=3))
    day_old = time.time() - 86400

    def claimed(lease, pilot):
        path = watcher.p("claimed", "%s.%s.json" % (lease, pilot))
        open(path, "w").write("{}")
        os.utime(path, (day_old, day_old))

    def beat(leases, seconds):
        worker.beat(leases)
        os.utime(worker.card, (day_old, day_old))
        t[0] += seconds

    claimed("lease-a", "p")
    for _ in range(40):                                    # 600 s of a live pilot whose file times stand still
        beat(["lease-a"], 15.0)
        assert not watcher.worth_a_tick(set())
    assert watcher.live_slots() == 3
    t[0] += 89.0                                           # the counter stops; the watcher has seen it still for 89 s
    assert not watcher.worth_a_tick(set()) and watcher.live_slots() == 3
    t[0] += 2.0
    assert watcher.worth_a_tick(set()) and watcher.live_slots() == 0
    assert watcher.idle(watcher.outstanding()[0]) == {"lease-a": 91.0}
    beat(["lease-a"], 0.0)                                 # it moves again: live again
    assert not watcher.worth_a_tick(set()) and watcher.live_slots() == 3

    claimed("lease-b", "p")                                # a ticket its pilot's card never names
    for _ in range(6):
        beat(["lease-a"], 15.0)
        assert not watcher.worth_a_tick(set())
    beat(["lease-a"], 16.0)
    idle = watcher.idle(watcher.outstanding()[0])
    assert idle == {"lease-a": 0.0, "lease-b": 91.0} and watcher.worth_a_tick(set())

    newcomer = spool.Spool(run_dir, "n", 90.0)             # a pilot that has just started has seen nothing
    newcomer.clock = lambda: t[0]
    claimed("lease-c", "gone")                             # a ticket of a pilot with no card
    assert not newcomer.worth_a_tick(set())
    t[0] += 91.0
    assert newcomer.idle(newcomer.outstanding()[0]) == {"lease-a": 91.0, "lease-b": 91.0, "lease-c": 91.0}


def test_a_lease_longer_than_stale_after_stays_with_its_living_pilot(tmp_path):
    """Protects: a pilot whose engine runs keeps its card's counter moving and its lease named,
    so that a free pilot that watches it for several times stale_after does not close the
    lease.  Oracle: analytic (two leases, two records, none stale, no row twice)."""
    run_dir = str(tmp_path / "long")
    pilots = _pilots(run_dir, 2, ["--stale-after", "2"],
                     env_each=[dict(LEDGER_FAKE_SLEEP="0.003"), dict(LEDGER_FAKE_SLEEP="0.016")])
    done = os.path.join(run_dir, "spool", "done")
    for _ in range(1200):
        time.sleep(0.1)
        if os.path.isdir(done) and len(os.listdir(done)) >= 2:
            break
    else:
        pytest.fail("two leases did not end: pilots did %r" % _pilot_logs(run_dir))
    for p in pilots:
        p.send_signal(signal.SIGTERM)
    for p in pilots:
        p.wait(timeout=60)
    recs = sorted(_records(run_dir), key=lambda r: r["lease"])[:2]
    assert [r["lease"] for r in recs] == ["lease-v01-n0000", "lease-v01-n0001"]
    assert not any(r.get("stale") or r["killed"] or r["missing"] for r in recs), recs
    assert max(r["wall"] for r in recs) > 3 * 2.0 and len(set(r["pilot"] for r in recs)) == 2
    assert controller.Run(run_dir).ledger()[1]["repeats"] == 0


def test_a_pilot_told_to_stop_says_so_and_any_pilot_resumes(clean_run, tmp_path):
    """Protects: on SIGTERM, which a scheduler sends before it removes a job, a pilot stops its
    engine, records that it did, and exits with status 3; a later pilot finishes the run with
    the same estimate, and the stop counted against no point.  Oracle: metamorphic."""
    run_dir = str(tmp_path / "term")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.02")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    pilot.send_signal(signal.SIGTERM)
    assert pilot.wait(timeout=60) == 3
    time.sleep(0.2)
    assert _engines_of(run_dir) == {}
    recs = _records(run_dir)
    assert [r["killed"] for r in recs if r["missing"]] == [True] and not any(r.get("stale") for r in recs)
    (pilot,) = _pilots(run_dir, 1)
    assert pilot.wait(timeout=400) == 0
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"]
    assert json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))["strikes"] == {}


def test_a_pilot_whose_engine_cannot_start_leaves_and_the_other_finishes(clean_run, tmp_path):
    """Protects: a pilot on a node where the engine cannot start takes three leases at most; it
    marks no point failed, its leases are given out again, and the other pilot finishes the
    run.  While another pilot is live it waits and leaves with the run's status, so that its
    scheduler node does not fail a run that certifies; alone it leaves at once with status 6.
    A stale tick lock and a stale start lock left by dead pilots do not stop a run.
    Oracle: metamorphic, and analytic for the lease count."""
    run_dir = str(tmp_path / "bad")
    os.makedirs(os.path.join(run_dir, "ctl"))
    for lock in (os.path.join(run_dir, "ctl", "tick.lock.00000007"), os.path.join(run_dir, "start.lock.00000001")):
        open(lock, "w").write("a-dead-pilot")
        os.utime(lock, (time.time() - 3600, time.time() - 3600))
    cmd, env = _command(run_dir, ["--transport", "spool", "--fleet", "2", "--poll", "0.2"])
    good = subprocess.Popen(cmd, env=dict(env, LEDGER_FAKE_SLEEP="0.003"), stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    t_end = time.time() + 120
    while not glob.glob(os.path.join(run_dir, "spool", "pilots", "*.json")) and time.time() < t_end:
        time.sleep(0.1)                                     # the bad pilot starts beside a live one
    bad = subprocess.Popen(cmd, env=dict(env, LEDGER_FAKE_BROKEN="1"), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    assert bad.wait(timeout=400) == 0 and good.wait(timeout=400) == 0
    alone_dir = str(tmp_path / "alone")
    (alone,) = _pilots(alone_dir, 1, env_each=[dict(LEDGER_FAKE_BROKEN="1")])
    assert alone.wait(timeout=120) == 6 and len(_records(alone_dir)) == inproc.BARREN_LIMIT
    a, b = (json.load(open(os.path.join(d, "certificate.json"))) for d in (clean_run, run_dir))
    assert a["estimate"] == b["estimate"] and b["failed_rows"] == 0
    recs = _records(run_dir)
    assert sum(r["status"] == 7 for r in recs) == inproc.BARREN_LIMIT
    assert json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))["strikes"] == {}


def test_an_engine_off_the_noloop_path_ends_every_pilot(tmp_path):
    """Protects: under the spool transport too, an engine log line off the NoLoop path ends the
    run for every pilot with exit status 5.  Oracle: analytic."""
    run_dir = str(tmp_path / "off")
    pilots = _pilots(run_dir, 2, env_each=[dict(LEDGER_FAKE_OFF_NOLOOP="1")] * 2)
    assert [p.wait(timeout=120) for p in pilots] == [5, 5]
    assert controller.Run(run_dir).head()["state"] == "FAILED"


def test_a_tick_gives_no_second_lease_to_a_row_that_is_coming(tmp_path):
    """Protects: a tick called while leases run writes leases only for rows no running lease
    will write, and waits when there are none; a lease name is never given two contents; no
    lease is cut below the stated size.  Oracle: analytic."""
    run_dir = str(tmp_path / "run")
    controller.init(run_dir, Box.from_json(fake_engine.BOX), seed=3, learn_per_stream=40)
    run = controller.Run(run_dir)
    assert controller.tick(run)["action"] == "again"
    pl = run.plan(1, proposal.PriorProposal(run.box, 3), 40)
    keys = [(1, int(s), int(i)) for s, i, ok in zip(pl["stream"], pl["index"], pl["ok"]) if ok]
    assert controller.tick(run, 4, busy=keys)["action"] == "wait"
    assert not [f for f in os.listdir(os.path.join(run_dir, "leases")) if f.endswith(".json")]
    taken = os.path.join(run_dir, "leases", "lease-v01-n0000.dat")          # a name another tick took
    open(taken, "w").write("another tick's lease\n")
    act = controller.tick(run, 4, busy=keys[::2], min_lease_rows=30)
    assert act["action"] == "run" and open(taken).read() == "another tick's lease\n"
    got = [(1, s, i) for lease in act["leases"] for s, i in json.load(open(lease["keys"]))["keys"]]
    assert sorted(got) == sorted(keys[1::2])
    assert len(act["leases"]) == len(keys[1::2]) // 30 and all("n0000" not in lease["lease"] for lease in act["leases"])


def test_a_point_that_breaks_the_engine_is_failed_under_pilots_too(tmp_path):
    """Protects: with the real engine under two pilots, one point that kills the engine is
    failed after two strikes, each with a row from the same launch, and the other points are
    all evaluated.  Oracle: analytic (19 rows OK, that one FAILED)."""
    cmd, env = _stub_command(tmp_path / "w")
    assert run_bounded(cmd + ["--budget", "1"], env=env, cwd=str(tmp_path / "w")).returncode == 3     # plan only
    command = _stub_command(tmp_path / "w", ["--transport", "spool", "--fleet", "2", "--min-lease-rows", "5", "--poll", "0.2"])
    run = controller.Run(str(tmp_path / "w" / "ledger"))
    pl = run.plan(1)
    command[1]["STUB_ABORT_PRE"] = repr(float(pl["grid"][7, 0]))
    pilots = [subprocess.Popen(command[0], env=command[1], cwd=str(tmp_path / "w"), stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL) for _ in range(2)]
    assert [p.wait(timeout=400) for p in pilots] == [4, 4]          # the run stops by design after version 1
    rows, _ = run.ledger()
    bad = (1, int(pl["stream"][7]), int(pl["index"][7]))
    assert len(rows) == 20 and rows[bad]["status"] == "FAILED"
    assert sum(r["status"] == "OK" for r in rows.values()) == 19
    assert sum("strike" in r for r in (json.loads(x) for x in open(run.p("ctl", "leases.jsonl")))) == 2


# ---- review of 2026-11-27: records, the NoLoop stop, files of other hosts, stops, locks ----

def _two_leases(tmp_path):
    """A run whose first version is out as two open tickets, and two pilots that have started no engine."""
    run_dir = str(tmp_path / "run")
    controller.init(run_dir, Box.from_json(fake_engine.BOX), seed=3, learn_per_stream=40)
    a, b = (spool.Spool(run_dir, name, 90.0, card=dict(slots=1)) for name in ("a", "b"))
    a.beat()
    b.beat()
    assert a.tick(2, 32) == "run" and len(a.names("open")) == 2
    return run_dir, a, b


def _engine_here(run_dir, ticket, off_noloop=False):
    """fake_engine on one lease, in this process; what it prints is the engine's log."""
    logf = os.path.join(run_dir, "logs", ticket["base"] + ".log")
    argv, env = sys.argv, dict(os.environ)
    sys.argv = ["fake_engine.py", ticket["lease"], ticket["keys"], ticket["shard"]]
    os.environ.pop("LEDGER_FAKE_OFF_NOLOOP", None)
    if off_noloop:
        os.environ["LEDGER_FAKE_OFF_NOLOOP"] = "1"
    try:
        with open(logf, "w") as log, contextlib.redirect_stdout(log):
            fake_engine.main()
    finally:
        sys.argv = argv
        os.environ.clear()
        os.environ.update(env)
    return logf


def _record(sp, run_dir, ticket, status=0, killed=False):
    """What a pilot writes when its engine ends (spool.run)."""
    logf = os.path.join(run_dir, "logs", ticket["base"] + ".log")
    rec = dict(inproc.lease_record(ticket, ticket["base"], logf, status, killed, 1.0), pilot=sp.me)
    assert spool.create_exclusive(sp.p("done", ticket["base"] + ".json"), json.dumps(rec))
    return rec


def test_a_stopped_launch_is_evidence_of_nothing():
    """Protects: a launch that its supervisor or pilot stopped charges no strike and puts no
    key last, whatever it left behind; the same launch ended by itself charges one strike.
    Oracle: analytic."""
    rec = dict(killed=True, missing=3, rows=5, in_flight=[1, 0, 7], shard="shard-x.jsonl")
    state = dict(strikes={})
    assert inproc.settle(state, dict(rec)) is None and state == dict(strikes={})
    assert inproc.settle(state, dict(rec, killed=False)) == "worked" and state["strikes"] == {"1/0/7": 1}


def test_a_lost_pilot_charges_its_point_nothing_on_any_number_of_hosts(tmp_path):
    """Protects: a launch whose pilot was lost puts the key in flight last and lists the host
    under the key, and it charges no strike and writes no FAILED line, with a row first or
    without, on one host or on three: a scheduler may end a job with no signal.  The same
    launch ended by the engine alone does charge one.  Oracle: analytic."""
    shard = str(tmp_path / "shard-v01-n0000.jsonl")
    lost = dict(killed=True, stale=True, missing=3, rows=5, in_flight=[1, 0, 7], shard=shard, host="n1")
    state = dict(strikes={})
    assert inproc.settle(state, dict(lost, in_flight=None)) is None and state == dict(strikes={})
    for host, rows in (("n1", 0), ("n1", 5), ("n2", 5), ("n1", 5), ("n3", 5)):
        assert inproc.settle(state, dict(lost, host=host, rows=rows)) is None
        assert state["strikes"] == {} and state["defer"] == [[1, 0, 7]]
    assert state["lost_on"] == {"1/0/7": ["n1", "n2", "n3"]}
    assert not os.path.exists(shard[:-6] + "-ctl.jsonl")
    assert inproc.settle(state, dict(lost, stale=False, killed=False)) == "worked" and state["strikes"] == {"1/0/7": 1}


def test_a_lease_closed_as_stale_carries_the_key_in_flight_and_its_pilots_host(tmp_path):
    """Protects: the tick that closes a lost pilot's lease records the key that was in flight
    and the host of the lost pilot, charges no strike, and puts the key last in the lease that
    covers the missing rows.  Oracle: analytic (three rows and one key in flight are written here)."""
    run_dir, a, b = _two_leases(tmp_path)
    t = [1000.0]
    a.clock = lambda: t[0]
    ticket, _ = b.claim()
    b.beat([ticket["base"]])
    _engine_here(run_dir, ticket)
    rows = open(ticket["shard"]).read().split("\n")
    open(ticket["shard"], "w").write("\n".join(rows[:3]) + "\n")
    s, i = json.load(open(ticket["keys"]))["keys"][3]
    json.dump(dict(key=[ticket["version"], s, i], phase="sampler"), open(ticket["shard"] + ".inflight", "w"))
    assert a.tick(2, 32) is None                           # a has now seen b's card
    t[0] += 91.0
    assert a.tick(2, 32) == "run"
    (rec,) = [r for r in _records(run_dir) if r.get("stale")]
    name = "%d/%d/%d" % (ticket["version"], s, i)
    assert (rec["rows"], rec["in_flight"], rec["host"]) == (3, [ticket["version"], s, i], "b")
    state = spool.read_json(os.path.join(run_dir, "ctl", "supervisor_state.json"))
    assert state["strikes"] == {} and state["defer"] == [[ticket["version"], s, i]]
    assert state["lost_on"] == {name: ["b"]}
    again = [json.load(open(json.load(open(a.p("open", n)))["keys"]))["keys"] for n in a.names("open")]
    assert sum([s, i] in keys for keys in again) == 1 and all(keys[-1] == [s, i] for keys in again if [s, i] in keys)


def test_verify_reads_an_older_certificate_and_refuses_a_damaged_run(clean_run, tmp_path):
    """Protects: `rift-run verify` passes a certificate written before fields were added, on
    the fields it holds, and still fails it when one of those is wrong; it fails a certificate
    of the current format with a field too many or too few, and a finished run with no
    certificate, or one that was stopped later for lines off the NoLoop path; a plan with bytes missing from its last number, or with one row in place of
    another, is refused by name.  Oracle: analytic.  The run without a certificate goes through
    `rift-run verify`; the other cases run its certificate part in this process, with the fits
    of that run, and take the exit status from the function `rift-run` uses."""
    run_dir = str(tmp_path / "copy")
    shutil.copytree(clean_run, run_dir)
    path = os.path.join(run_dir, "certificate.json")
    cert = json.load(open(path))
    os.rename(path, path + ".away")
    status, said = verify_as(run_dir, "cli")
    assert status == 1 and not said["certificate"]["same_result"], "a finished run with no certificate"
    assert all(f["compared"] and f["same_bytes"] for f in said["fits"])
    fits = said["fits"]
    os.rename(path + ".away", path)

    def check(edited):
        open(path, "w").write(json.dumps(edited))
        status, said = verify_as(run_dir, "certificate", fits)
        open(path, "w").write(json.dumps(cert))
        return status, said["certificate"]

    assert check(cert)[0] == 0
    run = controller.Run(run_dir)
    head = run.head()
    inproc._stop_off_noloop(run_dir, 1)                     # lines found after the certificate was written
    assert check(cert)[0] == 1, "the certificate of a run stopped for lines off the NoLoop path"
    run.set_head(**head)
    old = {k: v for k, v in cert.items() if k not in ("format", "engine_history", "engine_sha256", "collapsed")}
    old.update(reading="an earlier wording", products={k: v for k, v in cert["products"].items() if k != "sha256"})
    status, said = check(old)
    assert status == 0 and said["format"] == 1 and "engine_history" in said["not_compared"]
    assert check(dict(old, draws=old["draws"] + 4))[0] == 1
    assert check(dict(old, estimate=dict(old["estimate"], lnZ=old["estimate"]["lnZ"] + 0.01)))[0] == 1
    assert check(dict(cert, extra=1))[0] == 1
    assert check({k: v for k, v in cert.items() if k != "collapsed"})[0] == 1
    plan = os.path.join(run_dir, "plans", sorted(cert["plans"])[-1])
    text = open(plan).read()
    for damaged, hashed in ((text[:-9] + "\n", True), (text[:-40], True), (text[:-40], False)):
        open(plan, "w").write(damaged)
        if not hashed:                                     # as in a run made before plan hashes were recorded
            os.rename(plan + ".sha256", plan + ".away")
        with pytest.raises(SystemExit) as err:
            controller.Run(run_dir).plan(cert["version"])
        assert "cut or edited" in str(err.value), (len(damaged), hashed)
        if not hashed:
            os.rename(plan + ".away", plan + ".sha256")
    lines = text.split("\n")                 # one row in place of another, in a run made before plan hashes
    open(plan, "w").write("\n".join(lines[:3] + [lines[2]] + lines[4:]))
    os.rename(plan + ".sha256", plan + ".away")
    with pytest.raises(SystemExit) as err:
        controller.Run(run_dir).plan(cert["version"])
    assert "cut or edited" in str(err.value)


def _publish_fits_again(run_dir, change, rename=True):
    """Rewrite every fitted artifact of a certified run with `change` applied, as its host would
    have published it: under the name of its hash, with the certificate's copy of the fit
    records and its list of artifacts following.  With rename False the old name is kept."""
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    cert["fits"] = []
    for f in sorted(glob.glob(os.path.join(run_dir, "artifacts", "proposal-v??-*.json"))):
        art = json.load(open(f))
        if art["fit"] is None:
            continue
        change(art)
        text = controller.canonical(art)
        os.remove(f)
        sha = hashlib.sha256(text.encode()).hexdigest()[:16]
        open(os.path.join(os.path.dirname(f), "proposal-v%02d-%s.json" % (art["version"], sha)) if rename else f, "w").write(text)
        cert["fits"].append(art["fit"])
    cert["proposals"] = sorted(os.listdir(os.path.join(run_dir, "artifacts")))
    json.dump(cert, open(os.path.join(run_dir, "certificate.json"), "w"))


def test_verify_compares_a_fit_only_on_the_cpu_model_that_made_it(clean_run, tmp_path):
    """Protects: a fit names the CPU model of the host that made it.  `rift-run verify` refits
    and compares a fit of this host's model and a fit that names none; it exits 1 for a fit
    that differs and for an artifact that is not the file its name says; and it exits 2, with
    the fit listed as not compared, for a fit that another model made.  Oracle: analytic (the
    artifacts are edited here).  Why: at CIT on 2026-12-01 an AMD EPYC 9554 refitted to other
    bytes a fit made on a Xeon E5-2670."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([CODE, os.environ.get("PYTHONPATH", "")]))
    here, other, n = controller.cpu_model(), "x86_64 a CPU model that is not this one", [0]

    def check(change=None, rename=True):
        n[0] += 1
        run_dir = str(tmp_path / ("copy%d" % n[0]))
        shutil.copytree(clean_run, run_dir)
        if change:
            _publish_fits_again(run_dir, change, rename)
        out = run_bounded([sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", run_dir], env=env,
                          stdout=subprocess.PIPE, text=True)
        said = json.loads(out.stdout)
        assert said["verified_on"] == here and said["certificate"]["same_result"]
        return out.returncode, said["fits"]

    assert here.startswith(platform.machine() + " ") and len(here) > len(platform.machine()) + 1
    status, fits = check()
    assert status == 0 and len(fits) >= 2
    assert all(f["compared"] and f["same_bytes"] and f["name_is_hash"] and f["fitted_on"] == here for f in fits)
    status, fits = check(lambda art: art["fit"].pop("fitted_on"))        # a run made before the model was recorded
    assert status == 0 and all(f["compared"] and f["same_bytes"] and f["fitted_on"] is None for f in fits)
    status, fits = check(lambda art: art["fit"].update(fitted_on=other))
    assert status == 2 and all(f["name_is_hash"] and f["fitted_on"] == other for f in fits)
    assert not any(f["compared"] for f in fits) and all(f["same_bytes"] is None for f in fits)
    status, fits = check(lambda art: art["fit"].update(n_fit=art["fit"]["n_fit"] * (1 + 1e-12)))
    assert status == 1 and not any(f["same_bytes"] for f in fits) and all(f["compared"] and f["name_is_hash"] for f in fits)
    status, fits = check(lambda art: art["fit"].update(fitted_on=other), rename=False)
    assert status == 1 and not any(f["name_is_hash"] for f in fits)


def test_verify_compares_a_certificate_bit_for_bit_only_on_the_cpu_model_that_wrote_it(clean_run, tmp_path):
    """Protects: a certificate names the CPU model of the host that wrote it.  On that model
    `rift-run verify` compares every field bit for bit.  On another it exits 2 when nothing else
    differs: it does not compare the floating-point numbers, and reports the largest difference
    among them.  There it still exits 1 for a count, a flag or a set of fields that differs, for a
    nan against a number, for a ledger row changed since the stop, and for a table of samples
    that is not the file the certificate records.  A certificate of format 2 names no model and is compared on any host.
    One of format 3, made before a field was added, is compared the same way on the fields it holds.
    Oracle: analytic (the certificate and the files are edited here).  One case runs `rift-run
    verify`; the others run its certificate part in this process, with the fits of that case,
    and take the exit status from the function `rift-run` uses."""
    here, other, n = controller.cpu_model(), "x86_64 a CPU model that is not this one", [0]
    weighted, drawn = "posterior_weighted.dat", "posterior_samples.dat"
    fits = []

    def check(change=None, on=other, how="certificate"):
        n[0] += 1
        run_dir = str(tmp_path / ("copy%d" % n[0]))
        shutil.copytree(clean_run, run_dir)
        cert = json.load(open(os.path.join(run_dir, "certificate.json")))
        cert["certified_on"] = on
        cert = (change(cert, run_dir) if change else None) or cert
        json.dump(cert, open(os.path.join(run_dir, "certificate.json"), "w"))
        status, said = verify_as(run_dir, how, fits)
        assert all(f["compared"] and f["same_bytes"] for f in said["fits"])
        fits[:] = said["fits"]
        return status, said["certificate"]

    def more_n_eff(cert, run_dir):
        return dict(cert, estimate=dict(cert["estimate"], n_eff=cert["estimate"]["n_eff"] * (1 + 1e-6)))

    def other_row(cert, run_dir):                  # one row of the frozen round, changed after the stop
        for f in sorted(glob.glob(os.path.join(run_dir, "ledger", "shard-*.jsonl"))):
            lines = open(f).read().split("\n")
            for k, line in enumerate(lines):
                r = json.loads(line) if line else {}
                if r.get("v") == cert["version"] and isinstance(r.get("lnL"), float) and np.isfinite(r["lnL"]):
                    lines[k] = json.dumps(dict(r, lnL=r["lnL"] * (1 + 1e-9)))
                    return open(f, "w").write("\n".join(lines)) and None
        raise AssertionError("no row of the frozen round")

    def other_draw(cert, run_dir):                 # another draw of samples, recorded as the host's own
        path = os.path.join(run_dir, drawn)
        lines = open(path).read().split("\n")
        lines[-2] = [x for x in lines[:-2] if x != lines[-2]][-1]
        open(path, "w").write("\n".join(lines))
        cert["products"]["sha256"][drawn] = controller.sha256_file(path)

    def longer_table(cert, run_dir):
        open(os.path.join(run_dir, drawn), "a").write("\n")

    made = json.load(open(os.path.join(clean_run, "certificate.json")))
    assert made["format"] == controller.CERT_FORMAT and made["certified_on"] == here
    status, said = check(how="cli")
    assert status == 2 and said["same_result"] and not said["exact"] and said["certified_on"] == other
    status, said = check(on=here)
    assert status == 0 and said["exact"] and said["certified_on"] == here and said["not_compared"] == []
    assert check(more_n_eff, on=here)[0] == 1
    assert check(other_draw, on=here)[0] == 1

    status, said = check()
    assert status == 2 and said["same_result"] and not said["exact"] and said["certified_on"] == other
    assert said["largest_float_difference"] == 0.0 and all(said["tables_match"].values())
    assert {"estimate", "groups", "efficiency", drawn} <= set(said["not_compared"])
    assert not {"draws", "checks", "plans", "certified", "proposals"} & set(said["not_compared"])
    status, said = check(more_n_eff)
    assert status == 2 and 0.9e-6 < said["largest_float_difference"] < 1.1e-6 and said["n_eff_difference"] != 0
    status, said = check(other_draw)
    assert status == 2 and said["same_result"] and all(said["tables_match"].values())

    status, said = check(lambda c, d: dict(c, draws=c["draws"] + 4))
    assert status == 1 and said["differs"] == ["draws"]
    status, said = check(lambda c, d: dict(c, checks=dict(c["checks"], tail=not c["checks"]["tail"])))
    assert status == 1 and said["differs"] == ["checks"]
    assert check(lambda c, d: dict(c, checks=dict(c["checks"], more=True)))[0] == 1
    assert check(lambda c, d: dict(c, groups=c["groups"][:-1]))[0] == 1
    status, said = check(lambda c, d: dict(c, estimate=dict(c["estimate"], lnZ_err=float("nan"))))
    assert status == 1 and said["differs"] == ["estimate"] and said["largest_float_difference"] == float("inf")
    assert check(lambda c, d: dict(c, extra=1))[0] == 1
    assert check(lambda c, d: {k: v for k, v in c.items() if k != "collapsed"})[0] == 1
    status, said = check(other_row, how="refit")           # a ledger row changed: the fits are made again too
    assert status == 1 and not said["tables_match"][weighted] and said["tables_match"][drawn]
    status, said = check(longer_table)
    assert status == 1 and said["same_result"] and not said["tables_match"][drawn] and said["tables_match"][weighted]

    def format_2(cert, run_dir):
        return {k: v for k, v in dict(cert, format=2).items() if k != "certified_on"}

    status, said = check(format_2)
    assert status == 0 and said["format"] == 2 and said["exact"] and "certified_on" in said["not_compared"]
    assert check(lambda c, d: format_2(more_n_eff(c, d), d))[0] == 1
    assert check(lambda c, d: {k: v for k, v in c.items() if k != "certified_on"})[0] == 1, "format 3 with no model"

    def format_3(cert, run_dir):                   # before the bin check: no bins, no bin_n_eff
        return dict(cert, format=3, checks={k: v for k, v in cert["checks"].items() if k != "bins"},
                    estimate={k: v for k, v in cert["estimate"].items() if k != "bin_n_eff"})

    status, said = check(format_3, on=here)
    assert status == 0 and said["format"] == 3 and said["exact"]
    status, said = check(format_3)
    assert status == 2 and said["same_result"] and not said["exact"] and said["certified_on"] == other
    assert all(said["tables_match"].values()) and {"estimate", drawn} <= set(said["not_compared"])
    status, said = check(lambda c, d: more_n_eff(format_3(c, d), d))
    assert status == 2 and 0.9e-6 < said["largest_float_difference"] < 1.1e-6
    status, said = check(lambda c, d: dict(format_3(c, d), draws=c["draws"] + 4))
    assert status == 1 and said["differs"] == ["draws"]
    def format_3_other_tail(cert, run_dir):
        old = format_3(cert, run_dir)
        return dict(old, checks=dict(old["checks"], tail=not old["checks"]["tail"]))

    status, said = check(format_3_other_tail)
    assert status == 1 and said["differs"] == ["checks"]


@pytest.mark.parametrize("case", ["stopped", "landing", "settled", "closed"])
def test_a_line_off_the_noloop_path_stops_the_run_whichever_tick_reads_it(tmp_path, monkeypatch, case):
    """Protects: no version closes on the rows of an engine off the NoLoop path.  The record that
    carries the line may be of a launch that was stopped; it may land while a tick runs, after
    that tick listed the records; or a ticker may have died after it wrote the record as
    settled and before it stopped the run; or the lease was closed as stale before its engine
    wrote the line, and no pilot of it is left to say so.  Each time the run is FAILED with one proposal
    version, and a tick that cannot yet read a record closes nothing.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    (ta, _), (tb, _) = a.claim(), b.claim()
    a.beat([ta["base"]])
    b.beat([tb["base"]])
    _engine_here(run_dir, ta)
    if case == "closed":
        open(os.path.join(run_dir, "logs", tb["base"] + ".log"), "w").close()
        rec = dict(inproc.lease_record(tb, tb["base"], os.path.join(run_dir, "logs", tb["base"] + ".log"), None, True, 1.0),
                   pilot="b", stale=True)
        assert rec["off_noloop"] == 0 and spool.create_exclusive(b.p("done", tb["base"] + ".json"), json.dumps(rec))
    _engine_here(run_dir, tb, off_noloop=True)             # every row of version 1 is in; b's log has the line
    _record(a, run_dir, ta)
    a.beat([])
    state_file = os.path.join(run_dir, "ctl", "supervisor_state.json")
    if case == "stopped":
        assert _record(b, run_dir, tb, status=-9, killed=True)["off_noloop"] == 1
    elif case == "settled":
        _record(b, run_dir, tb)
        controller.write_atomic(state_file, json.dumps(dict(launches=0, strikes={}, settled=[ta["base"], tb["base"]])))
    elif case == "landing":
        write = controller.write_atomic

        def landing(path, text, *fence):                   # the state is written between the two listings of done/
            if path == state_file and tb["base"] + ".json" not in os.listdir(b.p("done")):
                _record(b, run_dir, tb)
            return write(path, text, *fence)
        monkeypatch.setattr(controller, "write_atomic", landing)
    acts = [a.tick(2, 32)]
    if case == "landing":
        assert acts == ["wait"]
        acts.append(a.tick(2, 32))
    assert acts[-1] == "over" and controller.Run(run_dir).head()["state"] == "FAILED"
    assert len(os.listdir(os.path.join(run_dir, "artifacts"))) == 1


def test_a_tick_settles_a_record_once_and_leases_no_row_of_an_open_ticket(tmp_path, monkeypatch):
    """Protects: a pilot that read the state before another pilot's tick settles nothing that
    tick settled; and the rows of a ticket nobody has claimed are not leased again.
    Oracle: analytic (one line for the record, one strike, every missing row in one open ticket)."""
    run_dir, a, b = _two_leases(tmp_path)
    ta, _ = a.claim()                                       # the other ticket stays open
    (other,) = [spool.read_json(a.p("open", n)) for n in a.names("open")]
    a.beat([ta["base"]])
    keys = [tuple(k) for k in json.load(open(ta["keys"]))["keys"]]
    _engine_here(run_dir, ta)
    lines = open(ta["shard"]).read().split("\n")
    open(ta["shard"], "w").write("\n".join(lines[:5]) + "\n")       # the engine died on its sixth point
    json.dump(dict(key=[1] + list(keys[5])), open(ta["shard"] + ".inflight", "w"))
    assert _record(a, run_dir, ta, status=1)["in_flight"] == [1] + list(keys[5])
    a.beat([])
    worth = a.worth_a_tick

    def b_ticks_first(settled):                             # after a read the state and before it has the lock
        assert b.tick(2, 32) == "run"
        return worth(settled)
    monkeypatch.setattr(a, "worth_a_tick", b_ticks_first)
    assert a.tick(2, 32) == "wait"
    assert len(open(os.path.join(run_dir, "ctl", "leases.jsonl")).read().splitlines()) == 1
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {"1/%d/%d" % keys[5]: 1}
    out = [tuple(k) for n in a.names("open") for k in json.load(open(spool.read_json(a.p("open", n))["keys"]))["keys"]]
    assert len(out) == len(set(out))
    assert set(out) == (set(keys[5:]) | set(tuple(k) for k in json.load(open(other["keys"]))["keys"]))


@pytest.mark.parametrize("case", ["read", "unread", "ran"])
def test_a_ticket_claimed_during_a_tick_is_not_leased_again(tmp_path, monkeypatch, case):
    """Protects: a ticket that another pilot claims after the tick listed it as open, and
    before the tick read it, is read under its new name: its rows get no second lease, and
    its lease holds the version open until its record is read, also when its rows are in.
    If this host cannot read it there either, the tick ends.  Oracle: analytic (the tick
    waits, or ends, and writes no lease and no version)."""
    run_dir, a, b = _two_leases(tmp_path)
    ta, _ = a.claim()
    a.beat([ta["base"]])
    _engine_here(run_dir, ta)
    _record(a, run_dir, ta)
    a.beat([])
    state_file = os.path.join(run_dir, "ctl", "supervisor_state.json")
    listing = a.outstanding

    def b_claims_after_the_listing():                       # the listing the tick reads the busy rows from
        got = listing()
        if ta["base"] in json.load(open(state_file))["settled"] and b.names("open"):
            tb, _ = b.claim()
            if case == "ran":                               # its engine wrote every row; no record yet
                _engine_here(run_dir, tb)
            if case == "unread":                            # a claimed ticket this host cannot read yet
                read = spool.read_json
                monkeypatch.setattr(spool, "read_json", lambda path: None if "claimed" + os.sep in path else read(path))
        return got
    monkeypatch.setattr(a, "outstanding", b_claims_after_the_listing)
    leases = sorted(os.listdir(os.path.join(run_dir, "leases")))
    assert a.tick(2, 32) == (None if case == "unread" else "wait")
    assert sorted(os.listdir(os.path.join(run_dir, "leases"))) == leases and not a.names("open")
    assert len(os.listdir(os.path.join(run_dir, "artifacts"))) == 1


def _an_hour_without_life(lock):
    """The files of every turn of `lock` look an hour old to the pilots."""
    for f in glob.glob(lock.path + ".0*"):
        os.utime(f, (time.time() - 3600, time.time() - 3600))


def _published(run_dir):
    """{path: content} of every file a tick publishes; the pilots' own logs are not among them."""
    names = [f for d in ("artifacts", "plans", "leases", "spool/open") for f in glob.glob(os.path.join(run_dir, d, "*"))]
    names += [os.path.join(run_dir, "HEAD.json"), os.path.join(run_dir, "ctl", "supervisor_state.json")]
    return {f: open(f).read() for f in names if ".tmp." not in f and (not f.endswith(".dat") or os.sep + "plans" + os.sep in f)}


@pytest.mark.parametrize("case", ["claimed ticket", "keys of a claimed one", "keys of an open one"])
def test_a_tick_ends_while_the_rows_of_a_lease_that_is_out_cannot_be_read(tmp_path, monkeypatch, case):
    """Protects: a lease that is out, and whose ticket or keys this host cannot read for the
    moment, is not taken as absent: its rows get no second lease and no version closes before its
    record is read.  Oracle: analytic (nothing published; the next tick that can read waits)."""
    run_dir, a, b = _two_leases(tmp_path)
    ta, _ = a.claim()
    _engine_here(run_dir, ta)
    _record(a, run_dir, ta)
    if case == "keys of an open one":
        (tb,) = [spool.read_json(a.p("open", n)) for n in a.names("open")]
    else:                                                   # every row is in, and its record is still to come
        tb, _ = b.claim()
        b.beat([tb["base"]])
        _engine_here(run_dir, tb)
    read, hidden = spool.read_json, "claimed" + os.sep + tb["base"] if case == "claimed ticket" else tb["keys"]
    before = {f: t for f, t in _published(run_dir).items() if "supervisor_state" not in f}
    with monkeypatch.context() as m:
        m.setattr(spool, "read_json", lambda path: None if hidden in path else read(path))
        assert a.tick(2, 32) is None
    assert before == {f: t for f, t in _published(run_dir).items() if "supervisor_state" not in f}
    assert a.tick(2, 32) == "wait"


def _ready_to_close(where):
    """As _two_leases, with every row of version 1 in and both records written: a tick fits version 2."""
    run_dir, a, b = _two_leases(where)
    for sp in (a, b):
        ticket, _ = sp.claim()
        _engine_here(run_dir, ticket)
        _record(sp, run_dir, ticket)
    return run_dir, a, b


def test_a_ticker_that_lost_the_lock_publishes_nothing_more(tmp_path, monkeypatch):
    """Protects: pilot A stands still in a tick until B, on another CPU model, breaks its lock and
    advances the run; when A goes on it publishes nothing, so no version has two proposals and B's
    HEAD, plan, leases and state stand.  A is stopped once inside the fit, and once before each file
    a tick publishes.  Oracle: metamorphic (the files after A's tick are the files B left)."""
    me = ["a"]
    monkeypatch.setattr(controller, "cpu_model", lambda: "the CPU of " + me[0])      # `fitted_on`: other bytes for one fit
    monkeypatch.setattr(controller.socket, "gethostname", lambda: me[0])             # names the temporary files

    def b_takes_over(run_dir, a, b):
        _an_hour_without_life(a.lock)
        me[0], b.owed = "b", True                           # B ticks also when a ticket is already out
        assert b.tick(2, 32) in ("run", "wait")
        me[0] = "a"
        return _published(run_dir)

    (tmp_path / "fit").mkdir()
    run_dir, a, b = _ready_to_close(tmp_path / "fit")
    fit, left = controller.fit_next, []

    def slow_fit(run, hist):
        got = fit(run, hist)
        if not left:
            left.append(None)
            left[0] = b_takes_over(run_dir, a, b)
        return got
    with monkeypatch.context() as m:
        m.setattr(controller, "fit_next", slow_fit)
        assert a.tick(2, 32) is None
    assert _published(run_dir) == left[0]
    assert len(controller.Run(run_dir).artifacts()) == 2

    write = controller.write_atomic
    for n in range(1, 40):
        (tmp_path / str(n)).mkdir()
        run_dir, a, b = _ready_to_close(tmp_path / str(n))
        writes, left = [], []

        def lost_before_write_n(path, text, *fence):        # not at a fence, so a write that has none is seen
            if me[0] == "a":
                writes.append(path)
                if len(writes) == n:
                    left.append(b_takes_over(run_dir, a, b))
            return write(path, text, *fence)
        with monkeypatch.context() as m:
            m.setattr(controller, "write_atomic", lost_before_write_n)
            act = a.tick(2, 32)
        if len(writes) < n:                                 # A wrote fewer files than n: no takeover, a whole tick
            assert act == "run"
            break
        assert act is None and _published(run_dir) == left[0], writes[-1]
        assert len(controller.Run(run_dir).artifacts()) == 2
    assert n == 10           # state, proposal, HEAD, plan and its hash, two leases, two tickets: nine files


def test_a_lock_outlives_its_limit_while_its_holder_lives_and_not_longer(tmp_path):
    """Protects: a fit longer than the lock's limit does not lose the lock, so it is not made again
    and again by one pilot after another; and a holder that stops renewing loses it.
    Each renewal is a new file, since other NFS clients do not see a time set on an old one.
    Oracle: analytic."""
    path = str(tmp_path / "tick.lock")
    a, b = spool.Lock(path, "a", stale=3.0), spool.Lock(path, "b", stale=3.0)
    assert a.take()
    assert spool.create_exclusive(a.file(2), "c")           # the next turn is made, and nothing else is done yet
    with pytest.raises(spool.LockLost):
        a.fence()
    os.remove(a.file(2))
    a.renew()
    with open(path + ".00000001.beat") as first:            # held open, so its inode is not used again
        a.renew()
        assert os.stat(first.name).st_ino != os.fstat(first.fileno()).st_ino and a.held()
    with a.renewed():
        t_end = time.time() + 5.0
        while time.time() < t_end:
            assert not b.take()
            time.sleep(0.2)
        a.fence()
    t_end = time.time() + 30.0
    while not b.take():
        assert time.time() < t_end
        time.sleep(0.2)
    with pytest.raises(spool.LockLost):
        a.fence()


@pytest.mark.parametrize("act", ["take", "renew", "release", "fence"])
def test_a_pilot_that_stands_still_at_any_step_of_a_lock_undoes_no_other_pilots_turn(tmp_path, monkeypatch, act):
    """Protects: a pilot P that stands still for an hour before any one of the file operations of `act`,
    while others take the lock over and one of them, H, holds it: when P goes on, H still holds the
    lock and passes its fence, P does not, and no later pilot gets it before H lets it go.  P is
    stopped before each operation in turn, with one and with three takeovers, since a holder removes
    the turns below its own and P may then make one of those again.  Oracle: analytic."""
    ops = {name: getattr(os, name) for name in ("link", "rename", "remove", "stat", "listdir")}
    for takeovers in (1, 3):
        for n in range(1, 60):
            path = str(tmp_path / ("%s-%d-%d" % (act, takeovers, n)) / "tick.lock")
            os.mkdir(os.path.dirname(path))
            p, rivals = spool.Lock(path, "p"), [spool.Lock(path, "q%d" % i) for i in range(takeovers)]
            calls, still = [0], [False]
            spool.create_exclusive(p.file(1), "a-dead-pilot")
            _an_hour_without_life(p)
            if act != "take":
                assert p.take()

            def stopping(op):
                def call(*args, **kw):
                    calls[0] += not still[0]
                    if calls[0] == n and not still[0]:
                        still[0] = True
                        for q in rivals:
                            _an_hour_without_life(p)
                            assert q.take()
                            if q is not rivals[-1]:
                                q.release()
                        still[0] = False
                        calls[0] = n + 1                    # no second stop
                    return op(*args, **kw)
                return call
            passed = False
            with monkeypatch.context() as m:
                for name, op in ops.items():
                    m.setattr(os, name, stopping(op))
                try:
                    getattr(p, act)()
                    passed = act == "fence"
                except spool.LockLost:
                    pass
            if calls[0] < n:
                break                                       # `act` makes fewer operations than n
            assert not passed
            with pytest.raises(spool.LockLost):
                p.fence()
            rivals[-1].fence()
            late = spool.Lock(path, "late")
            assert not late.take()
            rivals[-1].release()
            assert late.take() and not p.held()
        assert n > dict(take=8, renew=1, release=2, fence=3)[act]


def test_a_start_that_stood_still_leaves_the_run_another_pilot_created(tmp_path, monkeypatch):
    """Protects: a pilot that stands still while it creates the run, until another has created it,
    writes neither file over the other's and joins that run.  Oracle: analytic."""
    run_dir = str(tmp_path / "run")
    box = Box.from_json(fake_engine.BOX)
    write = controller.write_atomic
    for n, (name, after) in enumerate([("engine.json", False), ("engine.json", True), ("config.json", False)]):
        there, q = os.path.join(run_dir, str(n)), []
        p = spool.start_lock(there, "p")

        def create(who, lock):
            controller.write_atomic(os.path.join(there, "engine.json"), json.dumps(dict(who=who)), lock.fence)
            controller.init(there, box, seed=dict(p=1, q=2)[who], fence=lock.fence)

        def then_q(path, text, *fence):
            """P stands still before, or after, it writes `name`, while Q takes the lock and creates the run."""
            now = not q and os.path.basename(path) == name
            if now:
                q.append(spool.Lock(p.path, "q"))
            if now and after:
                write(path, text, *fence)
            if now:
                _an_hour_without_life(p)
                assert q[0].take()
                create("q", q[0])
            if not (now and after):
                write(path, text, *fence)
        with monkeypatch.context() as m:
            m.setattr(controller, "write_atomic", then_q)
            with pytest.raises(spool.LockLost):
                create("p", p)
        assert json.load(open(os.path.join(there, "engine.json"))) == dict(who="q")
        assert controller.Run(there).cfg["seed"] == 2


@pytest.mark.parametrize("case", ["running", "done", "done, told to stop"])
def test_lines_off_the_noloop_path_after_a_lease_was_closed_stop_the_run(tmp_path, case):
    """Protects: a pilot stands still while its engine, off the NoLoop path, runs on; another pilot
    closes its lease with a record that does not say so, and may finish the run.  When the first pilot
    goes on the run is FAILED and its exit status is 5, also when the run was DONE and when the
    scheduler has told it to stop.  Oracle: analytic."""
    run_dir = str(tmp_path / "off")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_OFF_NOLOOP="1", LEDGER_FAKE_SLEEP="0.2")])
    try:
        t_end = time.time() + 60
        logs = os.path.join(run_dir, "logs", "*.log")
        while not any(inproc._off_noloop(f) for f in glob.glob(logs)) and time.time() < t_end:
            time.sleep(0.05)
        pilot.send_signal(signal.SIGSTOP)
        (name,) = os.listdir(os.path.join(run_dir, "spool", "claimed"))
        base, ticket = name.split(".")[0], spool.read_json(os.path.join(run_dir, "spool", "claimed", name))
        rec = dict(lease=base, shard=ticket["shard"], rows=0, missing=ticket["n"], status=None, killed=True, wall=1.0,
                   off_noloop=0, in_flight=None, stale=True, pilot="p", host="h")
        assert spool.create_exclusive(os.path.join(run_dir, "spool", "done", base + ".json"), json.dumps(rec))
        run = controller.Run(run_dir)
        if case != "running":
            run.set_head(**dict(run.head(), state="DONE"))
        if case == "done, told to stop":
            pilot.send_signal(signal.SIGTERM)
        pilot.send_signal(signal.SIGCONT)
        assert pilot.wait(timeout=60) == 5 and controller.off_noloop(run.head())
    finally:
        pilot.kill()
    assert spool.read_json(os.path.join(run_dir, "spool", "done", base + ".json"))["off_noloop"] == 0


def test_a_run_is_stopped_under_the_lock_and_not_overwritten_by_a_ticker(tmp_path):
    """Protects: a pilot that found lines off the NoLoop path while another is in a tick waits for
    that tick, which may still write DONE, and then stops the run.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    run, b.off, said = controller.Run(run_dir), 1, []
    assert a.lock.take()
    stop = threading.Thread(target=lambda: said.append(b.stop_off(0.01)), daemon=True)
    stop.start()
    time.sleep(0.5)
    assert stop.is_alive() and run.head()["state"] == "LEARN"
    run.set_head(**dict(run.head(), state="DONE"))
    a.lock.release()
    stop.join(timeout=60)
    assert said == [inproc.EXIT_REDLINE] and controller.off_noloop(run.head())
    assert a.lock.take()                                    # the pilot that stopped the run let the lock go


def test_head_is_looked_for_in_a_listing_and_never_taken_as_absent(tmp_path, monkeypatch):
    """Protects: a host that is told HEAD.json does not exist, as an NFS client is for most of
    a minute when it asked for the name before another host wrote the file, neither writes
    HEAD again over a run that was stopped nor loses the version when it stops the run; and a
    HEAD that is listed and cannot be read ends the tick with nothing written.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    run = controller.Run(run_dir)
    head_file, exists = run.p("HEAD.json"), os.path.exists
    monkeypatch.setattr(os.path, "exists", lambda path: False if path == head_file else exists(path))
    inproc._stop_off_noloop(run_dir, 1)
    stopped = json.load(open(head_file))
    assert stopped["state"] == "FAILED" and stopped["version"] == 1
    for name in a.names("open"):
        os.remove(a.p("open", name))                        # nothing outstanding: a free pilot takes the tick
    assert a.tick(2, 32) == "failed" and json.load(open(head_file)) == stopped
    read = spool.read_json
    monkeypatch.setattr(spool, "read_json", lambda path: None if path == head_file else read(path))
    assert a.tick(2, 32) is None and json.load(open(head_file)) == stopped
    assert b.lock.take()                                    # the tick that ended early let the lock go


def test_a_pilot_reads_old_logs_at_its_start_and_makes_a_failed_pass_again(tmp_path, monkeypatch):
    """Protects: a pilot that starts on a run whose logs hold a line off the NoLoop path stops
    the run with status 5, whether or not a record carries the line; and a pass of a pilot's
    loop that ends on an OSError, as a listing on a shared filesystem can, is made again, a
    stated number of times at most.  Oracle: analytic."""
    run_dir, a, b = _two_leases(tmp_path)
    run = controller.Run(run_dir)
    run.set_head(**dict(run.head(), state="DONE"))
    names, fails, floor = spool.Spool.names, [2], [0]

    def flaky(self, d):
        if fails[0]:
            fails[0] -= 1
            assert fails[0] >= floor[0], "a pilot made a failed pass again without limit"
            raise OSError("Stale file handle")
        return names(self, d)
    monkeypatch.setattr(spool.Spool, "names", flaky)
    assert spool.run(run_dir, "false", poll=0.01) == inproc.EXIT_DONE and fails == [0]
    fails[0], floor[0] = 10 ** 6, 10 ** 6 - 3 * spool.IO_ERRORS
    with pytest.raises(OSError):
        spool.run(run_dir, "false", poll=0.01)
    assert fails[0] == 10 ** 6 - spool.IO_ERRORS
    monkeypatch.setattr(spool.Spool, "names", names)
    run.set_head(**dict(run.head(), state="LEARN"))
    open(os.path.join(run_dir, "logs", "lease-of-a-dead-pilot.log"), "w").write(" %s\n" % inproc.OFF_NOLOOP[0])
    assert spool.run(run_dir, "false", poll=0.01) == inproc.EXIT_REDLINE and run.head()["state"] == "FAILED"


def test_a_stop_that_reaches_the_engine_first_is_still_a_stop(tmp_path):
    """Protects: when the SIGTERM that stops a job reaches the engine before its pilot has been
    told, as when a scheduler signals every process of the job, the launch is recorded as
    stopped and counts against no point and no pilot.  Oracle: analytic."""
    run_dir = str(tmp_path / "job")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.05")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    (pid,) = _engines_of(run_dir)
    os.killpg(pid, signal.SIGTERM)                          # the engine is its own process group
    time.sleep(1.0)                                         # the pilot finds it ended, in a pass in which nobody told it to stop
    pilot.send_signal(signal.SIGTERM)
    assert pilot.wait(timeout=60) == 3
    recs = _records(run_dir)
    assert recs and all(r["killed"] for r in recs), recs
    assert any(r["status"] in (-signal.SIGTERM, 128 + signal.SIGTERM) for r in recs), recs
    state = spool.read_json(os.path.join(run_dir, "ctl", "supervisor_state.json")) or {}
    assert state.get("strikes", {}) == {} and not state.get("defer")


def test_a_name_never_shows_without_its_content(tmp_path, monkeypatch):
    """Protects: a record or a turn of a lock is linked into place whole, by one pilot; and a link
    that was made and then reported as there already, as a request sent twice is, counts as made.
    Oracle: analytic."""
    record, link, seen = str(tmp_path / "lease.json"), os.link, []

    def linked(src, dst):
        seen.append((open(src).read(), os.path.exists(dst)))
        return link(src, dst)
    monkeypatch.setattr(os, "link", linked)
    assert spool.create_exclusive(record, "whole") and not spool.create_exclusive(record, "another")
    assert seen == [("whole", False), ("another", True)] and open(record).read() == "whole"

    def linked_and_denied(src, dst):
        link(src, dst)
        raise FileExistsError(17, "File exists")
    monkeypatch.setattr(os, "link", linked_and_denied)
    assert spool.create_exclusive(record + "2", "whole")
    assert sorted(os.listdir(str(tmp_path))) == ["lease.json", "lease.json2"]


def test_an_engine_is_hung_when_its_watcher_has_seen_nothing_change(tmp_path):
    """Protects: an engine's signs of work are the sizes of its shard and log and the content of
    its in-flight file, and no file time; the time an engine has stood still is counted on the
    watcher's clock, and starts again when the watcher itself did not look for `gap` seconds,
    as after a job was suspended with its engines.  Oracle: analytic."""
    shard, logf, t = str(tmp_path / "shard.jsonl"), str(tmp_path / "e.log"), [0.0]
    still = inproc.Still(50.0, clock=lambda: t[0])

    def look(seconds):
        t[0] += seconds
        return still.seconds("e", inproc.engine_signs(shard, logf))

    assert look(0.0) == 0.0 and look(30.0) == 30.0
    for path, text in ((shard, "{}\n"), (logf, "x"), (shard + ".inflight", '{"key": [1, 0, 1]}'),
                       (shard + ".inflight", '{"key": [1, 0, 2]}')):          # the last: same size, other content
        open(path, "a" if path != shard + ".inflight" else "w").write(text)
        assert look(30.0) == 0.0 and look(30.0) == 30.0
    os.utime(shard, (1.0, 1.0))                            # a file time is not a sign
    assert look(30.0) == 60.0 and look(40.0) == 100.0
    assert look(51.0) == 0.0 and look(40.0) == 40.0        # the watcher was away for more than `gap`


@pytest.mark.parametrize("transport", ["inproc", "spool"])
def test_an_engine_that_hangs_on_a_point_is_closed_and_the_point_is_failed(clean_run, tmp_path, transport):
    """Protects: an engine that stops making progress on one point is killed after
    --engine-idle seconds and its end is judged as its own death: the point gets two strikes
    and a FAILED line, no other point does, and the run goes on to its certificate.
    Oracle: analytic (the test names the point)."""
    v, s, i = sorted(k for k in controller.Run(clean_run).ledger()[0] if k[0] == 1)[3]
    run_dir = str(tmp_path / "hang")
    extra = ["--engine-idle", "1.5"] + (["--transport", "spool", "--poll", "0.2"] if transport == "spool" else [])
    cmd, env = _command(run_dir, extra)
    assert run_bounded(cmd, env=dict(env, LEDGER_FAKE_HANG="%d/%d/%d" % (v, s, i)), timeout=200).returncode == 0
    rows = controller.Run(run_dir).ledger()[0]
    assert [k for k, r in rows.items() if r["status"] != "OK"] == [(v, s, i)]
    state = json.load(open(os.path.join(run_dir, "ctl", "supervisor_state.json")))
    assert state["strikes"] == {"%d/%d/%d" % (v, s, i): 2}
    recs = [json.loads(x) for x in open(os.path.join(run_dir, "ctl", "leases.jsonl"))]
    hung = [r for r in recs if r.get("hung")]
    assert len(hung) >= 2 and not any(r["killed"] for r in hung) and all(r["in_flight"] == [v, s, i] for r in hung)
    assert json.load(open(os.path.join(run_dir, "certificate.json")))["failed_rows"] == 0   # the point was of a learning version


def test_a_pilot_stops_the_engine_of_a_lease_another_pilot_closed(tmp_path):
    """Protects: when a record of its lease appears that it did not write, a pilot kills that
    lease's engine and leaves the record as it is.  Oracle: analytic."""
    run_dir = str(tmp_path / "closed")
    (pilot,) = _pilots(run_dir, 1, env_each=[dict(LEDGER_FAKE_SLEEP="0.05")])
    for _ in range(200):
        time.sleep(0.1)
        if _engines_of(run_dir):
            break
    else:
        pytest.fail("the pilot started no engine: its exit status is %r, pilots did %r" % (pilot.poll(), _pilot_logs(run_dir)))
    ((pid, lease),) = _engines_of(run_dir).items()
    other = spool.Spool(run_dir, "other", 90.0)
    (name,) = [n for n in other.names("claimed") if n.startswith(lease + ".")]
    rec = _record(other, run_dir, json.load(open(other.p("claimed", name))), status=None, killed=True)
    try:
        for _ in range(100):
            try:
                os.killpg(pid, 0)
            except OSError:
                break
            time.sleep(0.1)
        else:
            pytest.fail("the engine of a closed lease ran on for 10 s: pilots did %r" % _pilot_logs(run_dir))
    finally:
        pilot.send_signal(signal.SIGTERM)
        assert pilot.wait(timeout=60) == 3
    assert json.load(open(other.p("done", lease + ".json"))) == json.loads(json.dumps(rec))


def test_an_engine_under_its_leash_ends_with_its_pilot_and_keeps_its_status(tmp_path):
    """Protects: the program a pilot starts an engine under ends with the engine's status or
    signal; it ends the engine's whole process group when the pilot's end of the pipe closes,
    and when it alone is told to stop.  Oracle: analytic."""
    up = str(tmp_path / "up")

    def leashed(command):
        r, w = os.pipe()
        p = subprocess.Popen([sys.executable, "-c", spool.LEASH, str(r), command], start_new_session=True, pass_fds=(r,))
        os.close(r)
        return p, w

    def running(command):
        if os.path.exists(up):
            os.remove(up)
        p, w = leashed("echo up > %s; %s" % (shlex.quote(up), command))
        for _ in range(300):
            if os.path.exists(up):
                return p, w
            time.sleep(0.1)
        pytest.fail("the leashed command did not start")

    def group_gone(pid):
        for _ in range(100):
            try:
                os.killpg(pid, 0)
            except OSError:
                return True
            time.sleep(0.1)
        return False

    for command, status in (("exit 7", 7), ("kill -9 $$", -signal.SIGKILL)):
        p, w = leashed(command)
        assert p.wait(timeout=60) == status
        os.close(w)
    p, w = running("sleep 60")
    os.close(w)                                            # the pilot is gone
    assert p.wait(timeout=60) == -signal.SIGKILL and group_gone(p.pid)
    p, w = running("sleep 60")
    p.send_signal(signal.SIGTERM)                          # the leash alone is told to stop
    assert p.wait(timeout=60) == -signal.SIGTERM and group_gone(p.pid)
    os.close(w)

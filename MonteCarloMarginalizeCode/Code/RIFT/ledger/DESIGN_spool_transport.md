# Design: the spool transport (`RIFT/ledger/spool.py`)

Scope: how pilots on a shared filesystem divide one ledger run, as implemented at RIFT `bacbf4ad` with the review fixes of `ee9fc011` and `4003a243`. The run itself is in `DESIGN_ledger_run.md`.

`rift-run --transport spool` makes the process one pilot. A run is N such commands, one
per scheduler job, on one run directory that all their hosts share. There is no
controller process. `spool.run` loops; each pass:

1. If `HEAD.json` says the run is over, stop the engines and exit with the run's status.
2. While a slot is free, `Spool.claim` an open ticket and start an engine on it.
3. If a slot is still free, `Spool.tick`: take the tick lock, close dead leases, settle
   new records, run `controller.tick`, write tickets, release the lock.
4. If nothing happened, sleep `--poll`.

The first start is serialized by `start.lock` (`spool.start_lock`), so N pilots that
start together create the run once.

## Layout, under the run directory

| Path | Written by | Content |
|---|---|---|
| `spool/open/<lease>.json` | ticker | the lease dict plus `base`, by `write_atomic` |
| `spool/claimed/<lease>.<pilot>.json` | claiming pilot | the same ticket, by rename |
| `spool/done/<lease>.json` | pilot, or ticker for a lost pilot | `lease_record`: status, rows, rows missing, key in flight, `killed` (stopped), NoLoop-off lines |
| `spool/pilots/<pilot>.json` | pilot | card: host, slots, pid, held leases, `beat` counter |
| `ctl/tick.lock`, `start.lock` | exclusive create | the holder's pilot id |
| `<lock>.gate` | exclusive create | held while a lock is broken or released |
| `ctl/pilots/<pilot>.jsonl` | pilot | start, claim, engine ended, lock broken, lock lost, lease unread, io error, no more leases, exit |
| `ctl/supervisor_state.json` | ticker | launches, strikes, settled leases, deferred keys (`defer`), `lost_on` |

The lease, shard, in-flight and log files are as in the one-host transport.

## Claim, rows and records

`Spool.claim` renames a ticket from `open/` to `claimed/<lease>.<pilot>.json`. One
rename wins. On an error it checks whether the new name exists, which only this
pilot could have made. The engine appends one JSON line per row to its shard and calls
`fsync` after each (`engine.Engine.write`); the in-flight file is synced the same way.
Every other file is written by `controller.write_atomic` (temporary name, `fsync`,
rename) or `spool.create_exclusive` (temporary name, `fsync`, hard link, remove the
temporary), so a name never shows without its content. A directory is never synced.
The tick creates a lease file with `O_EXCL`.

A ticket can be claimed between the tick's listing and its read. The read of the old name
then fails, and the tick looks for the ticket under `claimed/`. Found there, its rows count
as busy and its lease as running, so they get no second lease and the version stays open
until the lease's record is read. A tick that cannot read a ticket, or the keys of
a lease that is open or claimed, ends there and publishes nothing more. The pilot ticks again
at its next pass (`Spool.owed`) and logs `lease unread` once per lease. An open ticket of a version that has just closed can still be claimed before the
tick removes it. That lease repeats rows, which the ledger counts as `repeats` and does
not use.

## Lost pilots

A pilot writes its card again every `stale_after`/6 seconds (`Spool.beat`) with a
higher counter, naming the leases its engines hold. `Spool.idle` gives, for each claimed
lease with no record, how long this pilot's own monotonic clock has seen the claimer's
counter stand still. No file time and no other host's clock is read. Past `--stale-after`
the ticker writes a `done/` record for the lease with `stale=True` and `killed=True`
(`Spool.tick`). A pilot starts with nothing watched, so it closes nothing in its first
`--stale-after` seconds. The rows already in the shard stay.

A closed lease is evidence of nothing. It carries the key in flight and the host. The key
goes last in its next lease, earns no strike, and `lost_on` in the state file names the
host. A pilot whose lease another pilot closed sees the record and kills its own engine
(`finish(slot, True)`). A late record is ignored by `create_exclusive`. A SIGTERM to a
pilot, or to its engine, is recorded as stopped. Engines run under `LEASH`, which kills
the engine's process group when the pilot's end of a pipe closes. `--engine-idle` kills an
engine whose shard, in-flight file and log stand still, and judges it as an engine death.

## A pilot whose engine does not work

A pilot with `BARREN_LIMIT` (3) barren leases in a row takes no more leases and writes
`slots: 0` on its card, so the others cut no lease for it. A barren lease ends with rows
missing and no evidence against one point. While `Spool.live_slots` shows another pilot,
it waits and exits with the run's status. Alone it exits 6. Under
`--ledger-run-pilots N` each pilot is one DAG node, so a run that certifies does not fail
the node of a pilot on a bad device, and that pilot holds its slot until the run ends
rather than leaving it to a retry of the same node.

## The lock

`Lock` is an exclusive create; there is no `flock`. `Lock.age` compares the times of
creation of a new probe file and of the lock, as the filesystem records them. A lock older than
`LOCK_STALE` (120 s, fixed) is broken, under `<lock>.gate`, after measuring its age
again there. A holder renews its lock every 20 s from a thread (`Lock.renew`), so a long
fit keeps it: under the gate it renames a new file over the lock, since other clients see a
time of creation and not one set with `utime`. A process that stands still renews nothing and
loses the lock. One that stood still inside a renewal counts its lock as lost, and leaves the
lock alone if it has not yet renamed. A renewal and a fence exclude each other in the process.

Every file a tick publishes goes through `Lock.fence`: the state, proposals, plans, HEAD,
tables, the certificate, leases and tickets. `controller.write_atomic` calls the fence with
the content on disk, just before the rename. A holder whose lock was broken raises
`LockLost` there, writes nothing more, and ticks again later. Lease files with no ticket
are ignored, and the next tick leases their rows again. The tick settles each record once
and counts NoLoop-off lines over all records before it writes anything else
(`_stop_off_noloop`). `HEAD.json` and the state
file are found by listing the directory (`listed_json`); a file that is listed and
unreadable ends the tick.

## Run directory requirements

The run directory must be on a filesystem that all pilot hosts see and that supports
hard links. `create_exclusive` exits with a message on EPERM, ENOSYS, ENOTSUP or
EOPNOTSUPP. It must agree on absolute paths, since the run records them (`cwd` in
`engine.json`). The directory listing must be current across hosts; a lookup of a new
name need not be.

## `rift-run` options

| Option | Default | Meaning |
|---|---|---|
| `--transport spool` | `inproc` | this process is one pilot |
| `--fleet N` | 1 | engine slots expected over all pilots; a version is cut into at least N leases |
| `--stale-after S` | 180 | seconds a card's counter may stand still before its lease is closed |
| `--min-lease-rows` | 32 | no lease is smaller |
| `--poll S` | 2 | idle sleep |
| `--engines`, `--engine-gpus` | 1 | slots per pilot; `CUDA_VISIBLE_DEVICES` per slot |
| `--budget S` | none | stop this pilot's engines 30 s before the end; exit 3 |
| `--engine-idle S` | 3600 | hung-engine limit, 0 for none |
| `--chaos` | | refused with spool |

Exit statuses are those of the one-host transport. Every pilot exits with the run's status,
except a barren pilot alone (6) and a pilot whose budget ended or that was stopped (3).
A pilot that cannot start an engine exits 1 with the error.

## Known limits

- Lease count follows `max(fleet, live slots minus running leases, 1)`. Pilots that join
  after a version is cut wait for the next tick's tickets.
- The fleet is fixed at submit time; nothing starts pilots.
- A pilot stalled for `--stale-after` seconds, without dying, loses its lease. Its late
  rows repeat keys; the first row of a key wins.
- The instant between the fence's read and the rename is open: a filesystem has no
  compare-and-rename. A holder that stops there for 120 s can still publish one file.
- Directories are not synced, so a host crash can lose a rename or a link. The tick finds
  the loss as a lease with no record.
- Each lease starts one ILE process, about 18 s on a quiet node.
- A barren pilot holds its scheduler slot idle until the run ends.
- A pilot that cannot read its run directory for 10 passes in a row exits with the error.
- No site that lacks a shared filesystem.

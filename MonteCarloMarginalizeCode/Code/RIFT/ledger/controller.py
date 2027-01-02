"""The controller of one ledger run: a stateless tick over a directory.

A run directory holds

    config.json, config.sha256               seed, sizes, stop rule, prior box, grid header; fixed at the first start
    engine.json, engine_history.jsonl        the engine command, and the hash of each version of it a start accepted
    artifacts/proposal-vNN-<sha16>.json      one proposal per version, never rewritten; a fitted one names
                                             the CPU model of the host that fitted it (`fitted_on`)
    plans/plan-vNN-iAAAAAA-iBBBBBB.dat       draws [A, B) of every stream of version NN, and its .sha256
    HEAD.json                                state, current version, draws planned per stream
    leases/lease-vNN-nKKKK.{dat,json}        points for one engine process, and their keys
    ledger/shard-vNN-nKKKK*.jsonl            rows, one line per finished key
    certificate.json                         the reported estimate, written once at the stop; it names the CPU
                                             model of the host that wrote it (`certified_on`)
    posterior_weighted.dat, posterior_samples.dat
    ledger/extr-vNN-nKKKK*.jsonl             extrinsic draws of a shard's rows (engine setting extrinsic_draws)
    extrinsic_posterior_samples.dat          joint samples with extrinsic parameters, when the frozen round has them

A key is (version, stream, index).  Its point is draw `index` of stream `stream` from the
version's proposal.  The plan file written when the draws are first made is the record
of the points and of their weights ln p - ln q: later ticks read it and never draw a
planned key again.  A tick reads the whole ledger and decides from the files alone:

    learning version complete   fit the next proposal; it is frozen when the freeze rule holds
    frozen version complete     estimate over its rows; stop, or plan more draws
    rows missing                write leases for them, except for rows a running lease will write

Version 1 is the prior on the box.  No earlier fit and no other run's product enters.
"""
import errno
import fcntl
import glob
import hashlib
import json
import os
import platform
import socket
import subprocess

import numpy as np

from . import adapt, estimator, extrinsic
from .proposal import PriorProposal, draw_plan, proposal_from_json
from .space import A_COLUMNS, GRID_COLUMNS, PARAMS, Box, from_grid, turn_grid

DEFAULTS = dict(seed=20261119, n_streams=4, learn_per_stream=375, learn_min_per_stream=0, frozen_per_stream=375,
                max_learn_versions=12, target_n_eff=1000.0, lnz_tol=0.05, k_max=0.7, chi2_max=11.3,
                max_frozen_per_stream=2000, min_extension=64, extension_margin=1.1, extension_factor=1.5,
                lnl_offset=0.0, n_max_samples=400000, max_failed_fraction=0.002, max_failed_fraction_learn=0.2,
                freeze_check="psi", block_a_coords="mc", tidal_block="prior", eccentric_block="prior",
                min_bin_n_eff=10.0, extrinsic_required=False, inplane_block="prior", climb_after=4, max_refits=0,
                inplane_freeze="pooled")
# freeze_check: "psi" freezes on the tail index of p Lhat / psi over every learning row (adapt.frozen).
# "own" also requires the newest learning version's own rows to pass against that version's density,
# an out-of-sample test of the proposal the fits have converged to.  A run made before the setting
# existed reads as "psi".
FREEZE_CHECKS = ("psi", "own")
# inplane_freeze, of a run that learns the in-plane spins: "pooled" also asks for the tail index of the pooled weights;
# "own-twice" freezes without it when two versions in a row pass on their own rows (inplane.frozen).  A run made before
# the setting existed reads as "pooled".
INPLANE_FREEZES = ("pooled", "own-twice")
# block_a_coords: the coordinates the block-A mixture is fitted and drawn in, "mc" (mc, delta, s1z,
# s2z) or "mu" (mu1, delta, mu2, s2z: ledger.mu_coords, for low-mass binaries).  A run made before
# the setting existed reads as "mc".
BLOCK_A_COORDS = ("mc", "mu")
# tidal_block: "prior" draws lambda1 and lambda2 from the prior; "lambda_tilde" adds lambda_tilde to block A,
# learned as its square root, with either block_a_coords (space.py).  It needs a tidal prior.  A run
# made before the setting existed reads as "prior".
# eccentric_block: "prior" draws eccentricity from the prior; "adaptive" fits a bounded 1-D defensive
# proposal on [e_min, e_max] (in e for uniform, ln e for log_uniform) alongside block A.  It needs an
# eccentric prior in which eccentricity varies.  A run made before the setting existed reads as "prior".
# inplane_block: "prior" draws the in-plane spins from the prior; "adaptive" learns them with the rest, for loud
# precessing signals: after `climb_after` learning versions two versions search ln L, and later
# versions are shaped by a fit of ln L (inplane.py).  "adaptive-azimuth" does the same for an engine that averages its
# rows over the common azimuth of the in-plane spins (joint_azimuth), which then is no coordinate of the proposal.
# A run made before the setting existed reads as "prior".
# max_refits: how many times a run may close a frozen round that cannot pass, learn from all its rows, and
# start another with new draws once a version freezes again (refit_due).  Only the last round enters the
# estimate; the certificate lists the others in `abandoned`.  A run made before the setting existed reads 0.
# learn_min_per_stream: 0 disables early-wave ramping (every learning version draws learn_per_stream);
# when > 0 (must be >= 16, < learn_per_stream, and learn_min_per_stream * n_streams >= n_fit), 1-indexed
# learning version v draws min(learn_per_stream, learn_min_per_stream * 2**(v - 1)) rows per stream.
LEARN_MIN_PER_STREAM_FLOOR = 16
# min_bin_n_eff: the stop needs every marginal's every equal-probability bin to hold this many
# effective rows (estimator.bin_n_eff).  A run made before the setting existed reads 0, no check.


def learn_size(cfg, version):
    """Draws per stream for 1-indexed learning version `version` (0-indexed wave v = version - 1).
    When `learn_min_per_stream` is 0 (default), returns constant `learn_per_stream`.
    When > 0, ramps geometrically: min(learn_per_stream, learn_min_per_stream * 2**(version - 1))."""
    full = int(cfg["learn_per_stream"])
    floor = int(cfg.get("learn_min_per_stream", 0))
    if floor <= 0:
        return full
    shift = max(0, int(version) - 1)
    if shift >= 30:
        return full
    return int(min(full, floor * (1 << shift)))
GRID_HEADER = ["# RIFT_HYPERPIPELINE_V1", "# lnL sigma_lnL " + " ".join(GRID_COLUMNS)]
PLAN_LEAD = ("stream", "index", "ok", "ln_pq")           # then block A's columns, then the grid's
PLAN_COLUMNS = PLAN_LEAD + A_COLUMNS + GRID_COLUMNS
STATES_OVER = ("DONE", "FAILED")
# Tables that are draws made with floating-point weights: `verify` on another CPU model compares
# them by the hash the certificate records, not by drawing them again.
DRAWN_TABLES = ("posterior_samples.dat", extrinsic.EXTRINSIC_TABLE)
OFF_REASON = "an engine left the NoLoop likelihood path"


def off_noloop(head):
    """Is this the HEAD of a run that was stopped because an engine left the NoLoop path?"""
    return bool(head) and head["state"] == "FAILED" and head.get("reason") == OFF_REASON

# The certificate's format.  Raise it when a field is added or a fixed text changes: `verify`
# compares a certificate of another format on the fields it holds, and not on its texts.
CERT_FORMAT = 5
CERT_TEXTS = ("reading", "note")
TOKEN = os.urandom(3).hex()                        # of this process, for the names of its temporary files


def write_atomic(path, text, fence=None):
    """Write a file whole, by rename.  `fence` is called with the content on disk and just before the
    rename; it raises when the writer may no longer write (spool.Lock.fence)."""
    # hosts that share the directory share pids, and so do containers on one host
    tmp = "%s.tmp.%s.%d.%s" % (path, socket.gethostname(), os.getpid(), TOKEN)
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    if fence is not None:
        try:
            fence()
        except BaseException:
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise
    os.rename(tmp, path)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def cpu_model():
    """This host's architecture and CPU model, as a fit records it.  A fit is an iteration that
    stops on a threshold, and two CPU models round its steps differently: at CIT on 2026-12-01
    an AMD EPYC 9554 refitted to other bytes a fit that a Xeon E5-2670 had made."""
    name = ""
    try:
        with open("/proc/cpuinfo") as f:
            lines = [x.split(":", 1) for x in f.read().split("\n") if ":" in x]
        seen = {}
        for k, v in lines:
            seen.setdefault(k.strip(), v.strip())
        name = seen.get("model name") or " ".join(
            "%s %s" % (k, seen[k]) for k in ("CPU implementer", "CPU part") if k in seen)
    except OSError:
        try:
            name = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True,
                                  timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
    return ("%s %s" % (platform.machine(), name or platform.processor())).strip()


def sha256_file(path):
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def _coerce_cfg(default, val):
    if isinstance(default, bool):
        if isinstance(val, bool):
            return val
        s = str(val).strip().lower()
        if s in ("1", "true", "yes", "on"):
            return True
        if s in ("0", "false", "no", "off"):
            return False
        raise ValueError("expected boolean, got %r" % (val,))
    if isinstance(default, int) and isinstance(val, bool):
        raise ValueError("expected integer, got boolean %r" % (val,))
    return type(default)(val)


def configure(box, grid_header=None, **overrides):
    """The configuration of a new run, or ValueError.  It writes nothing."""
    unknown = sorted(set(overrides) - set(DEFAULTS))
    if unknown:
        raise ValueError("unknown configuration keys: %s" % unknown)
    cfg = dict(DEFAULTS)
    cfg.update({k: _coerce_cfg(DEFAULTS[k], v) for k, v in overrides.items()})
    if cfg["freeze_check"] not in FREEZE_CHECKS:
        raise ValueError("freeze_check must be one of %s, got %r" % (FREEZE_CHECKS, cfg["freeze_check"]))
    if cfg["inplane_freeze"] not in INPLANE_FREEZES:
        raise ValueError("inplane_freeze must be one of %s, got %r" % (INPLANE_FREEZES, cfg["inplane_freeze"]))
    if cfg["block_a_coords"] not in BLOCK_A_COORDS:
        raise ValueError("block_a_coords must be one of %s, got %r" % (BLOCK_A_COORDS, cfg["block_a_coords"]))
    if cfg["min_extension"] < 1:
        raise ValueError("min_extension must be at least 1, or a frozen round may never grow")
    if cfg["max_refits"] < 0:
        raise ValueError("max_refits must be at least 0")
    full_box = Box.from_json(box.to_json(), tidal_block=cfg["tidal_block"],
                             eccentric_block=cfg["eccentric_block"],
                             inplane_block=cfg["inplane_block"])     # raises where the setting does not fit the prior
    if full_box.learns_inplane and not 1 <= cfg["climb_after"] <= cfg["max_learn_versions"] - 6:
        raise ValueError("climb_after must be at least 1 and leave six of the %d learning versions, got %r"
                         % (cfg["max_learn_versions"], cfg["climb_after"]))
    if (full_box.learns_inplane and cfg["max_refits"] > 0
            and cfg["climb_after"] + 6 + REFIT_ROOM > cfg["max_learn_versions"]):
        raise ValueError("max_refits needs max_learn_versions of at least %d with climb_after=%d, got %d"
                         % (cfg["climb_after"] + 6 + REFIT_ROOM, cfg["climb_after"], cfg["max_learn_versions"]))
    if cfg["inplane_freeze"] != "pooled" and not full_box.learns_inplane:
        raise ValueError("inplane_freeze needs an inplane_block that is learned")
    if full_box.no_azimuth and cfg["extrinsic_required"]:
        raise ValueError("inplane_block 'adaptive-azimuth' keeps no extrinsic draws, so extrinsic_required cannot be met")
    learn_min = cfg["learn_min_per_stream"]
    if learn_min < 0:
        raise ValueError("learn_min_per_stream must be >= 0, got %r" % (learn_min,))
    if learn_min > 0:
        if learn_min < LEARN_MIN_PER_STREAM_FLOOR:
            raise ValueError("learn_min_per_stream must be 0 (disabled) or at least %d, got %r"
                             % (LEARN_MIN_PER_STREAM_FLOOR, learn_min))
        if learn_min >= cfg["learn_per_stream"]:
            raise ValueError("learn_min_per_stream (%d) must be less than learn_per_stream (%d)"
                             % (learn_min, cfg["learn_per_stream"]))
        need = adapt.n_fit(full_box.a_dim)
        if learn_min * cfg["n_streams"] < need:
            raise ValueError("learn_min_per_stream * n_streams (%d) must be at least %d (n_fit for block A)"
                             % (learn_min * cfg["n_streams"], need))
    cfg["box"] = box.to_json()
    default_header = ["# RIFT_HYPERPIPELINE_V1", "# lnL sigma_lnL " + " ".join(box.grid_columns)]
    cfg["grid_header"] = list(grid_header or default_header)
    if cfg["grid_header"][-1].split()[1:] != ["lnL", "sigma_lnL"] + list(box.grid_columns):
        raise ValueError("unsupported grid columns: %s" % cfg["grid_header"][-1])
    return cfg


def init(path, box, grid_header=None, fence=None, **overrides):
    """Write config.json.  Refuses to replace one.  `fence` is as in write_atomic."""
    cfg = configure(box, grid_header, **overrides)
    os.makedirs(path, exist_ok=True)
    if fence is not None:
        fence()                                       # else another start made the file, which is no error
    if os.path.exists(os.path.join(path, "config.json")):
        raise FileExistsError("config.json exists in %s" % path)
    write_atomic(os.path.join(path, "config.json"), json.dumps(cfg, indent=1, sort_keys=True), fence)
    write_atomic(os.path.join(path, "config.sha256"), sha256_file(os.path.join(path, "config.json")) + "\n", fence)
    return cfg


def engine_history(path, accept_change=False, record=False):
    """Hashes of engine.json, one per version of the file that a start accepted.  Rows do not
    name the command that made them, so a run may not change its engine: with `record`, a
    file that differs from the last accepted one ends the start, unless `accept_change`
    says the new file gives the same likelihood (a moved run), and then it is added."""
    log, engine = os.path.join(path, "engine_history.jsonl"), os.path.join(path, "engine.json")
    seen = [json.loads(x)["sha256"] for x in open(log) if x.strip()] if os.path.exists(log) else []
    now = sha256_file(engine) if os.path.exists(engine) else None
    if not record or now is None or (seen and seen[-1] == now):
        return seen
    if seen and not accept_change:
        raise SystemExit("rift-run: %s changed since this run last started.  Its rows do not record the command "
                         "that made them, so one run cannot mix two engines.  If only paths changed (the run was "
                         "moved), start once with --accept-engine-change; the certificate will list both." % engine)
    with open(log, "a") as f:
        f.write(json.dumps(dict(sha256=now)) + "\n")
        f.flush()
        os.fsync(f.fileno())
    return seen + [now]


class Run:
    def __init__(self, path, fence=None):
        """`fence` is passed to every write of this object and of `tick` (write_atomic)."""
        self.path, self.fence = path, fence
        self.cfg = json.load(open(os.path.join(path, "config.json")))
        fixed = os.path.join(path, "config.sha256")         # absent in a run made before the hash was recorded
        if os.path.exists(fixed) and open(fixed).read().strip() != sha256_file(os.path.join(path, "config.json")):
            raise SystemExit("%s was edited after the run began; a run's configuration is fixed at its first "
                             "start, because its leases and its certificate both read it" % os.path.join(path, "config.json"))
        self.box = Box.from_json(self.cfg["box"], tidal_block=self.cfg.get("tidal_block", "prior"),
                                 eccentric_block=self.cfg.get("eccentric_block", "prior"),
                                 inplane_block=self.cfg.get("inplane_block", "prior"))

    def p(self, *parts):
        return os.path.join(self.path, *parts)

    def write(self, path, text):
        write_atomic(path, text, self.fence)

    # ---- proposals -------------------------------------------------------------

    def artifacts(self):
        out = [json.load(open(f)) for f in sorted(glob.glob(self.p("artifacts", "proposal-v??-*.json")))]
        if [a["version"] for a in out] != list(range(1, len(out) + 1)):
            raise SystemExit("artifact versions are not 1..n: %s" % [a["version"] for a in out])
        return out

    def publish(self, version, kind, prop, info):
        text = canonical(dict(version=version, kind=kind, proposal=prop.to_json(), fit=info))
        sha = hashlib.sha256(text.encode()).hexdigest()
        self.write(self.p("artifacts", "proposal-v%02d-%s.json" % (version, sha[:16])), text)
        return sha

    def head(self):
        """HEAD.json, or None if the run directory does not list it.  Whether it exists is read
        from a listing, never by asking for the name: on a shared filesystem a host that asked
        before another host wrote the file can be told for most of a minute that it is absent
        (RIFT/ledger/spool.py), and a tick that believed that would write HEAD again from the
        last artifact, over a run that had been stopped."""
        return json.load(open(self.p("HEAD.json"))) if "HEAD.json" in os.listdir(self.path) else None

    def set_head(self, **kw):
        self.write(self.p("HEAD.json"), canonical(kw))
        return kw

    # ---- plans -----------------------------------------------------------------

    def plan_files(self, version):
        files = sorted(glob.glob(self.p("plans", "plan-v%02d-i*-i*.dat" % version)))
        spans = [tuple(int(x[1:]) for x in os.path.basename(f)[:-4].split("-")[2:4]) for f in files]
        at = 0
        for lo, hi in spans:
            if lo != at:
                raise SystemExit("plan files of version %d do not tile the indices: %s" % (version, spans))
            at = hi
        return files, at

    def write_plan(self, version, lo, hi, pl):
        """Record the draws [lo, hi) of every stream of a version.  Returns the file's name."""
        lines = ["# RIFT ledger plan, version %d, indices [%d, %d) of %d streams"
                 % (version, lo, hi, self.cfg["n_streams"]),
                 "# " + " ".join(PLAN_LEAD + self.box.a_columns + tuple(self.box.grid_columns))]
        for j in range(len(pl["ok"])):
            vals = [pl["ln_pq"][j]] + list(pl["a"][j]) + list(pl["grid"][j])
            lines.append("%d %d %d " % (pl["stream"][j], pl["index"][j], pl["ok"][j])
                         + " ".join(repr(float(v)) for v in vals))
        name = self.p("plans", "plan-v%02d-i%06d-i%06d.dat" % (version, lo, hi))
        self.write(name, "\n".join(lines) + "\n")
        self.write(name + ".sha256", sha256_file(name) + "\n")
        return name

    def plan(self, version, prop=None, per_stream=None):
        """The recorded plan of a version.  With a proposal and a size, draws not yet
        planned are made and recorded first."""
        files, covered = self.plan_files(version)
        plan_cols = PLAN_LEAD + self.box.a_columns + tuple(self.box.grid_columns)
        if prop is not None and per_stream is not None and covered < per_stream:
            files.append(self.write_plan(version, covered, per_stream, draw_plan(
                prop, self.box, self.cfg["n_streams"], covered, per_stream)))
        if not files:
            raise SystemExit("version %d has no plan" % version)
        parts = []
        for f in files:
            lo, hi = (int(x[1:]) for x in os.path.basename(f)[:-4].split("-")[2:4])
            try:
                part = np.loadtxt(f, comments="#", ndmin=2)
            except ValueError:
                part = np.zeros((0, 0))
            want = np.repeat(np.arange(self.cfg["n_streams"]), hi - lo), np.tile(np.arange(lo, hi), self.cfg["n_streams"])
            # the hash is absent in a run made before it was recorded; the row check still holds there
            cut = os.path.exists(f + ".sha256") and open(f + ".sha256").read().strip() != sha256_file(f)
            if cut or part.shape != (len(want[0]), len(plan_cols)) or not (
                    np.array_equal(np.sort(part[:, 0] * 10 ** 9 + part[:, 1]), want[0] * 10 ** 9 + want[1])):
                raise SystemExit("plan file %s does not hold draws [%d, %d) of %d streams; it was cut or edited"
                                 % (f, lo, hi, self.cfg["n_streams"]))
            parts.append(part)
        t = np.vstack(parts)
        t = t[np.lexsort((t[:, 1], t[:, 0]))]
        at = len(PLAN_LEAD) + self.box.a_dim
        return dict(stream=t[:, 0].astype(int), index=t[:, 1].astype(int), ok=t[:, 2] > 0.5, ln_pq=t[:, 3],
                    a=t[:, len(PLAN_LEAD):at], grid=t[:, at:at + len(self.box.grid_columns)])

    # ---- ledger ----------------------------------------------------------------

    def ledger(self):
        """Canonical row per key: the first one in shard-name order.  A shard may end in a
        partial line (its engine was killed); a bad line anywhere else is an error."""
        rows, stat = {}, dict(shards=0, rows=0, repeats=0, repeat_mismatch=0, partial_lines=0)
        void = []
        for f in sorted(glob.glob(self.p("ledger", "shard-*.jsonl"))):
            stat["shards"] += 1
            lines = open(f).read().split("\n")
            for n, line in enumerate(lines):
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except ValueError:
                    if n != len(lines) - 1:
                        raise SystemExit("bad line %d in %s" % (n + 1, f))
                    stat["partial_lines"] += 1
                    continue
                key = (r["v"], r["s"], r["i"])
                if r.get("status") == "INVALID":
                    void.append((key, f))
                    continue
                if key in rows:
                    stat["repeats"] += 1
                    stat["repeat_mismatch"] += rows[key]["lnL"] != r["lnL"]
                else:
                    rows[key] = r
                    stat["rows"] += 1
        if void:
            # an engine found its own row for a key untrustworthy; nothing here can repair that
            raise SystemExit("the engine voided %d key(s), first %s in %s: its ILE options make the sampler "
                             "run twice per point.  Fix the ILE arguments and start a new run." % (
                                 len(void), void[0][0], void[0][1]))
        return rows, stat

    def sigma(self, rows, version, pl):
        """The rows' error in ln L, aligned with a plan: nan where there is none."""
        got = [rows.get((version, int(s), int(i)), {}).get("sigma") for s, i in zip(pl["stream"], pl["index"])]
        return np.array([np.nan if x is None else x for x in got], dtype=float)

    def lnl(self, rows, version, pl):
        """ln L minus the offset, aligned with a plan: nan where missing, -inf where failed.
        A row with status OK must carry the point it evaluated, and that point must be
        its key's: masses to 1e-9 relative, spins to 1e-9.  It must also say that it was averaged over the azimuth
        of the in-plane spins exactly where the run's block leaves that azimuth out."""
        out = np.full(len(pl["ok"]), np.nan)
        for j in np.flatnonzero(pl["ok"]):
            r = rows.get((version, int(pl["stream"][j]), int(pl["index"][j])))
            if r is None:
                continue
            val = r.get("lnL")
            if r["status"] != "OK" or val is None or not np.isfinite(val):
                out[j] = -np.inf
                continue
            pt, g = np.asarray(r.get("point", []), dtype=float), pl["grid"][j]
            n_grid = len(self.box.grid_columns)
            bad_pt = (pt.shape != (n_grid,) or np.any(np.abs(pt[:2] / g[:2] - 1) > 1e-9)
                      or np.any(np.abs(pt[2:8] - g[2:8]) > 1e-9))
            if not bad_pt and n_grid > 8:
                bad_pt = bool(np.any(np.abs(pt[8:] - g[8:]) > 1e-9 + 1e-9 * np.abs(g[8:])))
            if bad_pt:
                raise SystemExit("row %s does not carry its key's point %s" % (r, list(g)))
            if self.box.no_azimuth != ("azimuth" in r):
                raise SystemExit("row %s %s averaged over the common azimuth of the in-plane spins, and inplane_block is %r: "
                                 "the engine and the run do not belong together" % (
                                     r, "was" if "azimuth" in r else "was not", self.box.inplane_block))
            if self.box.no_azimuth and not np.allclose(turn_grid(g, r["azimuth"])[0, (2, 3, 5, 6)], r["turned"], rtol=0, atol=1e-9):
                raise SystemExit("row %s: its turned spins are not its point's at that azimuth" % (r,))
            out[j] = val
        return out

    def lease_text(self, grid_rows):
        return "\n".join(self.cfg["grid_header"]) + "\n" + "".join(
            " ".join("%.18e" % v for v in [0.0, 0.0] + list(g)) + "\n" for g in grid_rows)

    def write_leases(self, version, pl, missing, parts=1, defer=(), known_good=None, min_rows=1, n_max=None):
        """One lease per engine: the missing rows, split into `parts` contiguous pieces of at
        least `min_rows` rows.
        Keys in `defer` (version, stream, index) go last.  A lease that holds only such keys
        starts with plan row `known_good`, a key that already has a row: an engine that
        writes it again and then dies has shown that it works, so the death counts against
        the key it died on.  The repeated row is not used.

        `n_max` replaces the run's `n_max_samples` for these rows.

        A lease name is never given two contents: its grid file is made with an exclusive
        create, so two ticks at once, which a shared filesystem cannot rule out, take
        different names."""
        out = []
        k = len(glob.glob(self.p("leases", "lease-*.json")))
        todo = np.flatnonzero(missing)
        late = set(tuple(d[1:]) for d in defer if d[0] == version)
        if late:
            is_late = np.array([(int(pl["stream"][i]), int(pl["index"][i])) in late for i in todo])
            todo = np.concatenate([todo[~is_late], todo[is_late]])
        for j in np.array_split(todo, max(1, min(int(parts), int(missing.sum()) // max(1, int(min_rows))))):
            if known_good is not None and late and all((int(pl["stream"][i]), int(pl["index"][i])) in late for i in j):
                j = np.concatenate([[int(known_good)], j])
            text = self.lease_text(pl["grid"][j])
            while True:
                stem = "v%02d-n%04d" % (version, k)
                k += 1
                try:
                    fd = os.open(self.p("leases", "lease-%s.dat" % stem), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                    break
                except FileExistsError:
                    continue
            with os.fdopen(fd, "w") as f:
                f.write(text)
                f.flush()
                os.fsync(f.fileno())
            self.write(self.p("leases", "lease-%s.json" % stem), canonical(dict(
                version=version, seed=self.cfg["seed"], n_max_samples=int(n_max or self.cfg["n_max_samples"]),
                keys=[[int(pl["stream"][i]), int(pl["index"][i])] for i in j],
                grid_sha256=hashlib.sha256(text.encode()).hexdigest())))
            out.append(dict(lease=self.p("leases", "lease-%s.dat" % stem), keys=self.p("leases", "lease-%s.json" % stem),
                            shard=self.p("ledger", "shard-%s.jsonl" % stem), n=int(len(j)), version=version))
        return out


def load_history(run, arts, rows, head=None):
    """Every version with its proposal, recorded plan and rows.  With HEAD, the current
    version is planned up to HEAD's size first."""
    hist = []
    for a in arts:
        prop = proposal_from_json(a["proposal"], run.box)
        grow = head is not None and a["version"] == head["version"] and a["kind"] != "climb"
        if head is not None and a["kind"] == "climb" and not run.plan_files(a["version"])[0]:
            run.write_plan(a["version"], 0, prop.per_stream(run.cfg["n_streams"]), prop.rows(run.cfg["n_streams"], []))
        pl = run.plan(a["version"], prop if grow else None, head["per_stream"] if grow else None)
        hist.append(dict(prop=prop, plan=pl, lnl=run.lnl(rows, a["version"], pl), kind=a["kind"], fit=a["fit"]))
        if run.box.learns_inplane:
            hist[-1]["sigma"] = run.sigma(rows, a["version"], pl)
    return hist


def fit_next(run, hist):
    """hist: closed versions, oldest first: learning versions, and in a refit (make_final,
    `refit_from`) the frozen version last.  With a frozen version or `learn_min_per_stream > 0`
    the versions made unequal draws, and psi weighs each by the draws it has in hand: those with
    a row, failed ones included, and those outside the support.  A draw whose row is missing is
    left out of both the rows and the count.  Rows a killed lease leaves missing follow lease
    order, which is by position except for keys deferred after an engine death; and draws outside
    the support in a range no lease reached are still counted.  Both shift the counts slightly
    when the source has missing rows."""
    if run.box.learns_inplane:
        return fit_inplane(run, hist)
    adapt_ecc = run.box.eccentric_block == "adaptive"
    a, ln_pl, seen, ecc = [], [], [], []
    for h in hist:
        sel = h["plan"]["ok"] & np.isfinite(h["lnl"])
        a.append(h["plan"]["a"][sel])
        lp = run.box.ln_prior_A(h["plan"]["a"][sel]) + h["lnl"][sel]
        if adapt_ecc:
            e_sel = h["plan"]["grid"][sel, run.box.ecc_grid_col]
            ecc.append(e_sel)
            lp = lp + run.box.ln_prior_ecc(e_sel)
        ln_pl.append(lp)
        seen.append(int((~h["plan"]["ok"]).sum() + (h["plan"]["ok"] & ~np.isnan(h["lnl"])).sum()))
    props = [h["prop"] for h in hist]
    # When all learning versions use the fixed learn_per_stream, keep counts=None so `verify` refits
    # runs made before counts existed to the same bytes.
    counts = seen if (any(h.get("kind") == "frozen" for h in hist)
                      or int(run.cfg.get("learn_min_per_stream", 0)) > 0) else None
    ecc_kw = (dict(ecc=np.concatenate(ecc), ecc_range=run.box.ecc_range, ecc_prior=run.box.ecc_prior)
              if adapt_ecc else {})
    prop, info = adapt.next_version(np.vstack(a), np.concatenate(ln_pl), props, run.cfg["seed"] + 1000 * len(props),
                                    coords=run.cfg.get("block_a_coords", "mc"),
                                    tidal_block=run.cfg.get("tidal_block", "prior"), counts=counts, **ecc_kw)
    if run.cfg.get("freeze_check", "psi") == "own":
        # The newest version's rows were drawn from its own proposal: weigh them against it alone.
        info.update(adapt.own_tail(a[-1], ln_pl[-1], hist[-1]["prop"], ecc=ecc[-1] if adapt_ecc else None))
    return prop, info


def fit_inplane(run, hist):
    """fit_next where the in-plane spins are learned: a climb and a fill after `climb_after` versions, before them a
    broad version, after them a shaped one (inplane.py).  Only versions that are draws enter psi and the weights."""
    from . import inplane
    box, cfg, seed = run.box, run.cfg, run.cfg["seed"] + 1000 * len(hist)
    a, lnl, learn, draws, props, noise, noisy, lost = [], [], [], [], [], [], [], []
    for h in hist:
        sel = h["plan"]["ok"] & np.isfinite(h["lnl"])
        if h["kind"] == "climb":                              # a search picks out the highest noise
            out = sel & (h["sigma"] > inplane.MAX_SIGMA)
            noisy.append((h["lnl"] - inplane.NOISE * h["sigma"])[out])
            sel &= ~out
        lost.append(h["plan"]["a"][h["plan"]["ok"] & ~sel])
        a.append(h["plan"]["a"][sel])
        lnl.append(h["lnl"][sel])
        noise.append(np.where(np.isnan(h["sigma"][sel]), 0.0, h["sigma"][sel]))
        learn.append(np.full(int(sel.sum()), h["kind"] != "climb"))
        if h["kind"] != "climb":
            props.append(h["prop"])
            draws.append(int((~h["plan"]["ok"]).sum() + (h["plan"]["ok"] & ~np.isnan(h["lnl"])).sum()))
    last_a, last_l = a[-1], lnl[-1]
    a, lnl, learn = np.vstack(a), np.concatenate(lnl), np.concatenate(learn)
    # The engine fits its sky proposal between versions, at the best rows so far.  After the broad versions those
    # may lie far below the peak, and rows near the peak then do not converge.  The climb
    # supplies rows near the peak, for the fill's sky proposal and for the fit that it starts from.
    if len(hist) in (cfg["climb_after"], cfg["climb_after"] + 1):
        low = np.maximum(lnl - inplane.NOISE * np.concatenate(noise), -1e6)          # as the climbs rank rows
        if len(hist) == cfg["climb_after"]:
            return inplane.plan_climb(a, low, box, seed)
        return inplane.plan_fill(a, lnl, np.concatenate(noise), box, seed, np.vstack(lost))
    counts = draws if any(h["kind"] == "frozen" for h in hist) or int(cfg.get("learn_min_per_stream", 0)) > 0 else None
    ln_psi = adapt.ln_psi(props, a[learn], counts)
    coords = cfg.get("block_a_coords", "mc")
    if len(hist) < cfg["climb_after"]:
        broad, info = inplane.broad_fit(a, box.ln_prior_A(a) + lnl, ln_psi, props[-1].a, seed, coords)
        return inplane.InplaneProposal(broad, box, seed=seed), dict(info, stage="broad")
    prop, info = inplane.shaped_version(a, lnl, learn, ln_psi, sum(draws), props, box, seed, coords,
                                        cfg["frozen_per_stream"] * cfg["n_streams"])
    noisy = np.concatenate(noisy)
    # rows that neither the fit nor the coverage check has seen
    info.update(search_rows=int((~learn).sum()), climb_rows_noisy=len(noisy), lnL_noisy=float(noisy.max()) if np.isfinite(noisy).any() else None)
    if (hist[-1]["fit"] or {}).get("stage") == "shaped":
        info.update(adapt.own_tail(last_a, box.ln_prior_A(last_a) + last_l, hist[-1]["prop"]))
    return prop, info


def is_frozen(run, history):
    if run.box.learns_inplane:
        from . import inplane
        return inplane.frozen(history, run.cfg.get("inplane_freeze", "pooled"))
    return adapt.frozen(history)


REFIT_ROOM = 3          # versions that must be left under max_learn_versions for a round to be closed


def publish_next(run, hist):
    """Fit the version after `hist`, freeze it when the rule says so, publish it and point HEAD at it."""
    cfg, v = run.cfg, len(hist) + 1
    prop, info = fit_next(run, hist)
    freeze = is_frozen(run, [h["fit"] for h in hist if h["fit"]] + [info])
    info["frozen"] = bool(freeze)
    info["fitted_on"] = cpu_model()
    kind = "frozen" if freeze else "climb" if info.get("stage") == "climb" else "learn"
    sha = run.publish(v, kind, prop, info)
    run.set_head(state="FROZEN" if freeze else "LEARN", version=v, proposal_sha=sha,
                 per_stream=cfg["frozen_per_stream"] if freeze else
                 prop.per_stream(cfg["n_streams"]) if kind == "climb" else learn_size(cfg, v))
    return kind, info


def refit_due(run, hist, head, res):
    """Whether the frozen round is to be closed and learned from.  One heavy draw can cut n_eff so far that the
    forecast lies beyond twice the draw limit; at the limit itself any failing check will do."""
    cfg = run.cfg
    if res["stop"] or sum(h["kind"] == "frozen" for h in hist) > int(cfg.get("max_refits", 0)):
        return False
    if len(hist) + REFIT_ROOM > cfg["max_learn_versions"]:                 # learning could end with no round to certify
        return False
    need = head["per_stream"] + res["forecast_more"] / cfg["n_streams"]
    return head["per_stream"] >= cfg["max_frozen_per_stream"] or need > 2.0 * cfg["max_frozen_per_stream"]


def tick(run, engines=1, defer=(), busy=(), min_lease_rows=1, hold=False):
    """One tick.  Returns the next action: again, run (with leases), wait, done or failed.
    `defer` lists keys the transport wants at the end of their lease.  `busy` lists keys
    (version, stream, index) that a lease still open or running will write: they get no
    second lease, and while only such rows are missing the action is wait.  With `hold`
    a complete version is not closed either: the transport has a launch whose record,
    and so whose log, it has not read yet."""
    cfg = run.cfg
    for d in ("artifacts", "plans", "leases", "ledger"):
        os.makedirs(run.p(d), exist_ok=True)
    arts = run.artifacts()
    if not arts:
        sha = run.publish(1, "learn", PriorProposal(run.box, cfg["seed"]), None)
        run.set_head(state="LEARN", version=1, per_stream=learn_size(cfg, 1), proposal_sha=sha)
        return dict(action="again", note="published version 1")
    head = run.head()
    v = len(arts)
    if head is None or head["version"] != v:        # the tick died between the artifact and HEAD
        kind = arts[-1]["kind"]
        head = run.set_head(state="FROZEN" if kind == "frozen" else "LEARN", version=v, proposal_sha=None,
                            per_stream=learn_size(cfg, v) if kind == "learn" else cfg["frozen_per_stream"])
    if head["state"] in STATES_OVER:
        return dict(action=head["state"].lower())
    rows, stat = run.ledger()
    hist = load_history(run, arts, rows, head)
    cur = hist[-1]
    missing = cur["plan"]["ok"] & np.isnan(cur["lnl"])
    if cfg.get("extrinsic_required") and cur["kind"] == "frozen":
        missing |= lacks_extrinsic(run, v, cur["plan"], cur["lnl"], (cfg.get("final_of") or {}).get("shards"))
    coming = set((int(s), int(i)) for ver, s, i in busy if ver == v)
    if missing.any():
        todo = missing & np.array([(int(s), int(i)) not in coming
                                   for s, i in zip(cur["plan"]["stream"], cur["plan"]["index"])])
        if not todo.any():
            return dict(action="wait", ledger=stat, missing=int(missing.sum()))
        good = np.flatnonzero(cur["plan"]["ok"] & np.isfinite(cur["lnl"]))
        return dict(action="run", ledger=stat, leases=run.write_leases(
            v, cur["plan"], todo, engines, defer, known_good=good[0] if len(good) else None, min_rows=min_lease_rows,
            n_max=cur["prop"].n_max(cfg["n_max_samples"]) if cur["kind"] == "climb" else None))
    if hold:
        return dict(action="wait", ledger=stat, missing=0)
    if cur["kind"] == "climb":
        past = cur["prop"].past(cur["plan"], cur["lnl"], cur["sigma"], cfg["n_streams"])
        tried, lost = int(cur["plan"]["ok"].sum()), int((cur["plan"]["ok"] & ~np.isfinite(cur["lnl"])).sum())
        if cur["prop"].more(past) and not (tried >= 500 and lost > 0.9 * tried):           # that many fail: below
            per = cur["prop"].per_stream(cfg["n_streams"])
            run.write_plan(v, per * len(past), per * (len(past) + 1), cur["prop"].rows(cfg["n_streams"], past))
            run.set_head(**dict(head, per_stream=per * (len(past) + 1)))
            return dict(action="again", note="search generation %d, largest ln L %.2f"
                        % (len(past) + 1, max(float(np.max(y)) for _, y in past)))
    if cur["kind"] in ("learn", "climb"):
        good = int(np.isfinite(cur["lnl"]).sum())
        bad = int((cur["plan"]["ok"] & ~np.isfinite(cur["lnl"])).sum())
        # a climb looks for high ln L where waveforms fail most, and a failed row only ends that point's part in it
        limit = 0.9 if cur["kind"] == "climb" else cfg["max_failed_fraction_learn"]
        if bad > limit * (good + bad):
            # failed rows cost a learning version only efficiency, but this many say the engine or the box is wrong
            run.set_head(**dict(head, state="FAILED", reason="version %d: %d of %d evaluations failed" % (v, bad, good + bad)))
            return dict(action="failed")
        if v >= cfg["max_learn_versions"]:
            run.set_head(**dict(head, state="FAILED", reason="no freeze by version %d" % v))
            return dict(action="failed")
        if sum(int(np.isfinite(h["lnl"]).sum()) for h in hist) < adapt.n_fit(run.box.a_dim):
            run.set_head(**dict(head, state="FAILED", reason="%d evaluations are needed for a fit"
                                % adapt.n_fit(run.box.a_dim)))
            return dict(action="failed")
        if run.box.learns_inplane and len(hist) > cfg["climb_after"]:
            from . import inplane
            sure = sum(int((np.isfinite(h["lnl"]) & ~(h["sigma"] > inplane.MAX_SIGMA)).sum()) for h in hist)
            if sure < adapt.n_fit(run.box.a_dim):
                run.set_head(**dict(head, state="FAILED", reason="%d converged evaluations are needed for a fit of ln L, %d are"
                                    % (adapt.n_fit(run.box.a_dim), sure)))
                return dict(action="failed")
        kind, info = publish_next(run, hist)
        return dict(action="again", note="published version %d (%s)" % (v + 1, kind), fit=info)
    res = estimator.frozen_estimate(cfg, cur["plan"], cur["lnl"])
    allowed = cfg["max_failed_fraction"] * len(cur["plan"]["ok"])
    # A failed row is a property of its point, so more draws fail at the same rate: a count this far
    # above the limit (three standard deviations of a count at the limit) will not come back under it.
    hopeless = res["failed_rows"] > allowed + 3.0 * np.sqrt(max(allowed, 1.0))
    # A final stage is for its extrinsic posterior.  By here every row has a sidecar line or was
    # evaluated in this stage without one, and a row evaluated again gives the same draws, so
    # draws that are missing or bad stay so: stop before the round is extended.
    lost = None
    if cfg.get("extrinsic_required"):
        sel = np.flatnonzero(cur["plan"]["ok"] & np.isfinite(cur["lnl"]))
        lost = _extrinsic_records(run, v, cur["plan"], sel, _rows_of(rows, v, cur["plan"], sel))[1].get("error")
        if lost and coming:                         # a lease still open may be writing them
            return dict(action="wait", ledger=stat, missing=0)
    if not hopeless and not lost and refit_due(run, hist, head, res):
        # The next version freezes by the rule every version obeys; until one does, learning versions follow.
        kind, info = publish_next(run, hist)
        return dict(action="again", note="closed frozen round %d at %d per stream, n_eff %.0f; published version %d "
                    "(%s)" % (v, head["per_stream"], res["estimate"]["n_eff"], v + 1, kind), fit=info)
    if res["stop"] or hopeless or lost or head["per_stream"] >= cfg["max_frozen_per_stream"]:
        res, tables = certificate(run, hist, rows, stat)
        for name, text in tables.items():
            run.write(run.p(name), text)
        run.write(run.p("certificate.json"), json.dumps(res, indent=1, sort_keys=True))
        run.set_head(**dict(head, state="DONE" if res["certified"] else "FAILED",
                            reason="stop rule met" if res["certified"] else lost if lost else (
                                "%d failed rows of %d draws" % (res["failed_rows"], len(cur["plan"]["ok"])) if hopeless
                                else "draw limit reached with a check failing")))
        return dict(action="done" if res["certified"] else "failed", n_eff=res["estimate"]["n_eff"])
    per = estimator.extend(cfg, head["per_stream"], res["forecast_more"])
    run.set_head(**dict(head, per_stream=per))
    return dict(action="again", note="frozen round extended to %d per stream" % per, n_eff=res["estimate"]["n_eff"],
                checks=res["checks"], efficiency=res["efficiency"])


def lacks_extrinsic(run, version, pl, lnl, copied=None):
    """Rows of a frozen version with a finite ln L and no sidecar line (extrinsic.py): under the
    configuration key `extrinsic_required` (a final stage) the tick leases them again.  A row is
    the same when evaluated again, so its first row stands and the new run adds the draws.
    `copied` names the shards the final stage copied from its run.  A key with a row in any other
    shard was evaluated here already; an engine that wrote no draws for it will not write them on
    a second try, so it is not leased again, and the final stage fails (`tick`)."""
    # Shards first: a row's sidecar line is written before the row, so a row read here has its line
    # by the time the sidecars are read, even while an engine is writing.
    copied_set = set(copied) if copied is not None else set()
    tried = set()
    for f in sorted(glob.glob(run.p("ledger", "shard-*.jsonl"))):
        if os.path.basename(f) in copied_set:
            continue
        for line in open(f).read().split("\n"):
            try:
                r = json.loads(line)
            except ValueError:                      # empty, or the partial last line of a killed engine
                continue
            if r.get("v") == version:
                tried.add((r["v"], r["s"], r["i"]))
    side = extrinsic.read_sidecars(run.p("ledger"), version)
    return pl["ok"] & np.isfinite(lnl) & np.array(
        [(version, int(s), int(i)) not in side and (version, int(s), int(i)) not in tried
         for s, i in zip(pl["stream"], pl["index"])], dtype=bool)


# Directories a final stage copies from its run; the rest it starts empty.
FINAL_COPIED = ("artifacts", "plans", "leases", "ledger")
# Settings a final stage may change: how far and in what steps the frozen round grows.  The rest
# are the run's: they made the copied rows and plans (seed, n_streams, n_max_samples),
# shift the reported ln Z (lnl_offset), or are the checks the certificate rests on.
FINAL_SETTINGS = ("max_frozen_per_stream", "min_extension", "extension_margin", "extension_factor")


def _hold_stopped_source(source):
    """The locks of a refit's source, held while its rows are read and copied; refuses a source that
    is running or whose rows include any from an engine off the NoLoop likelihood.
    Running: the inproc supervisor holds ctl/lock, the OSPool station ctl/station.lock (each tried
    only if it exists, opened read-only, so the source is not changed), engines a killed supervisor
    left are alive (ctl/engines.json; on another host they cannot be checked, which refuses too), and
    the spool transport has leases in spool/open or spool/claimed.  Off NoLoop: HEAD says so, or a log line says so that no
    supervisor read (one killed before its scan); both are read again under the locks."""
    from . import inproc
    name = source.path
    held = []
    try:
        for lock in ("lock", "station.lock"):
            path = source.p("ctl", lock)
            if not os.path.exists(path):
                continue
            f = open(path)
            held.append(f)
            try:
                try:
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno != errno.EBADF:
                        raise
                    # NFS makes flock a byte-range lock, which needs a descriptor open for writing
                    f = open(path, "r+")
                    held.append(f)
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SystemExit("rift-run final: %s is running (%s is held); stop it before a refit" % (name, path))
        # A supervisor killed hard releases its lock, but the engines it started may still write
        # rows (inproc._reap_orphans kills them at the next start on their host).  Its record of them,
        # ctl/engines.json, is removed on every clean exit.
        recs_path = source.p("ctl", "engines.json")
        if os.path.exists(recs_path):
            recs, here = json.load(open(recs_path)), socket.gethostname()
            live = [r for r in recs if r.get("host") == here and inproc.orphan_alive(r)]
            away = sorted(set(str(r.get("host")) for r in recs if r.get("host") != here))
            if live:
                raise SystemExit("rift-run final: %s is running: %d engines its supervisor left are alive on this host "
                                 "(first pgid %s); stop them before a refit" % (name, len(live), live[0].get("pgid")))
            if away:
                raise SystemExit("rift-run final: %s was left by a supervisor that did not exit, with engines on %s, "
                                 "which cannot be checked from here; start the source once on that host (its start "
                                 "stops them) before a refit" % (name, ", ".join(away)))
        leases = [n for d in ("open", "claimed") for n in glob.glob(source.p("spool", d, "*.json"))]
        if leases:
            raise SystemExit("rift-run final: %s is running (%d spool leases open or claimed, first %s); stop it "
                             "before a refit" % (name, len(leases), leases[0]))
        head = source.head() or {}
        off = sum(inproc._off_noloop(f) for f in glob.glob(source.p("logs", "*.log*")))
        if off_noloop(head) or off:
            raise SystemExit("rift-run final: %s has rows from an engine off the NoLoop likelihood (%d log lines; "
                             "HEAD %s); %s, and those rows must not enter a fit" % (name, off, head.get("state"), OFF_REASON))
        if head.get("state") not in ("FROZEN", "DONE", "FAILED"):
            raise SystemExit("rift-run final: %s has no frozen round to refit on (HEAD %s)" % (name, head))
    except BaseException:
        for f in held:
            f.close()
        raise
    return held


def make_final(parent, child, target_n_eff, overrides=None, engine_update=None, refit_from=None):
    """Start a final stage of the run `parent`, certified unless it is refitted (below), in the new directory `child`.

    The child is a copy of the parent's proposals, plans, leases and rows, at the parent's
    frozen version, with a larger target (`target_n_eff`), `extrinsic_required` set, and
    `final_of` naming the parent and the hash of its certificate.  Its HEAD is the parent's,
    set back to FROZEN, so the next tick leases the extrinsic draws the parent's frozen rows lack
    and then extends the same frozen round until the stop rule holds at the new target.  The
    parent is not changed, so its certificate stays verifiable.  `max_frozen_per_stream` is
    raised to twice the draws the parent's efficiency forecasts, unless `overrides` sets it;
    `overrides` may hold the keys of FINAL_SETTINGS only.  The stage certifies only with its
    extrinsic posterior table.
    `engine_update` is merged into the copied engine.json, whose run-directory paths are
    rewritten to the child's.  Returns the child's configuration.

    With `refit_from`, a final stage of the same parent that has not refitted, the child copies
    that stage's proposals, plans, leases and rows instead, and fits one more version on every row
    of every version (fit_next, psi weighted by draws).  It publishes that version as frozen and
    starts a new frozen round from it, at `frozen_per_stream`, which grows to the target as above.
    The earlier rows enter the fit only: the estimate is over the new version's rows.  `verify`
    refits the new version from the copied rows and plans.  `refit_of` in the configuration names
    the source, its configuration's hash and how many rows it held.  The child's HEAD says FAILED
    until the fit is published, so a stage whose making was cut short does not run.  A source that is
    running (its supervisor lock is held) or that stopped off the NoLoop likelihood is refused.  The
    new version's draws come from the run's seed and the version number, so two refit stages of one
    run draw with the same random numbers and are not independent repeats.

    A run whose frozen round reached its draw limit without a certificate can be refitted too:
    `refit_from` is then `parent` itself, and only that.  Its rows enter the fit, and the new round
    is certified on its own rows.  The target may not be below the run's own.
    `max_frozen_per_stream` is the run's, times the ratio of the targets, unless `overrides` sets
    it: the failed round's n_eff is no basis for a forecast.  `final_of` says `certified` false and
    lists the `failed_checks`.  A refit that reaches its own limit is made again from the run with a
    larger one: the rows of the first refit are not reused, and the same draws are evaluated again.
    A run that failed on too many failed evaluations is refused, as more draws fail at that rate."""
    parent, child = os.path.abspath(parent), os.path.abspath(child)
    prun = Run(parent)
    head = prun.head() or {}
    cert_path = prun.p("certificate.json")
    if head.get("state") not in ("DONE", "FAILED") or not os.path.exists(cert_path):
        raise SystemExit("rift-run final: %s is not a finished run with a certificate (state %s)"
                         % (parent, head.get("state")))
    cert = json.load(open(cert_path))
    failed_run = not cert.get("certified")
    if not failed_run and head["state"] != "DONE":
        raise SystemExit("rift-run final: %s has a certificate but stopped with state FAILED (%s)"
                         % (parent, head.get("reason")))
    if failed_run:
        if not cert["checks"]["failed"]:
            raise SystemExit("rift-run final: the certificate of %s is not certified: %d of %d evaluations failed, and "
                             "a refit's draws would fail at that rate" % (parent, cert["failed_rows"], cert["draws"]))
        if prun.cfg.get("final_of"):
            what = "give its run %s as --run-dir and it as --refit-from" % prun.cfg["final_of"].get("run")
            if prun.cfg.get("refit_of"):
                what = ("it has refitted already.  Make a new refit stage with --run-dir %s --refit-from %s and a larger "
                        "--set max_frozen_per_stream; this stage's rows are not reused"
                        % (prun.cfg["final_of"].get("run"), prun.cfg["refit_of"].get("stage")))
            raise SystemExit("rift-run final: the certificate of %s is not certified, and it is a final stage; %s"
                             % (parent, what))
        if cert["per_stream"] < prun.cfg["max_frozen_per_stream"]:
            raise SystemExit("rift-run final: %s stopped at %d draws per stream, before its draw limit of %d (%s); "
                             "only a run that reached the limit can be refitted" % (
                                 parent, cert["per_stream"], prun.cfg["max_frozen_per_stream"], head.get("reason")))
        if refit_from is None or os.path.realpath(refit_from) != os.path.realpath(parent):
            raise SystemExit("rift-run final: the certificate of %s is not certified; only a refit can start from it, "
                             "with --refit-from %s" % (parent, parent))
    if os.path.exists(os.path.join(child, "config.json")):
        raise FileExistsError("config.json exists in %s" % child)
    if prun.box.no_azimuth:
        raise SystemExit("rift-run final: %s averages its rows over the common azimuth of the in-plane spins "
                         "(inplane_block 'adaptive-azimuth'), and its engine keeps no extrinsic draws.  A final stage could "
                         "not write its extrinsic posterior" % parent)
    cfg = dict(prun.cfg)
    cfg.pop("refit_of", None)                        # a stage made from this one refits only if asked
    if "max_refits" in cfg:
        cfg["max_refits"] = 0
    n_eff, per = float(cert["estimate"]["n_eff"]), int(cert["per_stream"])
    if failed_run:
        if not target_n_eff >= cfg["target_n_eff"]:
            raise SystemExit("rift-run final: target n_eff %g is below the %g that %s failed to reach a certificate at"
                             % (target_n_eff, cfg["target_n_eff"], parent))
        limit = max(int(cfg["frozen_per_stream"]),
                    int(np.ceil(cfg["max_frozen_per_stream"] * target_n_eff / cfg["target_n_eff"])))
    else:
        if target_n_eff <= n_eff:
            raise SystemExit("rift-run final: target n_eff %g is not above the certified %g" % (target_n_eff, n_eff))
        limit = max(int(cfg["max_frozen_per_stream"]), int(np.ceil(2.0 * per * target_n_eff / max(n_eff, 1.0))))
    cfg.update(target_n_eff=float(target_n_eff), max_frozen_per_stream=limit)
    fixed = sorted(set(overrides or {}) - set(FINAL_SETTINGS))
    if fixed:
        raise SystemExit("rift-run final: --set %s: a final stage keeps the certified run's settings and reuses its "
                         "rows; it may set only %s" % (", ".join(fixed), ", ".join(FINAL_SETTINGS)))
    cfg.update({k: type(DEFAULTS[k])(v) for k, v in (overrides or {}).items()})
    least = cfg["frozen_per_stream"] if failed_run else per     # a failed run's round is not extended
    if cfg["min_extension"] < 1 or cfg["max_frozen_per_stream"] < least:
        raise SystemExit("rift-run final: min_extension must be at least 1 and max_frozen_per_stream at least the "
                         "%d of the %s round" % (least, "first" if failed_run else "certified"))
    shards = sorted(os.path.basename(f) for f in glob.glob(prun.p("ledger", "shard-*.jsonl")))
    cfg.update(extrinsic_required=True,
               final_of=dict(run=parent, certificate_sha256=sha256_file(cert_path), version=int(cert["version"]),
                             per_stream=per, n_eff=n_eff, shards=shards))
    if failed_run:
        cfg["final_of"].update(certified=False, failed_checks=sorted(k for k, v in cert["checks"].items() if not v))
    source = prun
    if refit_from is not None:
        refit_from = os.path.abspath(refit_from)
        source = Run(refit_from)
        sof = cfg["final_of"] if failed_run else source.cfg.get("final_of") or {}
        if sof.get("certificate_sha256") != cfg["final_of"]["certificate_sha256"]:
            raise SystemExit("rift-run final: %s is not a final stage of %s (its final_of names another certificate)"
                             % (refit_from, parent))
        if source.cfg.get("refit_of") or len(source.artifacts()) != int(cert["version"]):
            raise SystemExit("rift-run final: %s has refitted already; refit from a final stage that has not"
                             % refit_from)
    import shutil
    held = _hold_stopped_source(source) if refit_from is not None else []
    try:
        if refit_from is not None:
            src_stat = source.ledger()[1]
            cfg.update(refit_of=dict(stage=refit_from, config_sha256=sha256_file(source.p("config.json")),
                                     rows=int(src_stat["rows"]), shards=src_stat["shards"]))
        os.makedirs(child, exist_ok=True)
        for d in FINAL_COPIED:
            if os.path.isdir(source.p(d)):
                # a lease the source lost leaves a .inflight marker; it is the source's, not the child's
                shutil.copytree(source.p(d), os.path.join(child, d), dirs_exist_ok=False,
                                ignore=shutil.ignore_patterns("*.inflight") if refit_from is not None else None)
    finally:
        for f in held:
            f.close()
    engine = json.load(open(prun.p("engine.json")))
    for k in ("command", "resident_command", "cleanup"):
        if isinstance(engine.get(k), str):
            engine[k] = engine[k].replace(parent, child)
    engine.update(engine_update or {})
    write_atomic(os.path.join(child, "engine.json"), json.dumps(engine, indent=1, sort_keys=True))
    if engine.get("cleanup"):
        os.makedirs(os.path.dirname(engine["cleanup"]), exist_ok=True)
    if refit_from is None:
        write_atomic(os.path.join(child, "HEAD.json"),
                     canonical(dict({k: v for k, v in head.items() if k != "reason"}, state="FROZEN")))
    else:
        write_atomic(os.path.join(child, "HEAD.json"), canonical(dict(
            {k: v for k, v in head.items() if k != "reason"}, state="FAILED",
            reason="the refit was not published; make the final stage again in a new directory")))
    # config.json last: it marks the directory as a started run
    write_atomic(os.path.join(child, "config.json"), json.dumps(cfg, indent=1, sort_keys=True))
    write_atomic(os.path.join(child, "config.sha256"), sha256_file(os.path.join(child, "config.json")) + "\n")
    if refit_from is not None:
        run = Run(child)
        arts, (rows, _) = run.artifacts(), run.ledger()
        hist = load_history(run, arts, rows)
        prop, info = fit_next(run, hist)
        info["frozen"] = bool(is_frozen(run, [h["fit"] for h in hist if h["fit"]] + [info]))
        info["fitted_on"] = cpu_model()
        v = len(arts) + 1
        sha = run.publish(v, "frozen", prop, info)
        run.set_head(state="FROZEN", version=v, proposal_sha=sha, per_stream=cfg["frozen_per_stream"])
    return cfg


def certificate(run, hist, rows, stat):
    """The certificate of the frozen round `hist[-1]` and the text of its two tables, from the
    directory's files alone.  `tick` writes them; `verify` builds them again and compares."""
    cfg, cur, v = run.cfg, hist[-1], len(hist)
    per_stream = int(len(cur["plan"]["ok"]) // cfg["n_streams"])
    res = estimator.frozen_estimate(cfg, cur["plan"], cur["lnl"])
    engine_file = run.p("engine.json")
    res.update(format=CERT_FORMAT, certified_on=cpu_model(), version=v, per_stream=per_stream,
               draws=int(len(cur["plan"]["ok"])), ledger=stat,
               open_indices=int((cur["plan"]["ok"] & np.isnan(cur["lnl"])).sum()),
               proposals=[os.path.basename(f) for f in sorted(glob.glob(run.p("artifacts", "proposal-v??-*.json")))],
               plans={os.path.basename(f): sha256_file(f) for f in run.plan_files(v)[0]},
               fits=[h["fit"] for h in hist if h["fit"]], config=cfg,
               engine_sha256=sha256_file(engine_file) if os.path.exists(engine_file) else None,
               engine_history=engine_history(run.path),
               integrator=dict(n_max_samples=cfg["n_max_samples"], note=(
                   "each ln L is one Monte Carlo estimate at this sample count; ln Z and its "
                   "error do not include that estimate's bias")),
               reading=("ln Z lies within [-2 lnZ_err, +2 lnZ_err + 3 lnZ_tail] of lnZ.  lnZ_tail estimates the "
                        "evidence beyond the largest weight seen; with it the interval missed the truth in at most "
                        "4% of certified rounds in simulation, for weight tails up to index 0.6.  A failed row has "
                        "weight zero and lowers ln Z by an amount that depends on the weight it would have had.  "
                        "A collapsed row is one whose extrinsic integral the sampler reported as collapsed: its "
                        "ln L is a lower bound, and `collapsed` gives the share of the weight such rows carry.  "
                        "`engine_history` with more than one entry means the engine file changed during the run "
                        "and a start accepted the change as giving the same likelihood.  All of this describes the "
                       "region that the proposal covers: runs that missed 2 to 7% of the posterior have been certified.  "
                       "`rift-run compare` tests for that with a run of another seed."))
    if "max_refits" in cfg and any(h["kind"] == "frozen" for h in hist[:-1]):
        res["abandoned"] = []
        for n, h in enumerate(hist[:-1]):
            if h["kind"] == "frozen":
                old, new = estimator.frozen_estimate(cfg, h["plan"], h["lnl"]), res["estimate"]
                res["abandoned"].append(dict(
                    version=n + 1, draws=int(len(h["plan"]["ok"])), checks=old["checks"],
                    lnZ_gap_sigma=float((new["lnZ"] - old["estimate"]["lnZ"])
                                        / np.hypot(new["lnZ_err"], old["estimate"]["lnZ_err"])),
                    **{k: old["estimate"][k] for k in ("lnZ", "lnZ_err", "n_eff", "k_hat")}))
    if run.box.no_azimuth:
        res["joint_azimuth"] = azimuth_record(cur, _rows_of(rows, v, cur["plan"], np.flatnonzero(
            cur["plan"]["ok"] & np.isfinite(cur["lnl"]))))
    tables = product_tables(run, cur, rows, v, res)
    # A final stage promises the joint extrinsic posterior: without that table it is not certified.
    res["certified"] = bool(res["stop"] and (not cfg.get("extrinsic_required") or extrinsic.EXTRINSIC_TABLE in tables))
    return res, tables


def _rows_of(rows, version, pl, sel):
    return [rows[(version, int(pl["stream"][j]), int(pl["index"][j]))] for j in sel]


AZIMUTH_TABLE_LINE = ("# lnL is averaged over the common azimuth of both in-plane spins about L; a1x a1y a2x a2y are at one "
                      "azimuth drawn from its distribution given the rest of the row")


def azimuth_record(cur, mine):
    """What the certificate of an "adaptive-azimuth" run says about the azimuth.  `mine`: the ledger lines of the rows
    with a finite ln L."""
    ok = cur["plan"]["ok"] & np.isfinite(cur["lnl"])
    few = np.array([not r.get("azimuths_occupied", 0.0) >= 2.0 for r in mine], dtype=bool)
    ln_w = cur["lnl"][ok] + cur["plan"]["ln_pq"][ok]
    w = np.exp(ln_w - ln_w.max()) if len(ln_w) else np.zeros(0)
    return dict(averaged=True, proposal_dimension=int(cur["plan"]["a"].shape[1]),
                few_azimuths=dict(rows=int(few.sum()), weight_share=float(w[few].sum() / w.sum()) if len(w) else 0.0),
                note=("Every ln L is averaged over the common azimuth of both in-plane spins about L, uniform in the prior, so "
                      "the proposal has no such coordinate.  Plans, leases and the points of ledger rows hold the reference "
                      "value a1y = 0, a1x >= 0, which is no posterior draw.  The posterior tables hold spins turned to an "
                      "azimuth that the engine drew in proportion to the row's likelihood at it.  `few_azimuths` counts the "
                      "rows whose likelihood covers fewer than two of the engine's azimuths: there the sum over azimuths has an "
                      "error that sigma does not include."))


def product_tables(run, cur, rows, version, res):
    """The frozen round as tables in the hyperpipeline grid format: every weighted row,
    and equal-weight draws from them.  Returns {file name: text}; counts, hashes and the
    collapsed rows' share of the weight go into `res`.

    Where the engine averaged over the azimuth of the in-plane spins, a row's spins are those it recorded
    at an azimuth drawn with probability L(azimuth) / sum L.  The average is over equally spaced azimuths with a uniform
    random offset, so weight times that probability has the expectation p L(azimuth) / q: weighted draws of all
    eight numbers."""
    pl, lnl = cur["plan"], cur["lnl"]
    sel = np.flatnonzero(pl["ok"] & np.isfinite(lnl))
    res["collapsed"] = dict(rows=0, weight_share=0.0)
    if len(sel) == 0:
        res["products"] = dict(posterior_weighted=0, posterior_samples=0, sha256={})
        return {}
    ln_w = lnl[sel] + pl["ln_pq"][sel]
    mine = _rows_of(rows, version, pl, sel)
    sigma = np.array([r.get("sigma") or 0.0 for r in mine])
    grid = pl["grid"][sel]
    if run.box.no_azimuth:
        grid[:, (2, 3, 5, 6)] = [r["turned"] for r in mine]
    table = np.column_stack([lnl[sel] + run.cfg["lnl_offset"], sigma, grid])
    head, tail = run.cfg["grid_header"], [AZIMUTH_TABLE_LINE] if run.box.no_azimuth else []

    def text(body, extra=""):
        return "\n".join(head[:-1] + [head[-1] + extra] + tail) + "\n" + "".join(
            " ".join("%.18e" % v for v in row) + "\n" for row in body)

    w = np.exp(ln_w - ln_w.max())
    rng = np.random.default_rng([run.cfg["seed"], 909])
    n_out = max(1, int(res["estimate"]["n_eff"]))
    out = {"posterior_weighted.dat": text(np.column_stack([table, ln_w - ln_w.max()]), " ln_weight"),
           "posterior_samples.dat": text(table[rng.choice(len(sel), size=n_out, p=w / w.sum())])}
    collapsed = np.array([bool(r.get("collapsed")) for r in mine])
    res["collapsed"] = dict(rows=int(collapsed.sum()), weight_share=float(w[collapsed].sum() / w.sum()))
    extr = extrinsic_table(run, version, pl, sel, ln_w, mine, n_out)
    if extr is not None:
        info, text = extr
        if text is not None:
            out[extrinsic.EXTRINSIC_TABLE] = text
    res["products"] = dict(posterior_weighted=int(len(sel)), posterior_samples=n_out,
                           sha256={k: hashlib.sha256(v.encode()).hexdigest() for k, v in out.items()})
    if extr is not None:
        res["products"]["extrinsic"] = info
    return out


def _extrinsic_records(run, version, pl, sel, mine):
    """The sidecar lines of the rows `sel`, whose ledger lines are `mine`, and their counts.
    `info["error"]` says why they give no table: an OK row with no sidecar line, a line whose ln L
    is not its row's, a line whose draws failed, or a distance draw off the lookup table."""
    by_key = extrinsic.read_sidecars(run.p("ledger"), version)
    recs = [by_key.get((version, int(pl["stream"][j]), int(pl["index"][j]))) for j in sel]
    bad = dict(missing=sum(r is None for r in recs),
               lnL_mismatch=sum(r is not None and r.get("lnL") != m.get("lnL") for r, m in zip(recs, mine)),
               failed=sum(r is not None and "error" in r for r in recs))
    checks = [float(r["dist_check"]) for r in recs if r is not None and "dist_check" in r]
    info = dict(rows=len(recs), dist_check_max=max(checks) if checks else None, **bad)
    if not recs or any(bad.values()) or (checks and max(checks) > extrinsic.DIST_CHECK_MAX):
        info["error"] = ("extrinsic draws incomplete or inconsistent with the rows; %s not written"
                         % extrinsic.EXTRINSIC_TABLE)
    return recs, info


def extrinsic_table(run, version, pl, sel, ln_w, mine, n_out):
    """The frozen round's joint samples with extrinsic parameters (RIFT/ledger/extrinsic.py), or
    None when no row has a sidecar line and the run is not a final stage.  Returns (info, text):
    text is None when the rows' draws give no table (_extrinsic_records).  Only a final stage's
    certificate depends on it."""
    recs, info = _extrinsic_records(run, version, pl, sel, mine)
    if info["missing"] == len(recs) and not run.cfg.get("extrinsic_required"):
        return None
    if "error" in info:
        return info, None
    k = min(len(r["ra"]) for r in recs)
    n = int(k * n_out)
    rng = np.random.default_rng([run.cfg["seed"], 910])
    text, pick, _ = extrinsic.posterior_table(
        pl["grid"][sel], recs, ln_w, n, rng, float(recs[0]["tref"]), float(n_out),
        grid_columns=run.box.grid_columns)
    info.update(draws_per_row=k, samples=n, distinct_rows=int(len(set(pick.tolist()))))
    return info, text


def status(run):
    arts, head = run.artifacts(), run.head()
    rows, stat = run.ledger()
    out = dict(head=head, versions=len(arts), ledger=stat, fits=[a["fit"] for a in arts if a["fit"]])
    by_v, routes = {}, {}
    for (v, _, _), r in rows.items():
        by_v[v] = by_v.get(v, 0) + 1
        if r.get("precompute"):
            n = routes.setdefault(v, {})
            n[r["precompute"]] = n.get(r["precompute"], 0) + 1
    out["rows_by_version"] = by_v
    if routes:
        out["precompute_routes_by_version"] = routes        # heterodyne-modes: rows on its fast path, and on lean
    if os.path.exists(run.p("certificate.json")):
        c = json.load(open(run.p("certificate.json")))
        out["certificate"] = dict(estimate=c["estimate"], checks=c["checks"], group_chi2=c["group_chi2"],
                                  certified=c["certified"], abandoned=len(c.get("abandoned", [])))
    return out


def _held_in(old, new):
    """Every value `old` holds is the one `new` holds; fixed texts are not compared."""
    if isinstance(old, dict) and isinstance(new, dict):
        return all(k in CERT_TEXTS or (k in new and _held_in(v, new[k])) for k, v in old.items())
    return canonical(old) == canonical(new)


def _apart_from_floats(a, b):
    """(a and b agree in everything but the values of their floating-point numbers, the largest
    relative difference between two such numbers).  A nan or an infinity against any other
    value is a disagreement, with a difference of inf."""
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a) != set(b):
            return False, 0.0
        parts = [_apart_from_floats(a[k], b[k]) for k in a]
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return False, 0.0
        parts = [_apart_from_floats(x, y) for x, y in zip(a, b)]
    elif isinstance(a, float) and isinstance(b, float):
        if a == b or (a != a and b != b):
            return True, 0.0
        if not (np.isfinite(a) and np.isfinite(b)):
            return False, float("inf")
        return True, abs(a - b) / max(abs(a), abs(b))
    else:
        return canonical(a) == canonical(b), 0.0
    return all(p[0] for p in parts), max([p[1] for p in parts] + [0.0])


def _cut_to(new, old):
    """`new` with only the fields `old` has, and no fixed texts: a certificate of an older format
    compared with one made now."""
    if isinstance(old, dict) and isinstance(new, dict):
        return {k: _cut_to(new[k], v) for k, v in old.items() if k in new and k not in CERT_TEXTS}
    return new


def _has_float(a):
    return isinstance(a, float) or any(_has_float(v) for v in (a.values() if isinstance(a, dict) else a
                                                                 if isinstance(a, list) else ()))


def verify(run):
    """Refit each proposal from the ledger and the recorded plans; compare with the
    published artifact.  A fit that names another CPU model than this host's (`fitted_on`)
    is not refitted and is listed as not compared; one that names none is compared.  Every
    artifact must be the file its name says: the name holds the hash of its content.
    Also build the certificate and its two tables again from the same
    files, and compare every field and both tables with what the directory holds.  A
    certificate of another format is compared on the fields it holds, texts apart, and the
    fields it lacks are listed.  A finished run without a certificate does not verify.

    A certificate that names another CPU model than this host's (`certified_on`) is not
    compared bit for bit (`exact` is False).  Counts, flags, names and hashes of plans are
    compared as on any host.  So is the table of weighted rows, whose numbers are recorded
    ones and their sums and differences.  The floating-point numbers of the certificate are
    not compared: the fields that hold them are listed, with the largest relative difference
    found.  The table of posterior samples is a draw made with such numbers; here the file
    must be the one whose hash the certificate records.  This holds for every format that names
    a model (3 on); an older one is cut to the fields it holds first.

    `verify_fits` and `verify_certificate` are the two parts; `verify_status` is the exit
    status of `rift-run verify`."""
    inputs = _verify_inputs(run)
    return dict(fits=verify_fits(run, inputs), certificate=verify_certificate(run, inputs), verified_on=inputs[4])


def _verify_inputs(run):
    arts, (rows, stat) = run.artifacts(), run.ledger()
    return arts, rows, stat, load_history(run, arts, rows), cpu_model()


def _sklearn_version():
    try:
        import sklearn
        return sklearn.__version__
    except ImportError:
        return None


def verify_fits(run, inputs=None):
    """The fits part of `verify`: one entry per fitted proposal."""
    arts, rows, stat, hist, here = inputs or _verify_inputs(run)
    fits = []
    files = sorted(glob.glob(run.p("artifacts", "proposal-v??-*.json")))
    for n in range(1, len(arts)):
        made = arts[n]["fit"].get("fitted_on")
        named = os.path.basename(files[n])[len("proposal-v00-"):-len(".json")] == sha256_file(files[n])[:16]
        lib = arts[n]["fit"].get("sklearn")          # a shaped fit (inplane.py) trains scikit-learn networks
        if lib is not None and lib != _sklearn_version():
            made = "%s, scikit-learn %s" % (made, lib)
        if made is not None and made != here:
            fits.append(dict(version=n + 1, compared=False, same_bytes=None, fitted_on=made, name_is_hash=named))
            continue
        prop, info = fit_next(run, hist[:n])
        info["frozen"] = bool(is_frozen(run, [h["fit"] for h in hist[:n] if h["fit"]] + [info]))
        if made is not None:
            info["fitted_on"] = made
        text = canonical(dict(version=n + 1, kind=arts[n]["kind"], proposal=prop.to_json(), fit=info))
        fits.append(dict(version=n + 1, compared=True, same_bytes=canonical(arts[n]) == text, fitted_on=made,
                         name_is_hash=named))
    return fits


def verify_certificate(run, inputs=None):
    """The certificate part of `verify`; None when there is no certificate and the run is not
    finished.  It refits nothing."""
    arts, rows, stat, hist, here = inputs or _verify_inputs(run)
    out = dict(certificate=None)
    if os.path.exists(run.p("certificate.json")):
        cert = json.load(open(run.p("certificate.json")))
        res, tables = certificate(run, hist, rows, stat)
        res = json.loads(canonical(res))
        made, exact, apart, drawn = cert.get("certified_on"), True, 0.0, DRAWN_TABLES
        fmt = cert.get("format", 1)
        if fmt >= 3 and made is not None and made != here:          # format 3 named the CPU model first
            exact, mine, theirs = False, dict(res, certified_on=made), json.loads(canonical(cert))
            if fmt != CERT_FORMAT:                                  # fields added since are not compared
                mine, theirs = _cut_to(dict(mine, format=fmt), theirs), _cut_to(theirs, theirs)
            for c in (mine, theirs):
                for name in drawn:
                    (c.get("products") or {}).get("sha256", {}).pop(name, None)
                (c.get("products") or {}).pop("extrinsic", None)
            parts = {k: _apart_from_floats(mine.get(k), theirs.get(k)) for k in set(mine) | set(theirs)}
            differs = sorted(k for k, (same, _) in parts.items() if not same)
            skipped = sorted(k for k in parts if _has_float(mine.get(k)) or _has_float(theirs.get(k))) + [
                name for name in drawn if name in tables]
            if fmt != CERT_FORMAT:
                skipped += sorted((set(res) - set(cert)) | (set(cert) & set(CERT_TEXTS)))
            apart = max(d for _, d in parts.values())
        elif fmt == CERT_FORMAT:
            differs = sorted(k for k in set(res) | set(cert) if canonical(res.get(k)) != canonical(cert.get(k)))
            skipped = []
        else:
            differs = sorted(k for k in cert if k not in CERT_TEXTS + ("format",)
                             and not (k in res and _held_in(cert[k], res[k])))
            skipped = sorted((set(res) - set(cert)) | (set(cert) & set(CERT_TEXTS)))
        out["certificate"] = dict(
            same_result=not differs, differs=differs, format=cert.get("format", 1), not_compared=skipped,
            certified_on=made, exact=exact, largest_float_difference=apart,
            lnZ_difference=res["estimate"]["lnZ"] - cert["estimate"]["lnZ"],
            n_eff_difference=res["estimate"]["n_eff"] - cert["estimate"]["n_eff"],
            plans_match={os.path.basename(f): sha256_file(f) == cert["plans"].get(os.path.basename(f))
                         for f in run.plan_files(len(arts))[0]},
            tables_match={name: os.path.exists(run.p(name))
                          and sha256_file(run.p(name)) == (
                              hashlib.sha256(text.encode()).hexdigest() if exact or name not in drawn
                              else (cert.get("products") or {}).get("sha256", {}).get(name))
                          for name, text in tables.items()})
        if off_noloop(run.head()):                # the certificate was written before the lines were found
            out["certificate"].update(same_result=False, differs=differs + ["HEAD.json: " + OFF_REASON])
    elif (run.head() or {}).get("state") == "DONE":
        out["certificate"] = dict(same_result=False, differs=["certificate.json is missing"], plans_match={},
                                  tables_match={}, exact=True)
    return out["certificate"]


def verify_status(out):
    """Exit status of `rift-run verify` for the output of `verify`: 1 when anything differs,
    2 when nothing differs and a fit or the certificate was not compared bit for bit, else 0."""
    cert = out["certificate"] or dict(same_result=True, plans_match={}, tables_match={}, exact=True)
    same = (all(f["name_is_hash"] and (f["same_bytes"] or not f["compared"]) for f in out["fits"])
            and cert["same_result"] and all(cert["plans_match"].values()) and all(cert["tables_match"].values()))
    return 1 if not same else 0 if cert["exact"] and all(f["compared"] for f in out["fits"]) else 2


def replay_lease(run, n):
    """A lease that repeats n ledger keys: the key in flight at each recorded engine kill,
    the last row kept before it, and a seeded random choice of the rest.  Rows go to replay/."""
    arts, (rows, _) = run.artifacts(), run.ledger()
    hist = load_history(run, arts, rows)
    rows = {k: r for k, r in rows.items() if hist[k[0] - 1]["kind"] != "climb"}      # those had another n_max_samples
    want = []
    chaos = run.p("ctl", "chaos.jsonl")
    for rec in (json.loads(x) for x in open(chaos)) if os.path.exists(chaos) else []:
        if rec["kill"] != "engine":
            continue
        v = int(rec["lease"].split("-")[1][1:])
        if hist[v - 1]["kind"] == "climb":
            continue
        if rec["in_flight"]:
            want.append((v,) + tuple(rec["in_flight"]))
        shard = run.p("ledger", "shard-%s.jsonl" % rec["lease"][6:])
        kept = [json.loads(x) for x in open(shard).read().split("\n")[:-1]] if os.path.exists(shard) else []
        if kept:
            want.append((v, kept[-1]["s"], kept[-1]["i"]))
    ok = sorted(k for k, r in rows.items() if r["status"] == "OK")
    rng = np.random.default_rng([run.cfg["seed"], 404])
    for j in rng.permutation(len(ok)):
        if len(want) >= n:
            break
        if ok[j] not in want:
            want.append(ok[j])
    want = sorted((k for k in dict.fromkeys(want) if k in rows and rows[k]["status"] == "OK"),
                  key=lambda k: k[0])               # version by version: an engine keeps few versions' set-up
    grid = []
    for v, s, i in want:
        pl = hist[v - 1]["plan"]
        grid.append(pl["grid"][int(np.flatnonzero((pl["stream"] == s) & (pl["index"] == i))[0])])
    os.makedirs(run.p("replay"), exist_ok=True)
    write_atomic(run.p("replay", "lease.dat"), run.lease_text(grid))
    write_atomic(run.p("replay", "lease.json"), canonical(dict(
        version=0, seed=run.cfg["seed"], n_max_samples=run.cfg["n_max_samples"],
        keys=[[s, i] for _, s, i in want], versions=[v for v, _, _ in want])))
    return dict(lease=run.p("replay", "lease.dat"), keys=run.p("replay", "lease.json"),
                shard=run.p("replay", "rows.jsonl"), n=len(want), version=0)


def replay_check(run):
    rows = run.ledger()[0]
    again = [json.loads(x) for x in open(run.p("replay", "rows.jsonl")) if x.strip()]
    fields = ("status", "lnL", "sigma", "ntotal", "point", "key_seed", "collapsed", "azimuth", "turned")
    same = [all(rows[(r["v"], r["s"], r["i"])].get(f) == r.get(f) for f in fields) for r in again]
    diff = [abs(rows[(r["v"], r["s"], r["i"])]["lnL"] - r["lnL"]) for r in again if r["lnL"] is not None]
    out = dict(keys=len(again), identical=int(sum(same)), largest_difference=float(max(diff)) if diff else None,
               versions=sorted(set(r["v"] for r in again)))
    write_atomic(run.p("replay", "result.json"), json.dumps(out, indent=1))
    return out


__all__ = ["DEFAULTS", "PARAMS", "Run", "init", "learn_size", "tick", "status", "verify", "verify_fits", "verify_certificate",
           "verify_status", "replay_lease", "replay_check", "from_grid"]

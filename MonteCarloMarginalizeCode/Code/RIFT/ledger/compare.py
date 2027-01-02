"""Two finished runs of one event, of different seeds, against each other (`rift-run compare`).

A certificate says how well the proposal's own draws agree.  A region that the proposal draws
far too rarely leaves no sign in it: of 17 GW241011 and synthetic runs with at least 2% of the
posterior in such a region, the 10 that certified had drawn no row there and the 7 that did not had.
Another seed's frozen round is a sample that does not share the proposal.  So each run's rows are
weighed under the other's density: where p L / (Z q) of a row exceeds RATIO, the other run
undersamples that place by as much, and the share of the weight of such rows estimates the
posterior it has missed.

What agreement means.  Seeds fail independently, given the data and the code.  If one run finds a
region with probability f, both miss it with probability (1 - f)^2, and then they agree.  So agreement
speaks against regions that the search usually finds, and says nothing of one that it seldom finds.
"""
import json
import os
import shlex

import numpy as np
from scipy.special import logsumexp

from . import controller

RATIO = 300.0                # a row is missed where the other run undersamples its place by more than this
LIMIT = 0.015                # of the posterior.  Set on old runs of GW241011; see DESIGN_ledger_run.md
MIN_N_EFF = 600.0            # below this a round is too small a sample to find a region that holds LIMIT
MAX_GAP = 6.0                # ln Z of two rounds that agree cannot differ by so many of their errors
FORMAT = "ledger-compare-1"
# settings that two runs may differ in and still have one posterior and one parameter space
FREE = {"seed", "n_streams", "learn_per_stream", "learn_min_per_stream", "frozen_per_stream", "max_learn_versions",
        "target_n_eff", "lnz_tol", "k_max", "chi2_max", "max_frozen_per_stream", "min_extension", "extension_margin",
        "extension_factor", "lnl_offset", "max_failed_fraction", "max_failed_fraction_learn", "freeze_check",
        "block_a_coords", "min_bin_n_eff", "extrinsic_required", "climb_after", "max_refits", "inplane_freeze",
        "n_max_samples", "final_of", "refit_of"}
# engine settings that change how a row's integral is drawn and not its value; any other difference is refused
ENGINE_FREE = {"protocol_version", "sky_proposal", "sky_components", "sky_refit", "pilot_draws", "pilot_points",
               "pilot_stages", "pilot_resample", "cupy_tile", "target_sigma", "target_min_draws", "target_depth",
               "target_unreferenced", "extrinsic_draws", "extrinsic_method", "integrator", "fused_rows",
               "angle_proposal", "xla_gpu_autotune_level", "bandlimited_prune_nats"}
SAME_PRECOMPUTE = (None, "lean", "lean-gpu")                  # equal to roundoff (test_lean_precompute.py)
ENGINE_PATHS = {"cwd", "command", "resident_command", "cleanup", "ile_args"}
ARGS_FREE = ("--seed", "--n-chunk", "--manual-logarithm-offset")      # the offset is added back to ln L


def _ile_args(engine):
    """The likelihood's arguments without what may differ: ARGS_FREE, and the directories of files."""
    out, tokens = [], iter(engine.get("ile_args") or [])
    for t in tokens:
        if t in ARGS_FREE:
            next(tokens, None)
        elif t.split("=", 1)[0] not in ARGS_FREE:
            key, eq, val = t.rpartition("=")
            out.append(key + eq + os.path.basename(val))
    return out


def _program(engine):
    """Of a run without a resident backend: the interpreter, the wrapper and the ILE executable, by full path, as given
    in its command up to the ILE arguments.  None for a resident run, whose likelihood is named by its settings."""
    if engine.get("resident_command") or not engine.get("ile_args"):
        return None
    words = shlex.split(engine.get("command") or "")
    return words[:words.index("--") + 2] if "--" in words else words


def load(path):
    """A run's frozen round: points, ln p L (with the run's offset), draws, density and settings."""
    if not os.path.exists(os.path.join(path, "config.json")):
        raise ValueError("%s is not a run directory" % path)
    run = controller.Run(os.path.abspath(path))
    if controller.off_noloop(run.head()):
        raise ValueError("%s was stopped: %s" % (path, controller.OFF_REASON))
    cert = run.p("certificate.json")
    if not os.path.exists(cert):
        raise ValueError("%s has no certificate.json: the run is not over" % path)
    cert = json.load(open(cert))
    arts = run.artifacts()
    if arts[-1]["kind"] != "frozen":
        raise ValueError("%s ended without a frozen round" % path)
    if run.box.eccentric_block == "adaptive":
        raise ValueError("%s learns the eccentricity: not supported here" % path)
    cur = controller.load_history(run, arts[-1:], run.ledger()[0])[0]
    ok = cur["plan"]["ok"] & np.isfinite(cur["lnl"])
    engine = json.load(open(run.p("engine.json"))) if os.path.exists(run.p("engine.json")) else {}
    a = cur["plan"]["a"][ok]
    return dict(path=run.path, cfg=dict(controller.DEFAULTS, **run.cfg), box=run.box, engine=engine, prop=cur["prop"], a=a,
                ln_pl=run.box.ln_prior_A(a) + cur["lnl"][ok] + run.cfg["lnl_offset"], draws=len(ok),
                ln_pq=cur["plan"]["ln_pq"][ok] + cur["lnl"][ok] + run.cfg["lnl_offset"],
                certified=bool(cert["certified"]), sha256=controller.sha256_file(run.p("certificate.json")))


def differences(a, b):
    """Why two runs cannot be compared, and the engine settings in which they differ but can."""
    no = ["%s: %s and %s" % (k, a["cfg"].get(k), b["cfg"].get(k)) for k in sorted(set(a["cfg"]) | set(b["cfg"]))
          if k not in FREE and a["cfg"].get(k) != b["cfg"].get(k)]
    if a["cfg"]["seed"] == b["cfg"]["seed"]:
        no.append("the same seed, %d" % a["cfg"]["seed"])
    if _ile_args(a["engine"]) != _ile_args(b["engine"]):
        no.append("the likelihood's arguments (ile_args)")
    if _program(a["engine"]) != _program(b["engine"]):
        no.append("the ILE executable (command)")
    if not (a["engine"].get("ile_args") or b["engine"].get("ile_args")) and a["engine"].get("command") != b["engine"].get("command"):
        no.append("the engine's command")
    e = sorted(k for k in set(a["engine"]) | set(b["engine"])
               if k not in ENGINE_PATHS and a["engine"].get(k) != b["engine"].get(k))
    free = ENGINE_FREE | ({"precompute"} if {a["engine"].get("precompute"), b["engine"].get("precompute")} <= set(SAME_PRECOMPUTE)
                          else set())
    no += ["engine %s: %s and %s" % (k, a["engine"].get(k), b["engine"].get(k)) for k in e if k not in free]
    return no, [k for k in e if k in free]


def missed(by, seen):
    """The posterior mass, estimated from the rows of `seen`, where the run `by` undersamples by more than RATIO."""
    lw = seen["ln_pq"]
    ln_z = logsumexp(lw) - np.log(seen["draws"])
    w = np.exp(lw - logsumexp(lw))
    with np.errstate(divide="ignore"):
        hit = seen["ln_pl"] - ln_z - by["prop"].ln_q(seen["a"]) > np.log(RATIO)
    mass = float(w[hit].sum())
    error = float(np.sqrt(np.sum(w ** 2 * (hit - mass) ** 2)))
    # 3 / n_eff: what a region may hold at 95% when none of n_eff rows lies in it, where the error is 0
    out = dict(mass=mass, error=error, rows=int(hit.sum()), at_most=float(min(1.0, mass + 2.0 * error + 3.0 * np.sum(w ** 2))))
    if mass > 0:
        out["where"] = {c: float(w[hit] @ seen["a"][hit, k] / mass) for k, c in enumerate(seen["box"].a_columns)}
    return out


def pooled(a, b):
    """ln Z from both frozen rounds as draws of their mixture (the balance heuristic)."""
    n = a["draws"] + b["draws"]
    x, ln_pl = np.vstack([a["a"], b["a"]]), np.r_[a["ln_pl"], b["ln_pl"]]
    lw = ln_pl - np.logaddexp(np.log(a["draws"] / n) + a["prop"].ln_q(x), np.log(b["draws"] / n) + b["prop"].ln_q(x))
    return _estimate(lw, n)


def _estimate(lw, n):
    s, s2 = logsumexp(lw), logsumexp(2 * lw)
    n_eff = float(np.exp(2 * s - s2))
    return dict(lnZ=float(s - np.log(n)), lnZ_err=float(np.sqrt(max(1.0 / n_eff - 1.0 / n, 0.0))), n_eff=n_eff, draws=int(n))


def compare(path_a, path_b):
    """The comparison as a dict; its `verdict` is "agree", "missed mass", "no power" or "not comparable"."""
    a, b = load(path_a), load(path_b)
    no, engine = differences(a, b)
    out = dict(format=FORMAT, runs=[dict(path=r["path"], seed=r["cfg"]["seed"], certified=r["certified"],
                                         certificate_sha256=r["sha256"]) for r in (a, b)],
               ratio=RATIO, limit=LIMIT, not_comparable=no, engine_differences=engine)
    if no:
        return dict(out, verdict="not comparable")
    each = [_estimate(r["ln_pq"], r["draws"]) for r in (a, b)]
    for r, e in zip(out["runs"], each):
        r.update(e)
    out["runs"][0]["missed"], out["runs"][1]["missed"] = missed(a, b), missed(b, a)
    out["lnZ_gap_sigma"] = float((each[0]["lnZ"] - each[1]["lnZ"]) / np.hypot(each[0]["lnZ_err"], each[1]["lnZ_err"]))
    out["pooled"] = pooled(a, b)
    out["reading"] = (
        "`missed` of a run estimates, from the other run's rows, the posterior mass where this one undersamples by more "
        "than `ratio`; `at_most` allows for the number of those rows.  `verdict` is missed mass when such an estimate from "
        "at least %d effective rows is above `limit`, and no power when none is but a round has fewer.  Two runs that both miss a region agree, "
        "so agreement says nothing of a region that the search seldom finds, or of an error that both runs share."
        % MIN_N_EFF)
    enough = [e["n_eff"] >= MIN_N_EFF for e in each]
    if any(ok and r["missed"]["mass"] > LIMIT for ok, r in zip(enough[::-1], out["runs"])):         # the other run's rows tell
        out["verdict"] = "missed mass"
    else:
        out["verdict"] = "agree" if all(enough) else "no power"
    if out["verdict"] == "agree" and abs(out["lnZ_gap_sigma"]) > MAX_GAP:
        out["not_comparable"] = ["ln Z differs by %.1f sigma and neither run has missed mass: the likelihoods or "
                                 "the data differ, or a run undersamples a region by less than `ratio`"
                                 % out["lnZ_gap_sigma"]]
        out["verdict"] = "not comparable"
    return out


def status(out):
    """Exit status: 0 agree, 1 missed mass, 2 nothing can be said."""
    return {"agree": 0, "missed mass": 1}.get(out["verdict"], 2)

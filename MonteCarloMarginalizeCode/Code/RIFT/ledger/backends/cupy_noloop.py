"""Pure-CuPy GPU-resident tiled NoLoop backend with 2D network sky IS or tiled AV."""

from __future__ import annotations

from collections import deque
import contextlib
import json
import math
import os
import time
from typing import Any, Sequence

import numpy as np

from RIFT.ledger.backends._cpu_precompute import (
    SpawnPrecomputePool,
    parse_ile_event_config,
    parse_lease_columns,
    parse_lease_header,
)
from RIFT.ledger.backends._sky_proposal import (
    Defensive2DNetworkSkyProposal,
    PilotClaim,
    build_network_frame,
    pilot_settings,
    proposal_artifact,
    proposal_from_artifact,
    run_pilot,
    run_seed_from_meta,
    load_proposal_file,
    pilot_items_for_lease,
    pilot_version,
    plan_pilot_rows,
    floor_ntotal,
    sky_dict_sha16,
    target_reference,
    write_json_if_absent,
)
from RIFT.ledger.backends import fused_row
from RIFT.ledger.backends.base import ResidentBackend, block_gpu_stacks, lease_rows_from_meta
from RIFT.ledger import extrinsic_batch
from RIFT.ledger.extrinsic import distance_log_density, draw_distance, draw_time, reservoir_step, validate_draws
from RIFT.ledger.space import turn_grid

# Stream of the extrinsic draws' own uniforms, apart from the row's (extrinsic.reservoir_step).
_EXTR_STREAM = 0x45585452

_LOG_2PI = float(math.log(2.0 * math.pi))
_LOG_4PI = float(math.log(4.0 * math.pi))

# Tile size of the CuPy integrator: the draws of a row are made tile by tile from one stream,
# so the tile size changes the rows.  An engine.json key (bin/rift-run --resident-cupy-tile).
CUPY_DEFAULTS = {"cupy_tile": 4096, "sky_refit": "once", "target_sigma": None, "target_min_draws": None,
                 "target_depth": None, "target_unreferenced": None, "extrinsic_draws": None,
                 "time_quadrature": None, "bandlimited_prune_nats": None, "precompute": None,
                 "hetero_ref_row": None, "hetero_n_bins": None, "hetero_n_refs": None,
                 "extrinsic_method": None, "integrator": None, "fused_rows": None,
                 "angle_proposal": None, "joint_azimuth": None}
BANDLIMITED_PRUNE_NATS_MIN = 20.0
# Replacements for RIFT's row precompute (None: RIFT's own, PrecomputeLikelihoodTerms).
PRECOMPUTE_CHOICES = ("heterodyne", "lean", "lean-gpu", "heterodyne-modes")
HETERO_N_BINS_DEFAULT = 5000
HETERO_MODES_N_BINS_DEFAULT = 256
HETERO_MODES_N_BINS_MAX = 1024          # heterodyne-modes memory grows with the bins squared
HETERO_MODES_N_REFS_DEFAULT = 1
HETERO_MODES_N_REFS_MAX = 16            # heterodyne-modes bank memory scales linearly with ref count
SKY_REFIT_CHOICES = ("once", "version")
# How the time and distance of a row's kept draws are computed (None: draw by draw on the host).
EXTRINSIC_METHOD_CHOICES = ("batched",)
# Rules for a row's time integral (factored_likelihood.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop).
TIME_QUADRATURE_CHOICES = ("simpson", "trapezoid", "bandlimited", "peak-local")
# A row stopped at a target sigma also needs this Kish n_eff: below it the delta-method sigma
# under-reports the error several times (RIFT_roboto_paper RESULTS_resident_ref1_20261206.md).
TARGET_MIN_NEFF = 10.0
# Draws a row makes before it may stop at a target sigma, unless the run sets another number.
# A row that has not yet drawn near a narrow peak reports a small sigma and reads low, so a stop
# picks out such rows.  On a toy whose proposal missed the peak, rows stopped at target 0.1 with
# no floor read 0.26 nat low against 0.03 for fixed draws.  With a floor a stopped row reads no
# lower than a fixed row of the floor's draws (RIFT_roboto_paper DESIGN_resident_target_sigma_20261208.md).
# 65536 is the fixed draw count of certified runs cert1-cert7, so the default never does worse.
TARGET_MIN_DRAWS_DEFAULT = 65536
# With a target sigma, a row whose ln L reads more than this many nats below the run's reference
# (the largest ln L of the earlier versions' rows) stops at the floor.  RO, 2026-12-08: "use 20
# nats"; in run tsig1 the rows below 20 nat were 27% of the rows and about 30% of the draws.
TARGET_DEPTH_DEFAULT = 20.0
TARGET_UNREFERENCED_CHOICES = ("floor", "target")


def target_sigma_met(sw: float, sw2: float, n: int, target: float | None) -> tuple[bool, float, float]:
    """(met, sigma, n_eff) of an importance-sampling row after ``n`` draws whose weights sum to
    ``sw`` and whose squared weights sum to ``sw2`` (both in one common scale).  ``met`` is True
    when ``target`` is set, sigma <= target and n_eff >= TARGET_MIN_NEFF."""
    neff = (sw * sw) / max(sw2, 1e-300) if sw > 0.0 else 0.0
    sigma = float(math.sqrt(max(1.0 / max(neff, 1e-12) - 1.0 / float(n), 0.0)))
    met = target is not None and sw > 0.0 and sigma <= target and neff >= TARGET_MIN_NEFF
    return bool(met), sigma, neff


def cupy_settings(meta: dict[str, Any] | None, first_start: bool = False) -> dict[str, Any]:
    """The CuPy backend's engine settings from run metadata, defaults filled in, validated.

    sky_refit: "once" fits one sky proposal, on the pilot of the run's first lease.  "version"
    fits one for each version, on the pilot of that version's first lease, and a row uses the
    proposal of its key's version.  A record without the setting predates it and means "once".

    target_sigma: None draws n_max_samples for every row.  A number stops a row at the end of
    the first tile, after at least target_min_draws draws, where its sigma is at or below the
    target and its n_eff at least TARGET_MIN_NEFF; n_max_samples stays the cap, and the row's
    ntotal is the draws made.  target_min_draws defaults to TARGET_MIN_DRAWS_DEFAULT and is
    None without a target.

    target_depth: with a target, a row that reads more than this many nats below the reference
    (rows of earlier versions; see target_reference) stops at the floor.  A first start
    (``first_start``, bin/rift-run) fills TARGET_DEPTH_DEFAULT; a record without it predates the
    setting and means no depth rule.

    target_unreferenced: with a depth rule, what a row with no reference does (the first
    version, or a version with no OK rows before it).  "floor" makes the draws of the first tile
    end at or past target_min_draws and stops; "target" keeps the plain target.  A first start
    with a depth rule fills "floor" (RO, 2026-12-08, provisional); a record without it predates
    the setting and means "target".

    extrinsic_draws: None keeps no extrinsic draws.  K keeps K draws from each frozen-version
    row's importance weights, with time and distance drawn from their conditional posterior, in
    the sidecar beside the row's shard (RIFT/ledger/extrinsic.py).  It changes no row.

    extrinsic_method: None draws the time and distance of the kept draws with the distance table on the
    GPU, called about three times a row (extrinsic.py).  "batched" reads kappa(t) of all kept draws once and draws them
    together on the host (extrinsic_batch.py) from the same uniforms: a time moves by round-off, a
    distance by less than 0.02 of its conditional width, and no row changes.

    time_quadrature: the rule for each draw's time integral, passed to the NoLoop likelihood.  None
    (a record made before the setting existed, or a run that does not set it) is that function's
    default, Simpson on the 1/srate grid.  Under Simpson a peak narrower than the grid spacing
    weights a draw by where its arrival time falls on the grid, so kept extrinsic draws cluster
    on the grid; "bandlimited" and "peak-local" refine the grid to the peak and remove that.  It
    changes the rows.

    bandlimited_prune_nats: None (default, off) or a finite float >= 20.0 (requires integrator
    "fused" and time_quadrature "bandlimited" or "peak-local").  Passes each row's deterministic
    floor ``target_reference(v) + manual_logarithm_offset - bandlimited_prune_nats - max_lpq`` as
    ``min_refine_lnL`` to the adaptive time-marginalization rule (first version unpruned), where
    ``max_lpq`` bounds the defensive sky and orientation proposal weights.  Every OK row records
    ``target_ref`` for ``rift-run verify``.  It changes the rows.

    precompute: None is RIFT's own row precompute.  "heterodyne" is backends/hetero_precompute.py:
    Q, U and V from summary data built around hetero_ref_row (eight numbers m1 m2 s1x s1y s1z s2x
    s2y s2z, or "version" for opt-in per-version selection from earlier versions) with
    hetero_n_bins frequency bins (default 5000) and optional hetero_n_refs (1 to 16; omitting
    hetero_ref_row when hetero_n_refs is set implies hetero_ref_row="version", and >1 builds a
    deterministic zero-tide medoid bank).  It covers the aligned-spin (2, +-2) approximants of
    HETERO_APPROX and drops in-plane spins; tidal rows need IMRPhenomD_NRTidalv2.  In per-version
    mode, version 1 and rows exceeding MAX_NODE_ERROR fall back to RIFT's own aligned precompute.
    It changes the rows.  "lean" is
    backends/lean_precompute.py: RIFT's own numbers to roundoff, without its repeated work, for
    the approximants SimInspiralChooseFDModes covers; any other configuration is refused.
    "lean-gpu" is the same precompute with its array work on the engine's GPU.
    "heterodyne-modes" is backends/hetero_modes_precompute.py, the same idea for precessing
    IMRPhenomXPHM through its coprecessing modes (hetero_n_bins default 256, at most 1024;
    hetero_n_refs default 1, at most 16).  Its hetero_ref_row is "version" by default: each
    version's reference is the best row of the earlier versions (or a deterministic medoid bank of
    up to hetero_n_refs rows when hetero_n_refs > 1), and the first version takes the lean route,
    as does any row the nodes do not resolve.  It changes the rows.

    integrator: None is the tiled integrator of this module.  "fused" is backends/fused_row.py: the
    same likelihood and sky proposal in three GPU kernels, with draws from a counter-based generator.
    It changes the rows.  fused_rows (default 1) is how many lease rows one call evaluates; a row
    has the same bits for any value.

    angle_proposal: None draws inclination, orbital phase and polarization from their prior.  "ridge"
    (integrator "fused" only) draws them near the likelihood's peak at each draw's sky position, with
    10% prior draws, and corrects by the density; the sky proposal's pilot does the same.  It changes the
    rows.

    joint_azimuth: None keeps the in-plane spins of each row's point.  "integrated" averages the likelihood over their
    common azimuth about L as well, all spins given at --reference-freq in the frame of L (fused_row.integrate_azimuths;
    integrator "fused" and precompute "lean", and the approximants of lean_precompute.AZIMUTH_APPROXIMANTS).  A row is then
    a function of seven intrinsic numbers, which the run's inplane_block "adaptive-azimuth" samples; rift-run and the worker
    refuse one without the other."""
    meta = meta or {}
    val = meta.get("cupy_tile") if meta.get("cupy_tile") is not None else CUPY_DEFAULTS["cupy_tile"]
    if isinstance(val, bool) or float(val) != int(float(val)) or int(float(val)) <= 0:
        raise ValueError(f"cupy_tile must be a positive integer, got {val!r} (fail-closed)")
    refit = meta.get("sky_refit") if meta.get("sky_refit") is not None else CUPY_DEFAULTS["sky_refit"]
    if refit not in SKY_REFIT_CHOICES:
        raise ValueError(f"sky_refit must be one of {SKY_REFIT_CHOICES}, got {refit!r} (fail-closed)")
    tgt = meta.get("target_sigma")
    if tgt is not None and (isinstance(tgt, bool) or not math.isfinite(float(tgt)) or float(tgt) <= 0.0):
        raise ValueError(f"target_sigma must be a positive number or None, got {tgt!r} (fail-closed)")
    mind = meta.get("target_min_draws")
    if tgt is None and mind is not None:
        raise ValueError("target_min_draws needs target_sigma (fail-closed)")
    if tgt is not None:
        mind = TARGET_MIN_DRAWS_DEFAULT if mind is None else mind
        if isinstance(mind, bool) or float(mind) != int(float(mind)) or int(float(mind)) <= 0:
            raise ValueError(f"target_min_draws must be a positive integer, got {mind!r} (fail-closed)")
        mind = int(float(mind))
    depth = meta.get("target_depth")
    if tgt is None and depth is not None:
        raise ValueError("target_depth needs target_sigma (fail-closed)")
    if tgt is not None and depth is None and first_start:
        depth = TARGET_DEPTH_DEFAULT
    if depth is not None and (isinstance(depth, bool) or not math.isfinite(float(depth)) or float(depth) <= 0.0):
        raise ValueError(f"target_depth must be a positive number, got {depth!r} (fail-closed)")
    unref = meta.get("target_unreferenced")
    if depth is None and unref is not None:
        raise ValueError("target_unreferenced needs target_depth (fail-closed)")
    if depth is not None and unref is None and first_start:
        unref = "floor"
    if unref is not None and unref not in TARGET_UNREFERENCED_CHOICES:
        raise ValueError(f"target_unreferenced must be one of {TARGET_UNREFERENCED_CHOICES}, got {unref!r} (fail-closed)")
    pre, ref, nb, n_refs = (meta.get("precompute"), meta.get("hetero_ref_row"),
                            meta.get("hetero_n_bins"), meta.get("hetero_n_refs"))
    if pre is not None and pre not in PRECOMPUTE_CHOICES:
        raise ValueError(f"precompute must be one of {PRECOMPUTE_CHOICES} or None, got {pre!r} (fail-closed)")
    if pre not in ("heterodyne", "heterodyne-modes") and (ref is not None or nb is not None):
        raise ValueError("hetero_ref_row and hetero_n_bins need precompute 'heterodyne' or 'heterodyne-modes' (fail-closed)")
    if pre not in ("heterodyne", "heterodyne-modes") and n_refs is not None:
        raise ValueError("hetero_n_refs needs precompute 'heterodyne' or 'heterodyne-modes' (fail-closed)")
    per_version = (
        (pre == "heterodyne-modes" and ref in (None, "version"))
        or (pre == "heterodyne" and (ref == "version" or (ref is None and n_refs is not None)))
    )
    if per_version:
        ref = "version"
    elif pre in ("heterodyne", "heterodyne-modes"):
        try:
            ref = [float(x) for x in ref]
        except (TypeError, ValueError):
            raise ValueError(f"precompute {pre!r} needs hetero_ref_row, eight numbers, got {ref!r} (fail-closed)") from None
        if len(ref) != 8 or not all(math.isfinite(x) for x in ref) or min(ref[0], ref[1]) <= 0.0:
            raise ValueError(f"hetero_ref_row must be m1 m2 s1x s1y s1z s2x s2y s2z with positive masses, got {ref!r} (fail-closed)")
    if pre in ("heterodyne", "heterodyne-modes"):
        if nb is None:
            nb = HETERO_N_BINS_DEFAULT if pre == "heterodyne" else HETERO_MODES_N_BINS_DEFAULT
        if isinstance(nb, bool) or not math.isfinite(float(nb)) or float(nb) != int(float(nb)) or int(float(nb)) < 16:
            raise ValueError(f"hetero_n_bins must be an integer of at least 16, got {nb!r} (fail-closed)")
        nb = int(float(nb))
        if pre == "heterodyne-modes" and nb > HETERO_MODES_N_BINS_MAX:
            # memory grows with the bins squared: 3.5 GB per worker at 1000
            raise ValueError(f"--resident-hetero-n-bins (hetero_n_bins) with heterodyne-modes must be at most "
                             f"{HETERO_MODES_N_BINS_MAX}, got {nb} (fail-closed)")
    if pre == "heterodyne-modes" or (pre == "heterodyne" and (per_version or n_refs is not None)):
        n_refs = HETERO_MODES_N_REFS_DEFAULT if n_refs is None else n_refs
        if (isinstance(n_refs, bool) or not math.isfinite(float(n_refs))
                or float(n_refs) != int(float(n_refs)) or not 1 <= int(float(n_refs)) <= HETERO_MODES_N_REFS_MAX):
            raise ValueError(f"--resident-hetero-n-refs (hetero_n_refs) must be an integer between 1 and "
                             f"{HETERO_MODES_N_REFS_MAX}, got {n_refs!r} (fail-closed)")
        n_refs = int(float(n_refs))
        if n_refs > 1 and not per_version:
            raise ValueError("--resident-hetero-n-refs (hetero_n_refs) > 1 cannot be combined with a fixed "
                             "--resident-hetero-ref-row (fail-closed)")
    integ, n_rows = meta.get("integrator"), meta.get("fused_rows")
    if integ is not None and integ not in fused_row.INTEGRATORS:
        raise ValueError(f"integrator must be one of {fused_row.INTEGRATORS} or None, got {integ!r} (fail-closed)")
    if integ is None and n_rows is not None:
        raise ValueError("fused_rows needs integrator 'fused' (fail-closed)")
    if integ is not None:
        n_rows = fused_row.FUSED_ROWS_DEFAULT if n_rows is None else n_rows
        if isinstance(n_rows, bool) or float(n_rows) != int(float(n_rows)) or int(float(n_rows)) < 1:
            raise ValueError(f"fused_rows must be a positive integer, got {n_rows!r} (fail-closed)")
        n_rows = int(float(n_rows))
    angle = meta.get("angle_proposal")
    if angle is not None and angle not in fused_row.ANGLE_PROPOSALS:
        raise ValueError(f"angle_proposal must be one of {fused_row.ANGLE_PROPOSALS} or None, got {angle!r} (fail-closed)")
    if angle is not None and integ is None:
        raise ValueError("angle_proposal needs integrator 'fused' (fail-closed)")
    azimuth = meta.get("joint_azimuth")
    if azimuth is not None:
        if azimuth not in fused_row.JOINT_AZIMUTHS:
            raise ValueError(f"joint_azimuth must be one of {fused_row.JOINT_AZIMUTHS} or None, got {azimuth!r} (fail-closed)")
        if meta.get("sky_proposal") not in (None, "network-2d"):
            raise ValueError("joint_azimuth needs sky_proposal 'network-2d' (fail-closed)")
        for key, need in (("integrator", "fused"), ("precompute", "lean")):
            if meta.get(key) != need:
                raise ValueError(f"joint_azimuth needs {key} {need!r}, got {meta.get(key)!r} (fail-closed)")
        for key in ("extrinsic_draws", "target_sigma"):    # no kept draw carries its azimuth; no stop rule for such a row
            if meta.get(key) is not None:
                raise ValueError(f"joint_azimuth does not support {key} (fail-closed)")
    tq = _validate_time_quadrature(meta.get("time_quadrature"))
    prune_nats = _validate_bandlimited_prune_nats(meta.get("bandlimited_prune_nats"), integ, tq)
    return {"integrator": integ, "fused_rows": n_rows, "angle_proposal": angle, "joint_azimuth": azimuth, "precompute": pre,
            "hetero_ref_row": ref, "hetero_n_bins": nb,
            "hetero_n_refs": n_refs, "cupy_tile": int(float(val)), "sky_refit": str(refit),
            "target_sigma": None if tgt is None else float(tgt), "target_min_draws": mind,
            "target_depth": None if depth is None else float(depth), "target_unreferenced": unref,
            "extrinsic_draws": validate_draws(meta.get("extrinsic_draws")),
            "extrinsic_method": _validate_extrinsic_method(meta.get("extrinsic_method"), meta.get("extrinsic_draws")),
            "time_quadrature": tq, "bandlimited_prune_nats": prune_nats}


def _validate_extrinsic_method(val, draws):
    if val is None:
        return None
    if val not in EXTRINSIC_METHOD_CHOICES:
        raise ValueError(f"extrinsic_method must be one of {EXTRINSIC_METHOD_CHOICES} or None, got {val!r} (fail-closed)")
    if draws is None:
        raise ValueError("extrinsic_method needs extrinsic_draws (fail-closed)")
    return str(val)


def _validate_time_quadrature(val):
    if val is None:
        return None
    if val not in TIME_QUADRATURE_CHOICES:
        raise ValueError(f"time_quadrature must be one of {TIME_QUADRATURE_CHOICES} or None, got {val!r} (fail-closed)")
    return str(val)


def _validate_bandlimited_prune_nats(val, integrator, time_quadrature):
    if val is None:
        return None
    if isinstance(val, bool):
        raise ValueError(f"bandlimited_prune_nats must be a finite number >= {BANDLIMITED_PRUNE_NATS_MIN:g}, got {val!r} (fail-closed)")
    try:
        out = float(val)
    except (TypeError, ValueError):
        raise ValueError(f"bandlimited_prune_nats must be a finite number >= {BANDLIMITED_PRUNE_NATS_MIN:g}, got {val!r} (fail-closed)") from None
    if not math.isfinite(out) or out < BANDLIMITED_PRUNE_NATS_MIN:
        raise ValueError(f"bandlimited_prune_nats must be finite and at least {BANDLIMITED_PRUNE_NATS_MIN:g}, got {val!r} (fail-closed)")
    if integrator != "fused" or time_quadrature not in ("bandlimited", "peak-local"):
        raise ValueError(
            "bandlimited_prune_nats requires integrator 'fused' and time_quadrature 'bandlimited' or 'peak-local' (fail-closed)"
        )
    return out



def _precompute_pool_setup(settings, event_cfg):
    """The event configuration and the worker arguments of SpawnPrecomputePool for the run's
    ``precompute`` setting.  None gives the pool's own worker and the configuration unchanged."""
    if settings.get("precompute") is None:
        return event_cfg, {}
    if settings["precompute"] in ("lean", "lean-gpu"):
        from . import lean_precompute

        if settings.get("joint_azimuth"):
            lean_precompute.check_azimuth_config(event_cfg)
            return event_cfg, {"worker_fn": lean_precompute.azimuth_worker, "worker_init_fn": lean_precompute.worker_init}
        lean_precompute.check_config(event_cfg)
        fn = lean_precompute.worker if settings["precompute"] == "lean" else lean_precompute.device_worker
        return event_cfg, {"worker_fn": fn, "worker_init_fn": lean_precompute.worker_init}
    ref = settings["hetero_ref_row"]
    cfg = dict(event_cfg, hetero_ref_row=ref if ref == "version" else list(ref), hetero_n_bins=int(settings["hetero_n_bins"]))
    if settings["precompute"] == "heterodyne-modes":
        from . import hetero_modes_precompute

        n_refs = int(settings.get("hetero_n_refs") or 1)
        if n_refs > 1:
            cfg["hetero_n_refs"] = n_refs
        hetero_modes_precompute.check_config(cfg)
        return cfg, {"worker_fn": hetero_modes_precompute.worker, "worker_init_fn": hetero_modes_precompute.worker_init}
    from . import hetero_precompute

    if ref == "version":
        cfg["hetero_n_refs"] = int(settings.get("hetero_n_refs") or 1)
    hetero_precompute.check_config(cfg)
    return cfg, {"worker_fn": hetero_precompute.worker, "worker_init_fn": hetero_precompute.worker_init}


class _PVec:
    """Lightweight extrinsic sample container expected by factored_likelihood."""


def validate_ring_bank(settings):
    """Reject incompatible run-level settings before allocating workers."""
    from ._sky_proposal import PILOT_DEFAULTS

    if any(settings.get(k, default) != default for k, default in PILOT_DEFAULTS.items()):
        raise ValueError("ring-bank does not use network-2d pilot settings")
    if settings.get("precompute") is not None:
        raise ValueError("ring-bank requires standard mode precompute")
    if (settings.get("integrator") or settings.get("extrinsic_draws") or
            settings.get("target_sigma") or settings.get("sky_refit","once")!="once" or
            settings.get("sky_proposal_dict") is not None or settings.get("sky_proposal_file")):
        raise ValueError("ring-bank requires fixed-budget tiled rows without sky files, refits or extrinsic export")


def _failed_row(
    point_row: Sequence[float],
    ntotal: int,
    t_pre: float = 0.0,
    t_int: float = 0.0,
    t_like: float = 0.0,
    err: str = "",
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "status": "FAILED",
        "lnL": float("nan"),
        "sigma": float("nan"),
        "effsamp": 0.0,
        "ntotal": int(ntotal),
        "point": [float(x) for x in point_row],
        "t_pre": float(t_pre),
        "t_int": float(t_int),
        "t_like": float(t_like),
    }
    if err:
        out["error"] = str(err)
    return out


def validate_cupy_event_config(event_cfg: dict[str, Any]) -> dict[str, Any]:
    """Fail closed on unsupported calibration options or missing distance-marginalization lookup table."""
    if (
        int(event_cfg.get("n_cal", 1)) > 1
        or bool(event_cfg.get("calibration_flags"))
        or bool(event_cfg.get("calibration_envelope_directory"))
    ):
        raise ValueError(
            "CupyNoLoop2DSkyBackend does not support calibration marginalization (fail-closed)"
        )
    lut_path = event_cfg.get("distance_marginalization_lookup_table")
    if not event_cfg.get("distance_marginalization") and not lut_path:
        raise ValueError(
            "CupyNoLoop2DSkyBackend requires --distance-marginalization and --distance-marginalization-lookup-table"
        )
    if not lut_path or not os.path.exists(str(lut_path)):
        raise ValueError(
            f"CupyNoLoop2DSkyBackend requires existing --distance-marginalization-lookup-table, got {lut_path!r}"
        )
    with np.load(str(lut_path), allow_pickle=False) as npz:
        lut_phase = bool(np.asarray(npz["phase_marginalization"]).item()) if "phase_marginalization" in npz else False
        if bool(event_cfg.get("phase_marginalization_flag", False)) and not lut_phase:
            raise ValueError(
                "CupyNoLoop2DSkyBackend: --phase-marginalization requested but lookup table has phase_marginalization=False"
            )
        return {
            "path": str(lut_path),
            "phase_marginalization": lut_phase,
            "s_array": np.asarray(npz["s_array"], dtype=np.float64),
            "t_array": np.asarray(npz["t_array"], dtype=np.float64),
            "lnI_array": np.asarray(npz["lnI_array"], dtype=np.float64),
            "bref": float(np.asarray(npz["bref"]).item()),
            "bmax": float(np.asarray(npz["bmax"]).item()),
            "dmin": float(np.asarray(npz["dmin"]).item()) if "dmin" in npz else float(event_cfg["d_min"]),
            "dmax": float(np.asarray(npz["dmax"]).item()) if "dmax" in npz else float(event_cfg["d_max"]),
        }


def _cp_logsumexp(arr, axis: int, cp_mod):
    finite = cp_mod.isfinite(arr)
    mx = cp_mod.max(cp_mod.where(finite, arr, -cp_mod.inf), axis=axis, keepdims=True)
    has_fin = cp_mod.any(finite, axis=axis, keepdims=True)
    mx_safe = cp_mod.where(has_fin, mx, 0.0)
    shifted = cp_mod.where(finite, arr - mx_safe, -cp_mod.inf)
    sm = cp_mod.sum(cp_mod.exp(shifted), axis=axis, keepdims=True)
    res = mx_safe + cp_mod.log(cp_mod.maximum(sm, 1e-300))
    res = cp_mod.where(has_fin, res, -cp_mod.inf)
    return cp_mod.squeeze(res, axis=axis)


def _reflect_cos_cp(c, cp_mod):
    u = cp_mod.mod(c + 1.0, 4.0)
    return cp_mod.where(u <= 2.0, u - 1.0, 3.0 - u)


def _network_to_equatorial_cp(theta_n, phi_n, R_cp, gmst: float, cp_mod):
    st = cp_mod.sin(theta_n)
    v_n = cp_mod.stack([st * cp_mod.cos(phi_n), st * cp_mod.sin(phi_n), cp_mod.cos(theta_n)], axis=-1)
    v_e = v_n @ R_cp
    gha = cp_mod.arctan2(-v_e[..., 1], v_e[..., 0])
    ra = cp_mod.mod(float(gmst) - gha, 2.0 * np.pi)
    dec = cp_mod.arctan2(v_e[..., 2], cp_mod.hypot(v_e[..., 0], v_e[..., 1]))
    return ra, dec


def _build_distmarg_cupy(lut: dict[str, Any], event_cfg: dict[str, Any], dist_mpc_ref: float, cp_mod):
    lnI_grid = cp_mod.ascontiguousarray(cp_mod.asarray(lut["lnI_array"], dtype=cp_mod.float64))
    s_arr = lut["s_array"]
    t_arr = lut["t_array"]
    s0 = float(s_arr[0])
    ds = float(s_arr[1] - s_arr[0])
    t0 = float(t_arr[0])
    dt = float(t_arr[1] - t_arr[0])
    smin = float(s_arr[0])
    smax = float(s_arr[-1])
    tmax = float(t_arr[-1])
    ns, nt = lnI_grid.shape
    inv_ds = 1.0 / ds
    inv_dt = 1.0 / dt

    bref = float(lut["bref"])
    sqrt_bmax = float(math.sqrt(float(lut["bmax"])))
    dmin = float(event_cfg.get("d_min", lut["dmin"]))
    dmax = float(event_cfg.get("d_max", lut["dmax"]))
    xmin = float(dist_mpc_ref) / dmax
    xmax = float(dist_mpc_ref) / dmin

    def distmarg_fn(kappa_sq, rho_sq):
        b = rho_sq
        b_pos = b > 0.0
        b_safe = cp_mod.where(b_pos, b, 1.0)
        x0 = cp_mod.where(b_pos, kappa_sq / b_safe, 0.0)
        x0_c = cp_mod.clip(x0, xmin, xmax)
        exp_max = b * x0_c * (x0 - 0.5 * x0_c)

        # Exact EvenBivariateLinearInterpolator coordinate transform (batchmode:5540-5600).
        s = cp_mod.arcsinh(sqrt_bmax * (x0 - xmin)) - cp_mod.arcsinh(sqrt_bmax * (xmax - x0))
        t = cp_mod.arcsinh(cp_mod.maximum(b, 0.0) / bref)

        i_mid = (s - s0) * inv_ds
        j_mid = (t - t0) * inv_dt
        i_lo = cp_mod.floor(i_mid).astype(cp_mod.int64)
        i_hi = cp_mod.ceil(i_mid).astype(cp_mod.int64)
        j_lo = cp_mod.floor(j_mid).astype(cp_mod.int64)
        j_hi = cp_mod.ceil(j_mid).astype(cp_mod.int64)

        in_b = (
            b_pos
            & (s > smin)
            & (s < smax)
            & (t >= t0)
            & (t < tmax)
            & (i_lo >= 0)
            & (i_hi < ns)
            & (j_lo >= 0)
            & (j_hi < nt)
        )
        il = cp_mod.clip(i_lo, 0, ns - 1)
        ih = cp_mod.clip(i_hi, 0, ns - 1)
        jl = cp_mod.clip(j_lo, 0, nt - 1)
        jh = cp_mod.clip(j_hi, 0, nt - 1)
        p = i_mid - il
        q = j_mid - jl
        p_ = 1.0 - p
        q_ = 1.0 - q
        lnI = (
            p_ * q_ * lnI_grid[il, jl]
            + p * q_ * lnI_grid[ih, jl]
            + p_ * q * lnI_grid[il, jh]
            + p * q * lnI_grid[ih, jh]
        )
        return cp_mod.where(in_b, exp_max + lnI, -cp_mod.inf)

    return distmarg_fn


class CupyNoLoop2DSkyBackend(ResidentBackend):
    """GPU-resident tiled CuPy NoLoop integrator with 2D network sky IS or tiled AV fallback."""

    name = "cupy-noloop-2dsky"

    def __init__(self) -> None:
        self._event_cfg: dict[str, Any] | None = None
        self._meta: dict[str, Any] = {}
        self._pool: SpawnPrecomputePool | None = None
        self._device_rows = None                     # the GPU half of the "lean-gpu" precompute
        self._cp = None
        self._fl = None
        self._mcsampler_av = None
        self._seed_everything = None
        self._detectors: tuple[str, ...] = ()
        self._deltaT: float = 0.0
        self._q_delta_t: float | None = None
        self._time_quadrature: str | None = None
        self._tref: float = 0.0
        self._gmst: float = 0.0
        self._ref_dist_si: float = 0.0
        self._tvals_cp = None
        self._distmarg_fn = None
        self._phase_marginalization: bool = False
        self._R_net: np.ndarray | None = None
        self._R_net_cp = None
        self._b_tile: int = 4096
        self._sky_proposal_mode: str = "network-2d"
        self._pilot: dict[str, int] = pilot_settings({})
        self._pilot_diagnostics: dict[str, Any] | None = None
        self._run_seed: int = 0
        self._run_dir: str | None = None
        self._sky_prop: Defensive2DNetworkSkyProposal | None = None
        self._sky_cp_cache: dict[str, Any] | None = None
        self._sky_refit: str = "once"
        self._target_sigma: float | None = None
        self._target_min_draws: int = 0
        self._target_depth: float | None = None
        self._target_unref_floor: bool = False
        self._target_refs: dict[int, float | None] = {}     # version -> reference ln L (target_reference)
        self._row_ref_raw: float | None = None               # the row's reference, before the ln L offset
        self._extr_k: int | None = None                       # extrinsic_draws: draws kept per frozen row
        self._extr_lut: dict[str, Any] | None = None          # the distance table, for its copy on the host
        self._extr_host: tuple | None = None                  # (first time, spacing, distance table) on the host
        self._tile_terms: tuple | None = None                 # (kappa(t), rho) of the last tile (_tile_terms_kept)
        self._extr_batched: bool = False                      # extrinsic_method "batched"
        self._extr_kinds: dict[int, bool] = {}                # version -> frozen (draws kept for its rows)
        self._extr_rng: np.random.Generator | None = None     # set per row while draws are kept
        self._extr_slots: dict[str, np.ndarray] | None = None # the reservoir of the row being integrated
        self._ln_dprior = None
        self._row_uploaded = None
        self._row_extr: dict | None = None                    # a fused row's finished draws, made with its batch
        self._row_azimuth: dict | None = None                 # of a joint_azimuth row: fused_row.integrate_azimuths's details
        self._sky_version: int | None = None                  # sky_refit "version": whose proposal is in use
        self._sky_by_version: dict[int, Defensive2DNetworkSkyProposal] = {}
        self._lease_overrides: dict[str, Any] = {}
        self._hetero_precompute: str | None = None                    # "heterodyne" or "heterodyne-modes" when per-version
        self._hetero_refs: dict[int, Any] | None = None               # version -> (key, point) or ([(key, point), ...], scales)
        self._hetero_n_refs: int = 1
        self._row_overrides: dict[tuple[float, ...], dict] = {}       # a lease row's own precompute settings
        self._routes: dict[tuple[float, ...], deque[tuple[str, int | None]]] = {}  # FIFO (route, ref_idx) per fetched row
        self._row_idx_queue: dict[tuple[float, ...], deque[int]] = {}
        self._pilot_cache: dict[tuple[float, ...], deque[tuple[dict[str, Any], float]]] = {}
        self._cancel_requested: bool = False
        self._closed: bool = False
        self._fused: fused_row.FusedRows | None = None        # integrator "fused"

    def initialize(self, ile_args: list[str], meta: dict, gpu: str | None = None) -> dict:
        self._meta = dict(meta or {})
        self._event_cfg = parse_ile_event_config(
            ile_args,
            lease_header=self._meta.get("lease_header"),
        )
        lut = validate_cupy_event_config(self._event_cfg)

        # Every setting that changes the proposal or a row comes from the run record (meta is
        # engine.json as resident.py loads it), never from the environment.
        self._sky_proposal_mode = str(self._meta.get("sky_proposal") or "network-2d").strip().lower()
        if self._meta.get("ring_frame", "L") not in ("L", "J") or (
            "ring_frame" in self._meta and self._sky_proposal_mode != "ring-bank"
        ):
            raise ValueError("ring_frame requires ring-bank and L or J")
        if self._sky_proposal_mode not in ("network-2d", "none", "ring-bank"):
            raise ValueError(f"Unsupported sky_proposal mode {self._sky_proposal_mode!r}")
        self._b_tile = cupy_settings(self._meta)["cupy_tile"]
        self._sky_refit = cupy_settings(self._meta)["sky_refit"]
        self._target_sigma = cupy_settings(self._meta)["target_sigma"]
        if self._target_sigma is not None:
            self._target_min_draws = cupy_settings(self._meta)["target_min_draws"]
            self._target_depth = cupy_settings(self._meta)["target_depth"]
            self._target_unref_floor = cupy_settings(self._meta)["target_unreferenced"] == "floor"
            if self._sky_proposal_mode != "network-2d":
                raise ValueError("target_sigma needs the 2D sky proposal; the AV path stops on its own n_eff (fail-closed)")
            n_max = self._meta.get("n_max_samples", (self._meta.get("config") or {}).get("n_max_samples"))
            if n_max is not None and int(n_max) <= self._target_min_draws:
                raise ValueError(f"target_sigma: n_max_samples {n_max} leaves no draws above target_min_draws "
                                 f"{self._target_min_draws}, so no row could stop early (fail-closed)")
        self._time_quadrature = cupy_settings(self._meta)["time_quadrature"]
        self._extr_k = cupy_settings(self._meta)["extrinsic_draws"]
        self._extr_batched = cupy_settings(self._meta)["extrinsic_method"] == "batched"
        if self._extr_k is not None:
            if self._sky_proposal_mode != "network-2d":
                raise ValueError("extrinsic_draws needs the 2D sky proposal (fail-closed)")
        self._pilot = pilot_settings(self._meta)
        self._run_seed = run_seed_from_meta(self._meta)
        self._run_dir = self._meta.get("run_dir")
        self._phase_marginalization = bool(lut["phase_marginalization"])
        self._extr_lut = lut
        if self._extr_k is not None:
            if self._phase_marginalization:
                raise ValueError("extrinsic_draws: the lookup table marginalizes phase, so no row samples it (fail-closed)")
            self._ln_dprior = distance_log_density(self._event_cfg.get("d_prior", "Euclidean"),
                                                   float(self._event_cfg["d_min"]), float(self._event_cfg["d_max"]))

        if self._event_cfg.get("event_time") is None:
            raise ValueError("CupyNoLoop2DSkyBackend requires --event-time")
        self._tref = float(self._event_cfg["event_time"])
        self._deltaT = 1.0 / float(self._event_cfg["srate"])
        q_factor = int(self._event_cfg.get("q_time_pregrid_factor", 1))
        self._q_delta_t = (self._deltaT / q_factor) if q_factor > 1 else None
        self._detectors = tuple(sorted(self._event_cfg["channel_map"].keys()))

        # Compute GMST, reference distance, and 2-detector network frame purely via CPU LAL.
        import lal
        import lalsimulation as lalsim

        self._gmst = float(lal.GreenwichMeanSiderealTime(self._tref))
        self._R_net = None
        if self._sky_proposal_mode == "ring-bank":
            validate_ring_bank(self._meta)
            if len(self._detectors) != 2 or self._phase_marginalization or int(self._event_cfg["l_max"]) > 4:
                raise ValueError("ring-bank requires two detectors, explicit phase and l_max <= 4")
        if self._sky_proposal_mode in ("network-2d", "ring-bank") and len(self._detectors) >= 2:
            loc1 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[0]).location, dtype=np.float64)
            loc2 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[1]).location, dtype=np.float64)
            try:
                self._R_net = build_network_frame(loc1, loc2)
            except ValueError:
                self._R_net = None

        if self._sky_proposal_mode == "ring-bank" and self._R_net is None:
            raise ValueError("ring-bank requires a nonzero detector baseline")

        # Spawn CPU precompute workers BEFORE touching CuPy / CUDA.
        n_workers = self._meta.get("precompute_workers")
        settings = cupy_settings(self._meta)
        pool_cfg, pool_kw = _precompute_pool_setup(settings, self._event_cfg)
        if settings["precompute"] in ("heterodyne", "heterodyne-modes") and settings["hetero_ref_row"] == "version":
            self._hetero_precompute = settings["precompute"]
            self._hetero_refs = {}
            self._hetero_n_refs = int(settings["hetero_n_refs"] or 1)
        self._pool = SpawnPrecomputePool(
            pool_cfg,
            n_workers=int(n_workers) if n_workers is not None else None,
            **pool_kw,
        )
        if settings["joint_azimuth"]:
            self._check_joint_azimuth()

        if gpu is not None:
            os.environ["CUDA_VISIBLE_DEVICES"] = str(gpu)

        # Fail closed if jax is already loaded, then make `import jax` raise ImportError.
        # No None placeholder in sys.modules: scipy's array-API helpers read
        # sys.modules["jax"].Array and crash on None (Gate 1, 2026-12-05).
        block_gpu_stacks("cupy")

        import cupy as cp

        self._cp = cp
        chk = float(cp.asnumpy((cp.arange(16, dtype=cp.float64) ** 2).sum()))
        if abs(chk - 1240.0) > 1e-9:
            self.close()
            raise RuntimeError(f"CuPy float64 self-check failed: got {chk}")

        import RIFT.likelihood.factored_likelihood as fl

        if settings["precompute"] == "lean-gpu":
            import cupyx.scipy.fft
            from . import lean_precompute

            self._device_rows = lean_precompute.DeviceRows(
                cp, cupyx.scipy.fft, lean_precompute.CudaKernels(cp),
                lambda args: self._pool.call(lean_precompute.event_state, args))
        self._fl = fl
        self._ref_dist_si = float(fl.distMpcRef) * 1e6 * float(lal.PC_SI)
        self._tvals_cp = fl.marginalization_time_grid(
            float(self._event_cfg["data_integration_window_half"]),
            self._deltaT,
            xpy=cp,
        )
        self._distmarg_fn = _build_distmarg_cupy(lut, self._event_cfg, float(fl.distMpcRef), cp)
        if self._R_net is not None:
            self._R_net_cp = cp.asarray(self._R_net, dtype=cp.float64)

        if cupy_settings(self._meta)["integrator"] == "fused":
            if self._sky_proposal_mode != "network-2d":
                raise ValueError("integrator 'fused' needs the 2D sky proposal (fail-closed)")
            _cs = cupy_settings(self._meta)
            self._fused = fused_row.for_backend(
                self, lut, _cs["fused_rows"],
                bandlimited_prune_nats=_cs["bandlimited_prune_nats"],
                angle_proposal=_cs["angle_proposal"], joint_azimuth=_cs["joint_azimuth"])

        if self._sky_proposal_mode == "none":
            import RIFT.integrators.mcsamplerAdaptiveVolume as mcsamplerAV
            from RIFT.integrators.seeding import seed_everything

            self._mcsampler_av = mcsamplerAV
            self._seed_everything = seed_everything

        self._load_frozen_sky_proposal_if_present()
        self._closed = False
        dev_name = cp.cuda.runtime.getDeviceProperties(0)["name"]
        if isinstance(dev_name, bytes):
            dev_name = dev_name.decode("utf-8", errors="replace")
        return {
            "backend": self.name,
            "device": str(dev_name),
            "sky_proposal": self._sky_proposal_mode,
            "network_frame": self._R_net is not None,
            "b_tile": int(self._b_tile),
            "target_sigma": self._target_sigma,
            "target_min_draws": self._target_min_draws if self._target_sigma is not None else None,
            "target_depth": self._target_depth,
            "target_unreferenced": cupy_settings(self._meta)["target_unreferenced"],
            "extrinsic_draws": self._extr_k,
            "extrinsic_method": cupy_settings(self._meta)["extrinsic_method"],
            "precompute": cupy_settings(self._meta)["precompute"],
            "integrator": cupy_settings(self._meta)["integrator"],
            "angle_proposal": cupy_settings(self._meta)["angle_proposal"],
            "joint_azimuth": cupy_settings(self._meta)["joint_azimuth"],
            "pilot": dict(self._pilot),
            "run_seed": int(self._run_seed),
            "phase_marginalization": bool(self._phase_marginalization),
            "time_interp": str(self._event_cfg["time_interp"]),
            "q_time_pregrid_factor": int(q_factor),
            "n_workers": self._pool.n_workers,
        }

    def _check_joint_azimuth(self) -> None:
        """Stop the engine where the run's model does not have the property joint_azimuth rests on, or its rows are too
        short."""
        from . import lean_precompute

        try:
            n_max = self._meta.get("n_max_samples", (self._meta.get("config") or {}).get("n_max_samples"))
            if n_max is not None and int(n_max) < fused_row.AZIMUTH_MIN_DRAWS:
                raise ValueError(f"joint_azimuth needs n_max_samples of at least {fused_row.AZIMUTH_MIN_DRAWS}, got {n_max} (fail-closed)")
            res = self._pool.call(lean_precompute.azimuth_check, None)
        except BaseException:
            self.close()
            raise
        print("[joint azimuth] %s: two waveform calls give a third, %g rad away, to %.1e of its norm" % (
            self._event_cfg["approx"], lean_precompute.AZIMUTH_CHECK_ANGLE, res), flush=True)

    def _artifact_proposal_path(self) -> str | None:
        if not self._run_dir:
            return None
        if self._sky_refit == "version":
            if self._sky_version is None:
                return None
            return os.path.join(str(self._run_dir), "artifacts", "sky_proposal.v%02d.json" % self._sky_version)
        return os.path.join(str(self._run_dir), "artifacts", "sky_proposal.json")

    def fit_settings(self) -> dict[str, Any]:
        """Settings a frozen sky proposal of this run must have been fitted with.  sky_refit is
        named only when it is not "once", so a proposal fitted before the setting existed loads;
        angle_proposal, which the pilot shares with the rows, only when it is on."""
        out = dict(self._pilot, seed=int(self._run_seed), backend=self.name, cupy_tile=int(self._b_tile))
        if self._sky_refit != "once":
            out.update(sky_refit=self._sky_refit, version=self._sky_version)
        if self._pilot_angles():
            out.update(angle_proposal=self._pilot_angles())
        if getattr(self._fused, "_joint_azimuth", None):   # its pilot averages over the azimuth too
            out.update(joint_azimuth=self._fused._joint_azimuth)
        return out

    def _pilot_angles(self) -> str | None:
        """The proposal of the pilot's orientations: the rows' own, or None for the prior."""
        return None if self._fused is None else self._fused._angle_proposal

    def _select_sky_version(self, version: int) -> None:
        """sky_refit "version": make the proposal of ``version`` the one in use, loading its
        artifact if this process has not seen it.  No-op under "once"."""
        if self._sky_refit != "version" or version == self._sky_version:
            return
        if self._sky_version is not None and self._sky_prop is not None and self._sky_prop.is_fitted:
            self._sky_by_version[self._sky_version] = self._sky_prop
        self._sky_version = int(version)
        self._sky_prop = self._sky_by_version.get(self._sky_version)
        self._sky_cp_cache = None
        if self._sky_prop is None:
            self._load_frozen_sky_proposal_if_present()

    def _load_frozen_sky_proposal_if_present(self) -> None:
        if self._sky_proposal_mode != "network-2d":
            return
        self._sky_cp_cache = None
        d_override = self._meta.get("sky_proposal_dict")
        if d_override is not None and self._sky_refit == "version":
            raise RuntimeError("sky_proposal_dict gives one proposal; sky_refit 'version' needs one per version (fail-closed)")
        if d_override is not None:
            self._sky_prop = proposal_from_artifact(dict(d_override), self.fit_settings(), "sky_proposal_dict")
            self._sky_prop.source_sha16 = sky_dict_sha16(dict(d_override))
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._cp is not None:
                    self._R_net_cp = self._cp.asarray(self._R_net, dtype=self._cp.float64)
            return

        file_path = self._meta.get("sky_proposal_file") or self._artifact_proposal_path()
        if file_path and os.path.exists(file_path):
            self._sky_prop = load_proposal_file(file_path, self.fit_settings())
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._cp is not None:
                    self._R_net_cp = self._cp.asarray(self._R_net, dtype=self._cp.float64)

    def _upload_packed_once(self, pk: dict[str, Any]):
        """Upload intrinsic Q/U/V arrays to GPU ONCE per intrinsic point (outside tile loop)."""
        cp = self._cp
        lookup_nk = {det: np.asarray(pk[det][4], dtype=np.int32) for det in self._detectors}
        rholms_arr = {
            det: cp.ascontiguousarray(cp.asarray(pk[det][0].T, dtype=cp.complex128))
            for det in self._detectors
        }
        ct_u_arr = {
            det: cp.ascontiguousarray(cp.asarray(pk[det][1], dtype=cp.complex128))
            for det in self._detectors
        }
        ct_v_arr = {
            det: cp.ascontiguousarray(cp.asarray(pk[det][2], dtype=cp.complex128))
            for det in self._detectors
        }
        ep_dict = {det: float(pk[det][3]) for det in self._detectors}
        return lookup_nk, rholms_arr, ct_u_arr, ct_v_arr, ep_dict

    def _eval_uploaded_tile(self, uploaded, ra_cp, dec_cp, phi_cp, incl_cp, psi_cp, **extra):
        lookup_nk, rholms_arr, ct_u_arr, ct_v_arr, ep_dict = uploaded
        pv = _PVec()
        pv.phi = ra_cp
        pv.theta = dec_cp
        pv.phiref = phi_cp
        pv.incl = incl_cp
        pv.psi = psi_cp
        pv.dist = self._cp.full(len(ra_cp), self._ref_dist_si, dtype=self._cp.float64)
        pv.radec = True
        pv.tref = self._tref
        pv.deltaT = self._deltaT
        kwargs: dict[str, Any] = {
            "Lmax": int(self._event_cfg["l_max"]),
            "array_output": True,
            "xpy": self._cp,
            "loglikelihood": self._distmarg_fn,
            "phase_marginalization": bool(self._phase_marginalization),
            "time_interp": str(self._event_cfg["time_interp"]),
        }
        if self._q_delta_t is not None:
            kwargs["q_deltaT"] = float(self._q_delta_t)
        if self._time_quadrature is not None and not extra.get("return_lnLt"):
            kwargs["time_quadrature"] = self._time_quadrature      # ln L(t) on the grid takes no integral
        kwargs.update(extra)
        return self._fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
            self._tvals_cp,
            pv,
            lookup_nk,
            rholms_arr,
            ct_u_arr,
            ct_v_arr,
            ep_dict,
            **kwargs,
        )

    def eval_noloop_tiled(self, pk: dict[str, Any], ra_cp, dec_cp, phi_cp, incl_cp, psi_cp):
        """Evaluate extrinsic arrays in tiles of ``B_tile``, uploading Q/U/V once per intrinsic point."""
        if self._fused is not None:
            return self._fused.eval_given(pk, ra_cp, dec_cp, phi_cp, incl_cp, psi_cp)
        uploaded = self._upload_packed_once(pk)
        n_tot = int(len(ra_cp))
        out = self._cp.empty(n_tot, dtype=self._cp.float64)
        for s0 in range(0, n_tot, self._b_tile):
            s1 = min(s0 + self._b_tile, n_tot)
            out[s0:s1] = self._eval_uploaded_tile(
                uploaded,
                ra_cp[s0:s1],
                dec_cp[s0:s1],
                phi_cp[s0:s1],
                incl_cp[s0:s1],
                psi_cp[s0:s1],
            )
        return out

    def _fit_sky_proposal_from_pilot(self, pilot_items: list[tuple[tuple[float, ...], dict[str, Any]]],
                                     progress=None) -> None:
        if self._R_net_cp is None or not pilot_items:
            return
        cp = self._cp
        valid_items = [(row, pk) for row, pk in pilot_items if "_error" not in pk]
        if not valid_items:
            return

        def eval_lnL(pk, d, seed=None):
            """The GPU part of the pilot: the likelihood of one point's draws (shared NumPy
            code in _sky_proposal.run_pilot draws them and fits).  With an angle proposal the
            orientations are drawn here too, from ``seed``."""
            ra_c, dec_c = _network_to_equatorial_cp(
                cp.arccos(cp.clip(cp.asarray(d["ct"], dtype=cp.float64), -1.0, 1.0)),
                cp.asarray(d["ph"], dtype=cp.float64),
                self._R_net_cp,
                self._gmst,
                cp,
            )
            if seed is not None:
                return self._fused.eval_oriented(pk, ra_c, dec_c, seed)[:2]
            return cp.asnumpy(
                self.eval_noloop_tiled(
                    pk,
                    ra_c,
                    dec_c,
                    cp.asarray(d["phi_orb"], dtype=cp.float64),
                    cp.asarray(d["incl"], dtype=cp.float64),
                    cp.asarray(d["psi"], dtype=cp.float64),
                )
            )

        prop, diag, _ = run_pilot(valid_items, eval_lnL, self._pilot, self._run_seed, self._R_net, self._gmst,
                                  progress=progress, direct=self._fused is not None,
                                  oriented=self._pilot_angles() is not None)
        self._pilot_diagnostics = diag
        print("[cupy-noloop] pilot %s" % json.dumps(diag, sort_keys=True), flush=True)
        if prop is None:
            return
        self._sky_prop = prop
        self._sky_cp_cache = None
        if self._sky_version is not None:
            self._sky_by_version[self._sky_version] = prop

        art_path = self._artifact_proposal_path()
        if art_path:
            write_json_if_absent(art_path, proposal_artifact(prop, self.fit_settings(), diag))
            if os.path.exists(art_path):
                self._sky_prop = load_proposal_file(art_path, self.fit_settings())
                if self._sky_version is not None:
                    self._sky_by_version[self._sky_version] = self._sky_prop

    def _get_sky_gpu_cache(self) -> dict[str, Any]:
        if self._sky_cp_cache is not None:
            return self._sky_cp_cache
        assert self._sky_prop is not None and self._sky_prop.is_fitted
        cp = self._cp
        prop = self._sky_prop
        m_r, s_r, m_g, s_g, j_g = prop.image_offsets()
        ring_w_cp = cp.asarray(prop.ring_w, dtype=cp.float64)
        gmm_w_cp = cp.asarray(prop.gmm_w, dtype=cp.float64)
        self._sky_cp_cache = {
            "w_prior": float(prop.w_prior),
            "w_ring": float(prop.w_ring),
            "w_gmm": float(prop.w_gmm),
            "phi_shift": float(prop.phi_shift),
            "ring_cdf": cp.cumsum(ring_w_cp),
            "log_ring_w": cp.log(cp.maximum(ring_w_cp, 1e-300)),
            "ring_mu": cp.asarray(prop.ring_mu, dtype=cp.float64),
            "ring_sd": cp.asarray(prop.ring_sd, dtype=cp.float64),
            "gmm_cdf": cp.cumsum(gmm_w_cp),
            "log_gmm_w": cp.log(cp.maximum(gmm_w_cp, 1e-300)),
            "gmm_mu": cp.asarray(prop.gmm_mu, dtype=cp.float64),
            "gmm_chol": cp.asarray(prop.gmm_chol, dtype=cp.float64),
            "gmm_inv": cp.asarray(prop.gmm_inv, dtype=cp.float64),
            "gmm_lnorm": cp.asarray(prop.gmm_lnorm, dtype=cp.float64),
            "m_r": cp.asarray(m_r, dtype=cp.float64),
            "s_r": cp.asarray(s_r, dtype=cp.float64),
            "m_g": cp.asarray(m_g, dtype=cp.float64),
            "s_g": cp.asarray(s_g, dtype=cp.float64),
            "j_g": cp.asarray(j_g, dtype=cp.float64),
        }
        return self._sky_cp_cache

    def _draw_2d_sky_tile_cp(self, n_cur: int, rng):
        cp = self._cp
        sc = self._get_sky_gpu_cache()
        w_p = sc["w_prior"]
        w_r = sc["w_ring"]
        w_g = sc["w_gmm"]

        u_s = rng.random(n_cur, dtype=cp.float64)
        ct_p = rng.uniform(-1.0, 1.0, n_cur, dtype=cp.float64)
        ph_p = rng.uniform(0.0, 2.0 * np.pi, n_cur, dtype=cp.float64)

        rc = cp.minimum(cp.searchsorted(sc["ring_cdf"], rng.random(n_cur, dtype=cp.float64), side="right"), len(sc["ring_mu"]) - 1)
        ct_r = _reflect_cos_cp(sc["ring_mu"][rc] + sc["ring_sd"][rc] * rng.standard_normal(n_cur, dtype=cp.float64), cp)
        ph_r = ph_p

        gc = cp.minimum(cp.searchsorted(sc["gmm_cdf"], rng.random(n_cur, dtype=cp.float64), side="right"), len(sc["gmm_mu"]) - 1)
        z2 = rng.standard_normal((n_cur, 2), dtype=cp.float64)
        raw_g = sc["gmm_mu"][gc] + cp.einsum("nij,nj->ni", sc["gmm_chol"][gc], z2)
        ct_g = _reflect_cos_cp(raw_g[:, 0], cp)
        ph_g = cp.mod(raw_g[:, 1], 2.0 * np.pi)

        is_p = u_s < w_p
        is_r = (u_s >= w_p) & (u_s < w_p + w_r)
        ct = cp.clip(cp.where(is_p, ct_p, cp.where(is_r, ct_r, ct_g)), -1.0, 1.0)
        ph_s = cp.where(is_p, ph_p, cp.where(is_r, ph_r, ph_g))

        # Exact reflected 1D ring density.
        c_img = sc["s_r"][None, :, None] * ct[None, None, :] + 2.0 * sc["m_r"][None, :, None]
        z_r = (c_img - sc["ring_mu"][:, None, None]) / sc["ring_sd"][:, None, None]
        lp_r_img = -0.5 * _LOG_2PI - cp.log(sc["ring_sd"][:, None, None]) - 0.5 * z_r * z_r
        lp_r = _cp_logsumexp(sc["log_ring_w"][:, None] + _cp_logsumexp(lp_r_img, 1, cp), 0, cp) - _LOG_2PI

        # Exact reflected+periodic 2D GMM density.
        cg = sc["s_g"][None, :, None, None] * ct[None, None, None, :] + 2.0 * sc["m_g"][None, :, None, None]
        dc = cg - sc["gmm_mu"][:, 0, None, None, None]
        dp = (ph_s[None, None, None, :] + 2.0 * np.pi * sc["j_g"][None, None, :, None]) - sc["gmm_mu"][:, 1, None, None, None]
        inv = sc["gmm_inv"]
        qf = (
            inv[:, 0, 0, None, None, None] * dc * dc
            + 2.0 * inv[:, 0, 1, None, None, None] * dc * dp
            + inv[:, 1, 1, None, None, None] * dp * dp
        )
        lp_g_img = sc["gmm_lnorm"][:, None, None, None] - 0.5 * qf
        lp_g_mj = _cp_logsumexp(_cp_logsumexp(lp_g_img, 2, cp), 1, cp)
        lp_g = _cp_logsumexp(sc["log_gmm_w"][:, None] + lp_g_mj, 0, cp)

        lp_terms = []
        if w_p > 0.0:
            lp_terms.append(cp.full(ct.shape, math.log(w_p) - _LOG_4PI, dtype=cp.float64))
        if w_r > 0.0:
            lp_terms.append(math.log(w_r) + lp_r)
        if w_g > 0.0:
            lp_terms.append(math.log(w_g) + lp_g)
        log_q = _cp_logsumexp(cp.stack(lp_terms, axis=0), 0, cp)
        lw_sky = -_LOG_4PI - log_q

        ph_n = cp.mod(ph_s + sc["phi_shift"], 2.0 * np.pi)
        ra_c, dec_c = _network_to_equatorial_cp(cp.arccos(ct), ph_n, self._R_net_cp, self._gmst, cp)

        incl_c = cp.arccos(rng.uniform(-1.0, 1.0, n_cur, dtype=cp.float64))
        phi_c = rng.uniform(0.0, 2.0 * np.pi, n_cur, dtype=cp.float64)
        psi_c = rng.uniform(0.0, np.pi, n_cur, dtype=cp.float64)
        return ra_c, dec_c, phi_c, incl_c, psi_c, lw_sky

    def _integrate_2d_sky_tiled(self, pk: dict[str, Any], key_seed: int, n_tot: int) -> tuple[float, float, float, float, int]:
        """(ln Z, sigma, n_eff, likelihood seconds, draws made).  Tiles come from one stream, so a
        row stopped at a target sigma is the row of n_max_samples = its draws, bit for bit."""
        cp = self._cp
        rng = cp.random.default_rng(int(key_seed))
        uploaded = self._upload_packed_once(pk)
        self._row_uploaded = uploaded if self._extr_rng is not None else None

        m_fin = -np.inf
        sw_fin = 0.0
        sw2_fin = 0.0
        t_like = 0.0
        self._require_2d_sky("_integrate_2d_sky_tiled")
        use_2d = True

        for s0 in range(0, n_tot, self._b_tile):
            n_cur = min(self._b_tile, n_tot - s0)
            if use_2d:
                ra_c, dec_c, phi_c, incl_c, psi_c, lw_sky = self._draw_2d_sky_tile_cp(n_cur, rng)
            else:
                ct = rng.uniform(-1.0, 1.0, n_cur, dtype=cp.float64)
                ra_c = rng.uniform(0.0, 2.0 * np.pi, n_cur, dtype=cp.float64)
                dec_c = cp.arcsin(ct)
                incl_c = cp.arccos(rng.uniform(-1.0, 1.0, n_cur, dtype=cp.float64))
                phi_c = rng.uniform(0.0, 2.0 * np.pi, n_cur, dtype=cp.float64)
                psi_c = rng.uniform(0.0, np.pi, n_cur, dtype=cp.float64)
                lw_sky = cp.zeros(n_cur, dtype=cp.float64)

            tl0 = time.monotonic()
            lnL_c = self._eval_uploaded_tile(uploaded, ra_c, dec_c, phi_c, incl_c, psi_c)
            cp.cuda.Stream.null.synchronize()
            t_like += time.monotonic() - tl0

            lw = lnL_c + lw_sky
            fin = cp.isfinite(lw)
            if not bool(cp.any(fin)):
                continue
            m_c = float(cp.max(cp.where(fin, lw, -cp.inf)))
            m_new = m_c if sw_fin == 0.0 else max(m_fin, m_c)
            sp = math.exp(m_fin - m_new) if sw_fin > 0.0 else 0.0
            wc = cp.where(fin, cp.exp(cp.where(fin, lw - m_new, -1000.0)), 0.0)
            if self._extr_rng is not None:
                self._extr_keep(sw_fin * sp, wc, (ra_c, dec_c, phi_c, incl_c, psi_c, lnL_c))
            sw_fin = sw_fin * sp + float(cp.sum(wc))
            sw2_fin = sw2_fin * (sp * sp) + float(cp.sum(wc * wc))
            m_fin = m_new
            if self._target_sigma is not None and self._target_min_draws <= s0 + n_cur < n_tot:
                met = target_sigma_met(sw_fin, sw2_fin, s0 + n_cur, self._target_sigma)[0]
                if not met and self._row_ref_raw is not None and self._target_depth is not None:
                    ln_now = m_fin + math.log(sw_fin / float(s0 + n_cur)) if sw_fin > 0.0 else -math.inf
                    met = self._row_ref_raw - ln_now > self._target_depth
                if met:
                    n_tot = s0 + n_cur
                    break

        if sw_fin <= 0.0:
            self._extr_slots = None
            return -float("inf"), float("inf"), 0.0, t_like, n_tot

        lnZ = m_fin + float(math.log(sw_fin / float(n_tot)))
        _, sigma, neff = target_sigma_met(sw_fin, sw2_fin, n_tot, None)
        return lnZ, sigma, neff, t_like, n_tot

    _EXTR_STREAM = _EXTR_STREAM
    _EXTR_NAMES = ("ra", "dec", "phiorb", "incl", "psi", "lnL_marg")

    @contextlib.contextmanager
    def _tile_terms_kept(self):
        """Within: each tile's kappa(t) and rho stay on the device for _extr_keep to take the kept
        draws' from, so they need no second likelihood call.  Only for the time rules that call the
        distance table once per tile; under the others the kept draws are evaluated again."""
        if self._time_quadrature not in (None, "simpson", "trapezoid"):
            yield
            return
        table = self._distmarg_fn

        def keep(kappa_sq, rho_sq):
            self._tile_terms = (kappa_sq, rho_sq)
            return table(kappa_sq, rho_sq)
        self._distmarg_fn = keep
        try:
            yield
        finally:
            self._distmarg_fn, self._tile_terms = table, None

    def _extr_keep(self, s_old: float, wc, arrays) -> None:
        """One tile of the reservoir of the row's draws (extrinsic.reservoir_step)."""
        take, idx = reservoir_step(self._extr_rng, int(self._extr_k), s_old, wc, self._cp)
        if idx is None:
            return
        if self._extr_slots is None:
            self._extr_slots = {k: np.full(int(self._extr_k), np.nan) for k in self._EXTR_NAMES}
        cols = [arr[idx][:, None] for arr in arrays]
        if self._tile_terms is not None:
            kappa, rho = self._tile_terms
            self._tile_terms = None
            cols += [rho[idx, :1], kappa[idx]]
        got = self._cp.concatenate(cols, axis=1)                    # one transfer for all of them
        got = got.get() if hasattr(got, "get") else np.asarray(got)
        n = len(self._EXTR_NAMES)
        for name, vals in zip(self._EXTR_NAMES, got.T):
            self._extr_slots[name][take] = vals
        if got.shape[1] > n:
            if "kappa" not in self._extr_slots:
                self._extr_slots.update(rho=np.empty(int(self._extr_k)), kappa=np.empty((int(self._extr_k), got.shape[1] - n - 1)))
            self._extr_slots["rho"][take], self._extr_slots["kappa"][take] = got[:, n], got[:, n + 1:]

    def _lnLt_terms(self, uploaded, slots: dict[str, np.ndarray]):
        """kappa(t) (shape (k, n_time)) and rho (shape (k,)) of the kept draws at the reference
        distance, on the row integral's time grid: the two terms of ln L(t, D) =
        kappa(t) x - rho x^2 / 2, x = d_ref / D.  Returned as NumPy arrays."""
        cp = self._cp
        if self._fused is not None:
            kappa, rho = self._fused.kappa_rho(uploaded, [slots])
            return tuple(np.asarray(a.get() if hasattr(a, "get") else a) for a in (self._tvals_cp, kappa, rho))
        got: dict[str, Any] = {}

        def capture(kappa_sq, rho_sq):
            got["kappa"], got["rho"] = cp.array(kappa_sq), cp.array(rho_sq[:, 0])
            return kappa_sq

        self._eval_uploaded_tile(
            uploaded, *(cp.asarray(slots[n], dtype=cp.float64) for n in ("ra", "dec", "phiorb", "incl", "psi")),
            loglikelihood=capture, return_lnLt=True)
        as_np = (lambda a: a.get()) if hasattr(got["kappa"], "get") else np.asarray
        tv = self._tvals_cp
        return as_np(tv) if hasattr(tv, "get") else np.asarray(tv), as_np(got["kappa"]), as_np(got["rho"])

    def _extrinsic_draws(self, uploaded) -> dict[str, list] | None:
        """Time and distance of each kept draw from their conditional posterior: t from the
        distance-marginalized ln L(t), with kappa(t) reconstructed between the row's time-grid
        knots from its band limit (extrinsic.draw_time), then D given kappa(t), rho."""
        t0 = time.monotonic()
        slots, rng = self._extr_slots, self._extr_rng
        if slots is None or not np.all(np.isfinite(slots["ra"])):
            return None
        if self._extr_batched:
            terms = (slots["kappa"], slots["rho"]) if "kappa" in slots else self._lnLt_terms(uploaded, slots)[1:]
            return dict(self._extrinsic_draws_rows([slots], [rng], *terms)[0], t_s=float(time.monotonic() - t0))
        tvals, kappa, rho = self._lnLt_terms(uploaded, slots)
        t_draw, k_at = draw_time(tvals, kappa, rho, self._distmarg_np, rng)
        d_ref = float(self._fl.distMpcRef)
        dist, lni = draw_distance(k_at, rho, float(self._event_cfg["d_min"]), float(self._event_cfg["d_max"]),
                                  d_ref, self._ln_dprior, rng)
        lut = np.asarray(self._distmarg_np(k_at, rho), dtype=float)
        return self._extrinsic_record(slots, t_draw, k_at, rho, dist, lni, lut, d_ref, time.monotonic() - t0)

    def _extrinsic_draws_rows(self, slots_by_row, rngs, kappa, rho) -> list[dict[str, list] | None]:
        """_extrinsic_draws of several rows at once (extrinsic_method "batched"): one record per row,
        None where the row kept no draws.  ``slots_by_row[r]`` holds row r's k kept draws and
        ``rngs[r]`` its own generator, as reservoir_step left it.  ``kappa`` (rows * k, n_time) and
        ``rho`` (rows * k,) are those draws' terms at the reference distance on the backend's time
        grid, rows in turn, on the device or the host.  A row's draws do not depend on the others."""
        t0 = time.monotonic()
        k = int(self._extr_k)
        as_np = lambda a: np.asarray(a.get() if hasattr(a, "get") else a, dtype=float)
        if self._extr_host is None:
            tv = as_np(self._tvals_cp)
            self._extr_host = (float(tv[0]), float(tv[1] - tv[0]), _build_distmarg_cupy(
                self._extr_lut, self._event_cfg, float(self._fl.distMpcRef), np))
        t_grid0, dt, table = self._extr_host
        rows = [r for r, sl in enumerate(slots_by_row) if sl is not None and np.all(np.isfinite(sl["ra"]))]
        out: list[dict[str, list] | None] = [None] * len(slots_by_row)
        if not rows:
            return out
        kappa, rho = as_np(kappa), as_np(rho)
        if len(rows) < len(slots_by_row):
            pick = np.concatenate([np.arange(r * k, (r + 1) * k) for r in rows])
            kappa, rho = kappa[pick], rho[pick]
        u_t, u_d = (np.concatenate(u) for u in zip(*((rngs[r].random((k, 2)), rngs[r].random((k, 2))) for r in rows)))
        d_ref = float(self._fl.distMpcRef)
        t_draw, k_at = extrinsic_batch.draw_time(t_grid0, dt, kappa, rho, table, u_t)
        dist, lni = extrinsic_batch.draw_distance(k_at, rho, float(self._event_cfg["d_min"]),
                                                  float(self._event_cfg["d_max"]), d_ref, self._ln_dprior, u_d)
        t_s = (time.monotonic() - t0) / len(rows)
        lut = np.asarray(table(k_at, rho), dtype=float)
        for j, r in enumerate(rows):
            s = slice(j * k, (j + 1) * k)
            out[r] = self._extrinsic_record(slots_by_row[r], t_draw[s], k_at[s], rho[s], dist[s], lni[s], lut[s], d_ref, t_s)
        return out

    def _extrinsic_record(self, slots, t_draw, k_at, rho, dist, lni, lut, d_ref: float, t_s: float) -> dict[str, list]:
        """The sidecar fields of one row's kept draws."""
        x = d_ref / dist
        out = {k: [float(v) for v in slots[k]] for k in ("ra", "dec", "phiorb", "incl", "psi")}
        out.update(tgeo=[float(v) for v in t_draw], dist=[float(v) for v in dist],
                   lnL_draw=[float(v) for v in k_at * x - 0.5 * rho * x * x],
                   dist_check=float(np.max(np.abs(lni - lut))), t_s=float(t_s))
        return out

    def _distmarg_np(self, kappa, rho):
        """The backend's distance-marginalized ln L at NumPy arrays (on the GPU and back)."""
        cp = self._cp
        val = self._distmarg_fn(cp.asarray(kappa, dtype=cp.float64), cp.asarray(np.ascontiguousarray(rho), dtype=cp.float64))
        return val.get() if hasattr(val, "get") else np.asarray(val)

    def _keeps_extrinsic(self, version: int) -> bool:
        """Draws are kept for rows of frozen versions: the proposal artifact of ``version`` says
        kind "frozen".  Read once per version."""
        if self._extr_k is None or not self._run_dir:
            return False
        if version not in self._extr_kinds:
            import glob as _glob
            arts = sorted(_glob.glob(os.path.join(str(self._run_dir), "artifacts", "proposal-v%02d-*.json" % int(version))))
            self._extr_kinds[version] = bool(arts) and json.load(open(arts[0])).get("kind") == "frozen"
        return self._extr_kinds[version]

    def _integrate_av_tiled(self, pk: dict[str, Any], key_seed: int, n_tot: int) -> tuple[float, float, float, float]:
        cp = self._cp
        assert self._mcsampler_av is not None and self._seed_everything is not None
        self._seed_everything(int(key_seed) & 0xFFFFFFFF, verbose=False)

        sampler = self._mcsampler_av.MCSampler()
        adaptive = not bool(self._event_cfg.get("no_adapt", False))

        def _const_pdf(c: float):
            return lambda x, _c=c: cp.full(x.shape, _c, dtype=cp.float64) if hasattr(x, "shape") else float(_c)

        sampler.add_parameter(
            "right_ascension",
            pdf=_const_pdf(1.0 / (2.0 * np.pi)),
            cdf_inv=None,
            left_limit=0.0,
            right_limit=2.0 * np.pi,
            prior_pdf=_const_pdf(1.0 / (2.0 * np.pi)),
            adaptive_sampling=adaptive,
        )
        sampler.add_parameter(
            "declination",
            pdf=_const_pdf(0.5),
            cdf_inv=None,
            left_limit=-1.0,
            right_limit=1.0,
            prior_pdf=_const_pdf(0.5),
            adaptive_sampling=adaptive,
        )
        sampler.add_parameter(
            "phi_orb",
            pdf=_const_pdf(1.0 / (2.0 * np.pi)),
            cdf_inv=None,
            left_limit=0.0,
            right_limit=2.0 * np.pi,
            prior_pdf=_const_pdf(1.0 / (2.0 * np.pi)),
            adaptive_sampling=adaptive,
        )
        sampler.add_parameter(
            "inclination",
            pdf=_const_pdf(0.5),
            cdf_inv=None,
            left_limit=-1.0,
            right_limit=1.0,
            prior_pdf=_const_pdf(0.5),
            adaptive_sampling=adaptive,
        )
        sampler.add_parameter(
            "psi",
            pdf=_const_pdf(1.0 / np.pi),
            cdf_inv=None,
            left_limit=0.0,
            right_limit=np.pi,
            prior_pdf=_const_pdf(1.0 / np.pi),
            adaptive_sampling=adaptive,
        )

        uploaded = self._upload_packed_once(pk)
        offset = float(self._event_cfg["manual_logarithm_offset"])
        t_like_acc = [0.0]

        def like_fn(right_ascension, declination, phi_orb, inclination, psi):
            ra_c = cp.asarray(right_ascension, dtype=cp.float64)
            dec_c = cp.arcsin(cp.clip(cp.asarray(declination, dtype=cp.float64), -1.0, 1.0))
            phi_c = cp.asarray(phi_orb, dtype=cp.float64)
            incl_c = cp.arccos(cp.clip(cp.asarray(inclination, dtype=cp.float64), -1.0, 1.0))
            psi_c = cp.asarray(psi, dtype=cp.float64)
            n_ext = int(len(ra_c))
            out = cp.empty(n_ext, dtype=cp.float64)
            tl0 = time.monotonic()
            for s0 in range(0, n_ext, self._b_tile):
                s1 = min(s0 + self._b_tile, n_ext)
                out[s0:s1] = self._eval_uploaded_tile(
                    uploaded, ra_c[s0:s1], dec_c[s0:s1], phi_c[s0:s1], incl_c[s0:s1], psi_c[s0:s1]
                )
            cp.cuda.Stream.null.synchronize()
            t_like_acc[0] += time.monotonic() - tl0
            return out - offset

        n_chunk = min(int(self._event_cfg["n_chunk"]), n_tot)
        res = sampler.integrate_log(
            like_fn,
            "right_ascension",
            "declination",
            "phi_orb",
            "inclination",
            "psi",
            xpy=cp,
            n=n_chunk,
            nmax=n_tot,
            neff=float("inf"),
            tempering_exp=float(self._event_cfg["adapt_weight_exponent"]),
            enforce_bounds=True,
        )
        lnZ_offset = float(res[0])
        sigma = float(np.exp(float(res[1]) / 2.0 - lnZ_offset)) if np.isfinite(res[1]) and np.isfinite(lnZ_offset) else float("nan")
        neff = float(res[2])
        # AV already subtracted manual_logarithm_offset inside like_fn -> add back so caller subtracts consistently.
        return lnZ_offset + offset, sigma, neff, t_like_acc[0]

    @staticmethod
    def _parse_lease_rows_and_header(lease_meta: dict[str, Any]) -> tuple[list[tuple[float, ...]], str | None]:
        """Rows and header of the lease file ``lease_meta["lease"]`` (shared reader in base.py)."""
        rows, header_lines = lease_rows_from_meta(lease_meta)
        return rows, ("\n".join(header_lines) if header_lines else None)

    def prepare_lease(self, lease_meta: dict) -> None:
        if self._pool is None or self._event_cfg is None:
            raise RuntimeError("CupyNoLoop2DSkyBackend.initialize() must be called before prepare_lease()")
        self._cancel_requested = False
        self._pilot_cache.clear()
        self._row_idx_queue.clear()

        rows, header_str = self._parse_lease_rows_and_header(lease_meta or {})
        meta_hdr = parse_lease_header(header_str)
        self._lease_overrides = {
            k: meta_hdr[k]
            for k in ("approx", "ampO", "phaseO", "taper")
            if k in meta_hdr
        }
        grid_cols = parse_lease_columns(header_str)
        if grid_cols is not None:
            self._lease_overrides["grid_columns"] = grid_cols

        if not rows:
            self._pool.cancel_lease()
            return

        per_row = {}
        if self._hetero_refs is not None:
            over = [self._reference_override(int(v))
                    for v in lease_meta.get("versions") or [lease_meta["version"]] * len(rows)]
            self._row_overrides, self._routes = dict(zip(rows, over)), {}
            per_row = {"row_overrides": over}
        self._pool.start_lease(rows, lease_overrides=self._lease_overrides, **per_row)
        for idx, row in enumerate(rows):
            self._row_idx_queue.setdefault(row, deque()).append(idx)
        if self._fused is not None:
            self._fused.set_lease(rows, lease_meta)

        n_lead = len(rows)
        if self._sky_refit == "version":
            # The pilot runs on the lease's leading rows of its first key's version; a key of an
            # older version (a deferred one goes last) uses that version's proposal.
            vers = list(lease_meta.get("versions") or [lease_meta.get("version")] * len(rows))
            v0 = int(vers[0])
            n_lead = next((j for j, v in enumerate(vers) if int(v) != v0), len(vers))
            self._sky_version = None
            self._select_sky_version(v0)
        self._load_frozen_sky_proposal_if_present()
        if self._sky_version is not None and self._sky_prop is not None:
            self._sky_by_version[self._sky_version] = self._sky_prop
        if (
            self._sky_proposal_mode == "network-2d"
            and self._R_net_cp is not None
            and (self._sky_prop is None or not self._sky_prop.is_fitted)
        ):
            self._fit_or_wait_for_pilot(rows, n_lead, lease_meta)
        if self._sky_proposal_mode == "network-2d" and not self._cancel_requested:
            self._require_2d_sky("prepare_lease")

    def _fit_or_wait_for_pilot(self, rows, n_lead: int, lease_meta: dict) -> None:
        """The proposal this lease needs and no file holds yet: fitted here, or by another engine of
        this host that already works on it (_sky_proposal.PilotClaim)."""
        art = self._artifact_proposal_path()
        claim = PilotClaim(art) if art else None
        try:
            if claim is not None and not claim.take():
                claim.wait(lambda: self._cancel_requested)
            if art and os.path.exists(art):              # also one finished just before this engine's claim
                self._load_frozen_sky_proposal_if_present()
                if self._sky_version is not None:
                    self._sky_by_version[self._sky_version] = self._sky_prop
                return
            if self._cancel_requested:
                return
            progress = claim.progress if claim is not None else None
            pilot_items = self._pilot_items(rows, n_lead, lease_meta, progress)
            if not self._cancel_requested:
                self._fit_sky_proposal_from_pilot(pilot_items, progress)
        finally:
            if claim is not None:
                claim.release()

    def _reference_override(self, version: int) -> dict[str, Any]:
        """The precompute's reference point(s) for rows of ``version`` (heterodyne / heterodyne-modes
        in per-version mode), read once per version from the run's shards; {} for a fixed reference."""
        if self._hetero_refs is None:
            return {}
        pre = getattr(self, "_hetero_precompute", None) or "heterodyne-modes"
        if pre == "heterodyne":
            from RIFT.ledger.backends import hetero_precompute as mod
            fallback_name = "stock"
        else:
            from RIFT.ledger.backends import hetero_modes_precompute as mod
            fallback_name = "lean"
        if self._hetero_n_refs > 1:
            if version not in self._hetero_refs:
                refs, scales = (mod.version_references(str(self._run_dir), version, self._hetero_n_refs, return_scales=True)
                                if self._run_dir else ([], None))
                self._hetero_refs[version] = (refs, scales) if refs else None
                print("[%s] version %d: %s" % (
                    pre, version, f"no reference, {fallback_name} precompute" if not refs else
                    "bank of %d reference(s) %s" % (len(refs), [k for k, _ in refs])), flush=True)
            entry = self._hetero_refs[version]
            if entry is None:
                return {"hetero_ref_row": None, "hetero_ref_rows": None}
            refs, scales = entry
            return {"hetero_ref_row": refs[0][1], "hetero_ref_rows": [pt for _, pt in refs],
                    "hetero_ref_scales": None if scales is None else list(scales),
                    "hetero_n_refs": int(self._hetero_n_refs)}
        if version not in self._hetero_refs:
            ref = mod.version_reference(str(self._run_dir), version) if self._run_dir else None
            self._hetero_refs[version] = ref
            print("[%s] version %d: %s" % (pre, version, f"no reference, {fallback_name} precompute" if ref is None else
                                           "reference row %s at %s" % ref), flush=True)
        ref = self._hetero_refs[version]
        return {"hetero_ref_row": None if ref is None else ref[1]}

    def _pilot_items(self, rows, n_lead: int, lease_meta: dict, progress=None) -> list[tuple[tuple[float, ...], dict[str, Any]]]:
        """The pilot's points: the first keys of the pilot version's plan (see
        _sky_proposal.plan_pilot_rows), so every worker of a run fits the same proposal."""
        plan_rows: list[tuple[float, ...]] = []
        over = dict(self._lease_overrides)
        if self._run_dir:
            vers = list(lease_meta.get("versions") or [lease_meta.get("version")])
            if vers and vers[0] is not None:
                pv = pilot_version(str(self._run_dir), self._sky_refit, int(vers[0]))
                plan_rows = plan_pilot_rows(str(self._run_dir), pv, self._pilot["pilot_points"])
                over.update(self._reference_override(pv))

        def take(idx):
            packed_i, t_pre_i = self._finish_packed(self._pool.get_row(idx))
            self._row_idx_queue[tuple(rows[idx])].popleft()
            self._pilot_cache.setdefault(tuple(rows[idx]), deque()).append((packed_i, t_pre_i))
            return packed_i

        ahead: dict[tuple[float, ...], Any] = {}

        def precompute(r):                                       # all of them at the first call, one worker each
            if not ahead:
                ahead.update({p: self._pool.submit_one(p, over) for p in plan_rows})
            return self._finish_packed(ahead[r].result())[0]

        return pilot_items_for_lease(rows, n_lead, plan_rows, self._pilot["pilot_points"], take, precompute,
                                     lambda: self._cancel_requested, progress)

    def _sky_2d_ready(self) -> bool:
        return self._sky_prop is not None and self._sky_prop.is_fitted and self._R_net_cp is not None

    def _require_2d_sky(self, where: str) -> None:
        """Fail closed: under sky_proposal network-2d no row may be integrated with an isotropic sky."""
        if not self._sky_2d_ready():
            raise RuntimeError(
                f"CupyNoLoop2DSkyBackend.{where}: sky_proposal network-2d was requested but no 2D sky "
                f"proposal was fitted or loaded (network frame "
                f"{'present' if self._R_net_cp is not None else 'absent'}, artifact "
                f"{self._artifact_proposal_path()!r}) (fail-closed)"
            )

    def _finish_packed(self, result):
        """A pool result with the GPU's half of the precompute done, if the run has one."""
        return result if self._device_rows is None else self._device_rows.finish(result)

    def _fetch_packed(self, point_row: Sequence[float]) -> tuple[dict[str, Any], float]:
        row_key = tuple(float(x) for x in point_row)
        cached_q = self._pilot_cache.get(row_key)
        idx_q = self._row_idx_queue.get(row_key)
        if cached_q:
            out = cached_q.popleft()
        elif idx_q:
            out = self._finish_packed(self._pool.get_row(idx_q.popleft()))
        else:
            over = dict(self._lease_overrides, **self._row_overrides.get(row_key, {}))
            out = self._finish_packed(self._pool.precompute_one(row_key, lease_overrides=over))
        if "_route" in out[0]:
            self._routes.setdefault(row_key, deque()).append((out[0]["_route"], out[0].get("_hetero_ref_idx")))
        return out

    def _pop_route(self, row_key: tuple[float, ...]) -> tuple[str | None, int | None]:
        route_q = self._routes.get(row_key)
        if route_q:
            return route_q.popleft()
        return None, None

    def integrate_point(
        self,
        point_row: list[float],
        key: tuple[int, int, int],
        key_seed: int,
        n_max_samples: int,
    ) -> dict:
        if self._pool is None or self._event_cfg is None or self._cp is None:
            raise RuntimeError("CupyNoLoop2DSkyBackend.initialize() must be called before integrate_point()")
        n_tot = int(n_max_samples)
        if n_tot <= 0:
            raise ValueError(f"n_max_samples must be positive, got {n_max_samples}")
        if self._cancel_requested:
            return _failed_row(point_row, n_tot, err="cancelled")

        if self._sky_proposal_mode == "network-2d":
            self._select_sky_version(int(key[0]))
            self._require_2d_sky("integrate_point")
        row_key = tuple(float(x) for x in point_row)
        packed, t_pre = ({}, 0.0) if self._fused is not None else self._fetch_packed(point_row)
        if "_error" in packed:
            return _failed_row(point_row, n_tot, t_pre=t_pre, err=str(packed["_error"]))

        t0 = time.monotonic()
        extr = None
        ring_info = None
        if self._sky_proposal_mode == "ring-bank":
            from ._ring_bank import integrate, j_frame

            try:
                frame = None
                if self._meta.get("ring_frame", "L") == "J":
                    frame = j_frame(point_row, self._event_cfg["reference_freq"])
                log_integral, neff_val, t_like, ring_info = integrate(self, packed, key_seed, n_tot, frame)
            except ValueError as exc:
                self._pop_route(row_key)
                return _failed_row(point_row, n_tot, t_pre=t_pre, t_int=time.monotonic() - t0, err=str(exc))
            sigma_val = math.sqrt(max(0.0, 1.0 / neff_val - 1.0 / n_tot))
        elif self._sky_proposal_mode == "none":
            lnZ_raw, sigma_val, neff_val, t_like = self._integrate_av_tiled(packed, key_seed, n_tot)
        else:
            ref = self._target_reference(int(key[0]))
            self._row_ref_raw = None if ref is None else ref + float(self._event_cfg["manual_logarithm_offset"])
            if ref is None and self._target_unref_floor and self._depth_rule_on():
                # No reference: the row is the fixed row cut at the first tile end past the floor.
                n_tot = min(n_tot, floor_ntotal(self._target_min_draws, self._b_tile))
            keep = self._keeps_extrinsic(int(key[0]))
            self._extr_slots = None
            self._extr_rng = np.random.default_rng([int(key_seed), _EXTR_STREAM]) if keep else None
            try:
                kept = keep and self._extr_batched and self._fused is None     # fused_row hands over its own
                with self._tile_terms_kept() if kept else contextlib.nullcontext():
                    if self._fused is not None:
                        lnZ_raw, sigma_val, neff_val, t_like, n_tot, t_pre, err = fused_row.integrate_row(
                            self, key, point_row, key_seed, n_tot, target_sigma_met)
                        if err is not None:
                            self._pop_route(row_key)
                            return _failed_row(point_row, n_tot, t_pre=t_pre, err=err)
                    else:
                        lnZ_raw, sigma_val, neff_val, t_like, n_tot = self._integrate_2d_sky_tiled(packed, key_seed, n_tot)
                if keep:
                    try:
                        extr = self._row_extr or self._extrinsic_draws(self._row_uploaded)
                    except Exception as exc:        # the row stands; its draws are recorded as failed
                        extr = {"error": "%s: %s" % (type(exc).__name__, exc)}
            finally:
                self._extr_rng, self._row_uploaded, self._row_extr = None, None, None
        self._cp.cuda.Stream.null.synchronize()
        t_int = float(time.monotonic() - t0)
        if self._fused is not None:                 # the clock above also holds the wait for precompute
            t_int = float(t_like + ((extr or {}).get("t_s") or 0.0))

        route, ref_idx = self._pop_route(row_key)
        lnZ_val = (log_integral if ring_info is not None else
                   float(lnZ_raw) - float(self._event_cfg["manual_logarithm_offset"]))
        if not (np.isfinite(lnZ_val) and np.isfinite(sigma_val) and np.isfinite(neff_val)):
            return _failed_row(point_row, n_tot, t_pre=t_pre, t_int=t_int, t_like=t_like, err="non-finite integral result")

        out = {
            "status": "OK",
            "lnL": lnZ_val,
            "sigma": float(sigma_val),
            "effsamp": float(neff_val),
            "ntotal": n_tot,
            "point": [float(x) for x in point_row],
            "sky": getattr(self._sky_prop, "source_sha16", None) if self._sky_proposal_mode == "network-2d" else None,
            "target_ref": (
                self._version_reference(int(key[0]))
                if (self._sky_proposal_mode == "network-2d" and self._uses_version_ref())
                else None
            ),
            "t_pre": float(t_pre),
            "t_int": t_int,
            "t_like": float(t_like),
        }
        if ring_info is not None:
            out["ring_bank"] = ring_info
        if route is not None:
            out["precompute"] = route
            ref = (self._hetero_refs or {}).get(int(key[0]))
            if ref is not None:
                if self._hetero_n_refs > 1:
                    refs = ref[0]
                    chosen = refs[ref_idx] if (ref_idx is not None and 0 <= ref_idx < len(refs)) else refs[0]
                    out["hetero_ref"] = list(chosen[0])
                else:
                    out["hetero_ref"] = list(ref[0])
        if extr is not None:
            out["extrinsic"] = dict(extr, tref=float(self._tref))
        if getattr(self._fused, "_joint_azimuth", None):
            phi = self._row_azimuth["azimuth"]
            out.update(azimuth=phi, azimuths_occupied=self._row_azimuth["occupied"],
                       turned=turn_grid(point_row, phi)[0, (2, 3, 5, 6)].tolist())
        return out

    def _depth_rule_on(self) -> bool:
        return self._target_sigma is not None and self._target_depth is not None and bool(self._run_dir)

    def _uses_version_ref(self) -> bool:
        # Record the same reference used by fused_row._row_prune_floor, even
        # when the independent target-depth rule is disabled.
        return self._depth_rule_on() or (
            getattr(self._fused, "_prune_nats", None) is not None and bool(self._run_dir)
        )

    def _version_reference(self, version: int) -> float | None:
        """Largest OK ln L of earlier versions in ``_run_dir`` (None if no run_dir or no earlier
        OK rows), cached once per version from the run's shards (target_reference)."""
        if not self._run_dir:
            return None
        if version not in self._target_refs:
            self._target_refs[version] = target_reference(str(self._run_dir), version)
        return self._target_refs[version]

    def _target_reference(self, version: int) -> float | None:
        """The depth rule's reference for rows of ``version`` (None: no depth rule, or no OK rows
        before ``version``), read once per version from the run's shards (target_reference)."""
        if not self._depth_rule_on():
            return None
        return self._version_reference(version)

    def notify_cancel(self) -> None:
        self._cancel_requested = True

    def on_cancel(self) -> None:
        self._cancel_requested = True
        self._pilot_cache.clear()
        self._row_idx_queue.clear()
        if self._fused is not None:
            self._fused.drop_lease()
        if self._pool is not None:
            self._pool.cancel_lease()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pilot_cache.clear()
        self._row_idx_queue.clear()
        if self._pool is not None:
            self._pool.close()
            self._pool = None
        if self._cp is not None:
            try:
                self._cp.get_default_memory_pool().free_all_blocks()
            except Exception:
                pass
        self._sky_cp_cache = None
        self._distmarg_fn = None
        self._tvals_cp = None

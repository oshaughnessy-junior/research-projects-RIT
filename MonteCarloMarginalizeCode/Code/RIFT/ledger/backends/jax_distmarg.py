"""Pure-JAX GPU-resident 5D + 2D-network-sky distance-marginalized backend.  EXPERIMENTAL.

Measured on GW150914 (one A100, 2026-12-05): the sinc kernel takes 0.45 s per row at 65536
draws against 0.19 s for the CuPy backend (cupy-noloop-2dsky), and cubic time interpolation
at pregrid factor 1 reads low by a constant 0.35 nat (prototype measurement), so that setting
is refused.  Use cupy-noloop-2dsky for production rows.
"""

from __future__ import annotations

from collections import deque
import copy
import json
import math
import os
import re
import sys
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
    build_network_frame,
    pilot_settings,
    proposal_artifact,
    proposal_from_artifact,
    run_pilot,
    run_seed_from_meta,
    pilot_items_for_lease,
    pilot_version,
    plan_pilot_rows,
    write_json_if_absent,
)
from RIFT.ledger.backends.base import ResidentBackend, block_gpu_stacks, lease_rows_from_meta

_LOG_2PI = float(math.log(2.0 * math.pi))
_LOG_4PI = float(math.log(4.0 * math.pi))

EXPERIMENTAL_NOTE = (
    "jax-distmarg-2dsky is EXPERIMENTAL: its sinc kernel is slower than cupy-noloop-2dsky "
    "(0.45 s against 0.19 s per row at 65536 draws, GW150914, one A100), and cubic time "
    "interpolation at pregrid factor 1 reads low by 0.35 nat (refused)")


# XLA autotuning: with the default autotune level the pilot kernel's compile hung (killed after
# 160 s) on the 359-node log-uniform distance grid; with --xla_gpu_autotune_level=0 it compiled
# in 1.4 s (diag2, 2026-12-05).  The level can change which GPU kernels XLA picks, so it is an
# engine setting: bin/rift-run records it in engine.json at the first start (the level XLA_FLAGS
# sets there, else 0), and the worker applies it before it imports jax.
XLA_AUTOTUNE_DEFAULT = 0
_XLA_AUTOTUNE_RE = re.compile(r"--xla_gpu_autotune_level=(\S*)")


def xla_autotune_level_in(flags: str | None) -> int | None:
    """The ``--xla_gpu_autotune_level`` an XLA_FLAGS string sets (the last one wins), or None."""
    found = _XLA_AUTOTUNE_RE.findall(flags or "")
    if not found:
        return None
    try:
        return int(found[-1])
    except ValueError:
        raise ValueError(f"XLA_FLAGS sets --xla_gpu_autotune_level={found[-1]!r}, not an integer (fail-closed)") from None


def xla_autotune_setting(environ=None) -> int:
    """The level to record at a run's first start: the one XLA_FLAGS sets, else the default."""
    env = os.environ if environ is None else environ
    level = xla_autotune_level_in(env.get("XLA_FLAGS"))
    return XLA_AUTOTUNE_DEFAULT if level is None else level


def apply_xla_autotune(meta: dict[str, Any] | None, environ=None) -> dict[str, Any]:
    """Make XLA_FLAGS in ``environ`` set the run's autotune level; call before ``import jax``.

    The run's level is ``meta["xla_gpu_autotune_level"]`` (engine.json), else the default.  An
    XLA_FLAGS without a level gets ``--xla_gpu_autotune_level=<run's level>`` appended.  One that
    sets the run's level is left as it is; one that sets another level fails closed when the
    run records a level, and is kept and recorded when it does not (direct use)."""
    env = os.environ if environ is None else environ
    rec = (meta or {}).get("xla_gpu_autotune_level")
    rec = None if rec is None else int(rec)
    flags = env.get("XLA_FLAGS", "")
    have = xla_autotune_level_in(flags)
    if have is None:
        level = XLA_AUTOTUNE_DEFAULT if rec is None else rec
        env["XLA_FLAGS"] = (flags + " " if flags.strip() else "") + f"--xla_gpu_autotune_level={level}"
        source = "set by the backend"
    elif rec is not None and have != rec:
        raise RuntimeError(
            f"XLA_FLAGS sets --xla_gpu_autotune_level={have} but this run's engine.json records "
            f"xla_gpu_autotune_level={rec}; unset it or use the recorded level (fail-closed)")
    else:
        level = have
        source = "XLA_FLAGS"
    return {"xla_gpu_autotune_level": int(level), "source": source, "XLA_FLAGS": env["XLA_FLAGS"]}


def _load_distmarg_npz_metadata(path: str | None) -> dict[str, Any]:
    if not path:
        return {}
    if not os.path.exists(path):
        return {}
    with np.load(path, allow_pickle=False) as npz:
        out: dict[str, Any] = {}
        if "phase_marginalization" in npz:
            out["phase_marginalization"] = bool(np.asarray(npz["phase_marginalization"]).item())
        return out


# ILE ``--d-prior`` values this backend reproduces, after the canonicalization of
# RIFT.likelihood.jax_ile.distance_prior.canonical_distance_prior (lower case; the
# d^2 aliases map to "euclidean").  ILE's default spelling is "Euclidean", which
# jax_ile.core.make_distance_grid rejects unless canonicalized.  "uniform" is left
# out: core accepts it but ILE has no uniform distance prior.  Kept as literals so
# validation needs no jax import (the jax_ile package imports jax).
_DISTANCE_PRIOR_ALIASES = {"euclidean": "euclidean", "volumetric": "euclidean"}
SUPPORTED_DISTANCE_PRIORS = ("euclidean", "cosmo", "cosmo_sourceframe", "pseudo_cosmo")


def canonical_jax_distance_prior(d_prior: Any) -> str:
    """Map an ILE ``--d-prior`` value to the name jax_ile.core accepts; fail closed otherwise."""
    key = str(d_prior or "euclidean").strip().lower()
    key = _DISTANCE_PRIOR_ALIASES.get(key, key)
    if key not in SUPPORTED_DISTANCE_PRIORS:
        raise ValueError(
            f"JaxDistMarg2DSkyBackend does not support --d-prior {d_prior!r} "
            f"(supported: Euclidean, {', '.join(SUPPORTED_DISTANCE_PRIORS[1:])}) (fail-closed)"
        )
    return key


# Distance quadrature of the fused kernel (fused_log_likelihood_distmarg integrates over
# the (x_grid, log_w_grid) nodes it is given).  Settings are engine.json keys, so they are
# part of the engine identity; bin/rift-run writes all four at the first start.
#   loguniform: jax_ile.core.make_distance_grid_loguniform, uniform in ln d with spacing
#               c(tol)/rho_max, so every interior per-sample peak with matched SNR up to
#               rho_max is resolved to ~tol nats (DESIGN_jax_distance_quadrature.md).  The
#               default rho_max = 100 covers typical events; raise dist_rho_max for louder.
#   uniform:    jax_ile.core.make_distance_grid, dist_n_grid nodes uniform in d (the
#               prototype's grid; 256 nodes is ~1 nat wrong per sample at SNR 80).
DIST_GRID_KINDS = ("loguniform", "uniform")


def core_dist_grid_tol_default() -> float:
    """``jax_ile.core.DIST_GRID_TOL_DEFAULT``, read from core.py's source.  Importing core
    imports jax, which this module must not do at import or validation time."""
    import ast

    path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "likelihood", "jax_ile", "core.py")
    with open(path, "r", encoding="utf-8") as fh:
        tree = ast.parse(fh.read(), filename=path)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "DIST_GRID_TOL_DEFAULT" for t in node.targets):
            return float(ast.literal_eval(node.value))
    raise RuntimeError(f"DIST_GRID_TOL_DEFAULT not found in {path}")


# dist_rho_max = 100: the typical case (project lead, 2026-12-05: most events have SNR < 100,
# with a setting to recover accuracy for louder ones).  dist_grid_tol: the core's default.
DIST_GRID_DEFAULTS = {"dist_grid": "loguniform", "dist_rho_max": 100.0, "dist_grid_tol": None, "dist_n_grid": 256}


def distance_grid_settings(meta: dict[str, Any] | None) -> dict[str, Any]:
    """The backend's distance-quadrature settings from run metadata, validated (fail closed)."""
    meta = meta or {}
    get = lambda k: meta.get(k) if meta.get(k) is not None else DIST_GRID_DEFAULTS[k]  # noqa: E731
    kind = str(get("dist_grid")).strip().lower()
    if kind not in DIST_GRID_KINDS:
        raise ValueError(f"dist_grid must be one of {DIST_GRID_KINDS}, got {meta.get('dist_grid')!r} (fail-closed)")
    tol_raw = meta.get("dist_grid_tol")
    tol = core_dist_grid_tol_default() if tol_raw is None else float(tol_raw)
    rho_max, n_grid = float(get("dist_rho_max")), int(get("dist_n_grid"))
    if not (math.isfinite(rho_max) and rho_max > 0.0):
        raise ValueError(f"dist_rho_max must be a finite positive matched SNR, got {rho_max!r}")
    if not (0.0 < tol < 2.0):
        raise ValueError(f"dist_grid_tol must be in (0, 2), got {tol!r}")
    if n_grid < 2:
        raise ValueError(f"dist_n_grid must be at least 2, got {n_grid!r}")
    return {"dist_grid": kind, "dist_rho_max": rho_max, "dist_grid_tol": tol, "dist_n_grid": n_grid}


def check_loguniform_preconditions(amp: float, diag: dict[str, Any], settings: dict[str, Any], jcore,
                                   d_min: float, d_max: float) -> dict[str, Any]:
    """The preconditions jax_ile.wrapper enforces before it uses make_distance_grid_loguniform,
    applied to ``anglemarg.estimate_angle_amplitude(..., return_diagnostics=True)`` of one
    intrinsic point, plus the run's rho_max covering the estimate.  Raises RuntimeError."""
    rho_max, tol = float(settings["dist_rho_max"]), float(settings["dist_grid_tol"])
    rho_est = float(math.sqrt(2.0 * max(float(amp), 0.0)))
    dlnd = float(jcore.loguniform_spacing_for_tolerance(tol)) / rho_max
    eps_end = float(jcore.ENDPOINT_ERROR_MARGIN * jcore.loguniform_endpoint_error(dlnd, diag["endpoint_scale"]))
    out = {"rho_est": rho_est, "clip_excess": float(diag["clip_excess"]), "peak_rho": float(diag["peak_rho"]),
           "peak_clearance": float(diag["peak_clearance"]), "endpoint_error": eps_end}
    hint = ("set dist_grid=uniform (rift-run --resident-dist-grid uniform) with more nodes, "
            "or widen [--d-min, --d-max] so the peak is interior")
    if diag["clip_excess"] > 1.0 + 1e-3:
        raise RuntimeError(
            f"loguniform distance grid refused: the maximizing distance lies outside [{d_min:g}, {d_max:g}] Mpc "
            f"(clip_excess {diag['clip_excess']:.4g}); {hint} (fail-closed)")
    if diag["peak_clearance"] <= 0.0:
        raise RuntimeError(
            f"loguniform distance grid refused: the dominant peak sits at or outside a prior edge "
            f"(clearance {diag['peak_clearance']:.4g} widths, rho {diag['peak_rho']:.4g}); {hint} (fail-closed)")
    if eps_end > tol:
        raise RuntimeError(
            f"loguniform distance grid refused: the peak is {diag['peak_clearance']:.3g} widths from an edge, "
            f"endpoint error ~{eps_end:.3g} > dist_grid_tol {tol:g}; {hint} (fail-closed)")
    if rho_est > rho_max:
        raise RuntimeError(
            f"loguniform distance grid refused: estimated matched SNR {rho_est:.4g} (sqrt(2 A), "
            f"anglemarg.estimate_angle_amplitude) exceeds dist_rho_max {rho_max:g}; raise dist_rho_max "
            f"(rift-run --resident-dist-rho-max) at the first start of the run (fail-closed)")
    return out


def check_jax_time_interp(event_cfg: dict[str, Any]) -> None:
    """Refuse cubic time interpolation at pregrid factor 1: in this backend it reads low by a
    constant 0.35 nat (prototype measurement)."""
    interp = str(event_cfg.get("time_interp", "")).strip().lower()
    if interp == "cubic" and int(event_cfg.get("q_time_pregrid_factor", 1) or 1) == 1:
        raise ValueError(
            "JaxDistMarg2DSkyBackend refuses --interpolate-time cubic with --q-time-pregrid-factor 1: it reads "
            "low by 0.35 nat.  Use --interpolate-time sinc, or cubic with --q-time-pregrid-factor 4 (fail-closed)")


def validate_jax_event_config(event_cfg: dict[str, Any]) -> None:
    """Fail closed on unsupported calibration, phase marginalization, distance prior or
    time-interpolation options."""
    canonical_jax_distance_prior(event_cfg.get("d_prior"))
    check_jax_time_interp(event_cfg)
    if (
        int(event_cfg.get("n_cal", 1)) > 1
        or bool(event_cfg.get("calibration_flags"))
        or bool(event_cfg.get("calibration_envelope_directory"))
    ):
        raise ValueError(
            "JaxDistMarg2DSkyBackend does not support calibration marginalization (fail-closed)"
        )
    if bool(event_cfg.get("phase_marginalization_flag", False)):
        raise ValueError(
            "JaxDistMarg2DSkyBackend does not support --phase-marginalization (fail-closed)"
        )
    lut_meta = _load_distmarg_npz_metadata(event_cfg.get("distance_marginalization_lookup_table"))
    if bool(lut_meta.get("phase_marginalization", False)):
        raise ValueError(
            "JaxDistMarg2DSkyBackend does not support phase_marginalization=True in distance lookup table (fail-closed)"
        )


def sky_mixture_log_weights(w_prior: float, w_ring: float, w_gmm: float) -> tuple[float, float, float]:
    """Log mixture weights of the 2D sky proposal, -inf for an absent component, on the host.
    The jitted draw receives them as arrays: a Python float passed to jax.jit becomes a
    tracer, and Python control flow on one (``if w > 0``, ``max(w, ...)``) raises
    TracerBoolConversionError when the kernel is traced."""
    return tuple(math.log(max(float(w), 1e-300)) if float(w) > 0.0 else -math.inf
                 for w in (w_prior, w_ring, w_gmm))


def draw_2d_sky_chunk(jax, jnp, jcoords, k, S: int, sky_params, R_net, gmst: float):
    """One chunk of S draws from the 2D network-sky mixture plus isotropic orientation, traced
    inside the integrator.  ``sky_params`` is JaxDistMarg2DSkyBackend._sky_gpu_tuple(): every
    leaf is an array, so nothing here branches on a traced value.  Returns
    (ra, dec, psi, incl, phi, lw_sky) with lw_sky = -log(4 pi) - log q_sky."""
    (
        w_prior, w_ring, _w_gmm, lw_p, lw_r, lw_g, phi_shift,
        log_rw, ring_mu, ring_sd,
        log_gw, gmm_mu, gmm_chol, gmm_inv, gmm_lnorm,
        m_r, s_r, m_g, s_g, j_g,
    ) = sky_params

    def _reflect_cos_j(c):
        u = jnp.mod(c + 1.0, 4.0)
        return jnp.where(u <= 2.0, u - 1.0, 3.0 - u)

    k_u, k_ct, k_ph_p, k_rc, k_rn, k_gc, k_gn, k_ex = jax.random.split(k, 8)
    u_stratum = jax.random.uniform(k_u, (S,), dtype=jnp.float64)
    ct_p = jax.random.uniform(k_ct, (S,), minval=-1.0, maxval=1.0, dtype=jnp.float64)
    ph_p = jax.random.uniform(k_ph_p, (S,), minval=0.0, maxval=2.0 * jnp.pi, dtype=jnp.float64)

    rc = jax.random.categorical(k_rc, log_rw, shape=(S,))
    ct_r = _reflect_cos_j(ring_mu[rc] + ring_sd[rc] * jax.random.normal(k_rn, (S,), dtype=jnp.float64))
    ph_r = ph_p

    gc = jax.random.categorical(k_gc, log_gw, shape=(S,))
    z2 = jax.random.normal(k_gn, (S, 2), dtype=jnp.float64)
    raw_g = gmm_mu[gc] + jnp.einsum("nij,nj->ni", gmm_chol[gc], z2)
    ct_g = _reflect_cos_j(raw_g[:, 0])
    ph_g = jnp.mod(raw_g[:, 1], 2.0 * jnp.pi)

    is_p = u_stratum < w_prior
    is_r = (u_stratum >= w_prior) & (u_stratum < w_prior + w_ring)
    ct = jnp.clip(jnp.where(is_p, ct_p, jnp.where(is_r, ct_r, ct_g)), -1.0, 1.0)
    ph_s = jnp.where(is_p, ph_p, jnp.where(is_r, ph_r, ph_g))

    # Evaluate exact reflected mixture density q_sky(ct, ph_n).
    c_img = s_r[None, :, None] * ct[None, None, :] + 2.0 * m_r[None, :, None]
    z_r = (c_img - ring_mu[:, None, None]) / ring_sd[:, None, None]
    lp_r_img = -0.5 * _LOG_2PI - jnp.log(ring_sd[:, None, None]) - 0.5 * z_r * z_r
    lp_r = jax.scipy.special.logsumexp(
        log_rw[:, None] + jax.scipy.special.logsumexp(lp_r_img, axis=1), axis=0
    ) - _LOG_2PI

    cg = s_g[None, :, None, None] * ct[None, None, None, :] + 2.0 * m_g[None, :, None, None]
    dc = cg - gmm_mu[:, 0, None, None, None]
    dp = (ph_s[None, None, None, :] + 2.0 * jnp.pi * j_g[None, None, :, None]) - gmm_mu[:, 1, None, None, None]
    qf = (
        gmm_inv[:, 0, 0, None, None, None] * dc * dc
        + 2.0 * gmm_inv[:, 0, 1, None, None, None] * dc * dp
        + gmm_inv[:, 1, 1, None, None, None] * dp * dp
    )
    lp_g_img = gmm_lnorm[:, None, None, None] - 0.5 * qf
    lp_g = jax.scipy.special.logsumexp(
        log_gw[:, None] + jax.scipy.special.logsumexp(lp_g_img, axis=(1, 2)), axis=0
    )

    log_q = jax.scipy.special.logsumexp(
        jnp.stack([
            jnp.zeros_like(ct) + (lw_p - _LOG_4PI),
            lw_r + lp_r,
            lw_g + lp_g,
        ], axis=0),
        axis=0,
    )
    lw_sky = -_LOG_4PI - log_q

    ph_n = jnp.mod(ph_s + phi_shift, 2.0 * jnp.pi)
    ra, dec = jcoords.network_to_equatorial(jnp.arccos(ct), ph_n, R_net, gmst)

    k_i, k_ph, k_ps = jax.random.split(k_ex, 3)
    incl = jnp.arccos(jax.random.uniform(k_i, (S,), minval=-1.0, maxval=1.0, dtype=jnp.float64))
    phi = jax.random.uniform(k_ph, (S,), minval=0.0, maxval=2.0 * jnp.pi, dtype=jnp.float64)
    psi = jax.random.uniform(k_ps, (S,), minval=0.0, maxval=jnp.pi, dtype=jnp.float64)
    return ra, dec, psi, incl, phi, lw_sky


def _failed_row(point_row: Sequence[float], ntotal: int, t_pre: float = 0.0, t_int: float = 0.0, err: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {
        "status": "FAILED",
        "lnL": float("nan"),
        "sigma": float("nan"),
        "effsamp": 0.0,
        "ntotal": int(ntotal),
        "point": [float(x) for x in point_row],
        "t_pre": float(t_pre),
        "t_int": float(t_int),
        "t_like": float(t_int),
    }
    if err:
        out["error"] = str(err)
    return out


class JaxDistMarg2DSkyBackend(ResidentBackend):
    """GPU-resident pure-JAX 5D distance-marginalized integrator with 2D network sky IS.

    EXPERIMENTAL (see the module docstring and ``EXPERIMENTAL_NOTE``): slower than
    cupy-noloop-2dsky with sinc, and cubic time interpolation at pregrid factor 1 is refused."""

    name = "jax-distmarg-2dsky"
    experimental = True

    def __init__(self) -> None:
        self._event_cfg: dict[str, Any] | None = None
        self._meta: dict[str, Any] = {}
        self._pool: SpawnPrecomputePool | None = None
        self._jax = None
        self._jnp = None
        self._jcore = None
        self._jcoords = None
        self._detectors: tuple[str, ...] = ()
        self._deltaT: float = 0.0
        self._tref: float = 0.0
        self._gmst: float = 0.0
        self._tvals: np.ndarray | None = None
        self._R_net: np.ndarray | None = None
        self._R_net_jnp = None
        self._x_grid = None
        self._lw_grid = None
        self._x_grid_full = None
        self._dist_settings: dict[str, Any] = distance_grid_settings({})
        self._dist_info: dict[str, Any] = {}
        self._data0 = None
        self._sky_proposal_mode: str = "network-2d"
        self._pilot: dict[str, int] = pilot_settings({})
        self._pilot_diagnostics: dict[str, Any] | None = None
        self._xla: dict[str, Any] = {}
        self._run_seed: int = 0
        self._run_dir: str | None = None
        self._sky_prop: Defensive2DNetworkSkyProposal | None = None
        self._sky_gpu_params = None
        self._jit_pilot_chunk = None
        self._jit_integrate_cache: dict[tuple[int, int, str, bool], Any] = {}
        self._compile_count: int = 0
        self._pilot_compile_count: int = 0
        self._lease_overrides: dict[str, Any] = {}
        self._row_idx_queue: dict[tuple[float, ...], deque[int]] = {}
        self._pilot_cache: dict[tuple[float, ...], deque[tuple[dict[str, Any], float]]] = {}
        self._cancel_requested: bool = False
        self._closed: bool = False

    @property
    def compile_count(self) -> int:
        """Number of XLA traces triggered by the resident 5D integrator kernel."""
        return int(self._compile_count)

    def initialize(self, ile_args: list[str], meta: dict, gpu: str | None = None) -> dict:
        print("[jax-distmarg] " + EXPERIMENTAL_NOTE, flush=True)
        self._meta = dict(meta or {})
        self._event_cfg = parse_ile_event_config(
            ile_args,
            lease_header=self._meta.get("lease_header"),
        )
        validate_jax_event_config(self._event_cfg)
        self._dist_settings = distance_grid_settings(self._meta)

        # Every setting that changes the proposal or a row comes from the run record (meta is
        # engine.json as resident.py loads it), never from the environment.
        self._sky_proposal_mode = str(self._meta.get("sky_proposal") or "network-2d").strip().lower()
        if self._sky_proposal_mode not in ("network-2d", "none"):
            raise ValueError(f"Unsupported sky_proposal mode {self._sky_proposal_mode!r}")
        self._pilot = pilot_settings(self._meta)
        self._run_seed = run_seed_from_meta(self._meta)
        apply_xla_autotune(self._meta, environ=dict(os.environ))     # fail closed before the pool starts
        self._run_dir = self._meta.get("run_dir")

        if self._event_cfg.get("event_time") is None:
            raise ValueError("JaxDistMarg2DSkyBackend requires --event-time")
        self._tref = float(self._event_cfg["event_time"])
        self._deltaT = 1.0 / float(self._event_cfg["srate"])
        iwh = float(self._event_cfg["data_integration_window_half"])
        npts_t = int(2.0 * iwh / self._deltaT)
        self._tvals = (np.arange(npts_t, dtype=np.float64) - npts_t // 2) * self._deltaT
        self._detectors = tuple(sorted(self._event_cfg["channel_map"].keys()))

        # Compute GMST and 2-detector network frame purely via CPU LAL before touching JAX/CUDA.
        import lal
        import lalsimulation as lalsim

        self._gmst = float(lal.GreenwichMeanSiderealTime(self._tref))
        self._R_net = None
        if self._sky_proposal_mode == "network-2d" and len(self._detectors) >= 2:
            loc1 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[0]).location, dtype=np.float64)
            loc2 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[1]).location, dtype=np.float64)
            try:
                self._R_net = build_network_frame(loc1, loc2)
            except ValueError:
                self._R_net = None

        # Spawn CPU precompute workers BEFORE importing JAX or touching CUDA.
        n_workers = self._meta.get("precompute_workers")
        self._pool = SpawnPrecomputePool(
            self._event_cfg,
            n_workers=int(n_workers) if n_workers is not None else None,
        )

        # Restrict CUDA device only for the parent GPU process after CPU workers have spawned.
        if gpu is not None and os.environ.get("JAX_PLATFORMS", "").strip().lower() != "cpu":
            os.environ["CUDA_VISIBLE_DEVICES"] = str(gpu)

        # Fail closed if cupy is already loaded, then make `import cupy` raise ImportError
        # without a None placeholder in sys.modules (scipy probes sys.modules entries).
        block_gpu_stacks("jax")

        # XLA reads XLA_FLAGS when jax first initializes a backend, so set it before the import.
        self._xla = dict(apply_xla_autotune(self._meta), jax_imported_before="jax" in sys.modules)
        os.environ["JAX_ENABLE_X64"] = "1"
        import jax
        import jax.numpy as jnp

        jax.config.update("jax_enable_x64", True)

        cache_dir = os.environ.get("RIFT_JAX_CACHE_DIR") or os.environ.get("JAX_COMPILATION_CACHE_DIR")
        if cache_dir:
            if not os.environ.get("JAX_COMPILATION_CACHE_DIR"):
                os.environ["JAX_COMPILATION_CACHE_DIR"] = cache_dir
            import RIFT.jax_cache as jax_cache

            jax_cache.configure_persistent_cache(jax, argv=["--jax-cache-dir", cache_dir])

        default_backend = str(jax.default_backend())
        if os.environ.get("JAX_PLATFORMS", "").strip().lower() != "cpu" and default_backend != "gpu":
            self.close()
            raise RuntimeError(
                f"JaxDistMarg2DSkyBackend requires JAX 'gpu' backend, got {default_backend!r}"
            )

        x64_chk = float(jnp.sum(jnp.arange(16, dtype=jnp.float64) ** 2))
        if abs(x64_chk - 1240.0) > 1e-9:
            self.close()
            raise RuntimeError(f"JAX float64 self-check failed: got {x64_chk}")

        import RIFT.likelihood.jax_ile.coordinates as jcoords
        import RIFT.likelihood.jax_ile.core as jcore

        # fused_log_likelihood_distmarg sums over the nodes it is given; it never reads
        # core._DISTMARG_GH_N, so no Gauss-Hermite setting applies to this backend.
        d_min, d_max = float(self._event_cfg["d_min"]), float(self._event_cfg["d_max"])
        d_prior = canonical_jax_distance_prior(self._event_cfg["d_prior"])
        ds = self._dist_settings
        try:
            # Full-support uniform grid: the x support that estimate_angle_amplitude reads.
            self._x_grid_full, _ = jcore.make_distance_grid(
                d_min, d_max, n_grid=ds["dist_n_grid"], d_prior=d_prior, distMpcRef=float(jcore.DIST_MPC_REF))
            if ds["dist_grid"] == "uniform":
                self._x_grid, self._lw_grid = jcore.make_distance_grid(
                    d_min, d_max, n_grid=ds["dist_n_grid"], d_prior=d_prior, distMpcRef=float(jcore.DIST_MPC_REF))
            else:
                self._x_grid, self._lw_grid = jcore.make_distance_grid_loguniform(
                    d_min, d_max, ds["dist_rho_max"], d_prior=d_prior,
                    distMpcRef=float(jcore.DIST_MPC_REF), tol=ds["dist_grid_tol"])
        except Exception:
            self.close()
            raise
        self._dist_info = dict(ds, n_nodes=int(np.asarray(self._x_grid).shape[0]), d_min=d_min, d_max=d_max,
                               d_prior=d_prior, check=None)

        self._jax = jax
        self._jnp = jnp
        self._jcore = jcore
        self._jcoords = jcoords
        if self._R_net is not None:
            self._R_net_jnp = jnp.asarray(self._R_net, dtype=jnp.float64)

        self._load_frozen_sky_proposal_if_present()
        self._closed = False
        return {
            "backend": self.name,
            "experimental": True,
            "experimental_note": EXPERIMENTAL_NOTE,
            "xla": dict(self._xla),
            "pilot": dict(self._pilot),
            "run_seed": int(self._run_seed),
            "device": str(jax.devices()[0]),
            "jax_backend": default_backend,
            "sky_proposal": self._sky_proposal_mode,
            "network_frame": self._R_net is not None,
            "time_interp": str(self._event_cfg["time_interp"]),
            "q_time_pregrid_factor": int(self._event_cfg["q_time_pregrid_factor"]),
            "n_workers": self._pool.n_workers,
            "distance_grid": {k: v for k, v in self._dist_info.items() if k != "check"},
        }

    @property
    def distance_grid_info(self) -> dict[str, Any]:
        """Distance-grid settings, node count, and the precondition check of the first point."""
        return dict(getattr(self, "_dist_info", {}) or {})

    def _check_distance_grid(self, data0) -> None:
        """Fail closed if the loguniform grid's preconditions do not hold for this event."""
        if self._dist_settings["dist_grid"] != "loguniform":
            return
        from RIFT.likelihood.jax_ile import anglemarg

        amp, diag = anglemarg.estimate_angle_amplitude(
            data0, self._x_grid_full, interp=str(self._event_cfg["time_interp"]), return_diagnostics=True)
        self._dist_info["check"] = check_loguniform_preconditions(
            amp, diag, self._dist_settings, self._jcore, self._dist_info["d_min"], self._dist_info["d_max"])
        print("[jax-distmarg] distance grid %s" % json.dumps(self._dist_info, sort_keys=True), flush=True)

    def _artifact_proposal_path(self) -> str | None:
        if not self._run_dir:
            return None
        return os.path.join(str(self._run_dir), "artifacts", "sky_proposal.json")

    def fit_settings(self) -> dict[str, Any]:
        """Settings a frozen sky proposal of this run must have been fitted with."""
        return dict(self._pilot, seed=int(self._run_seed), backend=self.name)

    def _load_frozen_sky_proposal_if_present(self) -> None:
        if self._sky_proposal_mode != "network-2d":
            return
        d_override = self._meta.get("sky_proposal_dict")
        if d_override is not None:
            self._sky_prop = proposal_from_artifact(dict(d_override), self.fit_settings(), "sky_proposal_dict")
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._jnp is not None:
                    self._R_net_jnp = self._jnp.asarray(self._R_net, dtype=self._jnp.float64)
            return

        file_path = self._meta.get("sky_proposal_file") or self._artifact_proposal_path()
        if file_path and os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as fh:
                self._sky_prop = proposal_from_artifact(json.load(fh), self.fit_settings(), file_path)
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._jnp is not None:
                    self._R_net_jnp = self._jnp.asarray(self._R_net, dtype=self._jnp.float64)

    def _prng_key_from_seed(self, seed: int):
        words = np.random.SeedSequence(int(seed)).generate_state(2, dtype=np.uint32)
        return self._jax.random.fold_in(self._jax.random.PRNGKey(int(words[0])), int(words[1]))

    def _to_jax_payload(self, packed: dict[str, Any]):
        jnp = self._jnp
        return {
            det: (
                jnp.asarray(packed[det][0], dtype=jnp.complex128),
                jnp.asarray(packed[det][1], dtype=jnp.complex128),
                jnp.asarray(packed[det][2], dtype=jnp.complex128),
                jnp.asarray(float(packed[det][3]), dtype=jnp.float64),
            )
            for det in self._detectors
        }

    def _ensure_data0(self, packed0: dict[str, Any]) -> None:
        if self._data0 is not None:
            return
        jcore = self._jcore
        assert self._event_cfg is not None and self._tvals is not None
        packed_build = {
            det: {
                "lms": np.asarray(packed0[det][4], dtype=np.int32),
                "rholmArray": np.asarray(packed0[det][0], dtype=np.complex128).T,
                "U": np.asarray(packed0[det][1], dtype=np.complex128),
                "V": np.asarray(packed0[det][2], dtype=np.complex128),
                "epoch": float(packed0[det][3]),
            }
            for det in self._detectors
        }
        # Precomputed Q_T is already upsampled by q_time_pregrid_factor when > 1,
        # so pass q_time_pregrid_factor=1 to avoid double upsampling and then fix metadata.
        data0 = jcore.build_likelihood_data(
            packed_build,
            deltaT=self._deltaT,
            tref=self._tref,
            tvals=self._tvals,
            distMpcRef=float(jcore.DIST_MPC_REF),
            q_time_pregrid_factor=1,
        )
        q_factor = int(self._event_cfg.get("q_time_pregrid_factor", 1))
        if q_factor > 1:
            data0.q_time_pregrid_factor = q_factor
            for det in self._detectors:
                dd = data0.detectors[det]
                dd["q_time_pregrid_factor"] = q_factor
                dd["npts_full_coarse"] = (int(dd["Q"].shape[0]) - 1) // q_factor + 1
        # Checked on the first intrinsic point this worker sees (a pilot row or the first
        # integrated row), before any row is integrated on the grid.
        self._check_distance_grid(data0)
        self._data0 = data0

    def _compile_pilot_chunk_kernel(self, chunk_size: int):
        if self._jit_pilot_chunk is not None:
            return self._jit_pilot_chunk
        jax = self._jax
        jcore = self._jcore
        data0 = self._data0
        dets = self._detectors
        x_grid = self._x_grid
        lw_grid = self._lw_grid
        interp = str(self._event_cfg["time_interp"])

        @jax.jit
        def eval_pilot(payload, ra, dec, psi, incl, phi):
            self._pilot_compile_count += 1
            d2 = copy.copy(data0)
            d2.detectors = {
                det: dict(
                    data0.detectors[det],
                    Q=payload[det][0],
                    U=payload[det][1],
                    V=payload[det][2],
                    epoch=payload[det][3],
                )
                for det in dets
            }
            def body(_, xs):
                r, d, ps, inc, ph = xs
                return None, jcore.fused_log_likelihood_distmarg(
                    d2, r, d, ps, inc, ph, x_grid, lw_grid, interp=interp
                )
            _, out = jax.lax.scan(body, None, (ra, dec, psi, incl, phi))
            return out.reshape(-1)

        self._jit_pilot_chunk = eval_pilot
        return eval_pilot

    def _fit_sky_proposal_from_pilot(self, pilot_items: list[tuple[tuple[float, ...], dict[str, Any]]]) -> None:
        if self._R_net is None or not pilot_items:
            return
        jnp = self._jnp
        jcoords = self._jcoords
        interp = str(self._event_cfg["time_interp"])
        chunk_pil = 1024 if interp == "sinc" else 4096
        # The pilot kernel takes whole chunks: the draw count is rounded up to one (recorded
        # in the artifact's pilot diagnostics as draws_per_point).
        n_pil = max(chunk_pil, int(math.ceil(self._pilot["pilot_draws"] / chunk_pil)) * chunk_pil)

        valid_items = [(row, pk) for row, pk in pilot_items if "_error" not in pk]
        if not valid_items:
            return
        self._ensure_data0(valid_items[0][1])
        eval_pilot = self._compile_pilot_chunk_kernel(chunk_pil)

        def eval_lnL(pk, d):
            """The GPU part of the pilot: the likelihood of one point's draws (shared NumPy
            code in _sky_proposal.run_pilot draws them and fits)."""
            ra_j, dec_j = jcoords.network_to_equatorial(
                jnp.arccos(jnp.clip(jnp.asarray(d["ct"]), -1.0, 1.0)),
                jnp.asarray(d["ph"]),
                self._R_net_jnp,
                self._gmst,
            )
            return np.asarray(
                eval_pilot(
                    self._to_jax_payload(pk),
                    ra_j.reshape(-1, chunk_pil),
                    dec_j.reshape(-1, chunk_pil),
                    jnp.asarray(d["psi"].reshape(-1, chunk_pil)),
                    jnp.asarray(d["incl"].reshape(-1, chunk_pil)),
                    jnp.asarray(d["phi_orb"].reshape(-1, chunk_pil)),
                ),
                dtype=np.float64,
            )

        prop, diag, _ = run_pilot(valid_items, eval_lnL, self._pilot, self._run_seed, self._R_net, self._gmst,
                                  n_draws=n_pil)
        self._pilot_diagnostics = diag
        print("[jax-distmarg] pilot %s" % json.dumps(diag, sort_keys=True), flush=True)
        if prop is None:
            return
        self._sky_prop = prop
        self._sky_gpu_params = None

        art_path = self._artifact_proposal_path()
        if art_path:
            write_json_if_absent(art_path, proposal_artifact(prop, self.fit_settings(), diag))
            if os.path.exists(art_path):
                with open(art_path, "r", encoding="utf-8") as fh:
                    self._sky_prop = proposal_from_artifact(json.load(fh), self.fit_settings(), art_path)

    def _sky_gpu_tuple(self):
        if self._sky_gpu_params is not None:
            return self._sky_gpu_params
        if self._sky_prop is None or not self._sky_prop.is_fitted or self._R_net_jnp is None:
            return None
        jnp = self._jnp
        prop = self._sky_prop
        m_r, s_r, m_g, s_g, j_g = prop.image_offsets()
        # Every leaf an array: this tuple is a jit argument (see sky_mixture_log_weights).
        lw_p, lw_r, lw_g = sky_mixture_log_weights(prop.w_prior, prop.w_ring, prop.w_gmm)
        self._sky_gpu_params = (
            jnp.asarray(float(prop.w_prior), dtype=jnp.float64),
            jnp.asarray(float(prop.w_ring), dtype=jnp.float64),
            jnp.asarray(float(prop.w_gmm), dtype=jnp.float64),
            jnp.asarray(lw_p, dtype=jnp.float64),
            jnp.asarray(lw_r, dtype=jnp.float64),
            jnp.asarray(lw_g, dtype=jnp.float64),
            jnp.asarray(prop.phi_shift, dtype=jnp.float64),
            jnp.log(jnp.maximum(jnp.asarray(prop.ring_w, dtype=jnp.float64), 1e-300)),
            jnp.asarray(prop.ring_mu, dtype=jnp.float64),
            jnp.asarray(prop.ring_sd, dtype=jnp.float64),
            jnp.log(jnp.maximum(jnp.asarray(prop.gmm_w, dtype=jnp.float64), 1e-300)),
            jnp.asarray(prop.gmm_mu, dtype=jnp.float64),
            jnp.asarray(prop.gmm_chol, dtype=jnp.float64),
            jnp.asarray(prop.gmm_inv, dtype=jnp.float64),
            jnp.asarray(prop.gmm_lnorm, dtype=jnp.float64),
            jnp.asarray(m_r, dtype=jnp.float64),
            jnp.asarray(s_r, dtype=jnp.float64),
            jnp.asarray(m_g, dtype=jnp.float64),
            jnp.asarray(s_g, dtype=jnp.float64),
            jnp.asarray(j_g, dtype=jnp.float64),
        )
        return self._sky_gpu_params

    def _get_integrate_kernel(self, n_max_samples: int):
        interp = str(self._event_cfg["time_interp"])
        chunk_size = 1024 if interp == "sinc" else 4096
        n_chunks = max(1, int(math.ceil(int(n_max_samples) / chunk_size)))
        use_2d = bool(
            self._sky_proposal_mode == "network-2d"
            and self._sky_prop is not None
            and self._sky_prop.is_fitted
            and self._R_net_jnp is not None
        )
        ckey = (n_chunks, chunk_size, interp, use_2d)
        if ckey in self._jit_integrate_cache:
            return self._jit_integrate_cache[ckey], n_chunks, chunk_size, use_2d

        jax = self._jax
        jnp = self._jnp
        jcore = self._jcore
        jcoords = self._jcoords
        data0 = self._data0
        dets = self._detectors
        x_grid = self._x_grid
        lw_grid = self._lw_grid
        R_net = self._R_net_jnp
        gmst = float(self._gmst)
        def _draw_uniform(k, S):
            k_ct, k_ra, k_i, k_ph, k_ps = jax.random.split(k, 5)
            ct = jax.random.uniform(k_ct, (S,), minval=-1.0, maxval=1.0, dtype=jnp.float64)
            ra = jax.random.uniform(k_ra, (S,), minval=0.0, maxval=2.0 * jnp.pi, dtype=jnp.float64)
            dec = jnp.arcsin(ct)
            incl = jnp.arccos(jax.random.uniform(k_i, (S,), minval=-1.0, maxval=1.0, dtype=jnp.float64))
            phi = jax.random.uniform(k_ph, (S,), minval=0.0, maxval=2.0 * jnp.pi, dtype=jnp.float64)
            psi = jax.random.uniform(k_ps, (S,), minval=0.0, maxval=jnp.pi, dtype=jnp.float64)
            lw_sky = jnp.zeros((S,), dtype=jnp.float64)
            return ra, dec, psi, incl, phi, lw_sky

        def _draw_2d_sky(k, S, sky_params):
            return draw_2d_sky_chunk(jax, jnp, jcoords, k, S, sky_params, R_net, gmst)

        if use_2d:
            @jax.jit
            def integrate_5d(payload, prng_key, n_tot_dyn, sky_params):
                self._compile_count += 1
                d2 = copy.copy(data0)
                d2.detectors = {
                    det: dict(
                        data0.detectors[det],
                        Q=payload[det][0],
                        U=payload[det][1],
                        V=payload[det][2],
                        epoch=payload[det][3],
                    )
                    for det in dets
                }
                keys = jax.random.split(prng_key, n_chunks)
                starts = jnp.arange(n_chunks, dtype=jnp.int64) * chunk_size
                ar_c = jnp.arange(chunk_size, dtype=jnp.int64)

                def body(carry, xs):
                    m_prev, sw_prev, sw2_prev = carry
                    k_c, start_i = xs
                    ra, dec, psi, incl, phi, lw_sky = _draw_2d_sky(k_c, chunk_size, sky_params)
                    lnL = jcore.fused_log_likelihood_distmarg(
                        d2, ra, dec, psi, incl, phi, x_grid, lw_grid, interp=interp
                    )
                    valid = (start_i + ar_c) < n_tot_dyn
                    lw = lnL + lw_sky
                    valid_lw = valid & jnp.isfinite(lw)
                    m_c = jnp.max(jnp.where(valid_lw, lw, -jnp.inf))
                    has_c = jnp.any(valid_lw)
                    has_prev = sw_prev > 0.0
                    m_c_eff = jnp.where(has_c, m_c, -1e300)
                    m_new = jnp.where(
                        has_prev & has_c,
                        jnp.maximum(m_prev, m_c_eff),
                        jnp.where(has_c, m_c_eff, m_prev),
                    )
                    scale_prev = jnp.where(has_prev, jnp.exp(m_prev - m_new), 0.0)
                    w_c = jnp.where(valid_lw, jnp.exp(jnp.where(valid_lw, lw - m_new, -1000.0)), 0.0)
                    sw_new = sw_prev * scale_prev + jnp.sum(w_c)
                    sw2_new = sw2_prev * (scale_prev * scale_prev) + jnp.sum(w_c * w_c)
                    return (m_new, sw_new, sw2_new), None

                init = (
                    jnp.asarray(-1e300, dtype=jnp.float64),
                    jnp.asarray(0.0, dtype=jnp.float64),
                    jnp.asarray(0.0, dtype=jnp.float64),
                )
                (m_fin, sw_fin, sw2_fin), _ = jax.lax.scan(body, init, (keys, starts))
                n_tot = jnp.asarray(n_tot_dyn, dtype=jnp.float64)
                ok_fin = sw_fin > 0.0
                lnZ = jnp.where(ok_fin, m_fin + jnp.log(jnp.maximum(sw_fin, 1e-300) / n_tot), -jnp.inf)
                neff = jnp.where(ok_fin, (sw_fin * sw_fin) / jnp.maximum(sw2_fin, 1e-300), 0.0)
                sigma = jnp.where(
                    ok_fin,
                    jnp.sqrt(jnp.maximum(1.0 / jnp.maximum(neff, 1e-12) - 1.0 / n_tot, 0.0)),
                    jnp.inf,
                )
                return lnZ, sigma, neff
        else:
            @jax.jit
            def integrate_5d(payload, prng_key, n_tot_dyn, _unused):
                self._compile_count += 1
                d2 = copy.copy(data0)
                d2.detectors = {
                    det: dict(
                        data0.detectors[det],
                        Q=payload[det][0],
                        U=payload[det][1],
                        V=payload[det][2],
                        epoch=payload[det][3],
                    )
                    for det in dets
                }
                keys = jax.random.split(prng_key, n_chunks)
                starts = jnp.arange(n_chunks, dtype=jnp.int64) * chunk_size
                ar_c = jnp.arange(chunk_size, dtype=jnp.int64)

                def body(carry, xs):
                    m_prev, sw_prev, sw2_prev = carry
                    k_c, start_i = xs
                    ra, dec, psi, incl, phi, lw_sky = _draw_uniform(k_c, chunk_size)
                    lnL = jcore.fused_log_likelihood_distmarg(
                        d2, ra, dec, psi, incl, phi, x_grid, lw_grid, interp=interp
                    )
                    valid = (start_i + ar_c) < n_tot_dyn
                    lw = lnL + lw_sky
                    valid_lw = valid & jnp.isfinite(lw)
                    m_c = jnp.max(jnp.where(valid_lw, lw, -jnp.inf))
                    has_c = jnp.any(valid_lw)
                    has_prev = sw_prev > 0.0
                    m_c_eff = jnp.where(has_c, m_c, -1e300)
                    m_new = jnp.where(
                        has_prev & has_c,
                        jnp.maximum(m_prev, m_c_eff),
                        jnp.where(has_c, m_c_eff, m_prev),
                    )
                    scale_prev = jnp.where(has_prev, jnp.exp(m_prev - m_new), 0.0)
                    w_c = jnp.where(valid_lw, jnp.exp(jnp.where(valid_lw, lw - m_new, -1000.0)), 0.0)
                    sw_new = sw_prev * scale_prev + jnp.sum(w_c)
                    sw2_new = sw2_prev * (scale_prev * scale_prev) + jnp.sum(w_c * w_c)
                    return (m_new, sw_new, sw2_new), None

                init = (
                    jnp.asarray(-1e300, dtype=jnp.float64),
                    jnp.asarray(0.0, dtype=jnp.float64),
                    jnp.asarray(0.0, dtype=jnp.float64),
                )
                (m_fin, sw_fin, sw2_fin), _ = jax.lax.scan(body, init, (keys, starts))
                n_tot = jnp.asarray(n_tot_dyn, dtype=jnp.float64)
                ok_fin = sw_fin > 0.0
                lnZ = jnp.where(ok_fin, m_fin + jnp.log(jnp.maximum(sw_fin, 1e-300) / n_tot), -jnp.inf)
                neff = jnp.where(ok_fin, (sw_fin * sw_fin) / jnp.maximum(sw2_fin, 1e-300), 0.0)
                sigma = jnp.where(
                    ok_fin,
                    jnp.sqrt(jnp.maximum(1.0 / jnp.maximum(neff, 1e-12) - 1.0 / n_tot, 0.0)),
                    jnp.inf,
                )
                return lnZ, sigma, neff

        self._jit_integrate_cache[ckey] = integrate_5d
        return integrate_5d, n_chunks, chunk_size, use_2d

    @staticmethod
    def _parse_lease_rows_and_header(lease_meta: dict[str, Any]) -> tuple[list[tuple[float, ...]], str | None]:
        """Rows and header of the lease file ``lease_meta["lease"]`` (shared reader in base.py)."""
        rows, header_lines = lease_rows_from_meta(lease_meta)
        return rows, ("\n".join(header_lines) if header_lines else None)

    def prepare_lease(self, lease_meta: dict) -> None:
        if self._pool is None or self._event_cfg is None:
            raise RuntimeError("JaxDistMarg2DSkyBackend.initialize() must be called before prepare_lease()")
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

        self._pool.start_lease(rows, lease_overrides=self._lease_overrides)
        for idx, row in enumerate(rows):
            self._row_idx_queue.setdefault(row, deque()).append(idx)

        self._load_frozen_sky_proposal_if_present()
        if (
            self._sky_proposal_mode == "network-2d"
            and self._R_net is not None
            and (self._sky_prop is None or not self._sky_prop.is_fitted)
        ):
            plan_rows: list[tuple[float, ...]] = []
            vers = list((lease_meta or {}).get("versions") or [(lease_meta or {}).get("version")])
            if self._run_dir and vers and vers[0] is not None:
                pv = pilot_version(str(self._run_dir), "once", int(vers[0]))
                plan_rows = plan_pilot_rows(str(self._run_dir), pv, self._pilot["pilot_points"])

            def take(idx):
                packed_i, t_pre_i = self._pool.get_row(idx)
                self._row_idx_queue[tuple(rows[idx])].popleft()
                self._pilot_cache.setdefault(tuple(rows[idx]), deque()).append((packed_i, t_pre_i))
                return packed_i

            pilot_items = pilot_items_for_lease(
                rows, len(rows), plan_rows, self._pilot["pilot_points"], take,
                lambda r: self._pool.precompute_one(r, lease_overrides=self._lease_overrides)[0],
                lambda: self._cancel_requested)
            if not self._cancel_requested:
                self._fit_sky_proposal_from_pilot(pilot_items)
        if self._sky_proposal_mode == "network-2d" and not self._cancel_requested:
            self._require_2d_sky("prepare_lease")

    def _sky_2d_ready(self) -> bool:
        return self._sky_prop is not None and self._sky_prop.is_fitted and self._R_net_jnp is not None

    def _require_2d_sky(self, where: str) -> None:
        """Fail closed: under sky_proposal network-2d no row may be integrated with an isotropic sky."""
        if not self._sky_2d_ready():
            raise RuntimeError(
                f"JaxDistMarg2DSkyBackend.{where}: sky_proposal network-2d was requested but no 2D sky "
                f"proposal was fitted or loaded (network frame "
                f"{'present' if self._R_net_jnp is not None else 'absent'}, artifact "
                f"{self._artifact_proposal_path()!r}) (fail-closed)"
            )

    def _fetch_packed(self, point_row: Sequence[float]) -> tuple[dict[str, Any], float]:
        row_key = tuple(float(x) for x in point_row)
        cached_q = self._pilot_cache.get(row_key)
        if cached_q:
            return cached_q.popleft()
        idx_q = self._row_idx_queue.get(row_key)
        if idx_q:
            idx = idx_q.popleft()
            return self._pool.get_row(idx)
        return self._pool.precompute_one(row_key, lease_overrides=self._lease_overrides)

    def integrate_point(
        self,
        point_row: list[float],
        key: tuple[int, int, int],
        key_seed: int,
        n_max_samples: int,
    ) -> dict:
        if self._pool is None or self._event_cfg is None:
            raise RuntimeError("JaxDistMarg2DSkyBackend.initialize() must be called before integrate_point()")
        n_tot = int(n_max_samples)
        if n_tot <= 0:
            raise ValueError(f"n_max_samples must be positive, got {n_max_samples}")
        if self._cancel_requested:
            return _failed_row(point_row, n_tot, err="cancelled")

        if self._sky_proposal_mode == "network-2d":
            self._require_2d_sky("integrate_point")
        packed, t_pre = self._fetch_packed(point_row)
        if "_error" in packed:
            return _failed_row(point_row, n_tot, t_pre=t_pre, err=str(packed["_error"]))

        t0 = time.monotonic()
        self._ensure_data0(packed)
        integrate_fn, _n_chunks, _chunk_size, use_2d = self._get_integrate_kernel(n_tot)
        if self._sky_proposal_mode == "network-2d" and not use_2d:
            raise RuntimeError("JaxDistMarg2DSkyBackend: network-2d requested but the isotropic kernel was selected (fail-closed)")

        payload = self._to_jax_payload(packed)
        prng_key = self._prng_key_from_seed(key_seed)
        n_tot_dyn = self._jnp.asarray(n_tot, dtype=self._jnp.int64)
        sky_arg = self._sky_gpu_tuple() if use_2d else None

        lnZ_j, sigma_j, neff_j = integrate_fn(payload, prng_key, n_tot_dyn, sky_arg)
        self._jax.block_until_ready((lnZ_j, sigma_j, neff_j))
        t_int = float(time.monotonic() - t0)

        lnZ_val = float(lnZ_j) - float(self._event_cfg["manual_logarithm_offset"])
        sigma_val = float(sigma_j)
        neff_val = float(neff_j)
        if not (np.isfinite(lnZ_val) and np.isfinite(sigma_val) and np.isfinite(neff_val)):
            return _failed_row(point_row, n_tot, t_pre=t_pre, t_int=t_int, err="non-finite integral result")

        return {
            "status": "OK",
            "lnL": lnZ_val,
            "sigma": sigma_val,
            "effsamp": neff_val,
            "ntotal": n_tot,
            "point": [float(x) for x in point_row],
            "t_pre": float(t_pre),
            "t_int": t_int,
            "t_like": t_int,
        }

    def notify_cancel(self) -> None:
        self._cancel_requested = True

    def on_cancel(self) -> None:
        self._cancel_requested = True
        self._pilot_cache.clear()
        self._row_idx_queue.clear()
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
        self._jit_integrate_cache.clear()
        self._jit_pilot_chunk = None
        self._data0 = None
        self._sky_gpu_params = None

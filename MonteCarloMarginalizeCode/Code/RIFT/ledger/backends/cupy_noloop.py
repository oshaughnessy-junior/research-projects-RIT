"""Pure-CuPy GPU-resident tiled NoLoop backend with 2D network sky IS or tiled AV."""

from __future__ import annotations

from collections import deque
import hashlib
import json
import math
import os
import sys
import time
from typing import Any, Sequence

import numpy as np
from scipy.special import logsumexp

from RIFT.ledger.backends._cpu_precompute import SpawnPrecomputePool, parse_ile_event_config, parse_lease_header
from RIFT.ledger.backends._sky_proposal import Defensive2DNetworkSkyProposal, build_network_frame
from RIFT.ledger.backends.base import ResidentBackend, assert_single_gpu_stack

_LOG_2PI = float(math.log(2.0 * math.pi))
_LOG_4PI = float(math.log(4.0 * math.pi))


class _PVec:
    """Lightweight extrinsic sample container expected by factored_likelihood."""


def _deterministic_seed(*parts: Any) -> int:
    h = hashlib.blake2b(digest_size=8)
    for part in parts:
        h.update(repr(part).encode("utf-8"))
        h.update(b"\x00")
    return int.from_bytes(h.digest(), "little")


def _atomic_write_json_if_absent(path: str, payload: dict[str, Any]) -> None:
    parent = os.path.dirname(path)
    os.makedirs(parent, exist_ok=True)
    tmp_path = os.path.join(parent, f".{os.path.basename(path)}.{os.getpid()}.tmp")
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, sort_keys=True, indent=2)
        fh.write("\n")
    try:
        os.link(tmp_path, path)
    except FileExistsError:
        pass
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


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
        self._cp = None
        self._fl = None
        self._mcsampler_av = None
        self._seed_everything = None
        self._detectors: tuple[str, ...] = ()
        self._deltaT: float = 0.0
        self._q_delta_t: float | None = None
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
        self._pilot_count: int = 8
        self._pilot_samples: int = 16384
        self._run_seed: int = 0
        self._run_dir: str | None = None
        self._sky_prop: Defensive2DNetworkSkyProposal | None = None
        self._sky_cp_cache: dict[str, Any] | None = None
        self._lease_overrides: dict[str, Any] = {}
        self._row_idx_queue: dict[tuple[float, ...], deque[int]] = {}
        self._pilot_cache: dict[tuple[float, ...], deque[tuple[dict[str, Any], float]]] = {}
        self._cancel_requested: bool = False
        self._closed: bool = False

    def initialize(self, ile_args: list[str], meta: dict, gpu: str | None = None) -> dict:
        self._meta = dict(meta or {})
        self._event_cfg = parse_ile_event_config(
            ile_args,
            lease_header=self._meta.get("lease_header"),
        )
        lut = validate_cupy_event_config(self._event_cfg)

        self._sky_proposal_mode = str(
            self._meta.get(
                "sky_proposal",
                os.environ.get("RIFT_RESIDENT_SKY_PROPOSAL", "network-2d"),
            )
        ).strip().lower()
        if self._sky_proposal_mode not in ("network-2d", "none"):
            raise ValueError(f"Unsupported sky_proposal mode {self._sky_proposal_mode!r}")

        self._b_tile = int(
            self._meta.get("cupy_tile", os.environ.get("RIFT_RESIDENT_CUPY_TILE", 4096))
        )
        if self._b_tile <= 0:
            raise ValueError(f"RIFT_RESIDENT_CUPY_TILE must be positive, got {self._b_tile}")

        self._pilot_count = max(
            1,
            int(self._meta.get("pilot_count", os.environ.get("RIFT_RESIDENT_PILOT_COUNT", 8))),
        )
        self._pilot_samples = max(
            1024,
            int(self._meta.get("pilot_samples", os.environ.get("RIFT_RESIDENT_PILOT_SAMPLES", 16384))),
        )
        self._run_seed = int(self._meta.get("seed", self._meta.get("run_seed", 0)))
        self._run_dir = self._meta.get("run_dir")
        self._phase_marginalization = bool(lut["phase_marginalization"])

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
        if self._sky_proposal_mode == "network-2d" and len(self._detectors) >= 2:
            loc1 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[0]).location, dtype=np.float64)
            loc2 = np.asarray(lalsim.DetectorPrefixToLALDetector(self._detectors[1]).location, dtype=np.float64)
            try:
                self._R_net = build_network_frame(loc1, loc2)
            except ValueError:
                self._R_net = None

        # Spawn CPU precompute workers BEFORE touching CuPy / CUDA.
        n_workers = self._meta.get("precompute_workers")
        self._pool = SpawnPrecomputePool(
            self._event_cfg,
            n_workers=int(n_workers) if n_workers is not None else None,
        )

        if gpu is not None:
            os.environ["CUDA_VISIBLE_DEVICES"] = str(gpu)

        sys.modules["jax"] = None
        sys.modules["jaxlib"] = None
        assert_single_gpu_stack("cupy")

        import cupy as cp

        self._cp = cp
        chk = float(cp.asnumpy((cp.arange(16, dtype=cp.float64) ** 2).sum()))
        if abs(chk - 1240.0) > 1e-9:
            self.close()
            raise RuntimeError(f"CuPy float64 self-check failed: got {chk}")

        import RIFT.likelihood.factored_likelihood as fl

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
            "phase_marginalization": bool(self._phase_marginalization),
            "time_interp": str(self._event_cfg["time_interp"]),
            "q_time_pregrid_factor": int(q_factor),
            "n_workers": self._pool.n_workers,
        }

    def _artifact_proposal_path(self) -> str | None:
        if not self._run_dir:
            return None
        return os.path.join(str(self._run_dir), "artifacts", "sky_proposal.json")

    def _load_frozen_sky_proposal_if_present(self) -> None:
        if self._sky_proposal_mode != "network-2d":
            return
        self._sky_cp_cache = None
        d_override = self._meta.get("sky_proposal_dict")
        if d_override is not None:
            self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(dict(d_override))
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._cp is not None:
                    self._R_net_cp = self._cp.asarray(self._R_net, dtype=self._cp.float64)
            return

        file_path = self._meta.get("sky_proposal_file") or self._artifact_proposal_path()
        if file_path and os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as fh:
                self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(json.load(fh))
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

    def _eval_uploaded_tile(self, uploaded, ra_cp, dec_cp, phi_cp, incl_cp, psi_cp):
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
            kwargs["q_delta_t"] = float(self._q_delta_t)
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

    def _fit_sky_proposal_from_pilot(self, pilot_items: list[tuple[tuple[float, ...], dict[str, Any]]]) -> None:
        if self._R_net_cp is None or not pilot_items:
            return
        cp = self._cp
        valid_items = [(row, pk) for row, pk in pilot_items if "_error" not in pk]
        if not valid_items:
            return

        n_pil = int(self._pilot_samples)
        pil_ct, pil_ph, pil_lw = [], [], []
        for idx, (row, pk) in enumerate(valid_items):
            p_seed = _deterministic_seed("pilot", self._run_seed, idx, row)
            rng = np.random.default_rng(p_seed)
            ct = rng.uniform(-1.0, 1.0, n_pil)
            ph = rng.uniform(0.0, 2.0 * np.pi, n_pil)
            inc = np.arccos(rng.uniform(-1.0, 1.0, n_pil))
            phi_o = rng.uniform(0.0, 2.0 * np.pi, n_pil)
            psi_o = rng.uniform(0.0, np.pi, n_pil)

            ra_c, dec_c = _network_to_equatorial_cp(
                cp.arccos(cp.clip(cp.asarray(ct, dtype=cp.float64), -1.0, 1.0)),
                cp.asarray(ph, dtype=cp.float64),
                self._R_net_cp,
                self._gmst,
                cp,
            )
            lnL_p = cp.asnumpy(
                self.eval_noloop_tiled(
                    pk,
                    ra_c,
                    dec_c,
                    cp.asarray(phi_o, dtype=cp.float64),
                    cp.asarray(inc, dtype=cp.float64),
                    cp.asarray(psi_o, dtype=cp.float64),
                )
            )
            fin = np.isfinite(lnL_p)
            if not np.any(fin):
                continue
            lse = float(logsumexp(lnL_p[fin]))
            pil_ct.append(ct)
            pil_ph.append(ph)
            pil_lw.append(np.where(fin, lnL_p - lse, -np.inf))

        if not pil_ct:
            return

        fit_seed = _deterministic_seed("fit_sky", self._run_seed, [r for r, _ in valid_items]) % (1 << 32)
        prop = Defensive2DNetworkSkyProposal(R=self._R_net, gmst=self._gmst)
        prop.fit(np.concatenate(pil_ct), np.concatenate(pil_ph), np.concatenate(pil_lw), seed=fit_seed)
        self._sky_prop = prop
        self._sky_cp_cache = None

        art_path = self._artifact_proposal_path()
        if art_path:
            _atomic_write_json_if_absent(art_path, prop.to_dict())
            if os.path.exists(art_path):
                with open(art_path, "r", encoding="utf-8") as fh:
                    self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(json.load(fh))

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

    def _integrate_2d_sky_tiled(self, pk: dict[str, Any], key_seed: int, n_tot: int) -> tuple[float, float, float, float]:
        cp = self._cp
        rng = cp.random.default_rng(int(key_seed))
        uploaded = self._upload_packed_once(pk)

        m_fin = -np.inf
        sw_fin = 0.0
        sw2_fin = 0.0
        t_like = 0.0
        use_2d = self._sky_prop is not None and self._sky_prop.is_fitted and self._R_net_cp is not None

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
            sw_fin = sw_fin * sp + float(cp.sum(wc))
            sw2_fin = sw2_fin * (sp * sp) + float(cp.sum(wc * wc))
            m_fin = m_new

        if sw_fin <= 0.0:
            return -float("inf"), float("inf"), 0.0, t_like

        lnZ = m_fin + float(math.log(sw_fin / float(n_tot)))
        neff = (sw_fin * sw_fin) / max(sw2_fin, 1e-300)
        sigma = float(math.sqrt(max(1.0 / max(neff, 1e-12) - 1.0 / float(n_tot), 0.0)))
        return lnZ, sigma, neff, t_like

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
        lease_path = lease_meta.get("lease_path")
        header_lines: list[str] = []
        raw_header = lease_meta.get("lease_header") or lease_meta.get("header")
        if raw_header:
            header_lines.append(str(raw_header))

        raw_rows = lease_meta.get("rows")
        if raw_rows is None:
            raw_rows = lease_meta.get("points")

        rows: list[tuple[float, ...]] = []
        if raw_rows is not None:
            for item in raw_rows:
                vals = item["point"] if isinstance(item, dict) and "point" in item else item
                rows.append(tuple(float(x) for x in vals[:8]))

        if lease_path and os.path.exists(str(lease_path)):
            with open(str(lease_path), "r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    if s.startswith("#"):
                        if raw_header is None:
                            header_lines.append(s)
                        continue
                    if raw_rows is None:
                        parts = s.split()
                        if len(parts) >= 8:
                            rows.append(tuple(float(x) for x in parts[:8]))

        header_str = "\n".join(header_lines) if header_lines else None
        return rows, header_str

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

        if not rows:
            self._pool.cancel_lease()
            return

        self._pool.start_lease(rows, lease_overrides=self._lease_overrides)
        for idx, row in enumerate(rows):
            self._row_idx_queue.setdefault(row, deque()).append(idx)

        self._load_frozen_sky_proposal_if_present()
        if (
            self._sky_proposal_mode == "network-2d"
            and self._R_net_cp is not None
            and (self._sky_prop is None or not self._sky_prop.is_fitted)
        ):
            n_pil = min(self._pilot_count, len(rows))
            pilot_items: list[tuple[tuple[float, ...], dict[str, Any]]] = []
            for idx in range(n_pil):
                if self._cancel_requested:
                    break
                row = rows[idx]
                packed_i, t_pre_i = self._pool.get_row(idx)
                self._row_idx_queue[row].popleft()
                self._pilot_cache.setdefault(row, deque()).append((packed_i, t_pre_i))
                pilot_items.append((row, packed_i))
            if not self._cancel_requested:
                self._fit_sky_proposal_from_pilot(pilot_items)

    def _fetch_packed(self, point_row: Sequence[float]) -> tuple[dict[str, Any], float]:
        row_key = tuple(float(x) for x in point_row[:8])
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
        if self._pool is None or self._event_cfg is None or self._cp is None:
            raise RuntimeError("CupyNoLoop2DSkyBackend.initialize() must be called before integrate_point()")
        n_tot = int(n_max_samples)
        if n_tot <= 0:
            raise ValueError(f"n_max_samples must be positive, got {n_max_samples}")
        if self._cancel_requested:
            return _failed_row(point_row, n_tot, err="cancelled")

        packed, t_pre = self._fetch_packed(point_row)
        if "_error" in packed:
            return _failed_row(point_row, n_tot, t_pre=t_pre, err=str(packed["_error"]))

        t0 = time.monotonic()
        if self._sky_proposal_mode == "none":
            lnZ_raw, sigma_val, neff_val, t_like = self._integrate_av_tiled(packed, key_seed, n_tot)
        else:
            lnZ_raw, sigma_val, neff_val, t_like = self._integrate_2d_sky_tiled(packed, key_seed, n_tot)
        self._cp.cuda.Stream.null.synchronize()
        t_int = float(time.monotonic() - t0)

        lnZ_val = float(lnZ_raw) - float(self._event_cfg["manual_logarithm_offset"])
        if not (np.isfinite(lnZ_val) and np.isfinite(sigma_val) and np.isfinite(neff_val)):
            return _failed_row(point_row, n_tot, t_pre=t_pre, t_int=t_int, t_like=t_like, err="non-finite integral result")

        return {
            "status": "OK",
            "lnL": lnZ_val,
            "sigma": float(sigma_val),
            "effsamp": float(neff_val),
            "ntotal": n_tot,
            "point": [float(x) for x in point_row],
            "t_pre": float(t_pre),
            "t_int": t_int,
            "t_like": float(t_like),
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
        if self._cp is not None:
            try:
                self._cp.get_default_memory_pool().free_all_blocks()
            except Exception:
                pass
        self._sky_cp_cache = None
        self._distmarg_fn = None
        self._tvals_cp = None

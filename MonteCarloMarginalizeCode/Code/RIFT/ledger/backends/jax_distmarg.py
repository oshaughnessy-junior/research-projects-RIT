"""Pure-JAX GPU-resident 5D + 2D-network-sky distance-marginalized backend."""

from __future__ import annotations

from collections import deque
import copy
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


def validate_jax_event_config(event_cfg: dict[str, Any]) -> None:
    """Fail closed on unsupported calibration or phase marginalization options."""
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
    """GPU-resident pure-JAX 5D distance-marginalized integrator with 2D network sky IS."""

    name = "jax-distmarg-2dsky"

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
        self._data0 = None
        self._sky_proposal_mode: str = "network-2d"
        self._pilot_count: int = 8
        self._pilot_samples: int = 16384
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
        self._meta = dict(meta or {})
        self._event_cfg = parse_ile_event_config(
            ile_args,
            lease_header=self._meta.get("lease_header"),
        )
        validate_jax_event_config(self._event_cfg)

        self._sky_proposal_mode = str(
            self._meta.get(
                "sky_proposal",
                os.environ.get("RIFT_RESIDENT_SKY_PROPOSAL", "network-2d"),
            )
        ).strip().lower()
        if self._sky_proposal_mode not in ("network-2d", "none"):
            raise ValueError(f"Unsupported sky_proposal mode {self._sky_proposal_mode!r}")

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

        sys.modules["cupy"] = None
        assert_single_gpu_stack("jax")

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

        jcore.set_distmarg_gh_nodes(int(self._meta.get("distmarg_gh_nodes", 32)))
        self._x_grid, self._lw_grid = jcore.make_distance_grid(
            float(self._event_cfg["d_min"]),
            float(self._event_cfg["d_max"]),
            n_grid=int(self._meta.get("dist_n_grid", 256)),
            d_prior=str(self._event_cfg["d_prior"]),
            distMpcRef=float(jcore.DIST_MPC_REF),
        )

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
            "device": str(jax.devices()[0]),
            "jax_backend": default_backend,
            "sky_proposal": self._sky_proposal_mode,
            "network_frame": self._R_net is not None,
            "time_interp": str(self._event_cfg["time_interp"]),
            "q_time_pregrid_factor": int(self._event_cfg["q_time_pregrid_factor"]),
            "n_workers": self._pool.n_workers,
        }

    def _artifact_proposal_path(self) -> str | None:
        if not self._run_dir:
            return None
        return os.path.join(str(self._run_dir), "artifacts", "sky_proposal.json")

    def _load_frozen_sky_proposal_if_present(self) -> None:
        if self._sky_proposal_mode != "network-2d":
            return
        d_override = self._meta.get("sky_proposal_dict")
        if d_override is not None:
            self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(dict(d_override))
            if self._sky_prop.R is not None:
                self._R_net = np.asarray(self._sky_prop.R, dtype=np.float64)
                self._gmst = float(self._sky_prop.gmst)
                if self._jnp is not None:
                    self._R_net_jnp = self._jnp.asarray(self._R_net, dtype=self._jnp.float64)
            return

        file_path = self._meta.get("sky_proposal_file") or self._artifact_proposal_path()
        if file_path and os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as fh:
                self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(json.load(fh))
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
        n_pil = max(chunk_pil, int(math.ceil(self._pilot_samples / chunk_pil)) * chunk_pil)

        valid_items = [(row, pk) for row, pk in pilot_items if "_error" not in pk]
        if not valid_items:
            return
        self._ensure_data0(valid_items[0][1])
        eval_pilot = self._compile_pilot_chunk_kernel(chunk_pil)

        pil_ct, pil_ph, pil_lw = [], [], []
        for idx, (row, pk) in enumerate(valid_items):
            p_seed = _deterministic_seed("pilot", self._run_seed, idx, row)
            rng = np.random.default_rng(p_seed)
            ct = rng.uniform(-1.0, 1.0, n_pil)
            ph = rng.uniform(0.0, 2.0 * np.pi, n_pil)
            inc = np.arccos(rng.uniform(-1.0, 1.0, n_pil))
            psi = rng.uniform(0.0, np.pi, n_pil)
            phi_orb = rng.uniform(0.0, 2.0 * np.pi, n_pil)

            ra_j, dec_j = jcoords.network_to_equatorial(
                jnp.arccos(jnp.clip(jnp.asarray(ct), -1.0, 1.0)),
                jnp.asarray(ph),
                self._R_net_jnp,
                self._gmst,
            )
            payload = self._to_jax_payload(pk)
            lnL_p = np.asarray(
                eval_pilot(
                    payload,
                    ra_j.reshape(-1, chunk_pil),
                    dec_j.reshape(-1, chunk_pil),
                    jnp.asarray(psi.reshape(-1, chunk_pil)),
                    jnp.asarray(inc.reshape(-1, chunk_pil)),
                    jnp.asarray(phi_orb.reshape(-1, chunk_pil)),
                ),
                dtype=np.float64,
            )
            fin = np.isfinite(lnL_p)
            if not np.any(fin):
                continue
            lse = float(logsumexp(lnL_p[fin]))
            lw_rel = np.where(fin, lnL_p - lse, -np.inf)
            pil_ct.append(ct)
            pil_ph.append(ph)
            pil_lw.append(lw_rel)

        if not pil_ct:
            return

        fit_seed = _deterministic_seed("fit_sky", self._run_seed, [r for r, _ in valid_items]) % (1 << 32)
        prop = Defensive2DNetworkSkyProposal(R=self._R_net, gmst=self._gmst)
        prop.fit(np.concatenate(pil_ct), np.concatenate(pil_ph), np.concatenate(pil_lw), seed=fit_seed)
        self._sky_prop = prop

        art_path = self._artifact_proposal_path()
        if art_path:
            _atomic_write_json_if_absent(art_path, prop.to_dict())
            if os.path.exists(art_path):
                with open(art_path, "r", encoding="utf-8") as fh:
                    self._sky_prop = Defensive2DNetworkSkyProposal.from_dict(json.load(fh))

    def _sky_gpu_tuple(self):
        if self._sky_gpu_params is not None:
            return self._sky_gpu_params
        if self._sky_prop is None or not self._sky_prop.is_fitted or self._R_net_jnp is None:
            return None
        jnp = self._jnp
        prop = self._sky_prop
        m_r, s_r, m_g, s_g, j_g = prop.image_offsets()
        self._sky_gpu_params = (
            float(prop.w_prior),
            float(prop.w_ring),
            float(prop.w_gmm),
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
        log_w_prior_0 = -_LOG_4PI

        def _reflect_cos_j(c):
            u = jnp.mod(c + 1.0, 4.0)
            return jnp.where(u <= 2.0, u - 1.0, 3.0 - u)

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
            (
                w_prior, w_ring, w_gmm, phi_shift,
                log_rw, ring_mu, ring_sd,
                log_gw, gmm_mu, gmm_chol, gmm_inv, gmm_lnorm,
                m_r, s_r, m_g, s_g, j_g,
            ) = sky_params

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

            lw_p = math.log(max(w_prior, 1e-300)) if w_prior > 0.0 else -jnp.inf
            lw_r = math.log(max(w_ring, 1e-300)) if w_ring > 0.0 else -jnp.inf
            lw_g = math.log(max(w_gmm, 1e-300)) if w_gmm > 0.0 else -jnp.inf
            log_q = jax.scipy.special.logsumexp(
                jnp.stack([
                    jnp.full(ct.shape, lw_p + log_w_prior_0, dtype=jnp.float64),
                    lw_r + lp_r,
                    lw_g + lp_g,
                ], axis=0),
                axis=0,
            )
            lw_sky = log_w_prior_0 - log_q

            ph_n = jnp.mod(ph_s + phi_shift, 2.0 * jnp.pi)
            ra, dec = jcoords.network_to_equatorial(jnp.arccos(ct), ph_n, R_net, gmst)

            k_i, k_ph, k_ps = jax.random.split(k_ex, 3)
            incl = jnp.arccos(jax.random.uniform(k_i, (S,), minval=-1.0, maxval=1.0, dtype=jnp.float64))
            phi = jax.random.uniform(k_ph, (S,), minval=0.0, maxval=2.0 * jnp.pi, dtype=jnp.float64)
            psi = jax.random.uniform(k_ps, (S,), minval=0.0, maxval=jnp.pi, dtype=jnp.float64)
            return ra, dec, psi, incl, phi, lw_sky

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
                if isinstance(item, dict) and "point" in item:
                    vals = item["point"]
                else:
                    vals = item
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
        if self._pool is None or self._event_cfg is None:
            raise RuntimeError("JaxDistMarg2DSkyBackend.initialize() must be called before integrate_point()")
        n_tot = int(n_max_samples)
        if n_tot <= 0:
            raise ValueError(f"n_max_samples must be positive, got {n_max_samples}")
        if self._cancel_requested:
            return _failed_row(point_row, n_tot, err="cancelled")

        packed, t_pre = self._fetch_packed(point_row)
        if "_error" in packed:
            return _failed_row(point_row, n_tot, t_pre=t_pre, err=str(packed["_error"]))

        t0 = time.monotonic()
        self._ensure_data0(packed)
        integrate_fn, _n_chunks, _chunk_size, use_2d = self._get_integrate_kernel(n_tot)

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

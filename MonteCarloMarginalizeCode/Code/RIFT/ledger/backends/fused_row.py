"""Ledger rows in three GPU kernels (engine setting ``integrator`` = "fused" of the CuPy backend).

The tiled integrator of cupy_noloop.py evaluates a tile through about two hundred small CuPy
kernels and keeps (draws, times) arrays between them.  Here ``RIFT/likelihood/cuda_ledger_row.cu``
holds the whole integrand of a draw: the draw itself, the sky proposal's density, the harmonics,
the antenna factors and the self term in one kernel, the mode sum in a second, and the time stencil,
distance table and time integral in a third.  Only ln L and the log prior-to-proposal ratio of
each draw return to the host, which reduces them.

What fixes a row.  Draw i of a row is a function of the row's key seed and i alone (a counter-based
generator), and nothing passes between draws, so the ln L of a draw has the same bits whichever rows
and however many draws share a call.  Each row is then summed on the host over its own draws, tile by
tile (``cupy_tile``), which is also where a target sigma may stop it.  ``fused_rows``, the number
of lease rows evaluated in one call, therefore changes no row.

The draws are not those of the tiled integrator, so a run keeps one integrator: the setting is in
engine.json.  Supported: n_cal = 1, sampled phase, time-independent U and V, the 'nearest', 'cubic'
(with a whole-number Q pregrid) and 'sinc' stencils, and Simpson, trapezoid, bandlimited or peak-local
time integration.  Bandlimited and peak-local use the same fused draw, mode and stencil kernels, then
the NoLoop adaptive quadrature with a fused lookup kernel on both coarse and refined grids.

With ``angle_proposal`` "ridge" (opt-in) a fourth kernel draws inclination, orbital phase and polarization
given each draw's sky, from the peak of its own mode sums, instead of from the prior.  The other
kernels then score the draw as before, and the weight carries the prior-to-proposal ratio.

With ``joint_azimuth`` "integrated" (opt-in) a row is the average of the likelihood over the common azimuth of
both in-plane spins about L as well.  Its precompute holds filters split by co-precessing order
(lean_precompute.split_row), which combine linearly into an ordinary row's Q, U and V at any azimuth, so the kernels
see AZIMUTHS points in place of one.  See FusedRows.integrate_azimuths.
"""
from __future__ import annotations

import copy
import json
import math
import os
import time
from typing import Any, Sequence

import numpy as np

from RIFT.ledger.extrinsic import reservoir_step

INTEGRATORS = ("fused",)
ANGLE_PROPOSALS = ("ridge",)
JOINT_AZIMUTHS = ("integrated",)
# Of a joint_azimuth row; all three change it.  The offset of its equally spaced azimuths and the seeds of its draws
# come from the row's key seed.
AZIMUTHS = 32
AZIMUTH_PILOT = 64                 # draws at each azimuth that only decide where the others go
AZIMUTH_BLOCK = 64                 # draws of one block: an azimuth gets one or more of them
AZIMUTH_MIN_DRAWS = AZIMUTHS * (AZIMUTH_PILOT + 2 * AZIMUTH_BLOCK)
_AZIMUTH_STREAM = 0x415A494D
ANGLE_NODES, ANGLE_TIMES, ANGLE_UNIFORM = 64, 16, 0.1      # of the "ridge" proposal; they change the rows
ANGLE_SCAN_S = 1e-3                # spacing of its search for the peak time
_ANGLE_THREADS = 64
SHARED_BYTES = 48 * 1024           # shared memory a block can have, on any card
FUSED_ROWS_DEFAULT = 1
KERNEL_FILE = os.path.join("likelihood", "cuda_ledger_row.cu")
# Draws in one kernel call; more are done in several.  No effect on a row.  It bounds the memory:
# a draw keeps 16 bytes per detector and mode, 44 MB for 65536 draws of 2 detectors and 21 modes.
MAX_DRAWS_PER_CALL = 65536
BANDLIMITED_DRAWS = 16384          # per row, including extensions after the target-sigma floor
MIX_BYTES = 256 * 2 ** 20          # mode-summed samples held at once, between draw_mix and draw_lnL: no effect on a row
_GROUP = 16                        # draws that share the reads of Q (GROUP in the kernel file)
_THREADS = 128                     # threads per draw of the time integral: part of the summation order
_SEGMENT = 512                     # time samples per piece: bounds the kernel's shared memory

_INTS = ("ndet", "nlm", "npts", "ntaps", "tap_first", "stride", "interp", "nseg",
         "nring", "nmr", "ngmm", "nmg", "njg", "nterm", "lut_ns", "lut_nt")
_DBLS = ("tval0", "q_dt", "gmst_like", "gmst_sky", "phi_shift", "w_prior", "w_ring", "w_gmm",
         "lut_s0", "lut_smax", "lut_ids", "lut_t0", "lut_tmax", "lut_idt", "bref", "sqrt_bmax", "xmin", "xmax")
RUN_DTYPE = np.dtype([(k, "<i4") for k in _INTS] + [(k, "<f8") for k in _DBLS])


def angle_shared(nlm: int, ndet: int, mmax: int) -> int:
    """Floats of shared memory of the "ridge" kernel without its threads' own: ANGLE_SHARED of the kernel file."""
    nm = 2 * mmax + 1
    return (2 * (nlm * (nlm + 1) + 2 * (4 * mmax + 1) + ANGLE_TIMES * (nlm + nm) + 32 * nm)
            + 64 + ANGLE_NODES + 6 * ANGLE_TIMES + 6 * nlm + 3 * 6 * 8 + 2 * ndet)


def ylm_table(modes: Sequence[tuple[int, int]]) -> tuple[np.ndarray, np.ndarray, np.ndarray, int]:
    """Spin -2 harmonics as sums over the half angle: Y_lm = e^{i m phi} sum_k c_k cos^p_k sin^q_k.
    Returns (terms per mode, m, table of (c, p, q) with ``nterm`` slots per mode, nterm)."""
    f = math.factorial
    rows = []
    for l, m in modes:
        norm = math.sqrt((2 * l + 1) / (4.0 * math.pi)) * math.sqrt(f(l + m) * f(l - m) * f(l + 2) * f(l - 2))
        rows.append([((-1) ** k * norm / (f(l + m - k) * f(l - 2 - k) * f(k) * f(k - m + 2)),
                      2 * l + m - 2 - 2 * k, 2 * k - m + 2) for k in range(max(0, m - 2), min(l + m, l - 2) + 1)])
    nterm = max(len(r) for r in rows)
    tab = np.zeros((len(rows), nterm, 3))
    for j, r in enumerate(rows):
        tab[j, :len(r)] = r
    return (np.array([len(r) for r in rows], dtype=np.int32), np.array([m for _, m in modes], dtype=np.int32), tab, nterm)


def azimuth_words(seed, n: int) -> np.ndarray:
    """``n`` 64-bit words fixed by a row's key seed (or a pilot point's): the azimuths' offset and the draws' seeds."""
    return np.random.SeedSequence([int(seed), _AZIMUTH_STREAM]).generate_state(int(n), np.uint64)


def azimuth_blocks(x: np.ndarray, nblk: int) -> np.ndarray:
    """Blocks for each azimuth, ``nblk`` in all and at least one each, from the pilot's log weights x[azimuth, draw]: nine
    tenths in proportion to the azimuth's standard deviation, a tenth evenly."""
    K, top = len(x), np.max(x)
    share = np.full(K, 1.0 / K)
    if np.isfinite(top):
        w = np.exp(x - top)
        m, v = np.mean(w, axis=1), np.var(w, axis=1)
        need = np.sqrt(np.maximum(v, 0.5 * m * m))         # a pilot of equal weights does not mean no variance
        share = 0.9 * need / np.sum(need) + 0.1 / K
    want = share * (nblk - K)
    n = np.floor(want).astype(int)
    n[np.argsort(n - want, kind="stable")[:nblk - K - int(np.sum(n))]] += 1       # the largest remainders
    return n + 1


def sky_table(prop) -> tuple[np.ndarray, dict[str, Any]]:
    """The fitted sky proposal's arrays end to end, in the order draw_setup reads them, and its scalars."""
    m_r, s_r, m_g, s_g, j_g = prop.image_offsets()
    rw, gw = np.asarray(prop.ring_w, dtype=float), np.asarray(prop.gmm_w, dtype=float)
    sd, ch, inv = np.asarray(prop.ring_sd, dtype=float), np.asarray(prop.gmm_chol), np.asarray(prop.gmm_inv)
    parts = [np.cumsum(rw), rw / (sd * math.sqrt(2.0 * math.pi) * 2.0 * math.pi), prop.ring_mu, 1.0 / sd, sd,
             np.cumsum(gw), gw * np.exp(prop.gmm_lnorm), prop.gmm_mu,
             np.stack([ch[:, 0, 0], ch[:, 1, 0], ch[:, 1, 1]], axis=1),
             np.stack([inv[:, 0, 0], inv[:, 0, 1], inv[:, 1, 1]], axis=1), m_r, s_r, m_g, s_g, j_g]
    scal = dict(nring=len(rw), nmr=len(m_r), ngmm=len(gw), nmg=len(m_g), njg=len(j_g), phi_shift=float(prop.phi_shift),
                w_prior=float(prop.w_prior), w_ring=float(prop.w_ring), w_gmm=float(prop.w_gmm))
    return np.concatenate([np.asarray(p, dtype=np.float64).ravel() for p in parts]), scal


class CudaKernels:
    """The kernels on the GPU."""

    def __init__(self, cp):
        import RIFT

        self.xp, self._pinned = cp, None
        with open(os.path.join(os.path.dirname(RIFT.__file__), KERNEL_FILE), encoding="utf-8") as f:
            mod = cp.RawModule(code=f.read())
        self._setup, self._mix, self._lnL = (mod.get_function(n) for n in ("draw_setup", "draw_mix", "draw_lnL"))

        self._distance = mod.get_function("distance_grid")
        self._angles = mod.get_function("draw_angles")

    def distance(self, *args):
        rows, cols = int(args[4]), int(args[5])
        if rows <= 0 or cols <= 0:
            return
        self._distance((rows,), (min(_THREADS, cols),), args)

    def setup(self, n_draws, *args):
        self._setup(((n_draws + 127) // 128,), (128,), args)

    def angles(self, n_draws, *args, shared_floats):
        size = 48 + 4 * int(shared_floats + 2 * _ANGLE_THREADS)
        if size > SHARED_BYTES:
            raise ValueError("angle_proposal needs %d bytes of shared memory for these modes, and a GPU block has %d: "
                             "lower l_max or leave the option off" % (size, SHARED_BYTES))
        self._angles((int(n_draws),), (_ANGLE_THREADS,), args, shared_mem=size)

    def mix(self, P, g0, n_groups, *args, ndet, nlm):
        self._mix((n_groups * ndet,), (_THREADS,), (P, g0) + args, shared_mem=8 * 2 * _GROUP * nlm)

    def lnL(self, P, e0, n_draws, *args, shared_doubles):
        self._lnL((int(n_draws),), (_THREADS,), (P, e0) + args, shared_mem=8 * int(shared_doubles + _THREADS))

    def host(self, a):
        return a.get()

    def free_memory(self):
        """Give the memory no array uses back to the device and the host."""
        self._pinned = None
        for pool in (self.xp.get_default_memory_pool(), self.xp.get_default_pinned_memory_pool()):
            pool.free_all_blocks()

    def stack(self, arrs):
        """np.stack of complex host arrays, on the device, through one page-locked buffer kept for the
        purpose: a fresh one for each call costs more in page faults than the copy."""
        shape = (len(arrs),) + arrs[0].shape
        size = int(np.prod(shape))
        if self._pinned is None or len(self._pinned) < size:
            mem = self.xp.cuda.alloc_pinned_memory(16 * size)
            self._pinned = np.frombuffer(mem, dtype=np.complex128, count=size)
        host = self._pinned[:size].reshape(shape)
        np.stack(arrs, out=host)
        out = self.xp.empty(shape, dtype=np.complex128)
        out.set(host)
        self.xp.cuda.get_current_stream().synchronize()       # the buffer is written again right away
        return out


class FusedRows:
    """Evaluates and integrates ledger rows with the kernels of ``kernels`` (CudaKernels, or a host build)."""

    def __init__(self, kernels, detectors, geometry, event_cfg, lut, tref, gmst_like, tvals, deltaT, q_dt, time_weights,
                 dist_mpc_ref, sinc_halfwidth, rows_per_call=FUSED_ROWS_DEFAULT, bandlimited=False,
                 bandlimited_prune_nats=None, angle_proposal=None, time_quadrature=None, joint_azimuth=None):
        if angle_proposal not in (None,) + ANGLE_PROPOSALS:
            raise ValueError(f"unknown angle_proposal {angle_proposal!r} (fail-closed)")
        self._angle_proposal = angle_proposal
        if joint_azimuth not in (None,) + JOINT_AZIMUTHS:
            raise ValueError(f"unknown joint_azimuth {joint_azimuth!r} (fail-closed)")
        self._joint_azimuth = joint_azimuth
        # Time samples between the ridge proposal's trial peak times.  Its weights for the inclination use every second
        # sample about the peak it found, so on the 1 ms grid it can miss a peak narrower than a sample.  Trying every
        # sample makes that rarer, not impossible; the azimuths of one row would differ widely in efficiency without it.
        self._angle_scan = 1 if joint_azimuth else max(1, int(round(ANGLE_SCAN_S / float(deltaT))))
        if time_quadrature is not None:
            if time_quadrature not in ("simpson", "trapezoid", "bandlimited", "peak-local"):
                raise ValueError(f"integrator 'fused' has no time_quadrature {time_quadrature!r} (fail-closed)")
            if bandlimited and time_quadrature != "bandlimited":
                raise ValueError(
                    f"conflicting bandlimited=True and time_quadrature={time_quadrature!r} (fail-closed)"
                )
            self._time_quadrature = str(time_quadrature)
        else:
            self._time_quadrature = "bandlimited" if bandlimited else None
        self._bandlimited = self._time_quadrature == "bandlimited"
        self._deltaT = float(deltaT)
        if bandlimited_prune_nats is not None:
            if not self._adaptive_time:
                raise ValueError(
                    "bandlimited_prune_nats requires bandlimited=True or time_quadrature in ('bandlimited', 'peak-local') (fail-closed)"
                )
            if isinstance(bandlimited_prune_nats, bool) or not math.isfinite(float(bandlimited_prune_nats)) or float(bandlimited_prune_nats) < 20.0:
                raise ValueError(f"bandlimited_prune_nats must be a finite number >= 20.0, got {bandlimited_prune_nats!r} (fail-closed)")
            self._prune_nats = float(bandlimited_prune_nats)
        else:
            self._prune_nats = None
        self.k, self.xp = kernels, kernels.xp
        xp = self.xp
        self.detectors, self.tref = tuple(detectors), float(tref)
        self.rows_per_call = int(rows_per_call)
        interp = str(event_cfg["time_interp"])
        q_dt = float(deltaT if q_dt is None else q_dt)
        ratio = float(deltaT) / q_dt
        stride = int(round(ratio))
        if abs(ratio - stride) > 1e-12 * max(1.0, abs(ratio)) or (stride != 1 and interp != "cubic"):
            raise ValueError(f"integrator 'fused': no {interp} stencil on a Q grid of spacing 1/{ratio:g} sample (fail-closed)")
        taps = {"nearest": (0, 1, 0), "cubic": (1, 4, -1), "sinc": (2, 2 * sinc_halfwidth, 1 - sinc_halfwidth)}
        if interp not in taps:
            raise ValueError(f"integrator 'fused': unknown time_interp {interp!r} (fail-closed)")
        if len(self.detectors) > 6:
            raise ValueError("integrator 'fused' takes at most 6 detectors (fail-closed)")
        s, t, lnI = lut["s_array"], lut["t_array"], np.asarray(lut["lnI_array"], dtype=np.float64)
        self.run = np.zeros(1, dtype=RUN_DTYPE)
        dmin, dmax = float(event_cfg.get("d_min", lut["dmin"])), float(event_cfg.get("d_max", lut["dmax"]))
        self._set(ndet=len(self.detectors), npts=len(tvals), interp=taps[interp][0], ntaps=taps[interp][1],
                  tap_first=taps[interp][2], stride=stride, nseg=_SEGMENT, tval0=float(tvals[0]),
                  q_dt=q_dt, gmst_like=float(gmst_like), lut_ns=lnI.shape[0], lut_nt=lnI.shape[1],
                  lut_s0=float(s[0]), lut_smax=float(s[-1]), lut_ids=1.0 / float(s[1] - s[0]),
                  lut_t0=float(t[0]), lut_tmax=float(t[-1]), lut_idt=1.0 / float(t[1] - t[0]), bref=float(lut["bref"]),
                  sqrt_bmax=math.sqrt(float(lut["bmax"])), xmin=float(dist_mpc_ref) / dmax, xmax=float(dist_mpc_ref) / dmin)
        self._lut = xp.asarray(np.ascontiguousarray(lnI.T))
        self._wt = xp.asarray(np.ascontiguousarray(np.asarray(time_weights, dtype=np.float64)))
        self._det = xp.asarray(np.array([np.concatenate([np.ravel(geometry[d][0]), np.ravel(geometry[d][1])])
                                         for d in self.detectors], dtype=np.float64))
        self._sky_of, self._sky, self._R = None, None, None
        self._ylm: dict[tuple, tuple] = {}
        self._lease: list[tuple] = []
        self._ahead: dict[tuple, Any] = {}
        self._alone, self._fetched = False, {}      # after a failed call: one row per call, and its precompute

    @property
    def _adaptive_time(self):
        return bool(self._bandlimited or getattr(self, "_time_quadrature", None) == "peak-local")

    def _set(self, **kw):
        for name, val in kw.items():
            self.run[name] = val

    def set_sky(self, prop, R, gmst):
        """Use the fitted proposal ``prop`` (network frame R) for the draws of later calls."""
        if self._sky_of is not prop:
            tab, scal = sky_table(prop)
            self._sky, self._sky_of = self.xp.asarray(tab), prop
            self._R = self.xp.asarray(np.ascontiguousarray(np.asarray(R, dtype=np.float64)))
            self._set(gmst_sky=float(gmst), **scal)

    def _stack(self, packs, part):
        """Entry ``part`` of every row and detector as one array [row and detector]...."""
        arrs = [pk[d][part] for pk in packs for d in self.detectors]
        if any(hasattr(a, "get") for a in arrs):    # already on the device
            return self.xp.stack([self.xp.asarray(a, dtype=np.complex128) for a in arrs])
        return self.k.stack(arrs)

    def upload(self, packs):
        """The rows' Q, U, V and epochs as the kernels take them.  Every row and detector must have
        the same modes and Q length."""
        if self._joint_azimuth:
            raise ValueError("joint_azimuth rows go through at_azimuths (fail-closed)")
        modes = [tuple(tuple(int(x) for x in lm) for lm in pk[d][4]) for pk in packs for d in self.detectors]
        nq = {int(pk[d][0].shape[0]) for pk in packs for d in self.detectors}
        if len(set(modes)) != 1 or len(nq) != 1:
            raise ValueError("integrator 'fused': detectors or rows with different modes or Q lengths (fail-closed)")
        self._load_ylm(modes[0])
        dt = np.array([[self.tref - float(pk[d][3]) for d in self.detectors] for pk in packs], dtype=np.float64)
        return dict(nrow=len(packs), nq=nq.pop(), modes=modes[0], Q=self._stack(packs, 0), U=self._stack(packs, 1),
                    V=self._stack(packs, 2), dt=self.xp.asarray(dt))

    def _load_ylm(self, modes):
        if modes not in self._ylm:
            cnt, m, tab, nterm = ylm_table(modes)
            if len(cnt) > 80 or max(l for l, _ in modes) > 8:
                raise ValueError("integrator 'fused' takes at most 80 modes, up to l = 8 (fail-closed)")
            self._ylm[modes] = (tuple(self.xp.asarray(x) for x in (cnt, m, tab)), len(cnt), nterm)

    def evaluate(self, up, seeds, i0, n, angles=None, want_kappa=False, min_refine_lnLs=None):
        """(ln L, log p/q of the angles, angles) of draws i0 .. i0 + n - 1 of each row, or of the given
        ``angles`` (row * n + draw, 5: ra, dec, phiref, incl, psi).  ln L and log p/q come back as NumPy
        arrays (row, draw); the angles stay on the device, (row * n + draw, 5).  With ``want_kappa``
        returns (kappa(t), rho) of the draws at the reference distance instead, on the device."""
        xp, run, nrow = self.xp, self.run, up["nrow"]
        ylm, nlm, nterm = self._ylm[up["modes"]]
        self._set(nlm=nlm, nterm=nterm)
        tot, nd = nrow * n, int(run["ndet"][0])
        ang = xp.empty((tot, 5)) if angles is None else xp.ascontiguousarray(xp.asarray(angles, dtype=np.float64))
        buf = xp.empty((3, tot))                    # ln p/q, rho, ln L
        first, frac = xp.empty((tot, nd), dtype=np.int32), xp.empty((tot, nd))
        A = xp.empty((tot, nd, nlm), dtype=np.complex128)
        P = xp.asarray(run.view(np.uint8))
        sky, R = (self._sky, self._R) if angles is None else (self._det, self._det)      # unread for given angles
        keys = xp.asarray(np.asarray(seeds, dtype=np.uint64))
        self.k.setup(tot, P, np.int32(nrow), np.int32(n), np.int32(i0), np.int32(angles is not None), sky, R,
                     keys, self._det, up["dt"], *ylm, up["U"], up["V"], ang, buf[0], buf[1], first, frac, A)
        if angles is None and self._angle_proposal:
            # The sky is drawn; now the orientation given it, and the setup again for the finished draws.
            self._draw_angles(P, up, keys, tot, n, i0, ang, buf[0])
            self.k.setup(tot, P, np.int32(nrow), np.int32(n), np.int32(i0), np.int32(1), self._det, self._det,
                         keys, self._det, up["dt"], *ylm, up["U"], up["V"], ang, xp.empty(tot), buf[1], first, frac, A)
        emit = want_kappa or self._adaptive_time
        out = xp.empty((tot, int(run["npts"][0]))) if emit else buf[2]
        ntaps, npts = int(run["ntaps"][0]), int(run["npts"][0])
        ncf, per_row = (npts - 1) * int(run["stride"][0]) + ntaps, -(-n // _GROUP)
        some = max(1, MIX_BYTES // (8 * _GROUP * nd * ncf))
        c = None
        for g0 in range(0, nrow * per_row, some):
            g1 = min(nrow * per_row, g0 + some)
            e0, e1 = (g // per_row * n + g % per_row * _GROUP for g in (g0, g1))
            c = xp.empty((e1 - e0, nd, ncf)) if c is None or len(c) != e1 - e0 else c
            self.k.mix(P, np.int32(g0), np.int32(g1 - g0), np.int32(e0), np.int32(n), np.int32(up["nq"]), up["Q"], A, first, c,
                       ndet=nd, nlm=nlm)
            self.k.lnL(P, np.int32(e0), np.int32(e1 - e0), self._wt, self._lut, c, buf[1], frac, np.int32(emit), out,
                       shared_doubles=ntaps * nd + int(run["nseg"][0]))
        if want_kappa:
            return out, buf[1]
        if self._adaptive_time:
            if min_refine_lnLs is not None and len(min_refine_lnLs) != nrow:
                raise ValueError(
                    f"min_refine_lnLs length ({len(min_refine_lnLs)}) must match nrow ({nrow})"
                )
            self._integrate_time(P, out, buf, n, min_refine_lnLs=min_refine_lnLs)
        got = self.k.host(buf)
        return got[2].reshape(nrow, n), got[0].reshape(nrow, n), ang

    def _draw_angles(self, P, up, keys, tot, n, i0, ang, lpq):
        """Replace the orientation of the draws ``ang`` by draws of the "ridge" proposal of
        cuda_ledger_row.cu, and add its log prior-to-proposal ratio to ``lpq``."""
        ylm, nlm, _ = self._ylm[up["modes"]]
        mmax = max(abs(m) for _, m in up["modes"])
        nd = len(self.detectors)
        opt = self.xp.asarray(np.array([ANGLE_UNIFORM, 0.5 if self._bandlimited else 0.1]))
        self.k.angles(tot, P, np.int32(up["nrow"]), np.int32(n), np.int32(i0), keys, self._det, up["dt"], *ylm, up["U"],
                      up["V"], up["Q"], np.int32(up["nq"]), np.int32(mmax), np.int32(ANGLE_NODES), np.int32(ANGLE_TIMES),
                      np.int32(self._angle_scan), opt, ang, lpq, shared_floats=angle_shared(nlm, nd, mmax))

    def _integrate_time(self, P, kappa, buf, n, min_refine_lnLs=None):
        from RIFT.likelihood import factored_likelihood as fl

        xp = self.xp

        def distance(k, rho):
            # Reflected FFT slices (2-D) and peak-local crest/tail vectors (1-D) need not be
            # contiguous.  rho is constant along time on 2-D calls and per-point on 1-D calls.
            k_arr = xp.asarray(k, dtype=np.float64)
            if k_arr.size == 0:
                return xp.empty(k_arr.shape, dtype=np.float64)
            if k_arr.ndim == 1:
                rho_arr = xp.asarray(rho, dtype=np.float64)
                if rho_arr.ndim == 2 and rho_arr.shape[1] == 1:
                    rho_arr = rho_arr[:, 0]
                rho_1d = xp.ascontiguousarray(xp.broadcast_to(rho_arr, k_arr.shape))
                result = xp.empty((len(k_arr), 1), dtype=np.float64)
                self.k.distance(P, self._lut, xp.ascontiguousarray(k_arr[:, None]), rho_1d,
                                np.int32(len(k_arr)), np.int32(1), result)
                return result[:, 0]
            if k_arr.ndim == 2:
                rho_arr = xp.asarray(rho, dtype=np.float64)
                rho_col = rho_arr[:, 0] if rho_arr.ndim == 2 else rho_arr
                rho_1d = xp.ascontiguousarray(xp.broadcast_to(rho_col, (len(k_arr),)))
                result = xp.empty(k_arr.shape, dtype=np.float64)
                self.k.distance(P, self._lut, xp.ascontiguousarray(k_arr), rho_1d,
                                np.int32(len(k_arr)), np.int32(k_arr.shape[1]), result)
                return result
            raise ValueError(f"distance callback expects 1-D or 2-D kappa, got shape {k_arr.shape}")

        # Keep quadrature groups independent of the other lease rows, even on single-key replay.
        if getattr(self, "_time_quadrature", None) == "peak-local":
            from RIFT.likelihood.time_marginalization_peak_local import time_marginalize_peak_local
            fn = time_marginalize_peak_local
            simps = fl.time_quadrature_rule("peak-local", xp)
        else:
            from RIFT.likelihood.time_marginalization_quadrature import time_marginalize_bandlimited
            fn = time_marginalize_bandlimited
            simps = fl.time_quadrature_rule("bandlimited", xp)
        for row_idx, start in enumerate(range(0, len(kappa), n)):
            sl = slice(start, start + n)
            floor = None if min_refine_lnLs is None else min_refine_lnLs[row_idx]
            buf[2, sl] = fn(
                kappa[sl], buf[1, sl, None], self._deltaT, distance,
                phase_marginalization=False, simps=simps, xpy=xp,
                min_refine_lnL=floor)

    # -- joint azimuth of the in-plane spins -----------------------------------------------------
    def at_azimuths(self, pk, phis):
        """``upload`` of ordinary rows: the point of the split filters ``pk`` with both in-plane spins turned by each of ``phis``."""
        from .lean_precompute import azimuth_maps

        xp, K, nd = self.xp, len(phis), len(self.detectors)
        J = [tuple(int(x) for x in j) for j in pk[self.detectors[0]][4]]
        if len(J[0]) != 3 or any([tuple(j) for j in pk[d][4]] != J or pk[d][0].shape != pk[self.detectors[0]][0].shape
                                 for d in self.detectors):
            raise ValueError("joint_azimuth: not split filters, or detectors with different ones (fail-closed)")
        maps = [azimuth_maps(J, float(phi)) for phi in phis]
        modes, T, S = tuple(maps[0][0]), np.array([m[1] for m in maps]), np.array([m[2] for m in maps])
        self._load_ylm(modes)
        n, nq = len(modes), pk[self.detectors[0]][0].shape[0]
        Q = xp.empty((K, nd, nq, n), dtype=np.complex128)
        U, V = np.empty((2, K, nd, n, n), dtype=np.complex128)
        Tc, Sc = np.conj(T), np.conj(S)
        Tt, St = np.swapaxes(T, 1, 2), np.swapaxes(S, 1, 2)
        for d, det in enumerate(self.detectors):
            q, u, v = xp.asarray(pk[det][0]), np.asarray(pk[det][1]), np.asarray(pk[det][2])
            # h = T g + S g*, Q = <h|d>, U = <h|h>, V = <h*|h>, and <g*|g*> = U*, <g|g*> = V*
            Q[:, d] = q @ xp.asarray(np.swapaxes(Tc, 1, 2)) + xp.conj(q) @ xp.asarray(np.swapaxes(Sc, 1, 2))
            U[:, d] = Tc @ u @ Tt + Sc @ u.conj() @ St + Sc @ v @ Tt + Tc @ v.conj() @ St
            V[:, d] = S @ u @ Tt + T @ u.conj() @ St + T @ v @ Tt + S @ v.conj() @ St
        dt = np.tile(np.array([self.tref - float(pk[d][3]) for d in self.detectors], dtype=np.float64), (K, 1))
        return dict(nrow=K, nq=nq, modes=modes, Q=Q.reshape(K * nd, nq, n), U=xp.asarray(U.reshape(K * nd, n, n)),
                    V=xp.asarray(V.reshape(K * nd, n, n)), dt=xp.asarray(dt))

    def _take(self, up, rows):
        """The rows numbered ``rows`` (repeats allowed) of an upload."""
        nd = len(self.detectors)
        at = self.xp.asarray((np.asarray(rows)[:, None] * nd + np.arange(nd)).ravel())
        return dict(up, nrow=len(rows), dt=up["dt"][self.xp.asarray(np.asarray(rows))], **{k: up[k][at] for k in "QUV"})

    def _spread(self, pk, n):
        """Draws 0 .. n - 1 dealt in turn to AZIMUTHS equally spaced azimuths, so a sky pilot over them sees the average
        over the azimuth: (upload of one row, its number, its draws) for each, in pieces a call can hold."""
        up = self.at_azimuths(pk, 2.0 * math.pi * (np.arange(AZIMUTHS) + 0.5) / AZIMUTHS)
        step = BANDLIMITED_DRAWS if self._adaptive_time else MAX_DRAWS_PER_CALL
        if n > step * AZIMUTHS:
            raise ValueError("joint_azimuth: at most %d pilot draws per point (fail-closed)" % (step * AZIMUTHS))
        for k in range(min(AZIMUTHS, n)):
            yield self._take(up, [k]), k, np.arange(k, n, AZIMUTHS)

    def integrate_azimuths(self, pk, seed, n_tot, min_refine_lnL=None):
        """(ln Z, sigma, n_eff, draws made, details) of a joint_azimuth row, ``pk`` its split filters.

        The likelihood averaged over the extrinsic prior is found at AZIMUTHS equally spaced azimuths whose offset the key
        seed fixes, and ln Z is the log of their mean.  AZIMUTH_PILOT draws at each azimuth decide how many blocks of
        AZIMUTH_BLOCK further draws it gets, in proportion to its share of the error; they enter nothing else, so the
        blocks' averages have no bias from the choice.  sigma adds the azimuths' own errors in quadrature.  It has no term for
        the sum over azimuths itself, whose error is negligible while the likelihood covers two or more of them: details
        "occupied" is (sum L)^2 / sum L^2 over the azimuths, and "azimuth" one of them drawn with probability
        L / sum L.  As their offset is uniform, exp(ln Z) times that probability is unbiased for the likelihood at a given
        azimuth, and a weighted row with its drawn azimuth is a weighted draw of both."""
        K, n0, B = AZIMUTHS, AZIMUTH_PILOT, AZIMUTH_BLOCK
        if n_tot < AZIMUTH_MIN_DRAWS:
            raise ValueError("joint_azimuth needs at least %d draws a row, got %d (fail-closed)" % (AZIMUTH_MIN_DRAWS, n_tot))
        nblk = (n_tot - K * n0) // B
        words = azimuth_words(seed, 2 + K + nblk)          # the offset, the pilots, the blocks, the drawn azimuth
        phis = 2.0 * math.pi * (np.arange(K) + float(words[0] >> np.uint64(11)) * 2.0 ** -53) / K
        up = self.at_azimuths(pk, phis)
        floors = None if min_refine_lnL is None else [min_refine_lnL]

        def log_weights(up, seeds, n):
            lnL, lpq, _ = self.evaluate(up, seeds, 0, n, min_refine_lnLs=None if floors is None else floors * len(seeds))
            x = lnL + lpq
            return np.where(np.isfinite(x), x, -np.inf)

        count = azimuth_blocks(log_weights(up, words[1:K + 1], n0), nblk)
        rows = np.repeat(np.arange(K), count)
        step = max(1, min(MAX_DRAWS_PER_CALL // B, MIX_BYTES // max(1, up["Q"].nbytes // K)))
        x = np.concatenate([log_weights(self._take(up, rows[s:s + step]), words[1 + K + s:1 + K + min(s + step, nblk)], B)
                            for s in range(0, nblk, step)])
        n, top = K * n0 + nblk * B, float(np.max(x))
        if not np.isfinite(top):
            return -math.inf, math.inf, 0.0, n, dict(occupied=0.0)
        w = np.exp(x - top)
        L, var = np.empty(K), np.empty(K)
        for k in range(K):
            wk = w[rows == k].ravel()
            L[k], var[k] = np.mean(wk), np.var(wk, ddof=1) / len(wk)
        sigma = math.sqrt(float(np.sum(var))) / float(np.sum(L))
        cum = np.cumsum(L)
        drawn = min(K - 1, int(np.searchsorted(cum, float(words[-1] >> np.uint64(11)) * 2.0 ** -53 * cum[-1], side="right")))
        return (top + math.log(float(np.mean(L))), sigma, 1.0 / (sigma * sigma + 1.0 / n), n,
                dict(occupied=float(np.sum(L) ** 2 / np.sum(L * L)), azimuth=float(phis[drawn])))

    def eval_given(self, pk, ra, dec, phi, incl, psi):
        """ln L of given extrinsic points (device arrays) of one row, as a device array."""
        xp, n = self.xp, len(ra)
        ang, out = xp.stack([ra, dec, phi, incl, psi], axis=1), np.empty(n)
        if self._joint_azimuth:
            for up, _, idx in self._spread(pk, n):
                out[idx] = self.evaluate(up, [0], 0, len(idx), angles=ang[xp.asarray(idx)])[0][0]
            return xp.asarray(out)
        up = self.upload([pk])
        step = BANDLIMITED_DRAWS if self._adaptive_time else MAX_DRAWS_PER_CALL
        for s0 in range(0, n, step):
            s1 = min(n, s0 + step)
            out[s0:s1] = self.evaluate(up, [0], 0, s1 - s0, angles=ang[s0:s1])[0][0]
        return xp.asarray(out)

    def eval_oriented(self, pk, ra, dec, seed):
        """(ln L, log p/q of the orientation, angles (draw, 5)) of one row at given sky positions (device
        arrays), with inclination, phase and polarization drawn by the ridge proposal at each: the sky
        proposal's pilot.  Draw i is a function of ``seed``, i and its sky position."""
        if not self._angle_proposal:
            raise ValueError("eval_oriented needs an angle_proposal (fail-closed)")
        xp, n = self.xp, len(ra)
        zero, keys = xp.zeros(n), np.asarray([seed], dtype=np.uint64)
        ang, lpq, out = xp.stack([ra, dec, zero, zero, zero], axis=1), xp.zeros(n), np.empty(n)
        if self._joint_azimuth:
            words = azimuth_words(seed, AZIMUTHS)
            for up, k, idx in self._spread(pk, n):
                sel, m = xp.asarray(idx), len(idx)
                self._set(nlm=self._ylm[up["modes"]][1], nterm=self._ylm[up["modes"]][2])
                a, lw = xp.ascontiguousarray(ang[sel]), xp.zeros(m)
                self._draw_angles(xp.asarray(self.run.view(np.uint8)), up, xp.asarray(words[k:k + 1]), m, m, 0, a, lw)
                out[idx] = self.evaluate(up, [0], 0, m, angles=a)[0][0]
                ang[sel], lpq[sel] = a, lw
            return out, self.k.host(lpq), ang
        up = self.upload([pk])
        self._set(nlm=self._ylm[up["modes"]][1], nterm=self._ylm[up["modes"]][2])
        P = xp.asarray(self.run.view(np.uint8))
        for s0 in range(0, n, MAX_DRAWS_PER_CALL):
            sl = slice(s0, min(n, s0 + MAX_DRAWS_PER_CALL))
            m = sl.stop - s0
            self._draw_angles(P, up, xp.asarray(keys), m, m, s0, ang[sl], lpq[sl])
            out[sl] = self.evaluate(up, [0], 0, m, angles=ang[sl])[0][0]
        return out, self.k.host(lpq), ang

    def kappa_rho(self, up, slots):
        """(kappa(t), rho) of the kept draws of the rows of ``up``, on the device: shapes (rows k, times)
        and (rows k,), rows in turn.  ``slots`` holds each row's k kept draws by angle name."""
        ang = np.concatenate([np.stack([sl[k] for k in ("ra", "dec", "phiorb", "incl", "psi")], axis=1) for sl in slots])
        return self.evaluate(up, [0] * len(slots), 0, len(ang) // len(slots), angles=ang, want_kappa=True)

    # -- rows ---------------------------------------------------------------------------------
    def begin(self, packs, seeds, n, min_refine_lnLs=None):
        """Start rows: the first ``n`` draws of each.  Returns one state per row for ``finish``."""
        if min_refine_lnLs is None:
            floors = [None] * len(packs)
        else:
            floors = list(min_refine_lnLs)
            if len(floors) != len(packs):
                raise ValueError(
                    f"min_refine_lnLs length ({len(floors)}) must match len(packs) ({len(packs)})"
                )
        shape = {(pk[d][0].shape, tuple(map(tuple, pk[d][4]))) for pk in packs for d in self.detectors}
        if len(shape) > 1 and len(packs) > 1:       # points with different modes do not stack
            return [st for pk, seed, flr in zip(packs, seeds, floors)
                    for st in self.begin([pk], [seed], n, min_refine_lnLs=[flr])]
        if self._adaptive_time and len(packs) > 4:
            return [st for i in range(0, len(packs), 4)
                    for st in self.begin(packs[i:i + 4], seeds[i:i + 4], n, min_refine_lnLs=floors[i:i + 4])]
        up, states = self.upload(packs), []
        per = max(1, MAX_DRAWS_PER_CALL // len(packs))
        if self._adaptive_time:
            per = BANDLIMITED_DRAWS
        parts = [self.evaluate(up, seeds, s0, min(per, n - s0), min_refine_lnLs=floors)
                 for s0 in range(0, n, per)]
        nd = len(self.detectors)
        for r, seed in enumerate(seeds):
            one = dict(up, nrow=1, dt=up["dt"][r:r + 1])
            one.update({k: up[k][r * nd:(r + 1) * nd] for k in ("Q", "U", "V")})
            states.append(dict(up=one, batch=up, seed=seed, min_refine_lnL=floors[r],
                               parts=[(ln[r], lw[r], ang, r * ln.shape[1]) for ln, lw, ang in parts]))
        return states

    def finish(self, state, n_tot, tile, stop=None, min_draws=0, keep=None):
        """(ln Z, summed weight and squared weight in the scale exp(max), draws made) of a row: its
        draws summed tile by tile up to ``n_tot``, or to the first tile end at or past ``min_draws``
        where ``stop(sw, sw2, m, n)`` is true.  ``keep(s_old, wc, s0, lnL)`` sees each tile, whose first draw is s0."""
        m_fin, sw, sw2 = -np.inf, 0.0, 0.0
        have = sum(len(p[0]) for p in state["parts"])
        row_floor = state.get("min_refine_lnL")
        for s0 in range(0, n_tot, tile):
            s1 = min(n_tot, s0 + tile)
            # The stopping tile can be arbitrarily large. Bound the correlation
            # matrix without moving the tile boundary for reduction or reservoir draws.
            while s1 > have:
                count = min(s1 - have, BANDLIMITED_DRAWS) if self._adaptive_time else s1 - have
                ln, lw, ang = self.evaluate(
                    state["up"], [state["seed"]], have, count,
                    min_refine_lnLs=[row_floor] if row_floor is not None else None)
                state["parts"].append((ln[0], lw[0], ang, 0))
                have += count
            lnL, lpq = self._slice(state["parts"], s0, s1)
            tot = lnL + lpq
            fin = np.isfinite(tot)
            if fin.any():
                m_c = float(np.max(tot[fin]))
                m_new = m_c if sw == 0.0 else max(m_fin, m_c)
                sp = math.exp(m_fin - m_new) if sw > 0.0 else 0.0
                wc = np.zeros(len(tot))
                wc[fin] = np.exp(tot[fin] - m_new)
                if keep is not None:
                    keep(sw * sp, wc, s0, lnL)
                sw, sw2, m_fin = sw * sp + float(np.sum(wc)), sw2 * (sp * sp) + float(np.sum(wc * wc)), m_new
                if stop is not None and min_draws <= s1 < n_tot and stop(sw, sw2, m_fin, s1):
                    n_tot = s1
                    break
        lnZ = m_fin + math.log(sw / float(n_tot)) if sw > 0.0 else -math.inf
        return lnZ, sw, sw2, n_tot

    def _slice(self, parts, s0, s1):
        """Draws s0 .. s1 - 1 of a row held in pieces: (ln L, log p/q)."""
        lnL, lpq, at = [], [], 0
        for ln, lw, _, _ in parts:
            a, b = max(s0, at), min(s1, at + len(ln))
            if a < b:
                lnL.append(ln[a - at:b - at])
                lpq.append(lw[a - at:b - at])
            at += len(ln)
        return np.concatenate(lnL), np.concatenate(lpq)

    def angles_of(self, parts, draws):
        """The angles (len(draws), 5) of a row's draws by number: one read of the device per piece that holds any."""
        out, at = np.full((len(draws), 5), np.nan), 0
        for ln, _, ang, off in parts:
            sel = np.flatnonzero((draws >= at) & (draws < at + len(ln)))
            if len(sel):
                out[sel] = self.k.host(ang[self.xp.asarray(draws[sel] - at + off)])
            at += len(ln)
        return out

    # -- lease rows ahead of the one asked for ------------------------------------------------
    def set_lease(self, rows, lease_meta):
        """The lease's rows in order with their seeds, for calls that take ``rows_per_call`` of them.
        ``lease_meta`` is what resident.execute_lease gives prepare_lease: the lease's keys file with
        ``keys`` replaced by the file's path."""
        from RIFT.ledger.engine import derive_key_seed

        self.drop_lease()
        if self.rows_per_call > 1:
            keys, seed = lease_meta["keys"], lease_meta["seed"]
            if isinstance(keys, str):
                with open(keys, encoding="utf-8") as fh:
                    keys = json.load(fh)["keys"]
            if len(keys) != len(rows):
                raise ValueError(f"lease has {len(rows)} rows and {len(keys)} keys (fail-closed)")
            vers = lease_meta.get("versions") or [lease_meta["version"]] * len(rows)
            self._lease = [((int(v), int(s), int(i)), tuple(row), derive_key_seed(seed, int(v), int(s), int(i)))
                           for row, v, (s, i) in zip(rows, vers, keys)]

    def drop_lease(self):
        self._lease, self._ahead, self._alone, self._fetched = [], {}, False, {}

    def batch(self, key, point_row, seed):
        """The rows to evaluate now: this one, and with rows_per_call above 1 the lease's next rows of
        the same version."""
        out = [(key, tuple(point_row), int(seed))]
        at = next((j for j, item in enumerate(self._lease) if item[0] == key), None)
        if at is not None and not self._alone:
            for item in self._lease[at + 1:at + self.rows_per_call]:
                if item[0][0] != key[0]:
                    break
                out.append(item)
        return out


def for_backend(be, lut, rows_per_call, bandlimited_prune_nats=None, angle_proposal=None, joint_azimuth=None):
    """The FusedRows of an initialized CupyNoLoop2DSkyBackend."""
    import lal

    if be._phase_marginalization:
        raise ValueError("integrator 'fused' samples the orbital phase; the lookup table marginalizes it (fail-closed)")
    if be._time_quadrature not in (None, "simpson", "trapezoid", "bandlimited", "peak-local"):
        raise ValueError(f"integrator 'fused' has no time_quadrature {be._time_quadrature!r} (fail-closed)")
    fl, cp = be._fl, be._cp
    rule = fl.time_quadrature_rule(be._time_quadrature or fl.TIME_QUADRATURE_DEFAULT, np)
    tvals = cp.asnumpy(be._tvals_cp)
    return FusedRows(CudaKernels(cp), be._detectors, {d: fl._detector_geometry(d, np) for d in be._detectors}, be._event_cfg,
                     lut, be._tref, lal.GreenwichMeanSiderealTime(be._tref), tvals, be._deltaT, be._q_delta_t,
                     fl._simps_weights(rule, len(tvals), be._deltaT, np), fl.distMpcRef, fl.SINC_HALFWIDTH_DEFAULT,
                     rows_per_call=rows_per_call, time_quadrature=be._time_quadrature,
                     bandlimited_prune_nats=bandlimited_prune_nats, angle_proposal=angle_proposal,
                     joint_azimuth=joint_azimuth)


def integrate_row(be, key, point_row, seed, n_max, stop_rule):
    """One row for CupyNoLoop2DSkyBackend.integrate_point: (ln Z, sigma, n_eff, integration seconds,
    draws made, precompute seconds, error).  Honours the backend's target sigma, depth rule and kept
    extrinsic draws as its tiled integrator does.  The kept draws, their generator and the row's upload
    are left where _extrinsic_draws looks for them, or, with extrinsic_method "batched", the finished
    draws in ``_row_extr``."""
    fr, key = be._fused, tuple(int(k) for k in key)
    if fr._joint_azimuth:
        return _integrate_azimuth_row(be, key, point_row, seed, n_max)
    name = (key, int(seed), int(n_max))
    if name not in fr._ahead:
        items, failed = fr.batch(key, point_row, seed), False
        try:
            _run_batch(be, items, n_max, stop_rule)
        except Exception as exc:
            if len(items) == 1:
                raise
            print("[fused] a call of %d rows failed, now one row per call to the lease's end: %s: %s"
                  % (len(items), type(exc).__name__, exc), flush=True)
            failed = True
        if failed:
            # The worker's in-flight record names this row, so a failure may leave here only if it
            # is this row's: run it alone, and the rest of the lease one by one when asked for.  Out
            # here the exception is gone, and with it the failed call's arrays, which its traceback
            # held; rows that call had finished hold them too, and are made again from their precompute.
            fr._alone = True
            for item in items:
                fr._ahead.pop((item[0], item[2], int(n_max)), None)
            fr.k.free_memory()
            _run_batch(be, items[:1], n_max, stop_rule)
    res = fr._ahead.pop(name)
    if "kept" in res:
        be._extr_slots, be._extr_rng, be._row_uploaded = res["kept"], res["rng"], res["up"]
    be._row_extr = res.get("extr")
    return res["row"]


def _integrate_azimuth_row(be, key, point_row, seed, n_max):
    """integrate_row for joint_azimuth: each row on its own, for ``fused_rows`` of any value."""
    fr = be._fused
    fr.set_sky(be._sky_prop, be._R_net, be._gmst)
    pk, t_pre = be._fetch_packed(point_row)
    if "_error" in pk:
        return None, None, None, 0.0, n_max, t_pre, str(pk["_error"])
    t0 = time.monotonic()
    lnZ, sigma, neff, n, be._row_azimuth = fr.integrate_azimuths(pk, int(seed), int(n_max), _row_prune_floor(be, fr, key))
    return lnZ, sigma, neff, time.monotonic() - t0, n, t_pre, None


def _row_prune_floor(be, fr, key):
    if fr._prune_nats is None:
        return None
    ref_fn = getattr(be, "_version_reference", None) or be._target_reference
    ref = ref_fn(int(key[0]))
    if ref is None:
        return None
    # Account for worst-case defensive sky importance weight log(p/q) <= -log(w_prior)
    # so any pruned draw satisfies max(lnI_true, lnI_simpson) + lpq < ref_raw - prune_nats.
    sky_prop = getattr(be, "_sky_prop", None)
    w_prior = getattr(sky_prop, "w_prior", None) if sky_prop is not None else None
    if w_prior is not None:
        w_prior = float(w_prior)
        if not math.isfinite(w_prior) or w_prior <= 0.0:
            return None
        max_lpq = max(0.0, -math.log(w_prior))
    else:
        max_lpq = 0.0
    if fr._angle_proposal:                          # the orientation's own p/q, at most 1 / its prior share
        max_lpq -= math.log(ANGLE_UNIFORM)
    return float(ref) + float(be._event_cfg["manual_logarithm_offset"]) - float(fr._prune_nats) - max_lpq


def _run_batch(be, items, n_max, stop_rule):
    """Evaluate the rows ``items`` in one call, sum each, and put the results in ``_ahead``."""
    fr, tile, target, keeps = be._fused, be._b_tile, be._target_sigma, be._extr_rng is not None
    fr.set_sky(be._sky_prop, be._R_net, be._gmst)
    n_first = n_max
    if target is not None:                          # the floor's tile end; more only if a row needs it
        n_first = min(n_max, tile * max(1, -(-int(be._target_min_draws) // tile)))
    ready = []
    for item in items:
        if ready and be._cancel_requested:
            break
        if item[0] not in fr._fetched:
            fr._fetched[item[0]] = be._fetch_packed(item[1])
        ready.append((item, *fr._fetched[item[0]]))
    good = [(item, pk, t) for item, pk, t in ready if "_error" not in pk]
    floors = [_row_prune_floor(be, fr, item[0]) for item, _, _ in good]
    t0 = time.monotonic()
    if good:
        if any(f is not None for f in floors):
            states = fr.begin(
                [pk for _, pk, _ in good], [item[2] for item, _, _ in good], n_first,
                min_refine_lnLs=floors)
        else:
            states = fr.begin([pk for _, pk, _ in good], [item[2] for item, _, _ in good], n_first)
    else:
        states = []
    t_call = (time.monotonic() - t0) / max(1, len(good))

    def stop(sw, sw2, m_fin, n):
        if stop_rule(sw, sw2, n, target)[0]:
            return True
        return (be._row_ref_raw is not None and be._target_depth is not None
                and be._row_ref_raw - (m_fin + math.log(sw / float(n))) > be._target_depth)

    for item, pk, t_pre in ready:
        if "_error" in pk:
            fr._ahead[(item[0], item[2], int(n_max))] = dict(row=(None, None, None, 0.0, n_max, t_pre, str(pk["_error"])))
    done = []
    for (item, _, t_pre), state in zip(good, states):
        t0, res, keep = time.monotonic(), {}, None
        if keeps:
            rng, slots = np.random.default_rng([item[2], be._EXTR_STREAM]), {}

            def keep(s_old, wc, s0, lnL, rng=rng, slots=slots):
                take, idx = reservoir_step(rng, int(be._extr_k), s_old, wc, np)
                if idx is None:
                    return
                for name, val, none in (("draw", s0 + idx, -1), ("lnL_marg", lnL[idx], np.nan)):
                    slots.setdefault(name, np.full(int(be._extr_k), none))[take] = val

        lnZ, sw, sw2, n = fr.finish(state, n_max, tile, stop if target is not None else None, be._target_min_draws, keep)
        sigma, neff = stop_rule(sw, sw2, n, None)[1:] if sw > 0.0 else (math.inf, 0.0)
        if keeps:
            if slots:                               # the angles of the final slots only, read from the device once
                ang = fr.angles_of(state["parts"], slots.pop("draw"))
                slots = dict(zip(be._EXTR_NAMES, (*ang.T, slots["lnL_marg"])))
            res.update(rng=rng, up=state["up"], kept=slots or None)
            if slots:
                done.append((res, state["batch"]))
        res["row"] = (lnZ, sigma, neff, t_call + time.monotonic() - t0, n, t_pre, None)
        fr._ahead[(item[0], item[2], int(n_max))] = res
    if done and getattr(be, "_extr_batched", False):
        _draw_time_and_distance(be, done)
    for item, _, _ in ready:                        # kept only for a retry of a failed call
        del fr._fetched[item[0]]


def _draw_time_and_distance(be, done):
    """Finish the kept draws of the rows ``done`` = [(result, batch upload)] together,
    through the backend's _extrinsic_draws_rows(slots_by_row, rngs, kappa, rho).  If that fails, each
    row's own _extrinsic_draws runs instead, from the same generator state, so one row's failure stays
    its own."""
    fr, res, t0 = be._fused, [d[0] for d in done], time.monotonic()
    try:
        up = done[0][1]
        if all(b is up for _, b in done) and len(done) == up["nrow"]:
            kappa, rho = fr.kappa_rho(up, [x["kept"] for x in res])
        else:                                       # a row without draws, or rows that did not stack
            got = [fr.kappa_rho(x["up"], [x["kept"]]) for x in res]
            kappa, rho = (fr.xp.concatenate(v) for v in zip(*got))
        t_terms = (time.monotonic() - t0) / len(res)            # _extrinsic_draws_rows times only itself
        out = be._extrinsic_draws_rows([x["kept"] for x in res], [copy.deepcopy(x["rng"]) for x in res], kappa, rho)
    except Exception as exc:
        print("[fused] extrinsic draws of %d rows together failed, now row by row: %s: %s"
              % (len(res), type(exc).__name__, exc), flush=True)
        return
    for x, extr in zip(res, out):
        if extr and "t_s" in extr:
            extr["t_s"] += t_terms
        x["extr"] = extr

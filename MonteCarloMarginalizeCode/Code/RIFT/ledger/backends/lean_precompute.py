"""Row precompute Q_lm(t), U, V for frequency-domain mode approximants, without repeated work.

The result is that of ``_cpu_precompute._worker_precompute_row`` (lalsimutils.hlmoft, then
factored_likelihood.PrecomputeLikelihoodTerms) up to roundoff.  The steps are the same linear
operations, arranged so that each is done once:

  modes X_a(f)  ->  g_a(t) = IFFT[X_a taper] window  ->  G_a(f) = FFT[g_a]
  Q_a(t)  = IFFT[conj(G_a) d w],   U_ab = <G_a|G_b>,   V_ab = <conj g_a|g_b>

- The roll of g(t) is a time offset common to all modes.  It cancels in U and V and shifts the
  index of Q, so nothing is rolled.
- The spectrum of conj(g) is conj(G(-f)), so V needs no transform of its own.
- The J-to-L rotation D is constant in time.  It is applied to the final Q, U and V.
- U and V of a detector come from one real Gram product over the bins with nonzero weight.
- Weights, weighted data and tapers are built once per process and configuration.

The part after the waveform call takes the array module (numpy, or cupy) and leading batch axes.
A configuration outside ``check_config``, a row with tidal deformability, and a segment whose sample
count is not a power of two are refused.

Precessing IMRPhenomXPHM takes the shorter waveform route ``xphm_modes``.  LAL's own call serves
every other approximant, and IMRPhenomXPHM with extra LAL arguments (so any precession version
other than the default), with in-plane spin below 1e-3, or where LAL gives no MSA angles.  The
choice depends on the row and the configuration only.

Use with the resident ledger engine: ``rift-run --resident-precompute lean``.
Measurements: RIFT_roboto_paper analyses/ledger_speed_20261221/lean.

``--resident-precompute lean-gpu`` splits the same work between the pool and the engine's GPU: ``device_worker``
makes what needs LAL (the co-precessing modes, the angles, the window, the rotation), and ``DeviceRows`` does
the twist, the transforms and the overlaps in the engine's process and leaves Q on the device.
"""
from __future__ import annotations

import copy
import json
import math
import os
import time
from typing import Any

import numpy as np

KERNEL_FILE = os.path.join("likelihood", "cuda_lean_row.cu")

# The approximants of lalsimutils.hlmoft's SimInspiralChooseFDModes branch that were compared with
# it.  SEOBNRv4HM_ROM takes that branch too and is left out: its data file was not at hand to test.
FD_MODE_APPROXIMANTS = ("IMRPhenomHM", "IMRPhenomXHM", "IMRPhenomXPHM", "IMRPhenomXO4a", "IMRPhenomXPNR")
_L_FRAME = ("IMRPhenomXPHM", "IMRPhenomXO4a", "IMRPhenomXPNR")
# Waveform options of that branch that this module applies.
_KWARGS = {"fd_standoff_factor", "no_condition", "fd_L_frame", "fd_centering_factor",
           "fd_alignment_postevent_time", "fd_end_taper_max_time", "extra_waveform_args"}


def check_config(cfg: dict[str, Any]) -> str:
    """The approximant's name; ValueError for a configuration this module does not reproduce."""
    import lalsimulation as lalsim
    from RIFT.ledger.backends._cpu_precompute import _resolve_approx

    name = lalsim.GetStringFromApproximant(_resolve_approx(cfg["approx"], lalsim))
    if name not in FD_MODE_APPROXIMANTS:
        raise ValueError(f"lean precompute covers {FD_MODE_APPROXIMANTS}, not {name} (fail-closed)")
    stray = sorted(set(cfg.get("extra_waveform_kwargs") or {}) - _KWARGS)
    if stray:
        raise ValueError(f"lean precompute does not apply the waveform options {stray} (fail-closed)")
    return name


# ---- waveform side (CPU, lalsimulation) ----------------------------------------------------

def lal_modes(P, l_max, f_low, f_nyq, extra_params):
    """SimInspiralChooseFDModes: mode list, and the modes on the grid 0..N/2-1, -N/2..-1 (FFT
    order).  The +Nyquist sample is dropped and its -Nyquist partner set to zero, as in hlmoft."""
    import lalsimulation as lalsim
    import RIFT.lalsimutils as lsu

    N = int(1.0 / (P.deltaT * P.deltaF))
    series = lalsim.SimInspiralChooseFDModes(
        P.m1, P.m2, P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z, P.deltaF, f_low, f_nyq, P.fref, P.phiref,
        P.dist, P.incl, extra_params, P.approx)
    modes = lsu.SphHarmFrequencySeries_to_dict(series, l_max)
    lms = list(modes)
    X = np.empty((len(lms), N), dtype=np.complex128)
    for row, lm in zip(X, lms):
        h = modes[lm].data.data
        if len(h) != N + 1:
            raise ValueError(f"mode {lm} has {len(h)} samples where {N + 1} are expected (fail-closed)")
        row[: N // 2] = h[N // 2: N]
        row[N // 2:] = h[: N // 2]
    X[:, N // 2] = 0.0
    return lms, X


# IMRPhenomXPHM's co-precessing modes (l, m') and the least in-plane spin for the route below.
_XPHM_MODES = ((2, 2), (2, 1), (3, 3), (3, 2), (4, 4))
_XPHM_MIN_INPLANE = 1e-3


def _wigner_terms(l, m, n):
    """d^l_{m n}(beta) = sum of coef cos^p(beta/2) sin^(2l-p)(beta/2): the (coef, p) pairs."""
    f = math.factorial
    root = math.sqrt(f(l + m) * f(l - m) * f(l + n) * f(l - n))
    return [((-1) ** (k + m - n) * root / (f(l + n - k) * f(l - m - k) * f(k) * f(k + m - n)), 2 * l + n - m - 2 * k)
            for k in range(max(0, n - m), min(l + n, l - m) + 1)]


def xphm_parts(P, l_max, f_low, f_nyq):
    """LAL's part of ``xphm_modes``: the co-precessing modes C[l, m'] and the angles (alpha, gamma, cos beta)
    of each m', on the bins [a, b) where a mode is nonzero.  Raises like it."""
    import lal
    import lalsimulation as lalsim

    N = int(1.0 / (P.deltaT * P.deltaF))
    spins = (P.m1, P.m2, P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z)
    params = lal.CreateDict()
    lalsim.SimInspiralWaveformParamsInsertPhenomXPHMPrecModes(params, 1)
    C = {}
    for l, mp in _XPHM_MODES:
        if l <= l_max:
            pos, _ = lalsim.SimIMRPhenomXPHMOneMode(l, -mp, *spins, P.dist, P.incl, P.phiref, P.deltaF, f_low, f_nyq,
                                                    P.fref, params)
            C[l, mp] = pos.data.data[: N // 2]             # without the +Nyquist sample
    used = np.flatnonzero(np.any([c != 0 for c in C.values()], axis=0))
    a, b = int(used[0]), int(used[-1]) + 1
    if a <= 0:
        raise ValueError("IMRPhenomXPHM modes reach zero frequency (fail-closed)")
    freqs = lal.CreateREAL8Vector(b - a)
    freqs.data = P.deltaF * np.arange(a, b)
    # Version 222 is LAL's default (223) without its fallback.  Where the MSA system cannot be set
    # up, LAL's modes switch to NNLO angles; this function would return meaningless ones under 223
    # and raises under 222, and the caller then takes LAL's own modes.
    strict = lal.CreateDict()
    lalsim.SimInspiralWaveformParamsInsertPhenomXPrecVersion(strict, 222)
    angles = {}
    for mp in sorted({mp for _, mp in C}):
        alpha, gamma, cosbeta = lalsim.SimIMRPhenomXPMSAAngles(freqs, *spins, P.incl, P.fref, mp, strict)
        if not np.isfinite(alpha.data.sum() + gamma.data.sum() + cosbeta.data.sum()):
            raise FloatingPointError("non-finite IMRPhenomXPHM angles")
        angles[mp] = (alpha.data, gamma.data, cosbeta.data)
    return {"N": N, "band": (a, b), "C": {k: c[a:b] for k, c in C.items()}, "angles": angles}


def _inertial_modes(C):
    return [(l, m) for l in range(2, max(l for l, _ in C) + 1) for m in range(-l, l + 1)]


def xphm_modes(P, l_max, f_low, f_nyq):
    """The modes lal_modes returns for precessing IMRPhenomXPHM, in about a seventh of the time.

    LAL makes each of the 21 inertial modes on its own and repeats the co-precessing modes and
    the precession angles for each.  Here LAL gives the five co-precessing modes C_{l,-m'}(f > 0)
    and the angles at velocity 2 pi f / m' once, and the twist is

        h_lm(f > 0)   = sum_m' C_{l,-m'} exp(i m' gamma) exp(-i m alpha) d^l_{m,-m'}(beta),
        h_l,-m(-f)    = sum_m' (-1)^(l+m+m') conj[term m' of h_lm(f)].

    The formulas are LAL's.  LAL's angles are ill-conditioned: changing one input by one unit in
    the last place moves its modes by 2e-6 of their norm at the median, and the two routes can
    differ by a similar amount.  Raises RuntimeError where the MSA angles do not exist."""
    parts = xphm_parts(P, l_max, f_low, f_nyq)
    N, (a, b), C = parts["N"], parts["band"], parts["C"]
    lms = _inertial_modes(C)
    where = {lm: i for i, lm in enumerate(lms)}
    X = np.zeros((len(lms), N), dtype=np.complex128)
    mirror = slice(N - a, N - b, -1)
    for l, m, mp, h in _twist_terms(parts):
        X[where[l, m], a:b] += h
        X[where[l, -m], mirror] += (-1) ** (l + m + mp) * np.conj(h)
    return lms, X


def _twist_terms(parts):
    """(l, m, m', term m' of h_lm(f > 0)) of ``xphm_modes``, on the bins of ``parts["band"]``."""
    C = parts["C"]
    for mp, (alpha, gamma, cosbeta) in parts["angles"].items():
        c = np.sqrt(np.abs(1.0 + cosbeta) / 2.0)
        s = np.sqrt(np.abs(1.0 - cosbeta) / 2.0)
        ls = [l for l, q in C if q == mp]
        cp, sp = [np.ones_like(c)], [np.ones_like(s)]
        for _ in range(2 * max(ls)):
            cp.append(cp[-1] * c)
            sp.append(sp[-1] * s)
        z, phase = np.exp(-1j * alpha), np.exp(1j * mp * gamma)
        for l in ls:
            A = C[l, mp] * phase * np.conj(z) ** l
            for m in range(-l, l + 1):
                yield l, m, mp, A * sum(k * cp[p] * sp[2 * l - p] for k, p in _wigner_terms(l, m, -mp))
                A = A * z


def _twist_tables(C):
    """(spec, coef) of lean_twist for the co-precessing modes ``C``, whose angles are sorted by m'."""
    mps = sorted({mp for _, mp in C})
    coef = np.zeros((len(C), 9, 9))                # d^l_{m,-m'}(beta) = sum_p coef cos^p(beta/2) sin^(2l-p)(beta/2)
    for j, (l, mp) in enumerate(C):
        for m in range(-l, l + 1):
            for k, p in _wigner_terms(l, m, -mp):
                coef[j, m + l, p] += k
    return np.array([(l, mps.index(mp), mp) for l, mp in C], dtype=np.int32), coef


def _time_window(P, N, centering, end_taper_max, conditioned, cache):
    """hlmoft's start taper and end taper, on its rolled time axis."""
    import lalsimulation as lalsim

    if not conditioned:
        return np.ones(N)
    if "start" not in cache:
        n0 = max(int(0.01 * N), int(1.0 / (P.fmin * P.deltaT)))
        n1 = n0 if end_taper_max is None else int(min(n0, max(int(end_taper_max / P.deltaT), 1)))
        cache["start"] = 0.5 - 0.5 * np.cos(np.pi * np.arange(n0) / (1.0 * n0))
        cache["end"] = (0.5 - 0.5 * np.cos(np.pi * np.arange(n1) / (1.0 * n1)))[::-1]
    n0, n1 = len(cache["start"]), len(cache["end"])
    s = lalsim.SimInspiralFinalBlackHoleSpinBound(P.s1z, P.s2z)
    t_merge = (lalsim.SimInspiralMergeTimeBound(P.m1, P.m2)
               + lalsim.SimInspiralRingdownTimeBound(P.m1 + P.m2, s))
    crit = min(int(N * centering) + int((t_merge + 3.0 / P.fmin) / P.deltaT), N - n1)
    win = np.ones(N)
    win[:n0] *= cache["start"]
    win[crit:crit + n1] *= cache["end"]
    win[crit + n1:] = 0.0
    return win


def _frame_rotation(P, name, lms, precessing, L_frame, extra_params, f_low, f_nyq):
    """(output modes, D) with h_out = D h_in: hlmoft's sign and its J-to-L rotation."""
    import lal
    import RIFT.lalsimutils as lsu

    if precessing and L_frame and P.fref:
        opening = lsu._xpnr_reference_opening_angle(P, extra_params, f_low, f_nyq) if name == "IMRPhenomXPNR" else None
        alpha, beta, gamma = lsu.extract_JL_angles(P, return_inverse=True, opening_angle=opening)
        a, b, c = -gamma - np.pi / 2, -beta, -alpha
        out = [(L, M) for L in range(2, max(l for l, _ in lms) + 1) for M in range(-L, L + 1)]
        D = np.array([[lal.WignerDMatrix(L, M, m, a, b, c) if l == L else 0.0 for (l, m) in lms]
                      for (L, M) in out], dtype=np.complex128)
        return out, -np.exp(-2j * (np.pi / 2)) * D
    diag = np.full(len(lms), -1.0 + 0.0j)
    if not precessing and L_frame and name in _L_FRAME:
        diag = np.array([1j ** int(m) for _, m in lms])
    return list(lms), np.diag(diag)


def row_waveform(P, name, l_max, kwargs, cache, split=False):
    """What the array side needs of one row: modes, window, rotation, roll.  With ``split`` the modes of the
    short XPHM route stay in their parts ("parts", from xphm_parts), and the high-pass is not applied to
    any modes but returned."""
    if P.lambda1 != 0.0 or P.lambda2 != 0.0:              # LAL refuses these models too
        raise ValueError(f"lean precompute: {name} has no tides, got lambda {P.lambda1:g}, {P.lambda2:g} (fail-closed)")
    kw = dict(kwargs)
    standoff = kw.get("fd_standoff_factor", 0.9)          # internal_hlm_generator's value
    N = int(1.0 / (P.deltaT * P.deltaF))
    inplane = np.sqrt(P.s1x**2 + P.s1y**2 + P.s2x**2 + P.s2y**2)
    precessing = not inplane < 1e-10
    L_frame = bool(kw.get("fd_L_frame", False))
    extra = P.to_lal_dict_extended(extra_args_dict=dict(kw.get("extra_waveform_args") or {}))
    if P.fref == 0 and (name == "IMRPhenomXPHM" or (L_frame and name == "IMRPhenomXPNR")
                        or (L_frame and not precessing and name in ("IMRPhenomXO4a", "IMRPhenomXPNR"))):
        P.fref = P.fmin
    centering = kw.get("fd_centering_factor", 0.9)
    post = kw.get("fd_alignment_postevent_time")
    if post and post < N * P.deltaT / 2:
        centering = 1 - post / (N * P.deltaT)
    f_nyq, f_low = 0.5 / P.deltaT, P.fmin * standoff
    if name == "IMRPhenomXPHM" and inplane >= _XPHM_MIN_INPLANE and not kw.get("extra_waveform_args"):
        try:
            if split:
                X, parts = None, xphm_parts(P, l_max, f_low, f_nyq)
                lms = _inertial_modes(parts["C"])
            else:
                lms, X = xphm_modes(P, l_max, f_low, f_nyq)
        except (RuntimeError, FloatingPointError):         # no MSA angles here: LAL falls back to others
            lms, X = lal_modes(P, l_max, f_low, f_nyq, extra)
    else:
        lms, X = lal_modes(P, l_max, f_low, f_nyq, extra)
    conditioned = not kw.get("no_condition", False)
    if conditioned:
        if "highpass" not in cache:
            f = np.abs(P.deltaF * np.arange(-(N // 2), N // 2 + 1))
            t = np.ones(N + 1)
            ramp = (f < P.fmin) & (f >= P.fmin * standoff)
            t[ramp] = 0.5 + 0.5 * np.cos(np.pi * (f[ramp] / P.fmin - 1) / (1 - standoff))
            t[f < P.fmin * standoff] = 0.0
            cache["highpass"] = np.concatenate([t[N // 2: N], t[: N // 2]])
        if not split:
            X *= cache["highpass"]
    win = _time_window(P, N, centering, kw.get("fd_end_taper_max_time", 1.0), conditioned, cache)
    n_roll = int(N * (1 - centering))
    out, D = _frame_rotation(P, name, lms, precessing, L_frame, extra, f_low, f_nyq)
    row = {"lms": out, "window": win, "n_roll": n_roll, "epoch": -(N - n_roll) * P.deltaT}
    if split:
        row["highpass"] = cache["highpass"] if conditioned else None
        if X is None:
            return dict(row, parts=parts, D=D)
    live = np.flatnonzero(X.any(axis=1))                  # modes the model leaves empty
    return dict(row, X=X[live], D=D[:, live])


# ---- the joint azimuth of the in-plane spins ---------------------------------------------------
# Turn both in-plane spins about L by phi, all spins given at f_ref in the frame of L.  For these models that
# only shifts the orbital phase against the spins, so with g_lmm' the part of h_lm(f > 0) from
# co-precessing order m',
#     h_lm(f > 0; phi) = e^{-i m phi} sum_m' e^{-i m' phi} g_lmm'(f),
#     h_lm(f < 0; phi) = sum_m' (-1)^(l+m+m') conj[term m' of h_l,-m(-f; phi)].
# Each l has one even and at most one odd m', so the waveforms at phi = 0 and pi separate them.

AZIMUTH_APPROXIMANTS = ("IMRPhenomXPHM", "IMRPhenomXPNR", "IMRPhenomXO4a")
AZIMUTH_CHECK_ANGLE, AZIMUTH_CHECK_MAX = 1.0, 1e-3       # of azimuth_check: radians, relative residual
_AZIMUTH_ORDERS = {2: (2, 1), 3: (2, 3), 4: (4,)}        # even m' first


def check_azimuth_config(cfg: dict[str, Any]) -> str:
    """check_config for a row whose filters are split by m'."""
    name = check_config(cfg)
    if name not in AZIMUTH_APPROXIMANTS:
        raise ValueError(f"joint_azimuth covers {AZIMUTH_APPROXIMANTS}, not {name} (fail-closed)")
    if not (cfg.get("extra_waveform_kwargs") or {}).get("fd_L_frame"):
        raise ValueError("joint_azimuth needs the modes in the frame of L at f_ref: give --internal-waveform-fd-L-frame (fail-closed)")
    if not float(cfg["reference_freq"]) > 0.0:
        raise ValueError("joint_azimuth needs a positive --reference-freq, where the spins are given (fail-closed)")
    if cfg.get("ignore_threshold") is not None:
        raise ValueError("joint_azimuth keeps every mode: remove --internal-precompute-ignore-threshold (fail-closed)")
    if not 2 <= int(cfg["l_max"]) <= 4:
        raise ValueError("joint_azimuth needs l_max from 2 to 4 (fail-closed)")
    return name


def turn_spins(P, phi):
    """A copy of ``P`` with both in-plane spins turned by ``phi`` about L."""
    out, c, s = copy.copy(P), math.cos(phi), math.sin(phi)
    out.s1x, out.s1y = c * P.s1x - s * P.s1y, s * P.s1x + c * P.s1y
    out.s2x, out.s2y = c * P.s2x - s * P.s2y, s * P.s2x + c * P.s2y
    return out


def split_row(P, name, l_max, kwargs, cache):
    """row_waveform with each mode's positive frequencies split by m': "lms" holds (l, m, m') and X is zero at
    f < 0.  33 filters at l_max 4.  IMRPhenomXPHM with MSA angles takes them from one call, the twist; any other
    row from two, at phi = 0 and pi."""
    if P.s1x**2 + P.s1y**2 + P.s2x**2 + P.s2y**2 < 1e-20:
        raise ValueError("joint_azimuth: a row without in-plane spin has no azimuth (fail-closed)")
    wf = row_waveform(P, name, l_max, kwargs, cache, split=True)
    lms, hp = wf["lms"], wf.pop("highpass")
    J = [(l, m, q) for l in range(2, max(l for l, _ in lms) + 1) for q in _AZIMUTH_ORDERS[l] for m in range(-l, l + 1)]
    at = {j: i for i, j in enumerate(J)}
    if "parts" in wf:
        parts, D = wf.pop("parts"), wf["D"]
        N, (a, b) = parts["N"], parts["band"]
        X = np.zeros((len(J), N), dtype=np.complex128)
        for l, m, q, h in _twist_terms(parts):
            X[at[l, m, q], a:b] = h if hp is None else h * hp[a:b]
        # the J-to-L rotation mixes m at one (l, m'); row_waveform lists the modes in the same order on both sides
        where = {lm: i for i, lm in enumerate(lms)}
        D = np.array([[D[where[l, m], where[k, n]] if (l, q) == (k, r) else 0.0 for k, n, r in J] for l, m, q in J])
        return dict(wf, lms=J, X=X, D=D)
    turned = row_waveform(turn_spins(P, math.pi), name, l_max, kwargs, cache)     # has the high-pass
    H = [wf["D"] @ (wf["X"] if hp is None else wf["X"] * hp), turned["D"] @ turned["X"]]
    if turned["lms"] != lms:
        raise ValueError("joint_azimuth: the two waveform calls return different modes (fail-closed)")
    half = H[0].shape[1] // 2
    X, lost, size = np.zeros((len(J), 2 * half), dtype=np.complex128), 0.0, 0.0
    for i, (l, m) in enumerate(lms):
        h0, h1 = H[0][i, :half], (-1) ** m * H[1][i, :half]
        even, odd = 0.5 * (h0 + h1), 0.5 * (h0 - h1)
        X[at[l, m, _AZIMUTH_ORDERS[l][0]], :half] = even
        if len(_AZIMUTH_ORDERS[l]) > 1:
            X[at[l, m, _AZIMUTH_ORDERS[l][1]], :half] = odd
        else:                                              # no odd m' at l = 4: what is there is an error
            lost, size = lost + np.vdot(odd, odd).real, size + np.vdot(even, even).real
    if lost > AZIMUTH_CHECK_MAX**2 * size:
        raise ValueError("joint_azimuth: the waveforms at azimuth 0 and pi do not share one set of angles: l = 4 "
                         "leaves %.1e (fail-closed)" % math.sqrt(lost / size))
    return dict(wf, lms=J, X=X, D=np.eye(len(J), dtype=np.complex128))


def azimuth_maps(J, phi):
    """(modes, T, S) with h_lm = T g + S conj(g) in the time domain for the row turned by ``phi``, g the split
    filters ``J``."""
    lms = [(l, m) for l in range(2, max(l for l, _, _ in J) + 1) for m in range(-l, l + 1)]
    at = {j: i for i, j in enumerate(J)}
    T, S = np.zeros((2, len(lms), len(J)), dtype=np.complex128)
    for i, (l, m) in enumerate(lms):
        for q in _AZIMUTH_ORDERS[l]:
            T[i, at[l, m, q]] = np.exp(-1j * (m + q) * phi)
            S[i, at[l, -m, q]] = (-1) ** (l + m + q) * np.exp(1j * (q - m) * phi)
    return lms, T, S


def azimuth_residual(ev, cache, P, name, l_max, kwargs, phi=AZIMUTH_CHECK_ANGLE):
    """Relative distance, in the first detector's noise norm over all modes, between the waveform turned by ``phi`` and
    its prediction from split_row at azimuth 0."""
    import scipy.fft

    def spectra(wf):
        return [wf["D"] @ G for G in ev.spectra(wf["X"], wf["window"], wf["n_roll"], scipy.fft)]

    def conj_side(wf):                                     # conj(g)(f) = conj(G(-f)): D acts on g before the conjugate
        return [np.conj(G) for G in spectra(wf)[::-1]]

    split, want = split_row(P, name, l_max, kwargs, cache), row_waveform(turn_spins(P, phi), name, l_max, kwargs, cache)
    lms, T, S = azimuth_maps(split["lms"], phi)
    if lms != want["lms"]:
        raise ValueError("joint_azimuth: unexpected mode list (fail-closed)")
    diff, size = 0.0, 0.0
    for g, gc, h in zip(spectra(split), conj_side(split), spectra(want)):
        diff += np.sum(np.abs((T @ g + S @ gc - h) * ev.root_w[0]) ** 2)
        size += np.sum(np.abs(h * ev.root_w[0]) ** 2)
    return float(math.sqrt(diff / size))


# ---- event side: weights and weighted data, once per configuration ---------------------------

class LeanEvent(object):
    """Detector data and weights on ``xp`` for one waveform configuration."""

    def __init__(self, data, psd, fmin, fmax, deltaT, deltaF, T_spec, event_time, t_window, xp=np):
        import RIFT.lalsimutils as lsu
        import RIFT.likelihood.factored_likelihood as fl

        self.xp, self.deltaT, self.deltaF = xp, deltaT, deltaF
        self.detectors = list(data)
        self.N = N = data[self.detectors[0]].data.length
        if N & (N - 1):
            # LAL pads these modes to a longer grid, which hlmoft then truncates off centre
            raise ValueError(f"lean precompute needs a power-of-two number of samples, got {N} (fail-closed)")
        self.n_window = int(2 * t_window / deltaT)
        self.epochs = {det: data[det].epoch for det in self.detectors}
        self.t_start = {det: float(fl.ComputeArrivalTimeAtDetector(det, 0.0, 0.0, event_time)) - float(t_window)
                        for det in self.detectors}
        W = []
        for det in self.detectors:
            assert data[det].data.length == N and data[det].deltaF == deltaF
            ip = lsu.ComplexIP(fmin, fmax, 0.5 / deltaT, deltaF, psd[det], False, T_spec != 0.0, T_spec)
            if ip.weights[0] != 0.0 or ip.weights[N // 2] != 0.0:
                raise ValueError("lean precompute needs zero weight at DC and Nyquist (fail-closed)")
            W.append(ip.weights[: N // 2].copy())
        W = np.array(W)
        used = np.flatnonzero(W.any(axis=0))
        self.k0, self.k1 = int(used[0]), int(used[-1]) + 1     # one-sided bins with weight
        k = np.arange(self.k0, self.k1)
        self.root_w = xp.asarray(np.sqrt(2.0 * deltaF * W[:, k]))
        # conj(2 df d w) at +k and at -k
        d = [data[det].data.data for det in self.detectors]
        self.dw_pos = xp.asarray(np.conj(np.array([2.0 * deltaF * x[N // 2 + k] * w[k] for x, w in zip(d, W)])))
        self.dw_neg = xp.asarray(np.conj(np.array([2.0 * deltaF * x[N // 2 - k] * w[k] for x, w in zip(d, W)])))

    def placement(self, epoch):
        """Per detector: index of the first stored sample in the overlap series of the rolled
        template, and the epoch of that sample."""
        import lal

        out = []
        for det in self.detectors:
            rho_epoch = self.epochs[det] - lal.LIGOTimeGPS(epoch)
            n = int(float(self.t_start[det] - float(rho_epoch)) / self.deltaT + 0.5)
            out.append((n, float(rho_epoch + n * self.deltaT)))
        return out

    def spectra(self, X, window, n_roll, fft):
        """Conditioned mode spectra at the weighted bins, G(+k) and G(-k), from the modes X in
        FFT order.  X: [..., mode, N]; window: [..., N]."""
        xp, N = self.xp, self.N
        w = xp.roll(xp.asarray(window), n_roll, axis=-1)[..., None, :]
        g = fft.ifft(X, axis=-1)
        g *= w                                    # deltaF N of the inverse, deltaT of the forward: 1
        G = fft.fft(g, axis=-1, overwrite_x=True)
        neg = xp.arange(N - self.k0, N - self.k1, -1)
        return G[..., self.k0: self.k1], G[..., neg]

    def gram(self, d, Gp, Gm, chunk=4096):
        """U_ab = 2 df sum conj(G_a) G_b w and V_ab = 2 df sum G_a(-f) G_b(f) w for detector d."""
        xp, n = self.xp, Gp.shape[-2]
        K = self.k1 - self.k0
        step = chunk if xp is np else K
        R = 0.0
        for s in range(0, K, step):
            sl = slice(s, min(s + step, K))
            p, m, rw = Gp[..., sl], Gm[..., sl], self.root_w[d, sl]
            Z = xp.concatenate([p.real, p.imag, m.real, m.imag], axis=-2) * rw
            R = R + Z @ xp.swapaxes(Z, -1, -2)

        def b(i, j):
            return R[..., i * n:(i + 1) * n, j * n:(j + 1) * n]
        U = (b(0, 0) + b(1, 1) + b(2, 2) + b(3, 3)) + 1j * (b(0, 1) - b(1, 0) + b(2, 3) - b(3, 2))
        C = (b(2, 0) - b(3, 1)) + 1j * (b(2, 1) + b(3, 0))
        return U, C + xp.swapaxes(C, -1, -2)

    def overlap_window(self, d, Gp, Gm, start, fft):
        """Q_a(t) of detector d at n_window samples from index ``start`` of the overlap series."""
        xp, N = self.xp, self.N
        I = xp.zeros(Gp.shape[:-1] + (N,), dtype=xp.complex128)
        I[..., self.k0: self.k1] = Gp * self.dw_pos[d]
        I[..., N - self.k1 + 1: N - self.k0 + 1] = (Gm * self.dw_neg[d])[..., ::-1]
        idx = (np.arange(self.n_window) + start) % N
        return xp.conj(fft.fft(I, axis=-1, overwrite_x=True)[..., xp.asarray(idx)])


    def state(self):
        """What the engine's half of a "lean-gpu" row needs of the event, without LAL objects."""
        return {k: getattr(self, k) for k in ("N", "k0", "k1", "n_window", "detectors", "root_w", "dw_pos", "dw_neg")}


def precompute_arrays(ev, wf, fft):
    """[(Q [mode, t], U, V) per detector] in the output modes, on ``ev.xp``, for one row."""
    xp = ev.xp
    Gp, Gm = ev.spectra(xp.asarray(wf["X"]), wf["window"], wf["n_roll"], fft)
    D = xp.asarray(wf["D"])
    Dc, Dt = xp.conj(D), D.T
    out = []
    for d, (start, _) in enumerate(ev.placement(wf["epoch"])):
        U, V = ev.gram(d, Gp, Gm)
        Q = ev.overlap_window(d, Gp, Gm, start - wf["n_roll"], fft)
        out.append((Dc @ Q, Dc @ U @ Dt, D @ V @ Dt))
    return out


def _mode_order(lms, U, threshold, detectors):
    """Mode list and order of PrecomputeLikelihoodTerms after its --ignore-threshold cut."""
    if threshold is None:
        return list(range(len(lms)))
    import RIFT.likelihood.factored_likelihood as fl

    keep = fl.IdentifyEffectiveModesForDetector(
        {(a, b): U[i, j] for i, a in enumerate(lms) for j, b in enumerate(lms)}, threshold, detectors)
    keep = keep.union(set([(p, -q) for (p, q) in keep]))
    if not keep:
        raise ValueError("no mode passes the ignore threshold")
    return [lms.index(m) for m in keep]


# ---- worker for the resident ledger engine ----------------------------------------------------
# Contract of _cpu_precompute._worker_precompute_row: (packed, t_pre) with
# packed[det] = (q_t, u, v, epoch, lms), or ({"_error": str}, t_pre).

_EVENTS: dict[str, tuple[Any, dict]] = {}


def _event_for(cp_, cfg, P):
    key = json.dumps([id(cp_._W_DATA), id(cp_._W_PSD), P.fmin, P.deltaT, P.deltaF, cp_._W_FMAX,
                      float(cfg["inv_spec_trunc_time"]), float(cfg["event_time"]),
                      float(cfg["internal_data_storage_window_half"]),
                      {k: repr(v) for k, v in sorted((cfg.get("extra_waveform_kwargs") or {}).items())}])
    if key not in _EVENTS:
        ev = LeanEvent(cp_._W_DATA, cp_._W_PSD, P.fmin, float(cp_._W_FMAX), P.deltaT, P.deltaF,
                       float(cfg["inv_spec_trunc_time"]), float(cfg["event_time"]),
                       float(cfg["internal_data_storage_window_half"]))
        _EVENTS[key] = (ev, {})
    return _EVENTS[key]


def worker(args):
    import scipy.fft
    import RIFT.ledger.backends._cpu_precompute as cp_
    import RIFT.likelihood.factored_likelihood as fl

    row, overrides = args
    if cp_._W_CFG is None or cp_._W_DATA is None or cp_._W_PSD is None:
        raise RuntimeError("CPU precompute worker was not initialized with frame/PSD data")
    cfg = dict(cp_._W_CFG, **overrides) if overrides else cp_._W_CFG
    t0 = time.monotonic()
    try:
        name = check_config(cfg)
        P = cp_._make_waveform_params(row, cfg, cp_._W_DT, cp_._W_DF)
        if P.eccentricity or P.meanPerAno:
            raise ValueError("lean precompute does not support eccentric rows (fail-closed)")
        ev, cache = _event_for(cp_, cfg, P)
        wf = row_waveform(P, name, int(cfg["l_max"]), cfg.get("extra_waveform_kwargs") or {}, cache)
        arrays = precompute_arrays(ev, wf, scipy.fft)
        order = _mode_order(wf["lms"], arrays[0][1], cfg.get("ignore_threshold"), ev.detectors)
        lms = [tuple(int(x) for x in wf["lms"][i]) for i in order]
        ix = np.ix_(order, order)
        q_factor = int(cfg.get("q_time_pregrid_factor", 1))
        packed = {}
        for det, (Q, U, V), (_, epoch) in zip(ev.detectors, arrays, ev.placement(wf["epoch"])):
            Q = Q[order]
            if q_factor > 1:
                Q, _ = fl.build_reflected_q_pregrid(Q, factor=q_factor, xpy=np)
            q_t, u, v = (np.ascontiguousarray(a, dtype=np.complex128) for a in (Q.T, U[ix], V[ix]))
            if not (np.all(np.isfinite(q_t)) and np.all(np.isfinite(u)) and np.all(np.isfinite(v))):
                return {"_error": f"Non-finite Q/U/V arrays for detector {det}"}, float(time.monotonic() - t0)
            packed[det] = (q_t, u, v, epoch, lms)
        return packed, float(time.monotonic() - t0)
    except Exception as exc:
        return {"_error": f"{type(exc).__name__}: {str(exc)[:200]}"}, float(time.monotonic() - t0)


def azimuth_worker(args):
    """``worker`` for joint_azimuth: each detector's entry has the split filters, their (l, m, m') in place of the modes.
    FusedRows makes the rows at its azimuths from them."""
    import scipy.fft
    import RIFT.ledger.backends._cpu_precompute as cp_
    import RIFT.likelihood.factored_likelihood as fl

    _require_event(cp_)
    t0 = time.monotonic()
    try:
        cfg, P, name = _checked_row(args)
        check_azimuth_config(cfg)
        if name != check_config(cp_._W_CFG):               # azimuth_check saw the engine's own approximant only
            raise ValueError(f"joint_azimuth: the lease asks for {name}, the engine was started for another (fail-closed)")
        ev, cache = _event_for(cp_, cfg, P)
        wf = split_row(P, name, int(cfg["l_max"]), cfg["extra_waveform_kwargs"], cache)
        q_factor, packed = int(cfg.get("q_time_pregrid_factor", 1)), {}
        for det, (Q, U, V), (_, epoch) in zip(ev.detectors, precompute_arrays(ev, wf, scipy.fft), ev.placement(wf["epoch"])):
            if q_factor > 1:
                Q, _ = fl.build_reflected_q_pregrid(Q, factor=q_factor, xpy=np)
            q_t, u, v = (np.ascontiguousarray(a, dtype=np.complex128) for a in (Q.T, U, V))
            if not (np.all(np.isfinite(q_t)) and np.all(np.isfinite(u)) and np.all(np.isfinite(v))):
                return {"_error": f"Non-finite Q/U/V arrays for detector {det}"}, float(time.monotonic() - t0)
            packed[det] = (q_t, u, v, epoch, wf["lms"])
        return packed, float(time.monotonic() - t0)
    except Exception as exc:
        return {"_error": f"{type(exc).__name__}: {str(exc)[:200]}"}, float(time.monotonic() - t0)


def azimuth_check(_arg=None):
    """Run in the pool at each engine start: the largest azimuth_residual over two precessing binaries whose inspiral from
    fmin takes about two fifths of the segment.  ValueError above AZIMUTH_CHECK_MAX."""
    import lal
    import RIFT.ledger.backends._cpu_precompute as cp_

    _require_event(cp_)
    cfg = cp_._W_CFG
    name = check_azimuth_config(cfg)
    f, T = float(cfg["fmin_template"]), 0.4 / cp_._W_DF
    mc = (5.0 / 256.0 * (math.pi * f) ** (-8.0 / 3.0) / T) ** 0.6 / lal.MTSUN_SI
    worst = 0.0
    for q, spins in ((0.7, (0.34, 0.1, 0.1, 0.05, 0.2, 0.1)), (0.43, (0.6, 0.1, 0.4, -0.3, 0.5, 0.1))):
        m1 = mc * (1.0 + q) ** 0.2 / q**0.6
        P = cp_._make_waveform_params((m1, q * m1) + spins, {k: v for k, v in cfg.items() if k != "grid_columns"},
                                      cp_._W_DT, cp_._W_DF)
        ev, cache = _event_for(cp_, cfg, P)
        worst = max(worst, azimuth_residual(ev, cache, P, name, int(cfg["l_max"]), cfg["extra_waveform_kwargs"]))
    if not worst <= AZIMUTH_CHECK_MAX:
        raise ValueError("joint_azimuth: %s turned by %g rad about L differs from its prediction by %.1e of its norm, above %g: "
                         "two waveform calls do not give every azimuth of this model here (fail-closed)"
                         % (name, AZIMUTH_CHECK_ANGLE, worst, AZIMUTH_CHECK_MAX))
    return worst


# ---- the same split between the pool and the engine's GPU --------------------------------------

def _require_event(cp_):
    if cp_._W_CFG is None or cp_._W_DATA is None or cp_._W_PSD is None:
        raise RuntimeError("CPU precompute worker was not initialized with frame/PSD data")


def _checked_row(args):
    """(configuration, waveform parameters, approximant) of a row, refused like ``worker`` refuses it."""
    import RIFT.ledger.backends._cpu_precompute as cp_

    row, overrides = args
    cfg = dict(cp_._W_CFG, **overrides) if overrides else cp_._W_CFG
    name = check_config(cfg)
    P = cp_._make_waveform_params(row, cfg, cp_._W_DT, cp_._W_DF)
    if P.eccentricity or P.meanPerAno:
        raise ValueError("lean precompute does not support eccentric rows (fail-closed)")
    return cfg, P, name


def _state_key(cfg, P):
    """Names the event arrays a row uses, the same in every process of the pool."""
    import RIFT.ledger.backends._cpu_precompute as cp_

    return json.dumps([P.fmin, P.deltaT, P.deltaF, float(cp_._W_FMAX)] + [float(cfg[k]) for k in (
        "inv_spec_trunc_time", "event_time", "internal_data_storage_window_half")])


def device_worker(args):
    """The pool's half of a "lean-gpu" row: ({"_split": what DeviceRows.finish takes}, t_pre)."""
    import RIFT.ledger.backends._cpu_precompute as cp_

    _require_event(cp_)
    t0 = time.monotonic()
    try:
        cfg, P, name = _checked_row(args)
        ev, cache = _event_for(cp_, cfg, P)
        wf = row_waveform(P, name, int(cfg["l_max"]), cfg.get("extra_waveform_kwargs") or {}, cache, split=True)
        place = ev.placement(wf["epoch"])
        split = dict(wf=wf, starts=[n for n, _ in place], epochs=[e for _, e in place], args=args, key=_state_key(cfg, P),
                     threshold=cfg.get("ignore_threshold"), q_factor=int(cfg.get("q_time_pregrid_factor", 1)))
        return {"_split": split}, float(time.monotonic() - t0)
    except Exception as exc:
        return {"_error": f"{type(exc).__name__}: {str(exc)[:200]}"}, float(time.monotonic() - t0)


def event_state(args):
    """The event arrays behind a row of ``device_worker``, computed in the pool."""
    import RIFT.ledger.backends._cpu_precompute as cp_

    _require_event(cp_)
    cfg, P, _ = _checked_row(args)
    return _event_for(cp_, cfg, P)[0].state()


class CudaKernels(object):
    """The kernels of cuda_lean_row.cu on the GPU; ``total`` counts the elements that need a thread."""

    def __init__(self, cp):
        import RIFT

        with open(os.path.join(os.path.dirname(RIFT.__file__), KERNEL_FILE), encoding="utf-8") as f:
            self._mod, self._fn = cp.RawModule(code=f.read()), {}

    def run(self, name, total, *args):
        if name not in self._fn:
            self._fn[name] = self._mod.get_function(name)
        self._fn[name]((-(-int(total) // 128),), (128,), args)


class DeviceRows(object):
    """The engine's half of "lean-gpu" rows.  ``fetch_state(args)`` runs ``event_state`` in the pool.

    The steps are LeanEvent's, for all detectors at once and in few launches: a launch costs the engine's
    thread 0.05 ms or more, whatever its size.  Q stays on the device; U and V are small and end on the host."""

    def __init__(self, xp, fft, kernels, fetch_state):
        self.xp, self.fft, self.k, self._fetch, self._events, self._tables = xp, fft, kernels, fetch_state, {}, {}

    def _event(self, row):
        if row["key"] not in self._events:
            st = dict(self._fetch(row["args"]))
            for name in ("root_w", "dw_pos", "dw_neg"):
                st[name] = self.xp.asarray(np.ascontiguousarray(st[name]))
            self._events[row["key"]] = st
        return self._events[row["key"]]

    def _modes(self, wf):
        """The J-frame modes X[mode, N] in FFT order, with the high-pass."""
        xp, i4 = self.xp, np.int32
        if "parts" not in wf:
            X = wf["X"] if wf["highpass"] is None else wf["X"] * wf["highpass"]
            return xp.asarray(np.ascontiguousarray(X))
        parts, C = wf["parts"], wf["parts"]["C"]
        N, (a, b) = parts["N"], parts["band"]
        if tuple(C) not in self._tables:
            self._tables[tuple(C)] = tuple(xp.asarray(t) for t in _twist_tables(C))
        nlm = max(l for l, _ in C) ** 2 + 2 * max(l for l, _ in C) - 3
        ang = np.stack([x for mp in sorted(parts["angles"]) for x in parts["angles"][mp]])
        hp = np.ones(N) if wf["highpass"] is None else wf["highpass"]
        X = xp.zeros((nlm, N), dtype=np.complex128)
        self.k.run("lean_twist", b - a, i4(N), i4(b - a), i4(a), i4(len(C)), i4(len(parts["angles"])), i4(nlm),
                   *self._tables[tuple(C)], xp.asarray(np.stack(list(C.values()))), xp.asarray(ang), xp.asarray(hp), X)
        return X

    def _arrays(self, ev, wf, starts, q_factor):
        """Q [detector, mode, t] on the device, U and V [detector, mode, mode] on the host."""
        import RIFT.likelihood.factored_likelihood as fl

        xp, i4, N, K, ndet = self.xp, np.int32, ev["N"], ev["k1"] - ev["k0"], len(ev["detectors"])
        g = self.fft.ifft(self._modes(wf), axis=-1, overwrite_x=True)
        g *= xp.asarray(np.roll(wf["window"], wf["n_roll"]))
        G = self.fft.fft(g, axis=-1, overwrite_x=True)
        n, size = len(G), (i4(N), i4(K), i4(ev["k0"]), i4(len(G)), i4(ndet))
        H = xp.empty((ndet, 2 * n, K), dtype=np.complex128)
        self.k.run("lean_gram", ndet * n * K, *size, G, ev["root_w"], H)
        R = xp.matmul(H, xp.swapaxes(H.conj(), -1, -2))
        F = xp.zeros((ndet, n, N), dtype=np.complex128)
        self.k.run("lean_overlap", ndet * n * K, *size, G, ev["dw_pos"], ev["dw_neg"], F)
        F = self.fft.fft(F, axis=-1, overwrite_x=True)
        D, nwin = np.ascontiguousarray(wf["D"], dtype=np.complex128), ev["n_window"]
        Q = xp.empty((ndet, len(D), nwin), dtype=np.complex128)
        first = np.array([(s - wf["n_roll"]) % N for s in starts], dtype=np.int32)
        self.k.run("lean_window", Q.size, i4(N), i4(n), i4(len(D)), i4(nwin), i4(ndet), xp.asarray(first), xp.asarray(D), F, Q)
        if q_factor > 1:
            Q, _ = fl.build_reflected_q_pregrid(Q, factor=q_factor, xpy=xp)
        ok = xp.isfinite(Q).all()
        R = R.get() if hasattr(R, "get") else R
        if not bool(ok) or not np.isfinite(R).all():
            raise ValueError("non-finite Q/U/V arrays")
        U = R[:, :n, :n].conj() + R[:, n:, n:]                     # conj(G_a) G_b at +k and at -k
        V = R[:, n:, :n].conj()                                    # G_a(-k) G_b(+k)
        V = V + np.swapaxes(V, -1, -2)
        return Q, D.conj() @ U @ D.T, D @ V @ D.T

    def finish(self, result):
        """(packed, t_pre) as ``worker`` returns it, with Q on the device and this half's time added."""
        packed, t_pre = result
        if "_split" not in packed:
            return result
        row = packed["_split"]
        ev = self._event(row)                              # the first row fetches it: not in its time
        t0 = time.monotonic()
        try:
            Q, U, V = self._arrays(ev, row["wf"], row["starts"], row["q_factor"])
            lms = row["wf"]["lms"]
            order = _mode_order(lms, U[0], row["threshold"], ev["detectors"])
            if order != list(range(len(lms))):
                Q, U, V = Q[:, self.xp.asarray(order)], U[:, order][:, :, order], V[:, order][:, :, order]
            kept, Q = [tuple(int(x) for x in lms[i]) for i in order], self.xp.ascontiguousarray(self.xp.swapaxes(Q, -1, -2))
            out = {det: (Q[d], np.ascontiguousarray(U[d]), np.ascontiguousarray(V[d]), row["epochs"][d], kept)
                   for d, det in enumerate(ev["detectors"])}
        except (ValueError, RuntimeError) as exc:
            # A lost or full device says nothing about the point, so its error must reach the engine.
            if type(exc) not in (ValueError, RuntimeError):
                raise
            out = {"_error": f"{type(exc).__name__}: {str(exc)[:200]}"}
        return out, float(t_pre + time.monotonic() - t0)


def worker_init(event_cfg: dict[str, Any]) -> None:
    import RIFT.ledger.backends._cpu_precompute as cp_

    cp_._worker_init(event_cfg)
    _EVENTS.clear()

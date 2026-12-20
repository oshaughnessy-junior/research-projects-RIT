"""Batched five-seed IMRPhenomXPHM (NNLO 102, convention 1, dense).

Uses the same LALSimulation 6.2.0 conventions and GPL-2.0-or-later
licence as gpu_waveform_xhm and gpu_waveform_xphm. See
LALSimIMRPhenomXPHM.c, IMRPhenomXPHMTwistUpOneMode.
"""

import math
import numpy as np
from RIFT.likelihood import gpu_waveform_xphm as X
from RIFT.likelihood import gpu_waveform_xhm as HM

LMS = tuple((l, m) for l in range(2, 5) for m in range(-l, l + 1))


def _column(l, m, k, c, s):
    """Wigner d^l_{m,k} at cos(beta/2)=c, sin(beta/2)=s."""
    f = math.factorial
    norm = math.sqrt(f(l + m) * f(l - m) * f(l + k) * f(l - k))
    result = 0.0
    for i in range(max(0, k - m), min(l + k, l - m) + 1):
        coef = (
            (-1) ** (m - k + i)
            * norm
            / (f(l + k - i) * f(i) * f(m - k + i) * f(l - m - i))
        )
        result = result + coef * c[2 * l + k - m - 2 * i] * s[m - k + 2 * i]
    return result


def _powers(x):
    p = [1.0, x]
    for _ in range(7):
        p.append(p[-1] * x)
    return p


def seeds_nnlo(
    m1,
    m2,
    chi1,
    chi2,
    distance,
    phi_ref,
    f_min,
    f_ref,
    delta_f,
    n_freq,
    f_max=0.0,
    inclination=0.0,
    xp=None,
):
    """Return positive-frequency h(l,-k), safe Mf and device NNLO metadata."""
    xp = X._module(xp)
    if n_freq < 2 or delta_f <= 0 or f_min <= 0 or (f_max and f_max <= f_min):
        raise ValueError("invalid frequency grid")
    a = np.atleast_1d(X._host(m1)).astype(float)
    n = len(a)
    b = X._as_points(X._host(m2), n, np)
    c, d = [np.asarray(X._host(x), dtype=float).reshape(n, 3) for x in (chi1, chi2)]
    if np.any(a <= 0) or np.any(b <= 0) or not np.isfinite([a, b]).all():
        raise ValueError("positive finite masses required")
    swap = a <= b
    c, d = np.where(swap[:, None], d, c), np.where(swap[:, None], c, d)
    a, b = np.maximum(a, b), np.minimum(a, b)
    dist, phi, inc = [
        X._as_points(X._host(x), n, np) for x in (distance, phi_ref, inclination)
    ]
    fref = float(f_ref or f_min)
    with np.errstate(divide="ignore", invalid="ignore"):
        w = HM._variables_22(
            a, b, c[:, 2], d[:, 2], dist, phi, float(f_min), fref, float(f_max)
        )
        P = X._precession_setup(w, a, b, c, d, inc, phi, np)
        # Compute the fits after installing the precessing remnant and phase.
        w, A, C = HM._finish_22(w)
        w, A, C, per = HM._setup_higher_modes(w, A, C, HM.XHM_MODES)
    h = HM._evaluate_modes(
        w, A, C, per, f_min, delta_f, n_freq, HM.XHM_MODES, xp, False
    )
    _, safe = X._grid(delta_f, n_freq, f_min, xp)
    wd = X._to_device(w, xp)
    return h, wd.M_sec[:, None] * safe[None, :], wd, X._to_device(P, xp)


def twist_nnlo(h, Mf, w, P, xp=None, two_sided=True):
    """Twist five resident seeds into both frequency signs, ordered by LMS."""
    xp = X._module(xp)
    pos = xp.zeros((len(h), len(LMS), h.shape[-1]), dtype=xp.complex128)
    neg = xp.zeros_like(pos)
    for k in (1, 2, 3, 4):
        # LAL 6.2.0 shares the k=2 reference offsets across all k.
        # Only the orbital frequency entering the grid evaluation scales.
        alpha, eps, cb, sb = X._twist_quantities(w, P, Mf * 2 / k, xp)
        c, s = _powers(cb), _powers(sb)
        for j, (l, mp) in enumerate(HM.XHM_MODES):
            if k != mp:
                continue
            seed = h[:, j] * xp.exp(-1j * k * eps)
            for m in range(-l, l + 1):
                i = LMS.index((l, m))
                rot = xp.exp(-1j * m * alpha)
                pos[:, i] += seed * rot * _column(l, m, -k, c, s)
                neg[:, i] += (-1) ** l * seed.conj() * rot * _column(l, m, k, c, s)
    return X.pack_two_sided(pos, neg, xp) if two_sided else (pos, neg)


def imrphenomxphm_nnlo_modes(
    m1,
    m2,
    chi1,
    chi2,
    distance,
    phi_ref,
    f_min,
    f_ref,
    delta_f,
    n_freq,
    f_max=0.0,
    inclination=0.0,
    xp=None,
    two_sided=True,
):
    """All 21 J-frame modes. Same inputs and packing as imrphenomxp_nnlo_modes."""
    seeds = seeds_nnlo(
        m1,
        m2,
        chi1,
        chi2,
        distance,
        phi_ref,
        f_min,
        f_ref,
        delta_f,
        n_freq,
        f_max,
        inclination,
        xp,
    )
    return twist_nnlo(*seeds, xp=xp, two_sided=two_sided)

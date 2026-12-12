"""Polarization relative to sky-projected J for L-frame ILE modes.

Angles are radians. Retain the full 2*pi sampler interval even though the
detector response repeats after pi. The legacy extract_system_frame psiJ
uses a source-frame azimuth and is not this projected coordinate.
"""
from copy import copy

import numpy as np


def projected_j_angle(P, inclination, phi_orb, xpy=np):
    """Signed turn from projected L to projected J about the sightline N.

    P holds one intrinsic row with Cartesian L-frame spins. RIFT's PN
    reference J uses max(fref, fmin), as in lalsimutils.extract_JL_angles.
    In the binary basis N has azimuth pi/2 - phi_orb. The two atan2
    arguments are N.(L x J) and L.J - (N.L)(N.J) for unit L, divided
    by sin(inclination). This gives the phase-dependent limit at an L pole.
    Use zero turn for numerically vanishing J projection or aligned axes.
    """
    # The PN orbital term assigns spin 1 to the heavier mass. Reorder
    # only for this calculation, without changing the phase or the grid.
    if P.m1 < P.m2:
        P = copy(P)
        P.m1, P.m2 = P.m2, P.m1
        P.s1x, P.s2x = P.s2x, P.s1x
        P.s1y, P.s2y = P.s2y, P.s1y
        P.s1z, P.s2z = P.s2z, P.s1z
    jx, jy, jz = P.TotalAngularMomentumAtReferenceOverM2()
    if not np.isfinite([jx, jy, jz]).all():
        raise ValueError("nonfinite reference angular momentum")
    si, ci = xpy.sin(inclination), xpy.cos(inclination)
    sp, cp = xpy.sin(phi_orb), xpy.cos(phi_orb)
    x = jz * si - ci * (jx * sp + jy * cp)
    y = jx * cp - jy * sp
    tol = 16 * np.finfo(float).eps * np.hypot(np.hypot(jx, jy), jz)
    singular = (x*x + y*y <= tol*tol) | (jx == jy == 0.)
    return xpy.where(singular, 0., xpy.arctan2(y, x))


def psi_l_from_j(P, inclination, phi_orb, psi_j, xpy=np):
    """Convert a proposal to the physical polarization used by NoLoop."""
    turn = projected_j_angle(P, inclination, phi_orb, xpy=xpy)
    return xpy.mod(psi_j - turn, 2*np.pi)


def psi_j_from_l(P, inclination, phi_orb, psi_l, xpy=np):
    """Forward chart for diagnostics. The conditional Jacobian is unity."""
    turn = projected_j_angle(P, inclination, phi_orb, xpy=xpy)
    return xpy.mod(psi_l + turn, 2*np.pi)

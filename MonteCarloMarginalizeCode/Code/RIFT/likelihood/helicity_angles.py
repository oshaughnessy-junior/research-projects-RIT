"""CPU importance proposal for orbital phase and L-frame polarization.

For each fixed sky, inclination and intrinsic point, freeze a proposal
for alpha = 2(phi + sign*psi) modulo 2*pi.  Retain phi over a full
orbit, including both copies distinguished by odd modes.  At fixed
phi this is a one-to-one map from psi in [0, pi) onto the circle with
absolute derivative 2.  The normalized uniform prior is unchanged.

Use the full coherent likelihood for scoring.  Include the prior to
proposal ratio of all other sampled variables separately.  The sign
here selects a conditional chart.  For a *mixture* of charts at the
same conditioning point use the weighted sum of their densities.
"""

import numpy as np
from scipy.special import i0e

_TAU = 2 * np.pi
_LOG_PRIOR = -np.log(_TAU * np.pi)


def dominant_harmonic(plus, minus):
    """Return sign, center and concentration from two log likelihood harmonics.

    Use the convention of joint_angle_peak_local.eval_g with u = 2*psi.
    The terms are 2*Re(plus*exp(2j*(phi+psi)) + minus*exp(2j*(phi-psi))).
    A tie selects plus. Two zero coefficients give a uniform proposal.
    """
    plus, minus = np.broadcast_arrays(plus, minus)
    if not (np.isfinite(plus).all() and np.isfinite(minus).all()):
        raise ValueError("nonfinite angular coefficient")
    positive = np.abs(plus) >= np.abs(minus)
    c = np.where(positive, plus, minus)
    return np.where(positive, 1, -1), -np.angle(c), 2.0 * np.abs(c)


def _parameters(sign, center, kappa, uniform_fraction):
    sign, center, kappa, fraction = np.broadcast_arrays(
        *[np.asarray(x, dtype=float) for x in (sign, center, kappa, uniform_fraction)])
    if not np.all(np.abs(sign) == 1):
        raise ValueError("sign must be +1 or -1")
    if not np.isfinite(center).all():
        raise ValueError("center must be finite")
    if not np.all(np.isfinite(kappa) & (kappa >= 0)):
        raise ValueError("kappa must be finite and nonnegative")
    if not np.all((fraction >= 0) & (fraction <= 1)):
        raise ValueError("uniform_fraction must lie in [0, 1]")
    return sign, center % _TAU, kappa, fraction


def _log_relative(phi, psi, sign, center, kappa, fraction):
    # log(q/p) using cos(delta)-1 = -2 sin^2(delta/2), stable for narrow peaks.
    half_delta = phi + sign * psi - 0.5 * center
    log_vm = -kappa * (2 * np.sin(half_delta)**2) - np.log(i0e(kappa))
    with np.errstate(divide="ignore"):  # exact mixture endpoints
        return np.logaddexp(np.log(fraction), np.log1p(-fraction) + log_vm)


def log_angle_density(phi, psi, sign, center, kappa, uniform_fraction=0.1):
    """Log proposal per dphi dpsi on [0, 2*pi) x [0, pi), extended periodically."""
    phi, psi = np.asarray(phi, dtype=float), np.asarray(psi, dtype=float)
    if not (np.isfinite(phi).all() and np.isfinite(psi).all()):
        raise ValueError("angles must be finite")
    params = _parameters(sign, center, kappa, uniform_fraction)
    return _LOG_PRIOR + _log_relative(phi, psi, *params)


def draw_angles(rng, n, sign, center, kappa, uniform_fraction=0.1):
    """Draw (phi, psi, log_prior_over_proposal) using a NumPy Generator.

    Parameters are scalars or broadcastable to (n,). The returned ratio
    accounts for the entire defensive mixture, including uniform draws.
    """
    params = _parameters(sign, center, kappa, uniform_fraction)
    sign, center, kappa, fraction = (np.broadcast_to(a, (n,)) for a in params)
    phi = rng.uniform(0.0, _TAU, n)
    alpha = rng.vonmises(center, kappa)
    uniform = rng.random(n) < fraction
    alpha[uniform] = rng.uniform(0.0, _TAU, uniform.sum())
    psi = (sign * (0.5 * alpha - phi)) % np.pi
    return phi, psi, -_log_relative(phi, psi, sign, center, kappa, fraction)

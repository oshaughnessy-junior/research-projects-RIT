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


class JointAngles:
    """Periodic bilinear proposal in (phi, alpha), alpha = 2(phi + sign*psi).

    The input is a square table log L[psi index, phi index] at uniform
    half-open nodes starting at zero. The table may be approximate. Always
    score new points with the full likelihood and the returned correction.
    """
    def __init__(self, log_grid, sign, uniform_fraction=.1):
        grid = np.asarray(log_grid, dtype=float)
        if (grid.ndim != 2 or grid.shape[0] != grid.shape[1] or
                grid.shape[0] < 3 or not np.isfinite(grid).all()):
            raise ValueError("expected finite square log likelihood table")
        if sign not in (-1, 1) or not 0 < uniform_fraction <= 1:
            raise ValueError("expected sign +/-1 and positive defensive fraction <=1")
        self.n = len(grid)
        self.sign = sign
        self.fraction = uniform_fraction
        j, i = np.ogrid[:self.n, :self.n]
        weight = np.exp(grid[(sign*(j-2*i)) % self.n, i] - grid.max())
        self.mass = weight/weight.sum()

    def log_ratio(self, phi, psi):
        """Log of the uniform prior divided by the full proposal density."""
        phi, psi = np.broadcast_arrays(phi, psi)
        if not np.isfinite(phi).all() or not np.isfinite(psi).all():
            raise ValueError("angles must be finite")
        x = (phi % _TAU)*(self.n/_TAU)
        y = ((2*(phi+self.sign*psi)) % _TAU)*(self.n/_TAU)
        i, j = x.astype(int), y.astype(int)
        a, b = x-i, y-j
        i, j = i % self.n, j % self.n
        u, v = (i+1) % self.n, (j+1) % self.n
        z = self.mass
        r = ((1-b)*((1-a)*z[j,i]+a*z[j,u]) + b*((1-a)*z[v,i]+a*z[v,u]))
        return -np.log(self.fraction+(1-self.fraction)*self.n**2*r)

    def draw(self, rng, n):
        """Sample each nodal hat by adding triangular noise in grid units."""
        j, i = np.divmod(rng.choice(self.n**2, n, p=self.mass.ravel()), self.n)
        x, y = (np.array([i,j])+rng.triangular(-1., 0., 1., (2,n)))/self.n
        mask = rng.random(n) < self.fraction
        x[mask], y[mask] = rng.random((2,mask.sum()))
        phi = _TAU*(x % 1.)
        psi = (self.sign*(np.pi*y-phi)) % np.pi
        return phi, psi, self.log_ratio(phi, psi)


def refine_log_grid(samples, lmax, size):
    """Fourier interpolation before marginalization for fixed L-frame modes.

    Input order (2*psi, phi), equispaced nodes from zero, endpoint excluded.
    The linear term contains |m|<=lmax. The quadratic term doubles that bound
    and has polarization frequencies 0 and +/-2. No prior, log-sum-exp,
    phase-dependent mode generation or distance table may precede this step.
    """
    samples = np.asarray(samples, dtype=float)
    if (samples.ndim != 2 or not np.isfinite(samples).all() or
            not isinstance(lmax, (int, np.integer)) or lmax < 2 or
            samples.shape[0] < 5 or samples.shape[1] < 4*lmax+1 or
            size < max(samples.shape)):
        raise ValueError("invalid or undersampled angle grid")
    # Evaluate the bounded Fourier series along each axis. No Nyquist mode
    # of the input is required, even when the input length is even.
    table = np.fft.fft2(samples)/samples.size
    m = np.arange(-2*lmax, 2*lmax+1)
    k = np.arange(-2,3)
    t = 1j*_TAU*np.arange(size)/size
    return ((np.exp(t[:,None]*k) @ table[np.ix_(k,m)]) @ np.exp(m[:,None]*t)).real

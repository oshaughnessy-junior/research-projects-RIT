"""Fit-driven placement of learning versions (gate G9, arm P1).  Off by default.

With the run setting placement "p1", a learning version that does not freeze is drawn from a
mixture fitted to p(A) exp(S) instead of to p Lhat:

    S     = Q + G, fitted to the learning rows within p1_cut nats of the largest, at most
            p1_max_rows of them chosen at random.  Q is a concave quadratic (least squares, its
            Hessian's eigenvalues clipped to at most -0.05 per standardised unit squared); G is a
            Gaussian process of the residual, Matern 5/2 with one length per coordinate, a
            white-noise term, and each row's own sigma^2 on the diagonal.  Away from the rows G
            returns to zero and Q falls, so S has no plateau there
    x     = (mc, delta, s1z, s2z, s1x, s1y, s2x, s2y), standardised by the training rows
    cand  = p1_candidates draws of block A, equal numbers from each earlier version, so their
            density is psi; block B from the prior given A, whose factors cancel in a weight
    fit   = adapt.next_version on the candidates with ln p(A) + S in place of ln p(A) + ln Lhat

The candidates' weights p exp(S) / psi are tempered as the rows' are, and the result is the same
family (Gaussian mixture plus Student-t), so rows of a P1 version keep a density and enter psi.
The freeze decision and the frozen proposal are unchanged: both come from the rows' own fit
(adapt.next_version on p Lhat), so no fit enters the reported result.
"""
import numpy as np

from .space import from_grid, to_grid

PLACEMENTS = ("p0", "p1")
CANDIDATE_STREAM = 1000            # plan rows use streams 0 .. n_streams - 1


def features(grid):
    """The surrogate's coordinates from grid rows."""
    grid = np.atleast_2d(grid)
    a = from_grid(grid)[0]
    return np.column_stack([a, grid[:, [2, 3, 5, 6]]])


HESS_MAX = -0.05


def _quad_design(z):
    n, d = z.shape
    iu = np.triu_indices(d)
    return np.column_stack([np.ones(n), z, 0.5 * (z[:, :, None] * z[:, None, :])[:, iu[0], iu[1]]
                            * np.where(iu[0] == iu[1], 1.0, 2.0)])


def concave_quadratic(z, y):
    """(c, b, H) of c + b.z + z.H.z / 2 by least squares, H's eigenvalues clipped to <= HESS_MAX."""
    d = z.shape[1]
    coef = np.linalg.lstsq(_quad_design(z), y, rcond=None)[0]
    iu = np.triu_indices(d)
    h = np.zeros((d, d))
    h[iu] = coef[1 + d:]
    h = h + h.T - np.diag(np.diag(h))
    ev, vec = np.linalg.eigh(h)
    h = (vec * np.minimum(ev, HESS_MAX)) @ vec.T
    r = y - 0.5 * np.einsum("ni,ij,nj->n", z, h, z)
    cb = np.linalg.lstsq(np.column_stack([np.ones(len(z)), z]), r, rcond=None)[0]
    return float(cb[0]), cb[1:], h


class Surrogate:
    """S(x) = concave quadratic + Gaussian process of the residual; and the GP's standard deviation."""

    def __init__(self, grid, ln_l, sigma, seed, max_rows=3000, cut=15.0):
        from sklearn.gaussian_process import GaussianProcessRegressor
        from sklearn.gaussian_process.kernels import ConstantKernel, Matern, WhiteKernel
        ln_l, sigma = np.asarray(ln_l, float), np.asarray(sigma, float)
        keep = np.flatnonzero(ln_l > ln_l.max() - cut)
        rng = np.random.default_rng([int(seed), 91])
        if len(keep) > max_rows:
            keep = np.sort(rng.choice(keep, size=max_rows, replace=False))
        x = features(grid[keep])
        self.loc, self.scale = x.mean(axis=0), x.std(axis=0) + 1e-12
        kernel = ConstantKernel(1.0, (1e-2, 1e3)) * Matern(np.ones(x.shape[1]), (1e-2, 1e2), nu=2.5) \
            + WhiteKernel(1e-2, (1e-6, 1e1))
        z = (x - self.loc) / self.scale
        self.quad = concave_quadratic(z, ln_l[keep])
        self.gp = GaussianProcessRegressor(kernel, alpha=np.maximum(sigma[keep], 1e-3) ** 2, normalize_y=True,
                                           n_restarts_optimizer=0, random_state=int(seed) % 2 ** 32)
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")              # a length scale at its bound is reported, not fatal
            self.gp.fit(z, ln_l[keep] - self._q(z))
        self.rows = int(len(keep))

    def _q(self, z):
        c, b, h = self.quad
        return c + z @ b + 0.5 * np.einsum("ni,ij,nj->n", z, h, z)

    def __call__(self, grid, return_std=False):
        z = (features(grid) - self.loc) / self.scale
        out = self.gp.predict(z, return_std=return_std)
        if return_std:
            return out[0] + self._q(z), out[1]
        return out + self._q(z)

    def compact(self):
        """A copy without the GP's training-matrix factor (n^2 floats); it predicts the mean only."""
        import copy
        s = copy.copy(self)
        s.gp = copy.copy(self.gp)
        s.gp.L_ = None
        return s

    def record(self):
        return dict(rows=self.rows, kernel=str(self.gp.kernel_),
                    hessian_eigenvalues=[float(v) for v in np.linalg.eigvalsh(self.quad[2])])


def candidates(props, box, n):
    """n draws of block A, n // len(props) from each proposal, and their grid rows."""
    m = max(1, n // len(props))
    a, u = [], []
    for p in props:
        for j in range(m):
            x, ub = p.draw(CANDIDATE_STREAM, j)
            a.append(x)
            u.append(ub)
    a, u = np.array(a), np.array(u)
    with np.errstate(invalid="ignore"):
        ok = np.isfinite(box.ln_prior_A(a))
    a, u = a[ok], u[ok]
    return a, to_grid(a, box.draw_B(a, u))


def p1_version(grid, ln_l, sigma, props, box, seed, coords="mc", max_rows=3000, cut=15.0, n_candidates=20000):
    """The P1 proposal and a record.  grid, ln_l, sigma: every finite learning row so far."""
    from . import adapt
    s = Surrogate(grid, ln_l, sigma, seed, max_rows=max_rows, cut=cut)
    a, g = candidates(props, box, n_candidates)
    ln_s = s(g)
    prop, info = adapt.next_version(a, box.ln_prior_A(a) + ln_s, props, seed, coords=coords)
    info.update(s.record(), candidates=int(len(a)))
    return prop, info

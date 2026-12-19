"""Fit-driven placement of learning versions (gate G9, arm P1).  Off by default.

With the run setting placement "p1", a learning version that does not freeze is drawn from a
mixture fitted to p(A) exp(S) instead of to p Lhat:

    S     = Gaussian-process mean of ln Lhat, fitted to the learning rows within p1_cut nats of
            the largest, at most p1_max_rows of them chosen at random; Matern 5/2 with one length
            per coordinate, a white-noise term, and each row's own sigma^2 on the diagonal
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


class Surrogate:
    """S(x) and its standard deviation; a fitted sklearn GaussianProcessRegressor."""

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
        self.gp = GaussianProcessRegressor(kernel, alpha=np.maximum(sigma[keep], 1e-3) ** 2, normalize_y=True,
                                           n_restarts_optimizer=0, random_state=int(seed) % 2 ** 32)
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")              # a length scale at its bound is reported, not fatal
            self.gp.fit((x - self.loc) / self.scale, ln_l[keep])
        self.rows = int(len(keep))

    def __call__(self, grid, return_std=False):
        x = (features(grid) - self.loc) / self.scale
        return self.gp.predict(x, return_std=return_std)

    def record(self):
        return dict(rows=self.rows, kernel=str(self.gp.kernel_))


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

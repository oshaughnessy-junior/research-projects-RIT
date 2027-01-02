"""Proposals on block A with an evaluable density and index-addressable draws.

Draw `index` of stream `stream` uses numpy's default generator seeded with
[seed, stream, index] and consumes a fixed number of variates, so any process can
produce any draw without producing the ones before it.

A Gaussian or Student-t draw is `mean + L z` with L the stored Cholesky factor and z
standard normal, summed in a fixed order.  The factor is computed once, when the
proposal is fitted, and published with it.  (Drawing through
`Generator.multivariate_normal` goes through an SVD whose vector signs depend on the
LAPACK build: one published covariance then gives different points on two machines.)
Two machines can still differ in the last bits of a draw, so the controller writes
every plan to disk and treats that file, not a regenerated plan, as the record.
"""
import numpy as np
from scipy import linalg, special

from .space import A_DIM, ECC_PRIORS, REFLECT, _validate_ecc_range

_LN_2PI = float(np.log(2.0 * np.pi))
_ECC_RNG_TAG = 3788                           # separates EccentricProposal RNG stream from block A's 3-tuple


def _affine(mean, chol, z):
    """mean + chol @ z for a lower-triangular chol, in a fixed order of operations."""
    out = []
    for i in range(len(mean)):
        acc = float(mean[i])
        for j in range(i + 1):
            acc += float(chol[i][j]) * float(z[j])
        out.append(acc)
    return out


def ln_normal(x, mean, chol):
    y = linalg.solve_triangular(chol, (np.atleast_2d(x) - mean).T, lower=True)
    return -0.5 * np.sum(y * y, axis=0) - float(np.sum(np.log(np.diag(chol)))) - 0.5 * len(mean) * _LN_2PI


def ln_student(x, loc, chol, df):
    d = len(loc)
    y = linalg.solve_triangular(chol, (np.atleast_2d(x) - loc).T, lower=True)
    return (special.gammaln(0.5 * (df + d)) - special.gammaln(0.5 * df) - 0.5 * d * np.log(df * np.pi)
            - float(np.sum(np.log(np.diag(chol)))) - 0.5 * (df + d) * np.log1p(np.sum(y * y, axis=0) / df))


def _ln_norm_cdf_diff(a, b):
    """Exact ln(Phi(b) - Phi(a)) for a < b across the real line."""
    if a > 0.0:
        la, lb = float(special.log_ndtr(-a)), float(special.log_ndtr(-b))
        return la + float(np.log(-np.expm1(lb - la)))
    if b < 0.0:
        la, lb = float(special.log_ndtr(a)), float(special.log_ndtr(b))
        return lb + float(np.log(-np.expm1(la - lb)))
    return float(np.log(special.ndtr(b) - special.ndtr(a)))


def _ln_trunc_normal(x, mu, sd, x_lo, x_hi):
    a, b = (x_lo - mu) / sd, (x_hi - mu) / sd
    z = (x - mu) / sd
    return -0.5 * z * z - np.log(sd) - 0.5 * _LN_2PI - _ln_norm_cdf_diff(a, b)


def _draw_trunc_normal(mu, sd, x_lo, x_hi, u):
    a, b = (x_lo - mu) / sd, (x_hi - mu) / sd
    if a > 0.0:
        f_lo, f_hi = float(special.ndtr(-b)), float(special.ndtr(-a))
        z = -float(special.ndtri(f_lo + u * (f_hi - f_lo)))
    else:
        f_lo, f_hi = float(special.ndtr(a)), float(special.ndtr(b))
        z = float(special.ndtri(f_lo + u * (f_hi - f_lo)))
    return float(np.clip(mu + sd * z, x_lo, x_hi))


def _t_cdf_bounds(a, b, df):
    """(flipped, f_lo, f_hi) for Student-t CDF on [a, b], using symmetry when a > 0."""
    if a > 0.0:
        return True, float(special.stdtr(df, -b)), float(special.stdtr(df, -a))
    return False, float(special.stdtr(df, a)), float(special.stdtr(df, b))


def _ln_trunc_student(x, loc, scale, df, x_lo, x_hi):
    a, b = (x_lo - loc) / scale, (x_hi - loc) / scale
    _, f_lo, f_hi = _t_cdf_bounds(a, b, df)
    z = (x - loc) / scale
    ln_pdf = (special.gammaln(0.5 * (df + 1.0)) - special.gammaln(0.5 * df)
              - 0.5 * np.log(df * np.pi) - np.log(scale)
              - 0.5 * (df + 1.0) * np.log1p((z * z) / df))
    return ln_pdf - np.log(f_hi - f_lo)


def _draw_trunc_student(loc, scale, df, x_lo, x_hi, u):
    a, b = (x_lo - loc) / scale, (x_hi - loc) / scale
    flipped, f_lo, f_hi = _t_cdf_bounds(a, b, df)
    z = float(special.stdtrit(df, f_lo + u * (f_hi - f_lo)))
    if flipped:
        z = -z
    return float(np.clip(loc + scale * z, x_lo, x_hi))


def _reflect(dim):
    """The fold in delta, block A's second coordinate in every set of coordinates."""
    return np.concatenate([REFLECT, np.ones(dim - A_DIM)])


class EccentricProposal:
    """Bounded 1-D defensive mixture on eccentricity in [e_min, e_max].

    Operates in x = e (for ecc_prior 'uniform') or x = ln(e) (for 'log_uniform'):

        q_x(x) = w_prior * U(x; [x_lo, x_hi])
                 + (1 - w_prior) * [a * t_trunc(x; t_loc, t_scale, t_df)
                                    + (1 - a) * sum_k pi_k N_trunc(x; mu_k, sd_k)]

    Every component is exactly normalized on [x_lo, x_hi], so q_e(e) integrates to 1 on
    [e_min, e_max] and p_e(e) / q_e(e) <= 1 / w_prior everywhere.  For 'log_uniform',
    ln q_e(e) = ln q_x(ln e) - ln e.  Draws are deterministic and index-addressable via
    exact inverse CDF, with no rejection and no LAPACK/SVD."""
    family = "trunc_gmm+t+prior"

    def __init__(self, ecc_range, ecc_prior, weights, means, stds, t_loc, t_scale,
                 t_df=4.0, a=0.1, w_prior=0.05, seed=0):
        if ecc_prior not in ECC_PRIORS:
            raise ValueError("ecc_prior must be one of %s, got %r" % (ECC_PRIORS, ecc_prior))
        lo, hi = _validate_ecc_range(ecc_range, ecc_prior)
        if not hi > lo:
            raise ValueError("EccentricProposal requires ecc_min < ecc_max, got %r" % (ecc_range,))
        self.ecc_range = (lo, hi)
        self.ecc_prior = ecc_prior
        self.x_lo = float(np.log(lo)) if ecc_prior == "log_uniform" else lo
        self.x_hi = float(np.log(hi)) if ecc_prior == "log_uniform" else hi
        self._x_width = self.x_hi - self.x_lo
        self.weights = np.asarray(weights, dtype=float)
        self.means = np.asarray(means, dtype=float)
        self.stds = np.asarray(stds, dtype=float)
        if (self.weights.ndim != 1 or len(self.weights) < 1
                or self.means.shape != self.weights.shape
                or self.stds.shape != self.weights.shape
                or np.any(self.weights <= 0) or np.any(self.stds <= 0)):
            raise ValueError("inconsistent EccentricProposal component parameters")
        self.t_loc = float(t_loc)
        self.t_scale = float(t_scale)
        self.t_df = float(t_df)
        self.a = float(a)
        self.w_prior = float(w_prior)
        self.seed = int(seed)
        if not (self.t_scale > 0 and self.t_df > 0 and 0.0 < self.a < 1.0 and 0.0 < self.w_prior < 1.0):
            raise ValueError("invalid EccentricProposal hyperparameters")
        self._cum = np.cumsum(self.weights / self.weights.sum())

    def ln_prior_x(self, x):
        return np.full(np.asarray(x, dtype=float).shape, -np.log(self._x_width))

    def ln_gmm_x(self, x):
        x = np.asarray(x, dtype=float)
        wn = self.weights / self.weights.sum()
        parts = [np.log(w) + _ln_trunc_normal(x, float(m), float(s), self.x_lo, self.x_hi)
                 for w, m, s in zip(wn, self.means, self.stds)]
        return special.logsumexp(np.array(parts), axis=0)

    def ln_t_x(self, x):
        return _ln_trunc_student(np.asarray(x, dtype=float), self.t_loc, self.t_scale,
                                 self.t_df, self.x_lo, self.x_hi)

    def ln_q_x(self, x):
        x = np.asarray(x, dtype=float)
        ln_adapt = np.logaddexp(np.log1p(-self.a) + self.ln_gmm_x(x), np.log(self.a) + self.ln_t_x(x))
        return np.logaddexp(np.log(self.w_prior) + self.ln_prior_x(x), np.log1p(-self.w_prior) + ln_adapt)

    def ln_q(self, e):
        """Exact ln q(e) on [e_min, e_max], -inf outside."""
        arr = np.asarray(e, dtype=float)
        scalar = arr.ndim == 0
        e1 = np.atleast_1d(arr)
        lo, hi = self.ecc_range
        ok = np.isfinite(e1) & (e1 >= lo) & (e1 <= hi)
        out = np.full(len(e1), -np.inf)
        if ok.any():
            if self.ecc_prior == "log_uniform":
                x = np.log(e1[ok])
                out[ok] = self.ln_q_x(x) - x
            else:
                out[ok] = self.ln_q_x(e1[ok])
        return float(out[0]) if scalar else out

    def draw(self, stream, index):
        """One deterministic, index-addressable eccentricity draw in [e_min, e_max]."""
        rng = np.random.default_rng([self.seed, _ECC_RNG_TAG, int(stream), int(index)])
        u = rng.random(3)
        if u[0] < self.w_prior:
            x = self.x_lo + float(u[2]) * self._x_width
        elif u[1] < self.a:
            x = _draw_trunc_student(self.t_loc, self.t_scale, self.t_df, self.x_lo, self.x_hi, float(u[2]))
        else:
            u_gmm = (float(u[1]) - self.a) / (1.0 - self.a)
            k = min(int(np.searchsorted(self._cum, u_gmm, side="right")), len(self.weights) - 1)
            x = _draw_trunc_normal(float(self.means[k]), float(self.stds[k]), self.x_lo, self.x_hi, float(u[2]))
        lo, hi = self.ecc_range
        if self.ecc_prior == "log_uniform":
            return float(np.clip(np.exp(x), lo, hi))
        return float(np.clip(x, lo, hi))

    def to_json(self):
        return dict(family=self.family, ecc_range=list(self.ecc_range), ecc_prior=self.ecc_prior,
                    weights=self.weights.tolist(), means=self.means.tolist(), stds=self.stds.tolist(),
                    t_loc=self.t_loc, t_scale=self.t_scale, t_df=self.t_df, a=self.a,
                    w_prior=self.w_prior, seed=self.seed)

    @classmethod
    def from_json(cls, d):
        if d.get("family") != cls.family:
            raise ValueError("unknown eccentric proposal family %r" % (d.get("family"),))
        return cls(d["ecc_range"], d["ecc_prior"], d["weights"], d["means"], d["stds"],
                   d["t_loc"], d["t_scale"], d["t_df"], d["a"], d["w_prior"], d["seed"])


class PriorProposal:
    """Version 1: block A from the prior, so a weight is the likelihood alone."""
    family = "prior"
    a = 0.1          # defensive fraction handed to the first fitted proposal
    ecc_prop = None

    def __init__(self, box, seed):
        self.box, self.seed = box, int(seed)

    def ln_q(self, a):
        return self.box.ln_prior_A(a)

    def ln_q_ecc(self, e):
        return self.box.ln_prior_ecc(e)

    def draw(self, stream, index, b_uniforms=None):
        rng = np.random.default_rng([self.seed, int(stream), int(index)])
        nb = self.box.b_uniforms if b_uniforms is None else int(b_uniforms)
        return self.box.prior_A(rng.random(self.box.a_uniforms)), rng.random(nb)

    def to_json(self):
        return dict(family=self.family, seed=self.seed, a=self.a)


class BlockProposal:
    """h = (1 - a) Gaussian mixture + a Student-t on (mc, delta', s1z, s2z); delta = |delta'|."""
    family = "gmm+t, cholesky"
    dim = A_DIM

    def __init__(self, weights, means, chols, t_loc, t_chol, t_df=4.0, a=0.1, seed=0, ecc_prop=None):
        self.weights = np.asarray(weights, dtype=float)
        self.means = np.asarray(means, dtype=float)
        self.chols = np.asarray(chols, dtype=float)
        self.t_loc, self.t_chol = np.asarray(t_loc, dtype=float), np.asarray(t_chol, dtype=float)
        self.t_df, self.a, self.seed = float(t_df), float(a), int(seed)
        self.ecc_prop = ecc_prop
        if (self.means.shape != (len(self.weights), self.dim)
                or self.chols.shape != (len(self.weights), self.dim, self.dim)):
            raise ValueError("inconsistent proposal shapes")
        self._cum = np.cumsum(self.weights / self.weights.sum())

    @classmethod
    def from_covariances(cls, weights, means, covs, t_loc, t_shape, **kw):
        return cls(weights, means, [np.linalg.cholesky(c) for c in np.asarray(covs)], t_loc,
                   np.linalg.cholesky(np.asarray(t_shape)), **kw)

    @staticmethod
    def to_fit(a):
        """Block-A rows in the coordinates the mixture is fitted in."""
        return a

    def ln_gmm(self, x):
        parts = [np.log(w) + ln_normal(x, m, c) for w, m, c in zip(self.weights / self.weights.sum(), self.means, self.chols)]
        return special.logsumexp(np.array(parts), axis=0)

    def ln_t(self, x):
        return ln_student(x, self.t_loc, self.t_chol, self.t_df)

    def ln_h(self, x):
        return np.logaddexp(np.log1p(-self.a) + self.ln_gmm(x), np.log(self.a) + self.ln_t(x))

    def ln_q(self, a):
        """Folded density at rows with delta >= 0."""
        a = np.atleast_2d(np.asarray(a, dtype=float))
        return np.logaddexp(self.ln_h(a), self.ln_h(a * REFLECT))

    def ln_q_ecc(self, e):
        if self.ecc_prop is None:
            raise ValueError("proposal has no adaptive eccentricity component")
        return self.ecc_prop.ln_q(e)

    def draw(self, stream, index, b_uniforms=4):
        """One draw: block A (folded) and the block-B uniforms."""
        rng = np.random.default_rng([self.seed, int(stream), int(index)])
        u = rng.random(2)
        z = rng.standard_normal(self.dim)
        g = float(rng.chisquare(self.t_df))
        ub = rng.random(int(b_uniforms))
        if u[0] < self.a:
            scale = float(np.sqrt(self.t_df / g))
            x = _affine(self.t_loc, self.t_chol, [scale * float(v) for v in z])
        else:
            k = min(int(np.searchsorted(self._cum, u[1], side="right")), len(self.weights) - 1)
            x = _affine(self.means[k], self.chols[k], z)
        x[1] = abs(x[1])
        return np.array(x), ub

    def to_json(self):
        out = dict(family=self.family, weights=self.weights.tolist(), means=self.means.tolist(),
                   chols=self.chols.tolist(), t_loc=self.t_loc.tolist(), t_chol=self.t_chol.tolist(),
                   t_df=self.t_df, a=self.a, seed=self.seed)
        if self.ecc_prop is not None:
            out["ecc_proposal"] = self.ecc_prop.to_json()
        return out

    @classmethod
    def from_json(cls, d):
        ecc_prop = EccentricProposal.from_json(d["ecc_proposal"]) if "ecc_proposal" in d else None
        return cls(d["weights"], d["means"], d["chols"], d["t_loc"], d["t_chol"], d["t_df"],
                   d["a"], d["seed"], ecc_prop=ecc_prop)


class MuBlockProposal(BlockProposal):
    """BlockProposal's mixture on u = (mu1, delta', mu2, s2z) (ledger.mu_coords), mapped to block A.
    A draw without a preimage in block A is returned as nan, outside the support."""
    family = "gmm+t mu, cholesky"

    @staticmethod
    def to_fit(a):
        from . import mu_coords
        return mu_coords.to_u(a)

    def ln_q(self, a):
        from . import mu_coords
        a = np.atleast_2d(np.asarray(a, dtype=float))
        u = mu_coords.to_u(a)
        return np.logaddexp(self.ln_h(u), self.ln_h(u * REFLECT)) + mu_coords.ln_jacobian(a)

    def draw(self, stream, index, b_uniforms=4):
        from . import mu_coords
        u, ub = BlockProposal.draw(self, stream, index, b_uniforms=b_uniforms)
        return mu_coords.from_u(u), ub


class TidalBlockProposal(BlockProposal):
    """BlockProposal's mixture on (mc, delta', s1z, s2z, y) with y = sqrt(lambda_tilde), for tidal_block
    "lambda_tilde" (space.py).  A draw with y <= 0 is returned as nan, outside the support."""
    family = "gmm+t sqrt(lambda_tilde), cholesky"
    dim = A_DIM + 1
    four = BlockProposal                # the coordinates of the other four

    @classmethod
    def to_fit(cls, a):
        a = np.atleast_2d(np.asarray(a, dtype=float))
        return np.column_stack([cls.four.to_fit(a[:, :A_DIM]), np.sqrt(a[:, A_DIM])])

    def ln_q(self, a):
        a = np.atleast_2d(np.asarray(a, dtype=float))
        x = self.to_fit(a)
        out = np.logaddexp(self.ln_h(x), self.ln_h(x * _reflect(self.dim))) - np.log(2.0 * x[:, A_DIM])
        if self.four is MuBlockProposal:
            from . import mu_coords
            out += mu_coords.ln_jacobian(a[:, :A_DIM])
        return out

    def draw(self, stream, index, b_uniforms=5):
        x, ub = BlockProposal.draw(self, stream, index, b_uniforms=b_uniforms)
        if not x[A_DIM] > 0.0:
            return np.full(self.dim, np.nan), ub
        four = x[:A_DIM]
        if self.four is MuBlockProposal:
            from . import mu_coords
            four = mu_coords.from_u(four)
        return np.append(four, x[A_DIM] ** 2), ub


class MuTidalBlockProposal(TidalBlockProposal):
    """The same on (mu1, delta', mu2, s2z, y)."""
    family = "gmm+t mu sqrt(lambda_tilde), cholesky"
    four = MuBlockProposal


FITTED = {("mc", "prior"): BlockProposal, ("mu", "prior"): MuBlockProposal,          # (block_a_coords, tidal_block)
          ("mc", "lambda_tilde"): TidalBlockProposal, ("mu", "lambda_tilde"): MuTidalBlockProposal}


def proposal_from_json(d, box):
    if d["family"] == PriorProposal.family:
        return PriorProposal(box, d["seed"])
    if box.inplane_block == "adaptive":
        from . import inplane
        for cls in (inplane.InplaneProposal, inplane.ClimbPlan, inplane.FillPlan):
            if d["family"] == cls.family:
                return cls.from_json(d, box)
    for cls in FITTED.values():
        if d["family"] == cls.family:
            if cls.dim != box.a_dim:
                raise ValueError("a proposal %r in a run whose block A is %s" % (cls.family, box.a_columns))
            prop = cls.from_json(d)
            if box.eccentric_block == "adaptive":
                if prop.ecc_prop is None:
                    raise ValueError("eccentric_block 'adaptive' requires an ecc_proposal in %r" % (cls.family,))
                if prop.ecc_prop.ecc_range != box.ecc_range or prop.ecc_prop.ecc_prior != box.ecc_prior:
                    raise ValueError("ecc_proposal prior %r/%r does not match box %r/%r"
                                     % (prop.ecc_prop.ecc_prior, prop.ecc_prop.ecc_range,
                                        box.ecc_prior, box.ecc_range))
            elif prop.ecc_prop is not None:
                raise ValueError("proposal carries ecc_proposal in a run with eccentric_block %r"
                                 % (box.eccentric_block,))
            return prop
    raise ValueError("unknown proposal family %r" % (d["family"],))


def draw_plan(prop, box, n_streams, lo, hi):
    """Draws [lo, hi) of every stream: keys, block A, grid row, support flag, ln p - ln q.

    Rows are ordered by stream, then index.  A draw outside the prior support has
    ok False, a grid row of nan and ln p - ln q of -inf; it counts in the estimate with
    weight zero and is never evaluated."""
    from .space import to_grid
    n = (hi - lo) * n_streams
    stream = np.repeat(np.arange(n_streams), hi - lo)
    index = np.tile(np.arange(lo, hi), n_streams)
    a, u = np.empty((n, box.a_dim)), np.empty((n, box.b_uniforms))
    ecc_prop = getattr(prop, "ecc_prop", None)
    ecc = np.empty(n) if ecc_prop is not None else None
    for j in range(n):
        a[j], u[j] = prop.draw(stream[j], index[j], b_uniforms=box.b_uniforms)
        if ecc_prop is not None:
            ecc[j] = ecc_prop.draw(stream[j], index[j])
    with np.errstate(invalid="ignore"):                     # a nan row (no preimage) is outside
        ln_p = box.ln_prior_A(a) if n else np.empty(0)
    ok = np.isfinite(ln_p)
    grid = np.full((n, len(box.grid_columns)), np.nan)
    ln_pq = np.full(n, -np.inf)
    if ok.any():
        if ecc_prop is not None:
            grid[ok] = to_grid(a[ok], box.draw_B(a[ok], u[ok], ecc=ecc[ok]))
            ln_pq[ok] = (ln_p[ok] - prop.ln_q(a[ok])) + (box.ln_prior_ecc(ecc[ok]) - ecc_prop.ln_q(ecc[ok]))
        else:
            grid[ok] = to_grid(a[ok], box.draw_B(a[ok], u[ok]))
            ln_pq[ok] = ln_p[ok] - prop.ln_q(a[ok])
    return dict(stream=stream, index=index, a=a, grid=grid, ok=ok, ln_pq=ln_pq)

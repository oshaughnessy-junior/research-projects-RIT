"""Periodic local Matérn regression for log likelihoods with periodic coordinates."""
from collections.abc import Mapping

import numpy as np
from scipy.linalg import cho_factor, cho_solve
from scipy.linalg.lapack import dposv
from scipy.optimize import minimize
from scipy.spatial import cKDTree
from scipy.spatial.distance import cdist, pdist


def _metric(z, y, errors, rng, n_linear):
    """Maximize subset marginal likelihood with a shared scale per harmonic."""
    groups = [z[:, i:i+1] for i in range(n_linear)]
    groups.extend(z[:, i:i+2] for i in range(n_linear, z.shape[1], 2))
    blocks = []
    pool = rng.permutation(np.flatnonzero(y >= np.median(y)))
    for idx in np.array_split(pool[:1200], min(3, (len(pool) + 399) // 400)):
        distances = np.stack([cdist(g[idx], g[idx], 'sqeuclidean')
                              for g in groups], axis=-1)
        blocks.append((distances, y[idx] - y[idx].mean(), errors[idx]**2))

    def objective(log_params):
        inv_sq = np.exp(-2 * log_params[:-2])
        variance, noise = np.exp(2 * log_params[-2:])
        loss = 0.
        grad = np.zeros_like(log_params)
        for distances, target, diagonal in blocks:
            r = np.sqrt(5 * (distances @ inv_sq))
            base = variance * np.exp(-r)
            signal = base * (1 + r + r*r/3)
            cov = signal.copy()
            cov.flat[::len(target)+1] += diagonal + noise
            factor = cho_factor(cov)
            alpha = cho_solve(factor, target)
            loss += np.log(factor[0].diagonal()).sum() + .5 * target @ alpha
            weight = cho_solve(factor, np.eye(len(target))) - np.outer(alpha, alpha)
            grad[:-2] += (5/6) * inv_sq * np.einsum(
                'ij,ijk->k', weight * base * (1+r), distances)
            grad[-2] += (weight * signal).sum()
            grad[-1] += noise * weight.trace()
        return loss, grad

    amplitude = max(1., y[pool].std())
    result = minimize(objective, np.log([3.] * len(groups) + [amplitude, .1]),
                      method='L-BFGS-B', jac=True,
                      bounds=[(-2, 5)] * len(groups) + [(-4, 8), (-6, 3)])
    if not result.success:
        raise RuntimeError(result.message)
    scales = np.exp(result.x)
    return np.r_[scales[:n_linear], np.repeat(scales[n_linear:-2], 2)], scales[-2], scales[-1]


def _kernel(distance):
    r = np.sqrt(5.) * distance
    return np.exp(-r) * (1 + r + r*r/3)


class PeriodicGP:
    """Fit a local Matérn-5/2 GP with a constant kernel component.

    Neighbor sets change at query time and the mean can jump at boundaries.
    Pass a mapping from column indices to periods. A single integer
    selects one angle in radians. Unlisted columns are linear.
    """

    def __init__(self, x, y, errors, periods):
        x = np.asarray(x, dtype=float)
        y = np.asarray(y, dtype=float).reshape(-1)
        errors = np.asarray(errors, dtype=float).reshape(-1)
        if (x.ndim != 2 or len(x) < 2 or len(y) != len(x) or len(errors) != len(x)
                or np.any(errors < 0)
                or not all(np.isfinite(a).all() for a in (x, y, errors))):
            raise ValueError("Expected finite aligned training rows and nonnegative errors")
        if isinstance(periods, (int, np.integer)):
            periods = {periods: 2*np.pi}
        if not isinstance(periods, Mapping) or not periods or any(
                isinstance(i, (bool, np.bool_)) or not isinstance(i, (int, np.integer))
                or not 0 <= i < x.shape[1] for i in periods):
            raise ValueError("Expected at least one valid periodic fit column")
        self.angles = sorted(periods)
        values = np.array([periods[i] for i in self.angles], dtype=float)
        if values.ndim != 1 or not np.all(np.isfinite(values) & (values > 0)):
            raise ValueError("Periods must be finite and positive")
        self.frequencies = 2*np.pi / values
        self.linear = np.delete(np.arange(x.shape[1]), self.angles)
        # Whiten near the peak without mixing the angular pairs into the chart.
        ref = x[y >= np.quantile(y, .67)][:, self.linear]
        if len(ref) <= len(self.linear):
            ref = x[:, self.linear]
        self.center = ref.mean(axis=0)
        scale = ref.std(axis=0)
        scale[scale == 0] = 1
        standardized = (ref - self.center) / scale
        corr = standardized.T @ standardized / len(ref)
        self.transform = np.linalg.inv(np.linalg.cholesky(
            corr + 1e-8 * np.eye(len(scale))).T) / scale[:, None]
        z = self._embed(x)
        rng = np.random.default_rng(0)
        self.scales, amplitude, noise = _metric(z, y, errors, rng, len(self.linear))
        self.points = z / self.scales
        self.distance_limit = np.sqrt(np.finfo(float).max / self.points.shape[1]) / 2
        if np.any(np.abs(self.points) >= self.distance_limit):
            raise ValueError("Training coordinates exceed the distance range")
        diagonal = (errors**2 + noise**2) / amplitude**2 + 1e-10
        self.mean = np.median(y)
        self.amplitude = amplitude
        self.tree = cKDTree(self.points, leafsize=64)
        self.y = y.copy()
        # Bound upward extrapolation by the local observation envelope.
        self.upper = y + errors
        self.diagonal = diagonal

    def _embed(self, x):
        columns = [(x[:, self.linear] - self.center) @ self.transform]
        for index, frequency in zip(self.angles, self.frequencies):
            phi = x[:, index] * frequency
            columns.extend((np.cos(phi), np.sin(phi), np.cos(2*phi), np.sin(2*phi)))
        return np.column_stack(columns)

    def _neighbors(self, z, k):
        """Break ties across the cutoff by input order, including seam copies."""
        if len(self.points) == k:
            return self.tree.query(z, k=k)
        d, rows = self.tree.query(z, k=k+1)
        tol = 1e-12 * np.maximum(1., d[:, k-1])
        for i in np.flatnonzero(d[:, k] <= d[:, k-1] + tol):
            radius = d[i, k-1]
            candidates = np.asarray(self.tree.query_ball_point(z[i], radius + tol[i]))
            distances = np.linalg.norm(self.points[candidates] - z[i], axis=1)
            near = distances < radius - tol[i]
            indices = np.r_[candidates[near], np.sort(candidates[~near])[:k-near.sum()]]
            rows[i, :k] = indices
            d[i, :k] = np.linalg.norm(self.points[indices] - z[i], axis=1)
        return d[:, :k], rows[:, :k]

    def predict(self, x, return_std=False):
        """Return capped means and optionally uncapped latent standard deviations."""

        x = np.asarray(x, dtype=float)
        if x.ndim != 2 or x.shape[1] != len(self.linear) + len(self.angles):
            raise ValueError("Query columns must match training coordinates")
        out = np.full(len(x), -np.inf)
        if return_std:
            std = np.full(len(x), np.inf)
        k = min(48, len(self.points))
        upper = np.triu_indices(k, 1)
        diagonal = np.arange(k)
        for start in range(0, len(x), 256):
            batch = x[start:start+256]
            valid = np.flatnonzero(np.isfinite(batch).all(axis=1))
            with np.errstate(over='ignore', invalid='ignore'):
                z = self._embed(batch[valid]) / self.scales
            # cKDTree returns sentinel indices when squared distances overflow.
            safe = np.all(np.abs(z) < self.distance_limit, axis=1)
            valid, z = valid[safe], z[safe]
            if not len(z):
                continue
            d, rows = self._neighbors(z, k)
            # Compute only the upper triangle. Direct pair distances avoid
            # cancellation for queries far from a compact training cluster.
            pairs = np.empty((len(z), len(upper[0])))
            for i, points in enumerate(self.points[rows]):
                pdist(points, out=pairs[i])
            triangle = _kernel(pairs) + 1.
            cov = np.empty((k, k))
            cross = _kernel(d) + 1.
            weights = np.empty_like(cross)
            for i, neighbors in enumerate(rows):
                cov[upper] = triangle[i]
                cov[diagonal, diagonal] = 2. + self.diagonal[neighbors]
                _, weights[i], info = dposv(cov.T, cross[i], lower=True, overwrite_a=True)
                if info:
                    raise np.linalg.LinAlgError("Local GP covariance solve failed")
            if return_std:
                variance = 2 - np.sum(weights * cross, axis=1)
                std[start + valid] = self.amplitude * np.sqrt(np.maximum(variance, 0))
            local = self.y[rows]
            prediction = self.mean + np.sum(weights * (local - self.mean), axis=1)
            out[start + valid] = np.minimum(prediction, self.upper[rows].max(axis=1))
        return (out, std) if return_std else out

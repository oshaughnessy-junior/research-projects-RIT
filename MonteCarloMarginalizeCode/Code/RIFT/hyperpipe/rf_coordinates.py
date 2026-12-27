"""Experimental RF feature selection. Sampling and physical coordinates stay fixed."""
from dataclasses import dataclass
from time import perf_counter

import numpy as np
from scipy.sparse import csr_matrix
from sklearn.ensemble import ExtraTreesRegressor


@dataclass(frozen=True)
class Projection:
    indices: tuple
    matrix: np.ndarray

    def append(self, x):
        z = x[:, self.indices]
        return np.column_stack((x, np.einsum('ij,ij->i', z @ self.matrix, z)))

    transform = append


@dataclass(frozen=True)
class Rotation:
    indices: tuple
    matrix: np.ndarray

    def transform(self, x):
        result = np.array(x, dtype=float, copy=True)
        result[:, self.indices] = result[:, self.indices] @ self.matrix
        return result


def _pilot(x, y, weights, seed):
    return ExtraTreesRegressor(n_estimators=32, random_state=seed, n_jobs=1).fit(
        x, y, sample_weight=weights)


def _crossfit(x, y, weights, folds, seed):
    """Recover the leaf averages, including weights for non-singleton leaves."""
    result = csr_matrix((len(x), len(x)))
    for k, test in enumerate(folds):
        train = np.setdiff1d(np.arange(len(x)), test)
        model = _pilot(x[train], y[train], weights[train], (seed+k) % 2**32)
        # Each validation row receives the weighted mean of its training leaf.
        # Build H once for all candidate blocks and all polynomial terms.
        for leaves in model.apply(x).T:
            ids = leaves[train]
            sums = np.bincount(ids, weights=weights[train])
            W = csr_matrix((weights[train]/sums[ids], (ids, train)),
                           shape=(len(sums), len(x)))
            result += csr_matrix((np.ones(len(test)), (test, leaves[test])),
                                 shape=(len(x), len(sums))) @ W
    return result / len(model.estimators_)


def _candidates(x, residual, sigma, H, block, rotate=False, focus=None):
    # A common length unit within a block preserves its physical rotations.
    u = x[:, block]
    scale = np.sqrt(np.mean(u**2))
    if scale == 0:
        return
    other = np.delete(x, block, axis=1)
    if other.shape[1]:
        std = other.std(axis=0)
        other = (other-other.mean(axis=0)) / np.where(std > 0, std, 1.)
    z = np.column_stack((u/scale, other))
    i, j = np.triu_indices(z.shape[1])
    factor = np.where(i == j, 1., np.sqrt(2.))
    # Quadratic kernel (1 + z.z')**2. The constant cancels under I-H.
    F = np.column_stack((np.sqrt(2.)*z, factor*z[:, i]*z[:, j]))
    D = F - H @ F
    if focus is not None:
        # H must still describe the full forest. Restrict the residual equations
        # only after computing the contrasts against all training leaves.
        D, residual, sigma = D[focus], residual[focus], sigma[focus]
    T = D.T / (1. + sigma**2)
    coef = np.linalg.solve(T @ D + .1*np.eye(D.shape[1]), T @ residual)
    A = np.zeros((z.shape[1], z.shape[1]))
    A[i, j] = A[j, i] = coef[z.shape[1]:] / factor
    A = A[:len(block), :len(block)]
    if rotate:
        # Diagonalize the quadratic block. Forest axes are equivalent modulo
        # sign and permutation, so choose the nearest orientation to identity.
        angle = .5*np.arctan2(2*A[0, 1], A[0, 0]-A[1, 1])
        angle = (angle + np.pi/4) % (np.pi/2) - np.pi/4
        for theta in (angle, np.pi/4):
            c, s = np.cos(theta), np.sin(theta)
            yield Rotation(block, np.array([[c, -s], [s, c]]))
        return
    # Also try the subset above the largest drop in row norm.
    sizes = np.linalg.norm(A, axis=1)
    order = np.argsort(-sizes)
    count = 1 + np.argmax(-np.diff(np.r_[sizes[order], 0.]))
    subsets = [np.arange(len(block))]
    if 2 <= count < len(block):
        subsets.append(np.sort(order[:count]))
    for subset in subsets:
        vals, vectors = np.linalg.eigh(A[np.ix_(subset, subset)])
        idx = np.argsort(-np.abs(vals))
        strength = abs(vals[idx])
        if strength[0] == 0:
            continue
        rank = 1 + np.argmax(-np.diff(np.r_[strength, 0.]))
        basis = vectors[:, idx[:rank]]
        yield Projection(tuple(block[k] for k in subset), basis @ basis.T)


def discover(x, y, sigma, names, groups, seed=0, *, rotate=False, window=None):
    """Select one optional projection or pair rotation using a reserved validation split.

    Each group is a comma-separated list of like-scaled fit coordinates.
    Returns (Projection, Rotation or None, JSON-compatible report). The final RF is
    trained by the caller on the original labels, including validation rows.
    """
    if window is not None and (not rotate or not np.isfinite(window) or window <= 0):
        raise ValueError("a positive finite likelihood window requires paired rotation")
    x, y = np.asarray(x, float), np.asarray(y, float)
    sigma = np.zeros_like(y) if sigma is None else np.asarray(sigma, float)
    names = list(names)
    if (x.ndim != 2 or x.shape[1] != len(names) or len(set(names)) != len(names)
            or y.shape != (len(x),) or sigma.shape != y.shape
            or not all(np.isfinite(a).all() for a in (x, y, sigma)) or np.any(sigma < 0)):
        raise ValueError("expected finite RF data with distinct column names and nonnegative errors")
    if not groups or len(names) > 24:
        raise ValueError("RF discovery needs candidate groups and at most 24 fit columns")
    blocks = []
    for group in groups:
        cols = [c.strip() for c in group.split(',')]
        if len(set(cols)) != len(cols) or len(cols) < 2 or not set(cols) <= set(names):
            raise ValueError("expected at least two distinct known RF fit coordinates: " + group)
        if rotate and len(cols) != 2:
            raise ValueError("RF rotation requires exactly two fit coordinates")
        block = tuple(sorted(names.index(c) for c in cols))
        if block not in blocks:
            blocks.append(block)
    # Split by distinct RF inputs. Never validate a duplicate of a training row.
    rng = np.random.default_rng(seed)
    _, unique = np.unique(x.astype(np.float32), axis=0, return_index=True)
    ids = rng.permutation(unique)[:4096]
    if len(ids) < 64:
        raise ValueError("RF discovery needs at least 64 distinct fit points")
    valid, train = ids[:len(ids)//5], ids[len(ids)//5:]
    w = np.maximum(sigma, 1e-3)**-2
    X, Y = x[train], y[train]
    focus = None
    keep = slice(None)
    details = {}
    if window is not None:
        cutoff = Y.max() - window
        focus = Y >= cutoff
        keep = y[valid] >= cutoff
        details = dict(window=float(window), local_training=int(focus.sum()),
                       local_validation=int(keep.sum()))
        if focus.sum() < 64 or keep.sum() < 16:
            return None, dict(seed=seed, training=len(train), validation=len(valid),
                              trials=[], selected=None, reason="sparse window", **details)
    start = perf_counter()
    H = _crossfit(X, Y, w[train], np.array_split(np.arange(len(X)), 4), seed)
    residual = Y - H @ Y
    fitted = perf_counter()
    candidates = [p for b in blocks for p in _candidates(X, residual, sigma[train], H, b, rotate, focus)]
    solved = perf_counter()

    baseline_model = _pilot(X, Y, w[train], seed)
    baseline = (baseline_model.predict(x[valid])-y[valid])**2
    baseline = baseline[keep]
    best, score = None, baseline.mean()
    trials = []
    for p in candidates:
        # Restrict pilot transformations to the bounded sample.
        augmented = p.transform(x[ids])
        n = len(valid)
        model = _pilot(augmented[n:], Y, w[train], seed)
        error = (model.predict(augmented[:n])-y[valid])**2
        error = error[keep]
        gain = baseline-error
        accepted = gain.mean() > 2*gain.std(ddof=1)/np.sqrt(len(gain))
        trials.append(dict(columns=[names[i] for i in p.indices], matrix=p.matrix.tolist(),
                           mse=float(error.mean()), passed=bool(accepted)))
        if accepted and error.mean() < score:
            best, score = len(trials)-1, error.mean()
    report = dict(seed=seed, training=len(train), validation=len(valid),
                  baseline_mse=float(baseline.mean()), trials=trials, selected=best,
                  crossfit_s=fitted-start, regression_s=solved-fitted,
                  validation_s=perf_counter()-solved, **details)
    return (None if best is None else candidates[best]), report

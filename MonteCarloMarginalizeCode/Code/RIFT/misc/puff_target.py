"""Select already evaluated vacuum BBH parents for a new puff proposal."""

import numpy as np
from scipy.spatial import cKDTree
from scipy.special import logsumexp
from scipy.stats import genpareto


def _log_psis(residual):
    """Green fit-check convention: smooth at most 20% or 3 sqrt(N) upper ratios."""
    n = len(residual)
    m = int(min(n / 5, 3 * np.sqrt(n)))
    logw = residual - residual.max()
    order = np.argsort(logw, kind="stable")
    if not m or logw[order[-m - 1]] == 0:
        return logw
    tail = order[-m:]
    cutoff = np.exp(logw[order[-m - 1]])
    shape, _, scale = genpareto.fit(np.exp(logw[tail]) - cutoff, floc=0)
    smooth = cutoff + genpareto.ppf((np.arange(m) + 0.5) / m, shape, scale=scale)
    if np.any(smooth <= 0) or not np.isfinite(smooth).all():
        raise ValueError("invalid smoothed likelihood ratios")
    logw[tail] = np.log(np.minimum(smooth, 1.0))
    return logw


def _neighbors(x, neighbors):
    if not isinstance(neighbors, (int, np.integer)) or not 0 < neighbors < len(x):
        raise ValueError("neighbors must be positive and smaller than the parent count")
    m, n, a, b, c, d, e, f = x.T
    q = n / m
    features = np.column_stack(
        ((m * n) ** 0.6 / (m + n) ** 0.2, q, (c + q * f) / (1 + q), c - f, a, b, d, e)
    )
    features = features[:, np.ptp(features, axis=0) > 0]
    if not features.shape[1]:
        raise ValueError("no varying intrinsic coordinates")
    cov = np.atleast_2d(np.cov(features.T))
    L = np.linalg.cholesky(cov + 0.01 * np.diag(cov.diagonal()))
    z = np.linalg.solve(L, (features - features.mean(axis=0)).T).T
    idx = cKDTree(z).query(z, k=neighbors + 1)[1]
    if not np.array_equal(idx[:, 0], np.arange(len(x))):
        raise ValueError("ambiguous local coordinates")
    return idx[:, 1:]


def _local_score(x, residual, neighbors):
    idx = _neighbors(x, neighbors)
    logw = _log_psis(residual)
    return 0.5 * (logw + logsumexp(logw[idx], axis=1) - np.log(neighbors))


def select_parents(
    x, fit, ile, count, seed, strategy="top", fraction=0.1, neighbors=32
):
    """Return indices into x. Fit follows x order, ILE may be permuted.

    x has m1,m2 and Cartesian spins. ILE has an ID, these eight coordinates,
    marginal log likelihood, uncertainty and two diagnostics. Only complete,
    unique one-to-one joins are supported. Never join on the worker ID.
    """
    x, fit, ile = (np.asarray(v, dtype=float) for v in (x, fit, ile))
    if x.ndim != 2 or x.shape[1] != 8 or not len(x):
        raise ValueError("expected a nonempty N by 8 BBH parent grid")
    if fit.shape != (len(x),) or ile.shape != (len(x), 13):
        raise ValueError("need one fitted value and one 13-column ILE row per parent")
    if not all(np.isfinite(v).all() for v in (x, fit, ile)):
        raise ValueError("non-finite input")
    if np.any(ile[:, 10] <= 0):
        raise ValueError("invalid ILE uncertainty")
    if np.any(x[:, :2] <= 0):
        raise ValueError("non-positive mass")
    if np.any(x[:, 0] < x[:, 1]):
        raise ValueError("local features assume primary mass first")
    if np.any(np.linalg.norm(x[:, 2:].reshape(-1, 3), axis=1) > 1 + 4e-7):
        raise ValueError("spin outside the Kerr bound")
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    size = int(np.ceil(len(x) * fraction))
    if not isinstance(count, (int, np.integer)) or not 0 < count <= size:
        raise ValueError("count must be positive and fit in the target pool")
    if not isinstance(seed, (int, np.integer)) or seed < 0:
        raise ValueError("a nonnegative integer seed is required")

    # Account for serialized real_4 rounding, including coordinates near zero.
    tree = cKDTree(np.arcsinh(x / 1e-5))
    distance, idx = tree.query(
        np.arcsinh(ile[:, 1:9] / 1e-5), k=2, p=np.inf, distance_upper_bound=4e-7
    )
    if (
        not np.isfinite(distance[:, 0]).all()
        or np.isfinite(distance[:, 1]).any()
        or len(np.unique(idx[:, 0])) != len(x)
    ):
        raise ValueError("missing, ambiguous or repeated ILE parent")
    residual = ile[np.argsort(idx[:, 0]), 9] - fit
    if not np.isfinite(residual).all():
        raise ValueError("invalid log likelihood difference")
    if strategy == "local":
        score = _local_score(x, residual, neighbors)
    elif strategy == "top":
        score = residual
    else:
        raise ValueError("unknown targeting strategy")
    pool = np.argsort(-score, kind="stable")[:size]
    return np.random.default_rng(seed).choice(pool, count, replace=False)

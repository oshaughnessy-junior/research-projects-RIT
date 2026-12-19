"""Experimental reuse of time-marginalized extrinsic likelihood samples.

The callback takes an (n, 6) NumPy array of prior quantiles and returns n
finite natural log likelihoods. Columns are RA, sin(dec), cos(inclination),
polarization, phase and distance cubed. Angles wrap over 2 pi. Distance spans
10 to 1500 Mpc. Use the same prior, time normalization and conventions for
every callback. See DESIGN_extrinsic_anchor.md for validation requirements.
"""

from dataclasses import dataclass

import numpy as np
from scipy.optimize import brentq
from scipy.special import expit, logsumexp


@dataclass(frozen=True)
class Anchor:
    samples: np.ndarray
    log_likelihood: np.ndarray
    log_normalizer: float
    min_stage_ess: float


@dataclass(frozen=True)
class Transfer:
    log_ratio: float
    ess_fraction: float
    max_weight: float


def _vector(values, n):
    y = np.asarray(values, dtype=float)
    if y.shape != (n,) or not np.isfinite(y).all():
        raise ValueError("expected one finite log likelihood per sample")
    return y


def _physical(x):
    # Walk in uniform distance. Convert to the physical prior quantile and
    # include its Jacobian exactly once in the annealed target.
    d = 10.0 + 1490.0 * x[:, 5]
    a = x.copy()
    a[:, 5] = (d**3 - 10**3) / (1500**3 - 10**3)
    return a, 3 * d * d * 1490 / (1500**3 - 10**3)


def draw_anchor(evaluate, *, n, seed):
    """Return one SMC realization. Repeat with independent seeds for errors.

    Uses 32 temperatures with five Metropolis steps each. The caller can
    batch callback evaluations internally. Resampling uses the full cloud.
    """
    return _draw(evaluate, n, seed, _physical, [0.005, 0.014, 0.032, 0.006, 0.006, 0.016])


def draw_angular_anchor(evaluate, *, n, seed):
    """Five prior quantiles for distance-marginalized callbacks.

    In order: RA, sin(dec), cos(inclination), polarization modulo pi,
    orbital phase. The distance integral already includes its prior.
    """
    return _draw(evaluate, n, seed, lambda x: (x.copy(), 1.0),
                 [0.005, 0.014, 0.032, 0.012, 0.006])


def _draw(evaluate, n, seed, transform, widths):
    if not isinstance(n, (int, np.integer)) or n < 2:
        raise ValueError("need at least two particles")

    def target(x):
        a, w = transform(x)
        return _vector(evaluate(a), n) + np.log(w)

    rng = np.random.default_rng(seed)
    x = rng.random((n, len(widths)))
    y = target(x)
    logz = 0.0
    min_ess = float(n)
    scales = np.array(widths)
    bounded = [1, 2, 5] if len(widths) == 6 else [1, 2]
    beta = 0.0
    for j in range(1, 33):
        prev = beta
        beta = (101 ** (j / 32) - 1) / 100
        inc = (beta - prev) * y
        norm = logsumexp(inc)
        logz += norm - np.log(n)
        w = np.exp(inc - norm)
        min_ess = min(min_ess, 1 / (w @ w))
        c = np.cumsum(w)
        c[-1] = 1.0
        ids = np.searchsorted(c, (rng.random() + np.arange(n)) / n, side="right")
        x, y = x[ids], y[ids]
        for step in (1.0, 0.35, 2.0, 0.7, 0.2):
            z = x + rng.normal(size=x.shape) * scales * step / np.sqrt(beta)
            z[:, [0, 3, 4]] %= 1.0
            z[:, bounded] = 1 - np.abs(z[:, bounded] % 2 - 1)
            v = target(z)
            accept = np.log(rng.random(n)) < beta * (v - y)
            x[accept], y[accept] = z[accept], v[accept]
    samples, _ = transform(x)
    samples.setflags(write=False)
    likelihood = _vector(evaluate(samples), n).copy()
    likelihood.setflags(write=False)
    return Anchor(samples, likelihood, float(logz), float(min_ess))


def _delta(anchor, evaluate):
    n = len(anchor.samples)
    if (
        n < 2
        or anchor.samples.shape not in ((n, 5), (n, 6))
        or not np.isfinite(anchor.log_normalizer)
    ):
        raise ValueError("invalid anchor")
    diff = _vector(evaluate(anchor.samples), n) - _vector(anchor.log_likelihood, n)
    return _vector(diff, n)


def transfer(anchor, evaluate):
    """Estimate log(Z_target/Z_source) and raw weight overlap on source draws."""
    delta = _delta(anchor, evaluate)
    norm = logsumexp(delta)
    w = np.exp(delta - norm)
    return Transfer(
        float(norm - np.log(len(w))), float(1 / (len(w) * (w @ w))), float(w.max())
    )


def predict(anchors, evaluate, *, min_ess_fraction=0.5, max_weight=0.01):
    """Average transported normalizers in linear space across independent anchors."""
    if not (0 < min_ess_fraction <= 1 and 0 < max_weight <= 1):
        raise ValueError("invalid overlap limits")
    values = []
    for anchor in anchors:
        t = transfer(anchor, evaluate)
        if t.ess_fraction < min_ess_fraction or t.max_weight >= max_weight:
            raise ValueError("insufficient overlap, obtain a new anchor")
        values.append(anchor.log_normalizer + t.log_ratio)
    if not values:
        raise ValueError("no anchors")
    return float(logsumexp(values) - np.log(len(values)))


def bridge(a, b, evaluate_a, evaluate_b):
    """Equal-count bridge estimate of log(Z_b/Z_a). Requires both populations."""
    if len(a.samples) != len(b.samples):
        raise ValueError("equal counts required")
    forward = _delta(a, evaluate_b)
    reverse = -_delta(b, evaluate_a)

    def score(r):
        return expit(forward - r).mean() - expit(r - reverse).mean()

    lo = min(forward.min(), reverse.min()) - 1
    hi = max(forward.max(), reverse.max()) + 1
    return brentq(score, lo, hi, xtol=1e-13)

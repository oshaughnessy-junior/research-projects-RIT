"""The next proposal version from the rows in hand, and the rule that freezes it.

On block A (d = 4, or 5 with tidal_block "lambda_tilde"), with every earlier version drawn in equal number:

    psi   = mean over earlier versions of their densities
            (with `counts`, the draws each version made: their mixture weighted by those counts)
    w     = (p Lhat / psi)^beta, beta the largest value <= 1 with n_eff >= 5 d (d + 3) / 2
    g     = Gaussian mixture, at most 4 components by BIC, fitted to the rows with weights w
    t     = Student-t, 4 degrees of freedom, centre and 1.5^2 x covariance of the weighted rows
    a     = one EM step on the mixture weight of t, kept in [0.1, 0.5]

The proposal is frozen when beta = 1 on two consecutive fits and the tail index of
p Lhat / psi is below 0.7.  Rows of a frozen version enter a fit only in a final stage made
with a refit (controller.make_final, `refit_from`).

psi mixes every earlier version, including broad early ones, so its tail can pass while the newest
fit is narrower and misses part of the posterior (GWTC-3 low-mass events: k-hat 0.22 against psi,
0.72 to 0.91 in the frozen round).  With the run setting freeze_check "own" the fit record also
holds the tail index of p Lhat / q over the newest learning version's own rows, q that version's
density (own_tail), and the freeze requires it below 0.7 as well.
"""
import numpy as np
from scipy import linalg, special, stats

from .estimator import pareto_k
from .proposal import FITTED, _reflect
from .space import A_DIM

K_FREEZE = 0.7
MAX_COMPONENTS = 4


def n_fit(dim):
    """The effective number of rows a fit in `dim` dimensions needs."""
    return 5 * dim * (dim + 3) // 2


N_FIT = n_fit(A_DIM)


def kish(ln_w):
    return float(np.exp(2 * special.logsumexp(ln_w) - special.logsumexp(2 * ln_w)))


def temper(ln_w, need=N_FIT):
    if kish(ln_w) >= need:
        return 1.0
    lo, hi = 0.0, 1.0
    for _ in range(40):
        mid = 0.5 * (lo + hi)
        lo, hi = (mid, hi) if kish(mid * ln_w) >= need else (lo, mid)
    return lo


def weighted_gmm(x, w, k, seed, floor):
    """Weighted EM.  Each component covariance has `floor` added, so none collapses on a row."""
    from sklearn.mixture import GaussianMixture
    rng = np.random.default_rng([seed, k])
    start = GaussianMixture(k, covariance_type="full", n_init=2, reg_covar=1e-4, random_state=seed).fit(
        x[rng.choice(len(x), size=4000, p=w)])
    pi, mu, cov = start.weights_, start.means_, start.covariances_ + floor
    prev = -np.inf
    for _ in range(300):
        lp = np.array([np.log(pi[j]) + stats.multivariate_normal(mu[j], cov[j]).logpdf(x) for j in range(k)]).T
        tot = special.logsumexp(lp, axis=1)
        ll = float(np.sum(w * tot))
        if ll - prev < 1e-8:
            break
        prev = ll
        r = np.exp(lp - tot[:, None]) * w[:, None]
        nk = np.maximum(r.sum(axis=0), 1e-12)
        pi = nk / nk.sum()
        mu = (r.T @ x) / nk[:, None]
        cov = np.array([((x - mu[j]).T * r[:, j]) @ (x - mu[j]) / nk[j] + floor for j in range(k)])
    return pi, mu, cov, ll


def ln_psi(props, a, counts=None):
    """ln of the density the pooled rows were drawn from.  Without `counts` every version is taken
    to have made the same number of draws (learning versions do).  With `counts`, the draws each
    version made, the versions are weighted by them: a final stage's frozen round outnumbers the
    learning versions by a hundred times or more."""
    if counts is None:
        return special.logsumexp([p.ln_q(a) for p in props], axis=0) - np.log(len(props))
    counts = np.asarray(counts, dtype=float)
    if counts.shape != (len(props),) or np.any(counts <= 0):
        raise ValueError("counts must give a positive draw count for each of the %d versions, got %r"
                         % (len(props), counts.tolist()))
    ln_c = np.log(counts / counts.sum())
    return special.logsumexp([p.ln_q(a) + c for p, c in zip(props, ln_c)], axis=0)


def next_version(a, ln_pl, props, seed, coords="mc", tidal_block="prior", counts=None):
    """a: block-A rows of every version fitted on, inside the support.  ln_pl: ln p(A) + ln Lhat.
    coords "mc" fits the mixture on block A; "mu" on u = (mu1, delta, mu2, s2z) (mu_coords), where
    the same weighted rows represent the same target.  tidal_block "lambda_tilde" adds sqrt(lambda_tilde)
    to either set, and that fit runs on whitened rows: the variances of mc and of a tidal
    coordinate differ by up to ten orders of magnitude, and scipy refuses such a covariance as singular.
    `counts`: the draws each version made, when they differ (ln_psi).  Returns the proposal and a
    record of the fit."""
    if (coords, tidal_block) not in FITTED:
        raise ValueError("no block-A proposal for block_a_coords %r and tidal_block %r" % (coords, tidal_block))
    family = FITTED[coords, tidal_block]
    dim, reflect, white = family.dim, _reflect(family.dim), tidal_block != "prior"
    ln_w = ln_pl - ln_psi(props, a, counts)
    beta = temper(ln_w, n_fit(dim))
    w = np.exp(beta * (ln_w - ln_w.max()))
    n_rows = w.sum() ** 2 / np.sum(w ** 2)
    xa = family.to_fit(a)
    x, ww = np.vstack([xa, xa * reflect]), np.concatenate([w, w]) / (2 * w.sum())
    total = np.cov(x.T, aweights=ww)
    y, floor, centre = x, 0.01 * total, ww @ x
    if white:
        scale = np.linalg.cholesky(total)
        y, floor = linalg.solve_triangular(scale, (x - centre).T, lower=True).T, 0.01 * np.eye(dim)
    best = None
    for k in range(1, MAX_COMPONENTS + 1):
        pi, mu, cov, ll = weighted_gmm(y, ww, k, seed, floor)
        bic = -2 * n_rows * ll + (k - 1 + k * dim + k * dim * (dim + 1) / 2) * np.log(n_rows)
        if best is None or bic < best[0]:
            best = (bic, pi, mu, cov)
    _, pi, mu, cov = best
    if white:
        prop = family(pi, centre + mu @ scale.T, [np.tril(scale @ np.linalg.cholesky(c)) for c in cov], centre,
                      1.5 * scale, a=props[-1].a, seed=seed)
    else:
        prop = family.from_covariances(pi, mu, cov, centre, 1.5 ** 2 * total, a=props[-1].a, seed=seed)
    ln_g, ln_t = prop.ln_gmm(x), prop.ln_t(x)
    resp = np.exp(np.log(prop.a) + ln_t - np.logaddexp(np.log1p(-prop.a) + ln_g, np.log(prop.a) + ln_t))
    prop.a = float(np.clip(np.sum(ww * resp), 0.1, 0.5))
    info = dict(beta=float(beta), n_eff_all=kish(ln_w), n_fit=float(n_rows), rows=int(len(a)),
                k_hat_all=pareto_k(np.exp(ln_w - ln_w.max())), components=int(len(pi)), a=prop.a)
    return prop, info


def own_tail(a, ln_pl, prop):
    """Tail index and Kish n_eff of p Lhat / q over rows ``a`` drawn from ``prop`` (density q):
    the out-of-sample check of that proposal.  No rows give a nan k-hat, which does not freeze."""
    if len(a) == 0:                                    # a round with no usable row: nothing to judge
        return dict(k_hat_own=float("nan"), n_eff_own=0.0)
    ln_w = ln_pl - prop.ln_q(a)
    return dict(k_hat_own=pareto_k(np.exp(ln_w - ln_w.max())), n_eff_own=kish(ln_w))


def frozen(history):
    """history: the record of each fit so far, oldest first.  A record with k_hat_own (run
    setting freeze_check "own") must also have it below K_FREEZE."""
    return (len(history) >= 2 and history[-1]["beta"] == 1.0 == history[-2]["beta"]
            and history[-1]["k_hat_all"] < K_FREEZE
            and history[-1].get("k_hat_own", 0.0) < K_FREEZE)

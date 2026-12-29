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
from .proposal import FITTED, EccentricProposal, _reflect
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


def ln_psi(props, a, counts=None, ecc=None):
    """ln of the density the pooled rows were drawn from.  Without `counts` every version is taken
    to have made the same number of draws (learning versions do).  With `counts`, the draws each
    version made, the versions are weighted by them: a final stage's frozen round outnumbers the
    learning versions by a hundred times or more, and `learn_min_per_stream` ramps early versions.
    With `ecc` (eccentric_block 'adaptive'), each version's density includes its eccentricity factor."""
    ln_qs = [p.ln_q(a) + p.ln_q_ecc(ecc) for p in props] if ecc is not None else [p.ln_q(a) for p in props]
    if counts is None:
        return special.logsumexp(ln_qs, axis=0) - np.log(len(props))
    counts = np.asarray(counts, dtype=float)
    if counts.shape != (len(props),) or np.any(counts <= 0):
        raise ValueError("counts must give a positive draw count for each of the %d versions, got %r"
                         % (len(props), counts.tolist()))
    ln_c = np.log(counts / counts.sum())
    return special.logsumexp([lq + c for lq, c in zip(ln_qs, ln_c)], axis=0)


def _weighted_gmm_1d(y, w, k, seed, var_floor):
    """1-D weighted Gaussian EM with variance floor; avoids 1x1 multivariate_normal overhead."""
    y = np.asarray(y, dtype=float)
    w = np.asarray(w, dtype=float)
    ln_2pi = float(np.log(2.0 * np.pi))
    if k == 1:
        mu = np.array([float(np.sum(w * y))])
        var = np.array([float(np.sum(w * (y - mu[0]) ** 2) + var_floor)])
        lp = -0.5 * ((y - mu[0]) ** 2) / var[0] - 0.5 * (ln_2pi + np.log(var[0]))
        return np.array([1.0]), mu, var, float(np.sum(w * lp))
    from sklearn.mixture import GaussianMixture
    rng = np.random.default_rng([seed, k])
    start = GaussianMixture(k, covariance_type="full", n_init=2, reg_covar=1e-4, random_state=seed).fit(
        y[rng.choice(len(y), size=4000, p=w), None])
    pi = start.weights_.copy()
    mu = start.means_[:, 0].copy()
    var = start.covariances_[:, 0, 0] + var_floor
    prev = -np.inf
    for _ in range(300):
        diff = y[:, None] - mu[None, :]
        lp = np.log(pi)[None, :] - 0.5 * (diff * diff) / var[None, :] - 0.5 * (ln_2pi + np.log(var))[None, :]
        tot = special.logsumexp(lp, axis=1)
        ll = float(np.sum(w * tot))
        if ll - prev < 1e-8:
            break
        prev = ll
        r = np.exp(lp - tot[:, None]) * w[:, None]
        nk = np.maximum(r.sum(axis=0), 1e-12)
        pi = nk / nk.sum()
        mu = (r.T @ y) / nk
        diff = y[:, None] - mu[None, :]
        var = np.sum(r * diff * diff, axis=0) / nk + var_floor
    return pi, mu, var, ll


def fit_eccentric(ecc, w, ecc_range, ecc_prior, seed, prev=None):
    """Fit a bounded 1-D defensive EccentricProposal on [e_min, e_max] using tempered weights `w`."""
    ecc = np.asarray(ecc, dtype=float)
    w = np.asarray(w, dtype=float)
    ww = w / w.sum()
    n_rows = float(w.sum() ** 2 / np.sum(w ** 2))
    if ecc_prior == "log_uniform":
        x = np.log(ecc)
        x_lo, x_hi = float(np.log(ecc_range[0])), float(np.log(ecc_range[1]))
    else:
        x = ecc
        x_lo, x_hi = float(ecc_range[0]), float(ecc_range[1])
    width = x_hi - x_lo
    centre = float(np.clip(np.sum(ww * x), x_lo, x_hi))
    var = float(np.sum(ww * (x - centre) ** 2))
    sd_min = 1e-4 * width
    scale = max(float(np.sqrt(max(var, 0.0))), sd_min)
    y = (x - centre) / scale
    best = None
    for k in range(1, MAX_COMPONENTS + 1):
        pi, mu_y, var_y, ll = _weighted_gmm_1d(y, ww, k, seed + 17, 0.01)
        bic = -2.0 * n_rows * ll + (3 * k - 1) * np.log(max(n_rows, 2.0))
        if best is None or bic < best[0]:
            best = (bic, pi, mu_y, var_y)
    _, pi, mu_y, var_y = best
    means = np.clip(centre + scale * mu_y, x_lo, x_hi)
    stds = np.clip(scale * np.sqrt(var_y), sd_min, width)
    t_scale = float(np.clip(1.5 * scale, sd_min, width))
    init_a = prev.a if prev is not None else 0.1
    init_wp = prev.w_prior if prev is not None else 0.1
    prop = EccentricProposal(ecc_range, ecc_prior, pi, means, stds, centre, t_scale,
                             t_df=4.0, a=init_a, w_prior=init_wp, seed=seed)
    ln_p_x = prop.ln_prior_x(x)
    ln_t_x = prop.ln_t_x(x)
    ln_g_x = prop.ln_gmm_x(x)
    ln_tot = prop.ln_q_x(x)
    resp_p = np.exp(np.log(prop.w_prior) + ln_p_x - ln_tot)
    resp_t = np.exp(np.log1p(-prop.w_prior) + np.log(prop.a) + ln_t_x - ln_tot)
    resp_g = np.exp(np.log1p(-prop.w_prior) + np.log1p(-prop.a) + ln_g_x - ln_tot)
    prop.w_prior = float(np.clip(np.sum(ww * resp_p), 0.05, 0.5))
    non_p = float(np.sum(ww * (resp_t + resp_g)))
    if non_p > 0.0:
        prop.a = float(np.clip(np.sum(ww * resp_t) / non_p, 0.1, 0.5))
    return prop


def next_version(a, ln_pl, props, seed, coords="mc", tidal_block="prior", counts=None,
                 ecc=None, ecc_range=None, ecc_prior="uniform"):
    """a: block-A rows of every version fitted on, inside the support.  ln_pl: ln p(A) + ln Lhat
    (plus ln p(e) when `ecc` is supplied for eccentric_block 'adaptive').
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
    ln_w = ln_pl - ln_psi(props, a, counts, ecc=ecc)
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
    if ecc is not None:
        if ecc_range is None:
            raise ValueError("ecc_range is required when fitting an adaptive eccentricity proposal")
        ecc_prop = fit_eccentric(ecc, w, ecc_range, ecc_prior, seed, prev=props[-1].ecc_prop)
        prop.ecc_prop = ecc_prop
        info.update(ecc_components=int(len(ecc_prop.weights)), ecc_a=ecc_prop.a, ecc_w_prior=ecc_prop.w_prior)
    return prop, info


def own_tail(a, ln_pl, prop, ecc=None):
    """Tail index and Kish n_eff of p Lhat / q over rows ``a`` drawn from ``prop`` (density q):
    the out-of-sample check of that proposal.  No rows give a nan k-hat, which does not freeze."""
    if len(a) == 0:                                    # a round with no usable row: nothing to judge
        return dict(k_hat_own=float("nan"), n_eff_own=0.0)
    ln_q = prop.ln_q(a) + prop.ln_q_ecc(ecc) if ecc is not None else prop.ln_q(a)
    ln_w = ln_pl - ln_q
    return dict(k_hat_own=pareto_k(np.exp(ln_w - ln_w.max())), n_eff_own=kish(ln_w))


def frozen(history):
    """history: the record of each fit so far, oldest first.  A record with k_hat_own (run
    setting freeze_check "own") must also have it below K_FREEZE."""
    return (len(history) >= 2 and history[-1]["beta"] == 1.0 == history[-2]["beta"]
            and history[-1]["k_hat_all"] < K_FREEZE
            and history[-1].get("k_hat_own", 0.0) < K_FREEZE)

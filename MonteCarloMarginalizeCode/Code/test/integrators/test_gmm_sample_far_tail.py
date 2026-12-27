#!/usr/bin/env python3
"""gmm.sample() for a component whose mean is far outside the normalized box (issue #432).

Rejection from the whitened bounding box cannot finish for a correlated component with some
faces violated by many sd.  Those components go to a tilted accept-reject sampler, which must
draw exactly the truncated normal that gmm.score() reports, and must leave every component that
rejection can handle on its old path and random stream.

References do not use the module's own integrals: a one-factor covariance
    C_ij = s_i s_j (l_i l_j + (1 - l_i^2) delta_ij)
makes the coordinates independent given one normal variable, so masses, moments and marginal
CDFs are 1-D sums; the three-pair covariance of the issue uses Gauss-Legendre on the box.
"""
import numpy as np
import pytest
from scipy.special import log_ndtr
from scipy.stats import kstest, multivariate_normal

from RIFT.integrators import gaussian_mixture_model as GMM

ISSUE_COV = np.array([[1, .3, .1], [.3, 1, .2], [.1, .2, 1]])
N = 20000


@pytest.fixture(autouse=True)
def _restore_rng():
    state = np.random.get_state()
    yield
    np.random.set_state(state)


def _model(means, covs, weights=(1.0,), bounds=None):
    d = len(means[0])
    m = GMM.gmm(len(weights), np.array([[-1.0, 1.0]] * d) if bounds is None else bounds, xpy=np)
    m.d = d
    m.means = [np.asarray(mu, dtype=float) for mu in means]
    m.covariances = [np.asarray(c, dtype=float) for c in covs]
    m.weights = np.asarray(weights, dtype=float)
    return m


def _count_tilted(monkeypatch):
    rows = []
    real = GMM._sample_tilted
    monkeypatch.setattr(GMM, '_sample_tilted',
                        lambda xpy, mean, cov, n: rows.append(n) or real(xpy, mean, cov, n))
    return rows


def _log_mass(a, b):
    flip = a > 0
    a, b = np.where(flip, -b, a), np.where(flip, -a, b)
    with np.errstate(divide='ignore'):
        return log_ndtr(b) + np.log(-np.expm1(np.minimum(log_ndtr(a) - log_ndtr(b), 0.0)))


class OneFactor(object):
    """Reference for N(mean, C) truncated to [-1,1]^d, C the one-factor covariance above."""

    def __init__(self, mean, lam, sd):
        self.mean, self.sd = np.asarray(mean, dtype=float), np.asarray(sd, dtype=float)
        lam = np.asarray(lam, dtype=float)
        self.cov = np.outer(self.sd * lam, self.sd * lam)
        self.cov[np.diag_indices(len(lam))] = self.sd**2
        # refine the grid in the factor t around the peak of the integrand
        t = np.linspace(-45.0, 45.0, 200001)
        for _ in range(2):
            self.loc = self.mean + np.outer(t, self.sd * lam)
            self.s = self.sd * np.sqrt(1.0 - lam**2)
            lw = -0.5 * t**2 + np.sum(_log_mass((-1.0 - self.loc) / self.s,
                                                (1.0 - self.loc) / self.s), axis=1)
            keep = t[lw > np.max(lw) - 60.0]
            dt = t[1] - t[0]
            t = np.linspace(keep[0] - dt, keep[-1] + dt, 20001)
        # lw belongs to the refined grid of the last pass
        self.log_mass = (np.max(lw) + np.log(np.sum(np.exp(lw - np.max(lw))) * dt)
                         - 0.5 * np.log(2 * np.pi))
        self.w = np.exp(lw - np.max(lw))
        self.w /= np.sum(self.w)
        self.lp = _log_mass((-1.0 - self.loc) / self.s, (1.0 - self.loc) / self.s)

    def cdf(self, i, x):
        """Marginal CDF of coordinate i on a grid, interpolated."""
        g = np.concatenate([[-1.0], -1.0 + 2.0 * np.logspace(-7, 0, 1500)])
        g = np.unique(np.concatenate([g, -g]))
        use = (self.w > 1e-14) & (np.arange(len(self.w)) % 20 == 0)
        w, loc, lp = self.w[use] / np.sum(self.w[use]), self.loc[use, i], self.lp[use, i]
        F = np.array([np.sum(w * np.exp(_log_mass((-1.0 - loc) / self.s[i],
                                                  (v - loc) / self.s[i]) - lp))
                      if v > -1 else 0.0 for v in g])
        return np.interp(x, g, F)


def _one_factor_cases():
    cases = {}
    for d in (2, 3, 4, 6):
        lam = np.array([.7, .5, -.6, .4, .8, -.3])[:d]
        for off in (6, 10, 14):
            one, some = np.zeros(d), np.zeros(d)
            one[0] = -1.0 - off
            some[:(d + 1) // 2] = -1.0 - off
            some[1::2] *= -1.0          # violate opposite faces
            cases['d%d_one_face_%dsd' % (d, off)] = (one, lam, np.ones(d))
            cases['d%d_faces_%dsd' % (d, off)] = (some, lam, np.ones(d))
    # unequal widths, all faces violated
    sd = np.array([.05, .3, .1, 1.0, .02, .2])
    cases['d6_unequal'] = (-1.0 - 10 * sd, np.array([.9, -.8, .7, .6, -.5, .4]), sd)
    # smallest correlation eigenvalue 1e-6
    lam = np.sqrt(1 - 1e-6) * np.ones(4)
    cases['d4_near_singular'] = (np.array([-1.004, -1.001, -.999, -1.002]),
                                 lam * [1, 1, -1, 1], np.ones(4))
    cases['d4_near_singular_10sd'] = (np.array([-11.004, -11., 11.002, -10.999]),
                                      lam * [1, 1, -1, 1], np.ones(4))
    return cases


ONE_FACTOR = _one_factor_cases()


@pytest.mark.parametrize('name', sorted(ONE_FACTOR))
def test_tilted_sampler_matches_one_factor_reference(name):
    ref = OneFactor(*ONE_FACTOR[name])
    d = len(ref.mean)
    np.random.seed(20)
    x = GMM._sample_tilted(np, ref.mean, ref.cov, N)
    assert x.shape == (N, d) and np.all(np.abs(x) < 1)
    for i in range(d):
        p = kstest(x[:, i], lambda v: ref.cdf(i, v)).pvalue
        assert p > 1e-5, (name, i, p)
    # The density score() reports: compare its normalization with the exact mass.
    m = _model([ref.mean], [ref.cov])
    log_pdf = multivariate_normal.logpdf(x[:200], ref.mean, ref.cov, allow_singular=True)
    np.testing.assert_allclose(np.log(m.score(x[:200])), log_pdf - ref.log_mass, atol=5e-3)


@pytest.mark.parametrize('mean', [(-11, 0, 0), (0, 0, -11), (-11, -11, 0), (11, 0, 0),
                                  (-11, 11, 0), (-11, -11, -11)])
def test_issue_case_moments_and_weight_identity(mean):
    """sample() on the covariance of the issue, against quadrature on the box."""
    m = _model([mean], [ISSUE_COV])
    np.random.seed(21)
    N = 2000 if mean == (-11, -11, -11) else 20000      # rejection still handles that one, slowly
    x = m.sample(N)
    q = m.score(x)
    t, w = np.polynomial.legendre.leggauss(48)
    grid = np.stack(np.meshgrid(t, t, t, indexing='ij'), axis=-1).reshape(-1, 3)
    wt = np.einsum('i,j,k->ijk', w, w, w).ravel()
    lp = multivariate_normal.logpdf(grid, mean, ISSUE_COV)
    f = np.exp(lp - lp.max()) * wt
    f /= f.sum()
    want = f @ grid
    var = f @ (grid - want)**2
    assert np.all(np.abs(x.mean(axis=0) - want) < 5 * np.sqrt(var / N))
    cross = f @ np.stack([(grid[:, i] - want[i]) * (grid[:, j] - want[j])
                          for i, j in ((0, 1), (0, 2), (1, 2), (0, 0), (1, 1), (2, 2))], axis=1)
    c = x - want
    got = np.stack([c[:, i] * c[:, j]
                    for i, j in ((0, 1), (0, 2), (1, 2), (0, 0), (1, 1), (2, 2))], axis=1)
    assert np.all(np.abs(got.mean(axis=0) - cross) < 5 * got.std(axis=0) / np.sqrt(N))
    # E_q[p/q] = 1 for a normalized p that is not proportional to q
    def h(v):
        return (1 + .5 * v[:, 0]) * (1 + .4 * v[:, 1] * v[:, 2])
    log_z = lp.max() + np.log(np.sum(np.exp(lp - lp.max()) * h(grid) * wt))
    ratio = np.exp(multivariate_normal.logpdf(x, mean, ISSUE_COV) - log_z) * h(x) / q
    assert abs(ratio.mean() - 1) < 5 * ratio.std() / np.sqrt(N) + 1e-3


@pytest.mark.parametrize('d', [1, 2])
@pytest.mark.parametrize('side', [-1, 1])
def test_score_integrates_to_one_on_either_side(d, side):
    """The d=1 and d=2 box masses saturated at zero on one side of the box."""
    cov = np.array([[1, .3], [.3, 1]])[:d, :d]
    m = _model([np.array([side * 11.0, 0.2])[:d]], [cov])
    t, w = np.polynomial.legendre.leggauss(60)
    grid = np.stack(np.meshgrid(*[t] * d, indexing='ij'), axis=-1).reshape(-1, d)
    wt = w if d == 1 else np.outer(w, w).ravel()
    assert abs(np.sum(m.score(grid) * wt) - 1) < 1e-3


def test_mixture_of_easy_and_hard_components(monkeypatch):
    """Only the hard component is tilted; labels, counts and non-unit bounds stay consistent."""
    rows = _count_tilted(monkeypatch)
    bounds = np.array([[0.0, 4.0], [-3.0, 1.0], [10.0, 11.0]])
    m = _model([[.5, .5, .5], [-11, 0, 0]], [0.01 * np.eye(3), ISSUE_COV], (.7, .3), bounds)
    np.random.seed(22)
    x = m.sample(20000)
    z = m._normalize(x)
    hard = z[:, 0] < 0
    # rejection fills a few hard rows before the check, the tilted sampler the rest
    assert rows and sum(rows) <= hard.sum() and abs(hard.sum() - 6000) <= 1
    assert abs(hard[:10000].mean() - .3) < 5 * np.sqrt(.3 * .7 / 10000)
    # fraction of draws at z_0 < -0.8, where only the hard component has mass, against score()
    keep = z[:, 0] < -.8
    t, w = np.polynomial.legendre.leggauss(48)
    grid = np.stack(np.meshgrid(-.9 + .1 * t, t, t, indexing='ij'), axis=-1).reshape(-1, 3)
    q_mass = np.sum(m.score(m._unnormalize(grid)) * np.einsum('i,j,k', .1 * w, w, w).ravel()) * 2
    assert abs(keep.mean() - q_mass) < 5 * np.sqrt(q_mass / len(x))


def test_exact_when_the_tilt_is_not_solved(monkeypatch):
    """The bound must hold for any tilt: with no Newton step the sampler is only slower.

    This is also what separates it from Genz/GHK draws, which are the same proposal without
    the accept-reject step."""
    ref = OneFactor([-3.0, -2.5, 0.5], [.8, .7, .6], np.ones(3))
    solved = GMM._tilted_setup(ref.mean, ref.cov)

    def no_solve(*a):
        raise np.linalg.LinAlgError
    monkeypatch.setattr(np.linalg, 'solve', no_solve)
    assert GMM._tilted_setup(ref.mean, ref.cov)[-2] == [0.0, 0.0, 0.0] != solved[-2]
    np.random.seed(23)
    x = GMM._sample_tilted(np, ref.mean, ref.cov, N)
    for i in range(3):
        assert kstest(x[:, i], lambda v: ref.cdf(i, v)).pvalue > 1e-5


def test_easy_components_keep_their_random_stream(monkeypatch):
    """Down to an acceptance near 1e-3 sample() must not change a single bit."""
    rng = np.random.default_rng(24)
    cases = [([-11, -11, -11], ISSUE_COV), ([-6, 0, 0], ISSUE_COV), ([-11, 0], ISSUE_COV[:2, :2])]
    for d in (1, 2, 3, 4, 6):
        A = rng.normal(size=(d, d))
        cases.append((rng.uniform(-1, 1, d), .1 * A @ A.T))
    checked = []
    real = GMM._refine_small_mass
    monkeypatch.setattr(GMM, '_refine_small_mass', lambda *a: checked.append(1) or real(*a))
    monkeypatch.setattr(GMM, '_sample_tilted', lambda *a: pytest.fail('easy component tilted'))
    for mean, cov in cases:
        m = _model([mean], [cov])
        out = []
        for before_check in (GMM._CANDIDATES_PER_ROW_BEFORE_CHECK, np.inf):   # inf: old path
            with monkeypatch.context() as mp:
                mp.setattr(GMM, '_CANDIDATES_PER_ROW_BEFORE_CHECK', before_check)
                np.random.seed(25)
                out.append((m.sample(500), np.random.uniform()))
        np.testing.assert_array_equal(out[0][0], out[1][0])
        assert out[0][1] == out[1][1]
    assert checked, 'no case reached the acceptance check'


@pytest.mark.parametrize('mean,cov,match', [
    ([-60, 0, 0], ISSUE_COV, 'no numerical mass'),            # beyond double precision
    ([-31, -31, -31, 31, 31, 31], .5 * np.eye(6) + .5, 'no numerical mass'),
])
def test_undeliverable_component_raises(mean, cov, match):
    np.random.seed(26)
    with pytest.raises(RuntimeError, match=match):
        _model([mean], [cov]).sample(100)


def test_mass_below_the_floor_of_score_raises():
    """The tilted sampler itself could draw here (mass ~1e-430); score() could not price it."""
    with pytest.raises(RuntimeError, match='no numerical mass'):
        GMM._sample_tilted(np, np.array([-31., -31., -31.]), ISSUE_COV, 100)


def test_covariance_that_score_treats_as_singular_raises():
    """score() (scipy, allow_singular) would return zero density for these draws."""
    with pytest.raises(RuntimeError, match='too close to singular'):
        GMM._sample_tilted(np, np.array([-7, 6.9]), np.array([[1, -1 + 1e-12], [-1 + 1e-12, 1]]),
                           100)


if __name__ == '__main__':
    raise SystemExit(pytest.main([__file__, '-v']))

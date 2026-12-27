#!/usr/bin/env python3
"""GMM components whose mean is far outside the normalized box (issue #432).

Rejection sampling cannot draw a correlated component with some faces of the box violated by many
sd.  gmm.sample() refuses it; the refusal must name the component, and the integrator must reset
and continue.  gmm.score() must not report a zero box mass on one side of the box for d=1, 2.
"""
import re

import numpy as np
import pytest

from RIFT.integrators import MonteCarloEnsemble
from RIFT.integrators import gaussian_mixture_model as GMM

COV = np.array([[1, .3, .1], [.3, 1, .2], [.1, .2, 1]])


@pytest.fixture(autouse=True)
def _seed_and_restore_rng():
    state = np.random.get_state()
    np.random.seed(432)
    yield
    np.random.set_state(state)


def _model(means, covs, weights=(1.0,)):
    d = len(means[0])
    m = GMM.gmm(len(weights), np.array([[-1.0, 1.0]] * d), xpy=np)
    m.d = d
    m.means = [np.asarray(mu, dtype=float) for mu in means]
    m.covariances = [np.asarray(c, dtype=float) for c in covs]
    m.weights = np.asarray(weights, dtype=float)
    return m


def test_refusal_names_the_component():
    m = _model([[0.2, 0, 0], [-11, 0, 0]], [0.1 * np.eye(3), COV], (.5, .5))
    with pytest.raises(RuntimeError, match='truncated-component acceptance too low') as err:
        m.sample(100)
    text = str(err.value)
    assert 'component 1 of 2' in text
    assert re.search(r'normalized mean \[-11\. +0\. +0\.\]', text), text
    assert re.search(r'per axis \[10\. +0\. +0\.\]', text), text
    # exact mass 7.84e-26 by quadrature
    assert re.search(r'box mass ~7\.8e-26, acceptance ~2\.6e-06', text), text


def test_integrator_resets_and_continues(capsys):
    """MonteCarloEnsemble must survive the refusal, starting again from the uniform proposal."""
    group = (0, 1, 2)
    integ = MonteCarloEnsemble.integrator(
        3, {group: np.array([[-1.0, 1.0]] * 3)}, {group: _model([[-11, 0, 0]], [COV])}, 1, n=2000)
    integ.integrate(lambda x: np.exp(-0.5 * np.sum(x**2, axis=1) / 0.3**2),
                    min_iter=4, max_iter=4, verbose=False)
    out = capsys.readouterr().out
    assert out.count('Error sampling, resetting') == 1
    assert 'component 0 of 1, normalized mean [-11.' in out
    assert integ.iterations == 4
    exact = (0.3 * np.sqrt(2 * np.pi) * 0.9991419)**3
    assert abs(integ.integral / exact - 1) < 0.1


@pytest.mark.parametrize('mean', [(-11,), (11,), (-11, 0.2), (11, 0.2), (0.2, 11), (-11, 3),
                                  (11, 11), (-11, -11)])
def test_score_integrates_to_one_on_either_side(mean):
    d = len(mean)
    m = _model([mean], [COV[:d, :d]])
    t, w = np.polynomial.legendre.leggauss(60)
    grid = np.stack(np.meshgrid(*[t] * d, indexing='ij'), axis=-1).reshape(-1, d)
    wt = w if d == 1 else np.outer(w, w).ravel()
    assert abs(np.sum(m.score(grid) * wt) - 1) < 2e-3


@pytest.mark.parametrize('d', [1, 2])
def test_ordinary_scores_do_not_change_a_bit(d, monkeypatch):
    rng = np.random.default_rng(1)
    x = rng.uniform(-1, 1, (50, d))
    models = [_model([rng.uniform(-3, 3, d)], [COV[:d, :d] * rng.uniform(.3, 1)])
              for _ in range(20)]
    new = [m.score(x) for m in models]
    monkeypatch.setattr(GMM, '_SATURATED_MASS', -np.inf)
    for m, s in zip(models, new):
        np.testing.assert_array_equal(m.score(x), s)


if __name__ == '__main__':
    raise SystemExit(pytest.main([__file__, '-v']))

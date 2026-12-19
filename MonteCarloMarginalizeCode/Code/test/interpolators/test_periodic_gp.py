"""Run directly for a CPU scaling check on a synthetic asymmetric two-lobe fit."""
import time

import numpy as np

from RIFT.interpolators.periodic_gp import PeriodicGP


def sample(rng, n, dim):
    x = rng.normal(size=(n, dim))
    phi = x[:, 1] = rng.uniform(-np.pi, np.pi, n)
    y = 3*np.cos(2*phi) + np.cos(phi) - .5*(x[:, 0] - np.sin(phi))**2
    y -= .1*np.sum(x[:, 2:]**2, axis=1)
    return x, y


def test_periodicity_and_physical_contrast():
    rng = np.random.default_rng(23)
    x, y = sample(rng, 320, 2)
    errors = rng.uniform(.02, .1, len(y))
    model = PeriodicGP(x, y, errors, 1)
    q = np.array([[0., 0.], [0., np.pi], [0., np.pi/2], [.3, -.8]])
    pred, sd = model.predict(q, return_std=True)
    assert np.all(np.isfinite(sd) & (sd >= 0))
    assert pred[0] > pred[1] + 1
    assert pred[1] > pred[2] + 3
    np.testing.assert_allclose(model.predict(q + [0, 2*np.pi]), pred, atol=1e-7)
    shift = [0., .731]
    moved = PeriodicGP(x + shift, y - 100, errors, 1)
    np.testing.assert_allclose(moved.predict(q + shift) + 100, pred, atol=1e-5)
    np.testing.assert_allclose(model.predict(q[:1]), pred[:1])
    assert np.isneginf(model.predict([[np.nan, 0.]])[0])


def test_observation_noise_and_invalid_input():
    x = np.zeros((12, 1))
    y = np.tile([0., 1.], 6)
    errors = np.tile([.01, 10.], 6)
    low = PeriodicGP(x, y, errors, 0).predict(x)
    high = PeriodicGP(x, y, errors[::-1], 0).predict(x)
    assert np.all(high > low + .9)
    with np.testing.assert_raises(ValueError):
        PeriodicGP(x, y, -errors, 0)


def test_spin_azimuths_and_mixed_periods(monkeypatch):
    from RIFT import lalsimutils as lu

    names = ['phi2', 'cos_theta1', 'psi', 'phi1', 'theta2']
    periods = lu.periodic_fit_columns(names)
    assert periods == {0: 2*np.pi, 2: np.pi, 3: 2*np.pi}
    assert lu.periodic_fit_columns(['rf_total_azimuth']) == {0: 2*np.pi}
    monkeypatch.setitem(lu.periodic_params, 'custom', 5.)
    assert lu.periodic_fit_columns(['chi1', 'custom']) == {1: 5.}

    rng = np.random.default_rng(37)
    x = rng.normal(size=(400, len(names)))
    x[:, [0, 2, 3]] *= 2
    y = np.cos(x[:, 0]) + np.sin(2*x[:, 2]) - 2*np.cos(x[:, 3]) + x[:, 1]
    errors = np.full(len(y), .04)
    q = rng.normal(size=(20, len(names)))
    model = PeriodicGP(x, y, errors, periods)
    pred, sd = model.predict(q, return_std=True)
    for column, period in periods.items():
        shifted = q.copy()
        shifted[:, column] += period
        np.testing.assert_allclose(model.predict(shifted, True), (pred, sd), atol=1e-7)
        shifted[:, column] -= period/2
        assert np.max(abs(model.predict(shifted) - pred)) > .5
    shift = np.array([.71, 0, -.45, 1.1, 0])
    moved = PeriodicGP(x + shift, y, errors, periods)
    np.testing.assert_allclose(moved.predict(q + shift), pred, atol=1e-5)
    for invalid in ({}, {0: 0}, {2: np.inf}, {-1: 1}, {5: 1}):
        with np.testing.assert_raises(ValueError):
            PeriodicGP(x, y, errors, invalid)


if __name__ == '__main__':
    rng = np.random.default_rng(18)
    for size in (4000, 40000):
        x, y = sample(rng, size, 8)
        errors = rng.uniform(.05, .25, size)
        noisy = y + rng.normal(size=size) * errors
        start = time.perf_counter()
        model = PeriodicGP(x, noisy, errors, 1)
        print(size, 'fit seconds', time.perf_counter() - start)
        for n in (10000, 1000000):
            q, truth = sample(rng, n, 8)
            start = time.perf_counter()
            pred = model.predict(q)
            print(n, 'predict seconds', time.perf_counter() - start,
                  'median absolute error', np.median(abs(pred - truth)))

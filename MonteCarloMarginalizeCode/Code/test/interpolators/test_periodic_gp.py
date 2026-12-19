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

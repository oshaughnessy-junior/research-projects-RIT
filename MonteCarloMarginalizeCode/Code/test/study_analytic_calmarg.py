"""Compare tangent and exponential calibration in one whitened complex bin.

Run with PYTHONPATH=. python3 test/study_analytic_calmarg.py from Code.
Zero noise, template h=rho, data d=rho exp(i offset). Marginalize one
real Gaussian amplitude analytically at each phase, then integrate phase
in standard deviations. Log likelihoods omit the same data constant.
"""
import numpy as np
from functools import lru_cache
from scipy.special import logsumexp, roots_legendre

from RIFT.calmarg.analytic import marginal, response_basis


quadrature = lru_cache(None)(roots_legendre)


def compare(rho, sigma_amp, sigma_phase, offset, order):
    B = rho * np.array([[1., sigma_amp, 0.], [0., 0., sigma_phase]])
    d = rho * np.array([np.cos(offset), np.sin(offset)])
    upper = (B.T @ B)[np.triu_indices(3)]
    tangent = marginal((B.T @ d)[None, :, None], upper[:, None])[0, 0]
    x, w = quadrature(order)
    z = 12*x
    cross = rho**2 * np.cos(offset - sigma_phase*z)
    precision = 1 + (rho*sigma_amp)**2
    score = sigma_amp * (cross - rho**2)
    log_l = cross - .5*rho**2 + .5*(score**2/precision - np.log(precision))
    full = logsumexp(log_l - .5*z**2, b=12*w/np.sqrt(2*np.pi))
    return tangent - full


def benchmark():
    """CPU cost of the same affine model. Exclude setup and the first call."""
    from time import perf_counter
    from test_analytic_calmarg import fixture
    prepare = fixture(half_window=32, copies=256)
    rng = np.random.default_rng(11)
    prior = dict(node_log_f=np.linspace(np.log10(30), np.log10(900), 10),
                 mean=np.r_[np.ones(10), np.zeros(10)], sigma=np.full(20, .02))
    basis = response_basis(prior, 4, 1/2048, 30, 900)
    for n in (0, 64, 256):
        cols = basis if not n else basis[:, :1] + basis[:, 1:] @ rng.normal(size=(20, n))
        run = prepare(cols, n == 0)
        times = []
        for _ in range(8):
            start = perf_counter()
            values = run()
            times.append((perf_counter() - start)*1e6 / values.size)
            assert np.isfinite(values).all()
        print(n or "analytic", "us/point min median max", np.percentile(times[1:], [0, 50, 100]))


if __name__ == '__main__':
    benchmark()
    print('rho sigma_amp sigma_phase offset tangent_minus_full')
    for rho in (30, 100, 300):
        for amp, phase in ((.02, .02), (.02, .05), (.02, .1), (0., .1)):
            for offset in (0., phase, 2*phase):
                args = rho, amp, phase, offset
                a, b = [compare(*args, order) for order in (2048, 4096)]
                np.testing.assert_allclose(a, b, atol=1e-8, rtol=0)
                print(*args, round(b, 7))

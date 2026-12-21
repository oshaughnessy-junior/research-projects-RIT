"""Independent checks for the CuPy natural splines and minimal rotation."""

import numpy as np
import cupy as cp
from scipy.interpolate import CubicSpline
from device import angles, evaluate


def check(n):
    rng = np.random.default_rng(704 + n)
    x = np.cumsum(rng.uniform(0.01, 0.1, n))
    # Deliberately include negative alpha and three beta turning points.
    t = (x - x[0]) / (x[-1] - x[0])
    a = 2 * np.sin(6 * t) - t
    b = 0.2 + 0.13 * np.sin(3 * np.pi * t)
    sa, sb = [CubicSpline(x, y, bc_type="natural") for y in (a, b)]
    # Use a separate 16-point Gauss-Legendre control on each interval.
    nodes, weights = np.polynomial.legendre.leggauss(16)
    z = x[:-1, None] + (nodes + 1) * np.diff(x)[:, None] / 2
    dg = (-sa(z, 1) * np.cos(sb(z))) @ weights * np.diff(x) / 2
    g = np.r_[0.0, np.cumsum(dg)]
    xx = cp.asarray(x)
    coeff, gamma = angles(xx, cp.asarray(a), cp.asarray(b))
    f = np.sort(np.r_[x, rng.uniform(x[0], x[-1], n)])
    actual = cp.asnumpy(evaluate(xx, coeff, cp.asarray(f)))
    ab = np.stack([sa(f), sb(f)])
    eg = np.max(abs(cp.asnumpy(gamma) - g))
    print("spline", n, np.max(abs(actual[:2] - ab)), eg)
    np.testing.assert_allclose(actual[:2], ab, rtol=0, atol=1e-12)
    np.testing.assert_allclose(
        actual[2],
        CubicSpline(x, cp.asnumpy(gamma), bc_type="natural")(f),
        rtol=0,
        atol=1e-12,
    )
    # The model uses Boole quadrature. Compare its integral only on fine grids.
    if n >= 1000:
        np.testing.assert_allclose(cp.asnumpy(gamma), g, rtol=0, atol=1e-11)


if __name__ == "__main__":
    for size in (4, 5, 32, 33, 1023, 2048, 4097):
        check(size)

"""Independent time-domain control for the odd and even packed FFT rolls."""

import numpy as np
import cupy as cp
from check_batch import condition


def check(t):
    n = 4096 * t
    # Integer frequencies above the taper, with both signs and unequal phases.
    j = np.arange(n)
    x = np.exp(2j * np.pi * 119 * j / 4096) + 0.3j * np.exp(
        -2j * np.pi * 157 * j / 4096
    )
    packed = np.fft.fftshift(np.fft.fft(x))
    nt = int(0.01 * n)
    cut = n - 2 * nt
    expected = np.roll(x, -int(n * (1 - 0.9)))
    taper = np.sin(np.pi * np.arange(nt) / (2 * nt)) ** 2
    expected[:nt] *= taper
    expected[cut : cut + nt] *= taper[::-1]
    expected[cut + nt :] = 0
    out = condition(cp.asarray(packed[None, None]), cp.asarray([cut]), nt, t)
    actual = np.fft.ifft(np.fft.ifftshift(out.get()[0, 0]))
    np.testing.assert_allclose(actual, expected, atol=1e-11, rtol=0)
    print("roll", t, np.max(np.abs(actual - expected)))


if __name__ == "__main__":
    for seconds in (8, 16):
        check(seconds)

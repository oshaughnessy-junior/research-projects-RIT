"""Validate signed host LAL modes and resident Q/U/V against saved CPU fixtures."""

import time
import sys
from pathlib import Path

import cupy as cp
import numpy as np
import lalsimulation as ls
from benchmark_native_resident import points, dist
from RIFT.likelihood import gpu_precompute as gp
from RIFT.likelihood.lal_precessing_modes import lal_modes, paired_arrays


def clock():
    cp.cuda.get_current_stream().synchronize()
    return time.perf_counter()


def check(seconds, folder, model):
    df = 1 / seconds
    n = 4096 * seconds
    bins = np.arange(20 * seconds, 800 * seconds)
    idx = n // 2 + np.r_[-bins[::-1], bins]
    ref = np.load(
        folder
        / ("8.0.2_%s_%s.npy" % (seconds, "xpnr_0" if model == "XPNR" else "xphm_320")),
        mmap_mode="r",
    )
    data = (
        np.fft.fftshift(np.fft.fft(np.random.default_rng(901).normal(size=n)))
        / np.sqrt(n)
        * 1e-23
    )
    weights = np.zeros(n)
    weights[idx] = [
        1 / ls.SimNoisePSDaLIGOZeroDetHighPower(abs(i - n // 2) * df) for i in idx
    ]

    def reduce(h, c, xp):
        return gp.compound_precompute_arrays(
            h[None],
            c[None],
            data,
            weights,
            df,
            1 / 4096,
            n - 256,
            512,
            backend=xp,
            return_device=True,
        )

    def run(p):
        t = clock()
        h = lal_modes(model, *p, dist, 0.2, 0.3, 20.0, 20.0, df, n // 2 + 1)
        t1 = clock()
        hd = cp.asarray(h)
        t2 = clock()
        q = reduce(*paired_arrays(hd, cp), cp)
        t3 = clock()
        arr = tuple(cp.asnumpy(x) for x in q)
        end = clock()
        return h, arr, [t1 - t, t2 - t1, t3 - t2, end - t3, end - t]

    pts = list(zip(*points()))
    diffs = []
    for i, p in enumerate(pts):
        h, arr, t = run(p)
        if i == 0:
            print("cold", seconds, model, *t)
        assert np.array_equal(h[:, idx], ref[i]) and not np.any(h[:, 0])
        # Independent time-domain conjugation. The analytic PSD is zero outside idx.
        y = np.zeros_like(h)
        y[:, idx] = ref[i]
        c = np.fft.fftshift(
            np.fft.fft(np.conj(np.fft.ifft(np.fft.ifftshift(y, axes=-1))), axis=-1),
            axes=-1,
        )
        expected = reduce(y, c, np)
        diffs.append(
            [np.linalg.norm(x - z) / np.linalg.norm(z) for x, z in zip(arr, expected)]
        )
    print("gate", seconds, model, *np.max(diffs, axis=0))
    assert np.max(diffs) < 1e-10
    for r in range(3):
        print("warm", seconds, model, r, *np.sum([run(p)[2] for p in pts], axis=0))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    for seconds in (8, 16):
        for model in ("XPNR", "SpinTaylor320"):
            check(seconds, Path(sys.argv[1]), model)

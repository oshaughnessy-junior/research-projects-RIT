"""Separate host fit cost, grid evaluation, twist-up and output transfer."""

from unittest.mock import patch

import cupy as cp
import numpy as np

import benchmark_native_resident as bench
from RIFT.likelihood import gpu_waveform_xhm as hm


def profile(t):
    bench.df = 1 / t
    bench.mid = t * 2048
    bench.band = slice(20 * t, 800 * t)
    bench.bins = np.arange(bench.band.start, bench.band.stop)
    bench.args = bench.points()
    run, prec = bench.native("xphm")
    out, _ = run()
    if not bench.gate("xphm", prec, out):
        raise RuntimeError("native modes disagree with LAL")
    grid = hm._evaluate_modes
    for reps in (1, 4):
        bench.args = tuple(np.concatenate([x] * reps) for x in bench.points())
        call, _ = bench.native("xphm")
        batch = 12 * reps
        probe, _ = call()
        np.testing.assert_allclose(
            probe, np.concatenate([out] * reps), atol=1e-34, rtol=1e-10
        )
        stamps = []

        def checkpoint(*args, **kwargs):
            cp.cuda.get_current_stream().synchronize()
            stamps.append(bench.clock())
            return grid(*args, **kwargs)

        with patch.object(hm, "_evaluate_modes", checkpoint):
            for i in range(7):
                cp.cuda.get_current_stream().synchronize()
                t0 = bench.clock()
                data, times = call()
                fit = stamps[-1] - t0
                print("profile", t, batch, i, fit, times[0] - fit, *times[1:])
                np.testing.assert_allclose(data, probe, atol=1e-34, rtol=1e-10)
                del data
        assert len(stamps) == 7


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    for seconds in (8, 16):
        profile(seconds)

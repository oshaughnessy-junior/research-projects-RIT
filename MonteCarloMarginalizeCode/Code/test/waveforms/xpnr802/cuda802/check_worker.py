"""Compare full host round trips only after signed mode and NoLoop parity."""

import argparse
import time
import numpy as np
import cupy as cp
from check import cases, dist, modes, likelihood, bridge, ls
import device
from worker import Worker

clock = time.perf_counter


def inputs(t):
    return [(*p, dist, 0.2, 0.3, 20.0, 20.0, 1 / t, 2048 * t + 1) for p in cases]


def gates(w):
    for t in (8, 16):
        args = inputs(t)
        packets = w.prepare(args, verify=True)
        print("launch", t, *w.stats)
        for i, p in enumerate(cases):
            serial = device.prepare(*args[i], cuda_evolution=True)
            # Compare all seeds, projection constants and angle knots, before
            # any conditioning or selection of frequency bins.
            np.testing.assert_array_equal(serial, packets[i])
            modes(p, t, True, packet=packets[i])
        for order in ([3, 0, 1, 4, 2], [1, 4], [2]):
            sample = w.prepare([args[i] for i in order])
            for x, i in zip(sample, order):
                np.testing.assert_array_equal(x, packets[i])
            print("repeat", t, *w.stats)
    print("signed modes passed")
    for t in (8, 16):
        packets = w.prepare(inputs(t))
        for p, packet in zip(cases, packets):
            likelihood(p, t, True, packet=packet)
    print("NoLoop passed")


def profile(w):
    for t in (8, 16):
        points = inputs(t)
        routes = ["lal", "batch", "single", "serial"]
        for rep in range(4):
            # Rotate the starting route. All routes return the same arrays.
            for route in routes[rep:] + routes[:rep]:
                cp.cuda.get_current_stream().synchronize()
                start = clock()
                if route == "batch":
                    source = w.prepare(points)
                elif route == "single":
                    source = [w.prepare([p])[0] for p in points]
                elif route == "serial":
                    source = [device.prepare(*p, cuda_evolution=True) for p in points]
                else:
                    source = [bridge.lal_modes("XPNR", *p) for p in points]
                ready = clock()
                arr = [
                    cp.asarray(x) if route == "lal" else device.twist(x, 1 / t)
                    for x in source
                ]
                cp.cuda.get_current_stream().synchronize()
                computed = clock()
                result = [cp.asnumpy(x) for x in arr]
                stop = clock()
                assert all(
                    x.shape == (21, t * 4096) and np.isfinite(x).all() for x in result
                )
                print(
                    "timing",
                    t,
                    rep,
                    route,
                    ready - start,
                    computed - ready,
                    stop - computed,
                    stop - start,
                )
                del arr, result, source


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    print(
        "gpu",
        cp.cuda.runtime.getDeviceProperties(0)["name"],
        ls.__version__,
        cp.__version__,
    )
    with Worker() as w:
        gates(w)
        if args.profile:
            profile(w)
    print("worker closed")

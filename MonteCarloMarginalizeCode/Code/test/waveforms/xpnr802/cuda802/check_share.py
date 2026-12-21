"""Compare exact intra-request sharing with independent trajectory solves."""

import argparse
from time import perf_counter
import cupy as cp
import numpy as np
from check_wide import Worker, points, gates, wide, ls


def exact(control, shared, t):
    args = points(t)
    a = control.prepare(args)
    b = shared.prepare(args)
    assert len(a) == len(b) == 32
    for x, y in zip(a, b):
        np.testing.assert_array_equal(x.view(np.uint64), y.view(np.uint64))
    left = wide.twist(a, t)
    right = wide.twist(b, t)
    assert bool(cp.all(left.view(cp.uint64) == right.view(cp.uint64)))
    print("identical", t, len(a), left.nbytes)
    # Ensure the cache is request-local and independent of batch ordering.
    order = [7, 1, 7, 0]
    for i, x in zip(order, shared.prepare([args[i] for i in order])):
        np.testing.assert_array_equal(x.view(np.uint64), a[i].view(np.uint64))
    print("reordered", t, len(order))


def profile(control, shared, t):
    args = points(t)
    routes = [("control", control), ("shared", shared)]
    for rep in range(4):
        for route, w in routes:
            cp.cuda.get_current_stream().synchronize()
            start = perf_counter()
            src = w.prepare(args)
            ready = perf_counter()
            out = wide.twist(src, t)
            cp.cuda.get_current_stream().synchronize()
            computed = perf_counter()
            host = cp.asnumpy(out)
            end = perf_counter()
            assert host.shape == (32, 21, t * 4096) and np.isfinite(host).all()
            print(
                "timing",
                t,
                rep,
                route,
                ready - start,
                computed - ready,
                end - computed,
                end - start,
            )
            del src, out, host
        routes.reverse()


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
    with Worker() as control, Worker(shared=True) as shared:
        for t in (8, 16):
            exact(control, shared, t)
            gates(shared, t)
        print("NoLoop passed")
        if args.profile:
            for t in (8, 16):
                profile(control, shared, t)
    print("worker closed")

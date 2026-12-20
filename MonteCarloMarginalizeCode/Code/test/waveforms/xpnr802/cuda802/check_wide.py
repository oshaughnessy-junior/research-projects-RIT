"""Large trajectory and reconstruction batches, including return transfers."""

from unittest.mock import patch
from time import perf_counter
import argparse
import numpy as np
import cupy as cp
import device
import wide
from worker import Worker
from check_worker import inputs, modes, likelihood, bridge, ls


def points(t):
    anchors = inputs(t)
    result = list(anchors)
    rng = np.random.default_rng(80232)
    for i in range(27):
        a, b, u, v, *rest = anchors[i % 5]
        result.append(
            (
                a + rng.uniform(-0.4, 0.4),
                b + rng.uniform(-0.25, 0.25),
                np.asarray(u) + rng.uniform(-0.008, 0.008, 3),
                np.asarray(v) + rng.uniform(-0.008, 0.008, 3),
                *rest,
            )
        )
    return result


def gates(w, t):
    args = points(t)
    packets = w.prepare(args, verify=True)
    print("launch", t, *w.stats)
    full, sym = wide.twist(packets, t, both=True)
    for i, p in enumerate(args):

        def candidate(packet, df, *, symmetric=False, verify=False):
            assert packet is packets[i] and df == 1 / t
            return (sym if symmetric else full)[i].copy()

        with patch.object(device, "twist", candidate):
            modes(p[:4], t, True, packet=packets[i])
            if i < 5:
                likelihood(p[:4], t, True, packet=packets[i])
    print("gate", t, "passed")


def profile(w, t):
    args = points(t)
    for rep in range(4):
        for route in ["wide", "lal"] if rep % 2 == 0 else ["lal", "wide"]:
            cp.cuda.get_current_stream().synchronize()
            start = perf_counter()
            if route == "wide":
                src = w.prepare(args)
            else:
                src = [bridge.lal_modes("XPNR", *p) for p in args]
            ready = perf_counter()
            out = wide.twist(src, t) if route == "wide" else cp.asarray(np.stack(src))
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
        for t in (8, 16):
            gates(w, t)
        print("NoLoop passed")
        if args.profile:
            for t in (8, 16):
                profile(w, t)
    print("worker closed")

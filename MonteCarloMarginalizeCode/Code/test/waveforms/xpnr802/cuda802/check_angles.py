"""Dense and multibanded angle reconstruction on the signed XPNR grid."""

from time import perf_counter
from unittest.mock import patch
import argparse
import numpy as np
import cupy as cp
import device
from check_wide import points, wide, Worker, likelihood, modes, ls


def expand(packet, t):
    pos = 0
    groups = []
    edges = {48 * t, 128 * t}
    for l in (2, 3, 4):
        start = pos
        n, nk = map(int, packet[pos : pos + 2])
        ms = packet[pos + 2]
        pos += 7 + 4 * nk
        for k in range(4 if l == 4 else l - 1, l + 1):
            if l == k == 2:
                pos += 8 + 2 * n
            else:
                edges.update(
                    round(x * t / ms)
                    for x in packet[pos : pos + 2]
                    if 20 * ms < x < 2048 * ms
                )
            pos += 3 + 2 * n
        groups.extend([packet[start:pos]] * l)
    assert pos == packet.size
    return np.concatenate(groups), edges


def verify(control, worker, t):
    args = points(t)
    ref = control.prepare(args)
    packets = worker.prepare(args, verify=True)
    print("launch", t, *worker.stats)
    edges = []
    for old, new in zip(ref, packets):
        expanded, bounds = expand(new, t)
        np.testing.assert_array_equal(expanded.view(np.uint64), old.view(np.uint64))
        edges.append(bounds)
    print("packets", t, sum(x.nbytes for x in ref), sum(x.nbytes for x in packets))
    base = wide.twist(ref, t, both=True)
    stats = {}
    dense = wide.twist(packets, t, policy="shared", both=True, stats=stats)
    for a, b in zip(base, dense):
        assert bool(cp.all(a.view(cp.uint64) == b.view(cp.uint64)))
    print("identical", t, len(args), stats["tables"], stats["evaluated"])
    del base, a, b
    sparse = wide.twist(packets, t, policy="banded", both=True, stats=stats)
    print("nodes", t, stats["samples"], stats["evaluated"])
    assert stats["evaluated"] < stats["samples"]
    for a, b in zip(dense, sparse):
        diff = a - b
        norm = cp.linalg.norm(a, axis=-1)
        rel = cp.linalg.norm(diff, axis=-1) / norm
        edge = 0.0
        for i, bounds in enumerate(edges):
            bins = np.array(sorted(bounds))[:, None] + np.arange(-2, 3)
            bins = bins[(bins > 0) & (bins < 2048 * t)]
            idx = 2048 * t + np.r_[-bins, bins]
            edge = max(
                edge, float(cp.max(cp.linalg.norm(diff[i][:, idx], axis=-1) / norm[i]))
            )
        print("interpolation", t, float(rel.max()), edge)
        assert float(rel.max()) < 1e-3 and edge < 1e-3
    for i, p in enumerate(args):

        def candidate(packet, df, *, symmetric=False, verify=False):
            assert packet is packets[i] and df == 1 / t
            return sparse[int(symmetric)][i].copy()

        with patch.object(device, "twist", candidate):
            modes(p[:4], t, True, packet=packets[i])
            if i < 5:
                likelihood(p[:4], t, True, packet=packets[i])
    print("gate", t, "passed")


def profile(control, worker, t):
    args = points(t)
    routes = ["original", "shared", "banded"]
    for rep in range(4):
        for policy in routes:
            cp.cuda.get_current_stream().synchronize()
            start = perf_counter()
            packets = (control if policy == "original" else worker).prepare(args)
            ready = perf_counter()
            out = wide.twist(packets, t, policy=policy)
            cp.cuda.get_current_stream().synchronize()
            computed = perf_counter()
            host = cp.asnumpy(out)
            stop = perf_counter()
            assert host.shape == (32, 21, t * 4096) and np.isfinite(host).all()
            print(
                "timing",
                t,
                rep,
                policy,
                ready - start,
                computed - ready,
                stop - computed,
                stop - start,
            )
            del packets, out, host
        routes = routes[1:] + routes[:1]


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
    with Worker(shared=True) as control, Worker(compact=True) as worker:
        for t in (8, 16):
            verify(control, worker, t)
        print("NoLoop passed")
        if args.profile:
            for t in (8, 16):
                profile(control, worker, t)
    print("worker closed")

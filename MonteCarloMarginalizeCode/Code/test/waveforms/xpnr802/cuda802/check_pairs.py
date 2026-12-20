"""Compare separate and paired requests for two dense grid spacings."""

from time import perf_counter
import numpy as np
import cupy as cp
from check_wide import points, wide, Worker


def prepare(w, groups, paired):
    if paired:
        a = w.prepare(groups[0] + groups[1])
        return a[:16], a[16:]
    return [w.prepare(g) for g in groups]


def chunk(offset):
    return [points(t)[offset : offset + 16] for t in (8, 16)]


def check(w, groups):
    a = prepare(w, groups, False)
    b = prepare(w, groups, True)
    for grid, t in enumerate((8, 16)):
        assert len(a[grid]) == len(b[grid]) == 16
        for x, y in zip(a[grid], b[grid]):
            np.testing.assert_array_equal(x.view(np.uint64), y.view(np.uint64))
        x, y = [wide.twist(z[grid], t) for z in (a, b)]
        assert bool(cp.all(x.view(cp.uint64) == y.view(cp.uint64)))
        print("pair_exact", t, len(a[grid]))


def profile(w, groups):
    paths = [False, True]
    for rep in range(4):
        for paired in paths:
            cp.cuda.get_current_stream().synchronize()
            start = perf_counter()
            packets = prepare(w, groups, paired)
            ready = perf_counter()
            outputs = [wide.twist(p, t) for p, t in zip(packets, (8, 16))]
            cp.cuda.get_current_stream().synchronize()
            computed = perf_counter()
            host = [cp.asnumpy(x) for x in outputs]
            stop = perf_counter()
            assert all(np.isfinite(x).all() for x in host)
            print(
                "pair_time",
                rep,
                int(paired),
                ready - start,
                computed - ready,
                stop - computed,
                stop - start,
            )
            del host, outputs, packets
        paths.reverse()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    with Worker(paired=True) as w:
        for offset in (0, 16):
            check(w, chunk(offset))
        profile(w, chunk(0))
    print("worker closed")

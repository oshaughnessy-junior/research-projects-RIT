"""Single-binary, two-detector overlap experiment. No production dispatch."""

from time import perf_counter
from unittest.mock import patch
import cupy as cp
import numpy as np
import check_resident_lframe as c
from check_wide import Worker, points, wide, likelihood

reference = c.gp.compound_precompute_arrays


def standard(h, conj, data, weights, df):
    n = h.shape[-1]
    return [
        reference(
            h[None],
            conj[None],
            d,
            w,
            df,
            c.dt,
            n - 256,
            512,
            backend=cp,
            return_device=True,
        )
        for d, w in zip(data, weights)
    ]


def compact(h, conj, data, weights, df):
    """One common conditioned basis, independent Qs and exact weight grouping."""
    n = h.shape[-1]
    if (
        h.shape != (21, n)
        or conj.shape != h.shape
        or n not in (32768, 65536)
        or n * df != 4096
        or len(data) != 2
        or len(weights) != 2
    ):
        raise ValueError("unexpected fixture")
    d = cp.asarray(np.stack(data))
    w = np.stack(weights)
    if (
        w.shape != (2, n)
        or d.shape != w.shape
        or not np.isfinite(w).all()
        or np.any(w < 0)
        or not all(bool(cp.isfinite(a).all()) for a in (h, conj, d))
    ):
        raise ValueError("bad spectra")
    result = []
    for j in range(2):
        wt = cp.asarray(w[j])
        # Full-band inverse FFT. Read only the rolled 512 samples. The
        # alternating LAL sign is applied at the original time index.
        corr = cp.fft.ifft(2 * h.conj() * d[j] * wt, axis=-1)
        idx = cp.arange(-256, 256) % n
        q = corr[:, idx] * (1 - 2 * (idx & 1)) * (n * df)
        if j and np.array_equal(w[j], w[0]):
            _, u, v = result[0]
        else:
            active = cp.asarray(np.flatnonzero(w[j]))
            if active.size == 0:
                raise ValueError("empty fixture band")
            x = h[:, active]
            rhs = (x * wt[active]).T
            u = (2 * df * (x.conj() @ rhs))[None, None]
            v = (2 * df * (conj[:, active].conj() @ rhs))[None, None]
        result.append((q[None], u, v))
    return result


def compare(args, t, tag):
    a = standard(*args)
    b = compact(*args)
    for i, (old, new) in enumerate(zip(a, b)):
        err = []
        for x, y in zip(old, new):
            assert x.shape == y.shape
            err.append(float(cp.linalg.norm(x - y) / cp.linalg.norm(x)))
        print("overlap", t, tag, i, *err)
        assert np.isfinite(err).all() and max(err) < 1e-11


def run(w, t):
    original = c.likelihood
    samples = []

    def candidate(h, conj, d, distance, xp):
        if xp is np:
            return original(h, conj, d, distance, xp)
        assert xp is cp
        args = (0.4 * h, 0.4 * conj, [d[k] for k in c.detectors], [c.w, c.w], c.df)
        compare(args, t, "equal")
        changed = c.w.copy()
        changed[::3] *= 0.75
        compare((*args[:3], [c.w, changed], c.df), t, "different")
        banks = compact(*args)
        with patch.object(c.gp, "compound_precompute_arrays", side_effect=banks) as fn:
            result = original(h, conj, d, distance, xp)
            assert fn.call_count == 2
        if not samples:
            samples.append(args)
        return result

    args = points(t)[:5]
    packets = w.prepare(args)
    modes = wide.twist(packets, t)
    with patch.object(c, "likelihood", candidate):
        for i, p in enumerate(args):

            def provide(packet, df, *, verify):
                assert packet is packets[i] and df == 1 / t
                return modes[i].copy()

            with patch("device.twist", provide):
                likelihood(p[:4], t, True, packet=packets[i])
    return samples[0]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    with Worker(shared=True) as w:
        samples = {t: run(w, t) for t in (8, 16)}
    print("NoLoop passed")
    for t, args in samples.items():
        for tag, weights in [
            ("equal", args[3]),
            ("different", [args[3][0], args[3][1] * 0.75]),
        ]:
            controls = (*args[:3], weights, args[4])
            compare(controls, t, tag)
            routes = [standard, compact]
            for rep in range(6):
                for fn in routes:
                    cp.cuda.get_current_stream().synchronize()
                    start = perf_counter()
                    result = fn(*controls)
                    cp.cuda.get_current_stream().synchronize()
                    print(
                        "overlap_time", t, tag, rep, fn.__name__, perf_counter() - start
                    )
                    del result
                routes.reverse()

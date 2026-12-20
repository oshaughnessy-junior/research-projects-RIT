"""GPU conditioning and paired-detector precompute for dense IPC XPNR."""

import argparse
from time import perf_counter as clock
from unittest.mock import patch
import lal
import numpy as np
import cupy as cp
from check_ipc import c, ls, wide, points, Worker, device, modes, precompute


def params(p):
    a, b, u, v, dist, phase, inc, f0, ref, df, _ = p
    if f0 != 20 or ref != 20 or df not in (0.125, 0.0625):
        raise ValueError("requires first bin at reference")
    P = c.lsu.ChooseWaveformParams()
    P.m1, P.m2 = a * lal.MSUN_SI, b * lal.MSUN_SI
    P.s1x, P.s1y, P.s1z = u
    P.s2x, P.s2y, P.s2z = v
    P.deltaF, P.deltaT = df, c.dt
    P.phiref, P.incl, P.dist = phase, inc, dist
    P.fmin, P.fref, P.approx = 25.0, ref, ls.IMRPhenomXPNR
    return P


def bounds(args, n):
    cuts = []
    nt = max(int(0.01 * n), int(1 / (25 * c.dt)))
    for p in args:
        P = params(p)
        spin = ls.SimInspiralFinalBlackHoleSpinBound(P.s1z, P.s2z)
        bound = ls.SimInspiralMergeTimeBound(
            P.m1, P.m2
        ) + ls.SimInspiralRingdownTimeBound(P.m1 + P.m2, spin)
        cuts.append(min(n - nt, int(n * 0.9) + int((bound + 3 / 25) / c.dt)))
    return cp.asarray(cuts), nt


def geometry(args, opening):
    rotations = []
    for p, beta in zip(args, opening, strict=True):
        P = params(p)
        a, b, g = c.lsu.extract_JL_angles(P, return_inverse=True, opening_angle=beta)
        rotations.append(
            [
                [
                    (
                        lal.WignerDMatrix(l, m, k, -g - np.pi / 2, -b, -a)
                        if l == ll
                        else 0j
                    )
                    for ll, k in device.LMS
                ]
                for l, m in device.LMS
            ]
        )
    return cp.asarray(rotations)


def condition(arr, cuts, nt, t):
    n = t * 4096
    bins = cp.arange(n)
    rise = cp.clip((cp.abs(bins - n // 2) / t / 25 - 0.8) / (1 - 0.8), 0.0, 1.0)
    # Keeping the packed order adds (-1)^j in time. The roll offsets
    # this modulation by a constant sign, removed in the taper.
    roll = int(n * (1 - 0.9))
    y = cp.fft.ifft(arr * (0.5 - 0.5 * cp.cos(cp.pi * rise)), axis=-1)
    stop = cp.clip(cuts[:, None] + nt - 1 - bins, 0, nt)
    window = 0.5 - 0.5 * cp.cos(cp.pi * stop / nt)
    window[:, :nt] = 0.5 - 0.5 * cp.cos(cp.pi * bins[:nt] / nt)
    y = cp.roll(y, -roll, axis=-1)
    y *= ((-1) ** roll * window)[:, None, :]
    return cp.fft.fft(y, axis=-1)


def plan(fixture, t):
    data, w = fixture
    n = 4096 * t
    if (
        w.shape != (n,)
        or np.shape(data) != (2, n)
        or np.any(w < 0)
        or not np.isfinite(w).all()
        or not np.isfinite(data).all()
    ):
        raise ValueError("expected two detectors and a common PSD")
    active = cp.asarray(np.flatnonzero(w))
    return (
        cp.asarray(np.asarray(data) * w * 2),
        cp.asarray(w),
        active,
        cp.arange(-256, 256) % n,
    )


def products(a, b):
    # The strided batched GEMM regressed for the skinny 21-mode matrices
    # on Ampere. Keep FFTs batched and submit one GEMM per binary.
    return cp.stack([x @ y for x, y in zip(a, b, strict=True)])


def reduce_banks(h, plan, t):
    d, w, active, idx = plan
    n = h.shape[-1]
    x = h * 0.4
    band = x[:, :, active]
    right = (band * w[active]).swapaxes(-1, -2)
    u = (2 / t) * (products(band.conj(), right))
    # FT(conj h) is the conjugate of the opposite signed bin.
    v = (2 / t) * (products(x[:, :, (-active) % n], right))
    banks = []
    xc = x.conj()
    for det in d:
        q = cp.fft.ifft(xc * det, axis=-1)[:, :, idx] * (1 - 2 * (idx & 1)) * (n / t)
        banks.extend([q[:, None], u[:, None, None], v[:, None, None]])
    return banks


def batch(args, arr, t, fixture, cache, width=4):
    cuts, nt = bounds(args, t * 4096)
    grid = plan(fixture, t)
    result = []
    for i in range(0, len(args), width):
        sl = slice(i, i + width)
        h = condition(arr[sl], cuts[sl], nt, t)
        # Queue the FFTs before the CPU opening-angle calculation.
        rot = geometry(args[sl], openings(args[sl], cache))
        result.append(reduce_banks(products(rot, h), grid, t))
    return [cp.concatenate(v) for v in zip(*result)]


def openings(args, cache):
    values = []
    for p in args:
        key = device.parameters(*p).tobytes()
        if key not in cache:
            P = params(p)
            opts = lal.CreateDict()
            ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
            ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
            ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(opts, 1)
            cache[key] = c.lsu._xpnr_reference_opening_angle(P, opts, 20.0, 2048.0)
        values.append(cache[key])
    return values


def error(x, y):
    return np.linalg.norm(x - y) / np.linalg.norm(y)


def gates(w, t):
    args = points(t)
    op = cp.empty(len(args))
    packets = w.prepare(args)
    with np.testing.assert_raises_regex(ValueError, "seed grid mismatch"):
        wide.twist(packets, 24 - t, policy="shared", worker=w)
    arr, sym = wide.twist(packets, t, both=True, policy="shared", worker=w, opening=op)
    cache = {}
    beta = openings(args, cache)
    assert len(cache) == 32 and openings(args[::-1], cache) == beta[::-1]
    print("angle", t, len(cache), max(abs(op.get() - beta)))
    cuts, nt = bounds(args[:5], t * 4096)
    h = products(geometry(args[:5], beta[:5]), condition(arr[:5], cuts, nt, t))
    hc = h[:, :, (-cp.arange(t * 4096)) % (t * 4096)].conj()
    sample = []
    original = c.likelihood
    reference = c.gp.compound_precompute_arrays

    def capture(x, y, d, distance, xp):
        if xp is np:
            if not cpu:
                cpu.extend((x, y))
            return original(x, y, d, distance, xp)
        fixture = ([d[k] for k in c.detectors], c.w.copy())
        if not sample:
            sample.append(fixture)
        banks = reduce_banks(h, plan(fixture, t), t)
        pairs = []
        for j, det in enumerate(c.detectors):
            bank = [z[i] for z in banks[3 * j : 3 * j + 3]]
            expected = reference(
                0.4 * cpu[0][None],
                0.4 * cpu[1][None],
                d[det],
                c.w,
                c.df,
                c.dt,
                t * 4096 - 256,
                512,
                backend=np,
                return_device=True,
            )
            err = [error(x.get(), y) for x, y in zip(bank, expected)]
            print("quv", t, i, j, *err)
            assert np.isfinite(err).all() and max(err) < 1e-3
            pairs.append(bank)
        with patch.object(
            c.gp, "compound_precompute_arrays", side_effect=pairs
        ) as hook:
            result = original(x, y, d, distance, xp)
            assert hook.call_count == 2
        return result

    for i, p in enumerate(args):

        def provide(packet, df, *, symmetric=False, verify=False):
            assert packet is packets[i] and df == 1 / t
            return (sym if symmetric else arr)[i].copy()

        with patch.object(device, "twist", provide):
            modes(p[:4], t, True, packet=packets[i])
        if i < 5:
            cpu = []

            def conditioned(P, model, *, xp):
                assert model == "XPNR" and xp is cp
                return h[i], hc[i], -(4096 * t - int(4096 * t * (1 - 0.9))) * c.dt

            with patch.object(c, "conditioned_modes", conditioned), patch.object(
                c, "likelihood", capture
            ):
                assert c.check(p[:4], t, "XPNR", native=True)
            print("path", c.nl.__name__, t, i)
    del sym
    old = precompute(args, arr, t, sample[0])
    for width in (4, 7, 8):
        new = batch(args, arr, t, sample[0], {} if width == 4 else cache, width)
        diffs = [
            float(
                cp.max(
                    cp.linalg.norm((x - y).reshape(32, -1), axis=1)
                    / cp.linalg.norm(y.reshape(32, -1), axis=1)
                )
            )
            for x, y in zip(new, old)
        ]
        print("serial", t, width, *diffs)
        assert np.isfinite(diffs).all() and max(diffs) < 1e-10
    print("gate", t, "passed")
    return sample[0], cache


def profile(w, t, fixture, cache):
    args = points(t)
    routes = ["serial", "miss", "hit"]
    for rep in range(4):
        for route in routes:
            cp.cuda.get_current_stream().synchronize()
            start = clock()
            packets = w.prepare(args)
            ready = clock()
            arr = wide.twist(packets, t, policy="shared", worker=w)
            cp.cuda.get_current_stream().synchronize()
            rotated = clock()
            if route == "serial":
                banks = precompute(args, arr, t, fixture)
            else:
                banks = batch(args, arr, t, fixture, cache if route == "hit" else {})
            cp.cuda.get_current_stream().synchronize()
            reduced = clock()
            result = [x.get() for x in banks]
            stop = clock()
            assert all(np.isfinite(x).all() for x in result)
            print(
                "timing",
                t,
                rep,
                route,
                ready - start,
                rotated - ready,
                reduced - rotated,
                stop - reduced,
                stop - start,
                sum(x.nbytes for x in result),
            )
            del arr, banks, result
        routes = routes[1:] + routes[:1]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", action="store_true")
    opts = parser.parse_args()
    print(
        "gpu",
        cp.cuda.runtime.getDeviceProperties(0)["name"],
        ls.__version__,
        cp.__version__,
    )
    with Worker(resident=True) as w:
        fixtures = {t: gates(w, t) for t in (8, 16)}
        print("NoLoop passed")
        if opts.profile:
            for t in (8, 16):
                profile(w, t, *fixtures[t])
    print("worker closed")

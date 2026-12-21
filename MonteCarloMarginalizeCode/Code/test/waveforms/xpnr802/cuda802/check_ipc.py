"""CIT development test. Keep five seed arrays and the 22 phase on device."""

import argparse
from time import perf_counter as clock
from unittest.mock import patch
import cupy as cp
import numpy as np
import lal
import check_resident_lframe as c
from check_overlap import compact
from check_wide import points, Worker, wide, ls, device, modes, likelihood, bridge


def rotate(worker, args, t, both=False):
    packets = worker.prepare(args)
    out = wide.twist(
        packets,
        t,
        both=both,
        policy="shared",
        worker=worker if worker.resident else None,
    )
    return packets, out


def gates(host, ipc, t):
    args = points(t)
    old, before = rotate(host, args, t, True)
    packets, after = rotate(ipc, args, t, True)
    for a, b in zip(before, after):
        assert bool(cp.all(a.view(cp.uint64) == b.view(cp.uint64)))
    print(
        "exact",
        t,
        len(args),
        sum(p.nbytes for p in old),
        sum(p.nbytes for p in packets),
    )
    del before, old, a, b
    original = c.likelihood
    reference = c.gp.compound_precompute_arrays
    sample = []

    def checked(h, conj, d, distance, xp):
        if xp is np:
            return original(h, conj, d, distance, xp)
        assert xp is cp
        data = [d[k] for k in c.detectors]
        banks = compact(0.4 * h, 0.4 * conj, data, [c.w, c.w], c.df)
        for j, bank in enumerate(banks):
            expected = reference(
                0.4 * cpu[0][None],
                0.4 * cpu[1][None],
                data[j],
                c.w,
                c.df,
                c.dt,
                t * 4096 - 256,
                512,
                backend=np,
                return_device=True,
            )
            err = [
                np.linalg.norm(cp.asnumpy(x) - y) / np.linalg.norm(y)
                for x, y in zip(bank, expected)
            ]
            print("quv", t, i, j, *err)
            assert np.isfinite(err).all() and max(err) < 1e-3
        if not sample:
            sample.append((data, c.w.copy()))
        with patch.object(c.gp, "compound_precompute_arrays", side_effect=banks) as fn:
            result = original(h, conj, d, distance, xp)
            assert fn.call_count == 2
        return result

    def capture(h, conj, d, distance, xp):
        if xp is np and not cpu:
            cpu.extend((h, conj))
        return checked(h, conj, d, distance, xp)

    for i, p in enumerate(args):
        cpu = []

        def provide(packet, df, *, symmetric=False, verify=False):
            assert packet is packets[i] and df == 1 / t
            return after[int(symmetric)][i].copy()

        with patch.object(device, "twist", provide):
            modes(p[:4], t, True, packet=packets[i])
            if i < 5:
                with patch.object(c, "likelihood", capture):
                    likelihood(p[:4], t, True, packet=packets[i])
    print("gate", t, "passed")
    return sample[0]


def precompute(args, arr, t, fixture):
    data, w = fixture
    banks = []
    for i, p in enumerate(args):
        a, b, u, v, dist, phase, inc, _, ref, df, _ = p
        P = c.lsu.ChooseWaveformParams()
        P.m1, P.m2 = a * lal.MSUN_SI, b * lal.MSUN_SI
        P.s1x, P.s1y, P.s1z = u
        P.s2x, P.s2y, P.s2z = v
        P.deltaF, P.deltaT = df, c.dt
        P.phiref, P.incl, P.dist = phase, inc, dist
        P.fmin, P.fref, P.approx = 25.0, ref, ls.IMRPhenomXPNR

        def supply(model, *values, xp):
            assert xp is cp and model == "XPNR"
            return arr[i]

        with patch.object(bridge, "lal_modes", supply):
            h, conj, _ = c.conditioned_modes(P, "XPNR", xp=cp)
        banks.append(compact(0.4 * h, 0.4 * conj, data, [w, w], 1 / t))
    return [
        cp.stack([bank[j][k] for bank in banks]) for j in range(2) for k in range(3)
    ]


def profile(host, ipc, t, fixture):
    args = points(t)
    routes = [host, ipc]
    for rep in range(4):
        prior = None
        for worker in routes:
            cp.cuda.get_current_stream().synchronize()
            start = clock()
            packets = worker.prepare(args)
            ready = clock()
            arr = wide.twist(
                packets, t, policy="shared", worker=worker if worker.resident else None
            )
            cp.cuda.get_current_stream().synchronize()
            rotated = clock()
            banks = precompute(args, arr, t, fixture)
            cp.cuda.get_current_stream().synchronize()
            reduced = clock()
            result = [cp.asnumpy(x) for x in banks]
            stop = clock()
            assert all(np.isfinite(x).all() for x in result)
            if prior is not None:
                for x, y in zip(result, prior):
                    np.testing.assert_array_equal(x, y)
            prior = result
            print(
                "timing",
                t,
                rep,
                "ipc" if worker.resident else "host",
                ready - start,
                rotated - ready,
                reduced - rotated,
                stop - reduced,
                stop - start,
                sum(x.nbytes for x in result),
            )
            del arr, banks, packets
        routes.reverse()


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
    with Worker(compact=True) as host, Worker(resident=True) as ipc:
        fixtures = {t: gates(host, ipc, t) for t in (8, 16)}
        print("NoLoop passed")
        if opts.profile:
            for t in (8, 16):
                profile(host, ipc, t, fixtures[t])
    print("worker closed")

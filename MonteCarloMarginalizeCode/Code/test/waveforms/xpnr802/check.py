"""Independent dense LAL signed-mode and conditioned likelihood gates."""

import os
from unittest.mock import patch
import numpy as np
import cupy as cp
import lal
import lalsimulation as ls
import device
from benchmark_native_resident import points, dist
from RIFT.likelihood import lal_precessing_modes as bridge

cases = list(zip(*points()))[:3] + [
    (35.0, 19.0, [0.15, -0.27, 0.35], [0.09, 0.11, -0.03]),
    (42.0, 14.0, [-0.22, 0.31, -0.12], [0.07, -0.11, 0.23]),
]


def modes(p, t, cuda_evolution, *, packet=None):
    a, b, u, v = p
    mid = t * 2048
    if packet is None:
        packet = device.prepare(
            *p,
            dist,
            0.2,
            0.3,
            20.0,
            20.0,
            1 / t,
            mid + 1,
            cuda_evolution=cuda_evolution
        )
    idx = np.arange(20 * t, 800 * t)
    cols = mid + np.r_[-idx, idx]

    def pair(sym):
        result = cp.asnumpy(device.twist(packet, 1 / t, symmetric=sym, verify=True))
        opts = lal.CreateDict()
        ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
        ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
        ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(
            opts, int(not sym)
        )
        obj = ls.SimInspiralChooseFDModes(
            a * lal.MSUN_SI,
            b * lal.MSUN_SI,
            *u,
            *v,
            1 / t,
            20.0,
            2048.0,
            20.0,
            0.2,
            dist,
            0.3,
            opts,
            ls.IMRPhenomXPNR
        )
        ref = np.stack(
            [
                ls.SphHarmFrequencySeriesGetMode(obj, *lm).data.data[:-1]
                for lm in device.LMS
            ]
        )
        return np.stack([result[:, cols], ref[:, cols]])

    full = pair(False)
    sym = pair(True)
    for name, (x, y) in [("full", full), ("sym", sym), ("anti", (full - sym)[:, :5])]:
        e = np.linalg.norm(x - y, axis=1) / np.linalg.norm(y, axis=1)
        print(
            "mode",
            t,
            a,
            name,
            e.max(),
            np.argmax(e),
            np.linalg.norm(x - y) / np.linalg.norm(y),
        )
        if e.max() >= 0.001:
            print("channels", e)
        assert np.isfinite(e).all() and e.max() < 1e-3


def likelihood(p, t, cuda_evolution, *, packet=None):
    import check_resident_lframe as c

    if c.fl.cupy is not cp or c.fl.distMpcRef != 1000:
        raise RuntimeError("expected CuPy NoLoop")

    def generate(model, *args, xp):
        assert model == "XPNR" and xp is cp
        if packet is not None:
            expected = device.parameters(
                *p, dist, 0.2, 0.3, 20.0, 20.0, 1 / t, 2048 * t + 1
            )
            np.testing.assert_allclose(
                device.parameters(*args), expected, rtol=2e-15, atol=0
            )
            return device.twist(packet, 1 / t, verify=True)
        return device.twist(
            device.prepare(*args, cuda_evolution=cuda_evolution), 1 / t, verify=True
        )

    # Only replace the candidate generator. CPU std_and_conj_hlmoff still
    # calls the untouched LAL dispatcher. Use native tolerances only with GPU evolution.
    with patch.object(bridge, "lal_modes", side_effect=generate) as hook:
        assert c.check(p, t, "XPNR", native=cuda_evolution)
        assert hook.call_count == 1
    print("path", c.nl.__name__, t, p[0])


def profile(cuda_evolution):
    from time import perf_counter

    # Every output crosses back to host, even if the next stage could use it
    # on device. Separate setup (including process and IPC) from GPU work.
    for t in [8, 16]:
        for rep in range(4):
            for i, p in enumerate(cases):
                args = (*p, dist, 0.2, 0.3, 20.0, 20.0, 1 / t, t * 2048 + 1)
                for native in [True, False] if (i + rep) % 2 else [False, True]:
                    cp.cuda.get_current_stream().synchronize()
                    start = perf_counter()
                    if native:
                        packet = device.prepare(*args, cuda_evolution=cuda_evolution)
                        ready = perf_counter()
                        arr = device.twist(packet, 1 / t)
                    else:
                        host = bridge.lal_modes("XPNR", *args)
                        ready = perf_counter()
                        arr = cp.asarray(host)
                    cp.cuda.get_current_stream().synchronize()
                    computed = perf_counter()
                    result = cp.asnumpy(arr)
                    stop = perf_counter()
                    assert np.isfinite(result).all()
                    print(
                        "time",
                        t,
                        rep,
                        i,
                        "split" if native else "lal",
                        ready - start,
                        computed - ready,
                        stop - computed,
                        stop - start,
                    )
                    del arr, result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    print(
        "gpu",
        cp.cuda.runtime.getDeviceProperties(0)["name"],
        ls.__version__,
        cp.__version__,
    )
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--cuda-evolution", action="store_true")
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    print("evolution", "CUDA" if args.cuda_evolution else "LAL")
    if "RIFT_CHECK_XPNR_SEEDS" in os.environ:
        raise RuntimeError("seed comparison is enabled internally only for mode checks")
    with patch.dict(
        os.environ, {"RIFT_CHECK_XPNR_SEEDS": "1"} if args.cuda_evolution else {}
    ):
        for t in [8, 16]:
            for p in cases:
                modes(p, t, args.cuda_evolution)
    print("signed modes passed")
    for t in [8, 16]:
        for p in cases:
            likelihood(p, t, args.cuda_evolution)
    print("NoLoop passed")
    if args.profile:
        profile(args.cuda_evolution)

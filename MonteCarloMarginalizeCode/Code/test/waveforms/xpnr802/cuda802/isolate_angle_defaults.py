"""Hold the LAL default injection fixed while changing template thresholds."""

from unittest.mock import patch
import numpy as np
import cupy as cp
import check_resident_lframe as c
from check_wide import points, Worker, wide, ls, bridge, device


def isolate():
    t = 16
    p = points(t)[1]
    assert p[:2] == (40.0, 20.0) and ls.__version__ == "7.0.1"
    with Worker(compact=True) as worker:
        packets = worker.prepare([p])

    def candidate(policy):
        def provide(model, *args, xp):
            assert model == "XPNR" and xp is cp
            np.testing.assert_allclose(
                device.parameters(*args), device.parameters(*p), rtol=2e-15, atol=0
            )
            return wide.twist(packets, t, policy=policy)[0]

        return provide

    def compare(P, opts, H, C, reference, model, *, native):
        assert native and model == "XPNR"
        n = 4096 * t
        c.df = 1 / t
        freq = np.abs((np.arange(n) - n // 2) * c.df)
        mask = (freq >= 25) & (freq < 800)
        c.w = np.zeros(n)
        c.w[mask] = [1 / ls.SimNoisePSDaLIGOZeroDetHighPower(f) for f in freq[mask]]

        def bank(options):
            pair = c.lsu.std_and_conj_hlmoff(
                P,
                4,
                fd_L_frame=True,
                fd_standoff_factor=0.8,
                extra_waveform_args=options,
            )
            return tuple(np.stack([b[k].data.data for k in device.LMS]) for b in pair)

        source = bank({})
        data, distance = c.inject(source[0])
        base = c.likelihood(*source, data, distance, np)

        def report(label, x, y):
            err = [float(np.max(np.abs(a - b))) for a, b in zip(x, y)]
            assert np.isfinite(err).all()
            print("isolate", label, *err)

        for key in opts:
            report(key, base, c.likelihood(*bank({key: 0.0}), data, distance, np))
        dense = c.likelihood(*bank(opts), data, distance, np)
        report("both_zero", base, dense)
        with patch.object(bridge, "lal_modes", side_effect=candidate("shared")):
            h, b, _ = c.conditioned_modes(P, model, xp=cp)
        shared = c.likelihood(h, b, data, distance, cp)
        banded = c.likelihood(H, C, data, distance, cp)
        report("shared", base, shared)
        report("banded", base, banded)
        report("banded_vs_shared", shared, banded)
        report("banded_vs_dense_lal", dense, banded)
        print("isolate_path", c.nl.__name__)
        return True

    with patch.object(c, "compare", side_effect=compare) as hook, patch.object(
        bridge, "lal_modes", side_effect=candidate("banded")
    ):
        assert c.check(p[:4], t, "XPNR", native=True)
        assert hook.call_count == 1


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    isolate()

"""Independent diagnostic against default LAL multibanding on the five anchors."""

from unittest.mock import patch
import lal
import numpy as np
import cupy as cp
import check_resident_lframe as c
from check_wide import points, Worker, wide, ls, bridge, device


def diagnostic(p, t, result):
    a, b, u, v, dist, phase, inc, fmin, fref, df, n = p
    opts = lal.CreateDict()
    ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(opts, 1)
    obj = ls.SimInspiralChooseFDModes(
        a * lal.MSUN_SI,
        b * lal.MSUN_SI,
        *u,
        *v,
        df,
        fmin,
        2048.0,
        fref,
        phase,
        dist,
        inc,
        opts,
        ls.IMRPhenomXPNR
    )
    idx = np.arange(20 * t, 800 * t)
    cols = n - 1 + np.r_[-idx, idx]
    ref = np.stack(
        [
            ls.SphHarmFrequencySeriesGetMode(obj, *lm).data.data[cols]
            for lm in device.LMS
        ]
    )
    err = np.linalg.norm(cp.asnumpy(result)[:, cols] - ref, axis=1) / np.linalg.norm(
        ref, axis=1
    )
    assert np.isfinite(err).all()
    print("default_mode", t, a, err.max(), err.argmax())
    original = c.lsu.std_and_conj_hlmoff

    def defaults(*args, **kwargs):
        values = dict(kwargs["extra_waveform_args"])
        for name in ("PhenomXHMThresholdMband", "PhenomXPHMThresholdMband"):
            assert values.pop(name) == 0.0
        return original(*args, **dict(kwargs, extra_waveform_args=values))

    def provide(model, *args, xp):
        assert model == "XPNR" and xp is cp
        np.testing.assert_allclose(
            device.parameters(*args), device.parameters(*p), rtol=2e-15, atol=0
        )
        return result.copy()

    with patch.object(c.lsu, "std_and_conj_hlmoff", defaults), patch.object(
        bridge, "lal_modes", side_effect=provide
    ) as hook:
        passed = c.check(p[:4], t, "XPNR", native=True)
        assert hook.call_count == 1
    print("default_check", t, a, c.nl.__name__, int(passed), int(err.max() < 1e-3))
    return passed and err.max() < 1e-3


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    opts = lal.CreateDict()
    print(
        "defaults",
        ls.__version__,
        ls.SimInspiralWaveformParamsLookupPhenomXHMThresholdMband(opts),
        ls.SimInspiralWaveformParamsLookupPhenomXPHMThresholdMband(opts),
    )
    results = []
    with Worker(compact=True) as worker:
        for t in (8, 16):
            args = points(t)[:5]
            out = wide.twist(worker.prepare(args), t, policy="banded")
            for i, p in enumerate(args):
                results.append(diagnostic(p, t, out[i]))
    print("default_passes", sum(results), len(results))
    if not all(results):
        raise SystemExit(1)

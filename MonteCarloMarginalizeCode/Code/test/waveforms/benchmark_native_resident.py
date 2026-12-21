"""4096 Hz waveform controls. Use one process per backend and duration."""

import argparse
import time
from unittest.mock import patch

import lal
import lalsimulation as ls
import numpy as np

clock = time.perf_counter
modes = [(2, 1), (2, 2), (3, 2), (3, 3), (4, 4)]
lms = [(l, m) for l in range(2, 5) for m in range(-l, l + 1)]
dist = 400e6 * lal.PC_SI


def points():
    rng = np.random.default_rng(901)
    p = [
        (30.0, 20.0, [0.4, 0.1, 0.2], [0.0, 0.1, -0.1]),
        (40.0, 20.0, [0.2, 0.0, 0.3], [0.0, 0.05, -0.2]),
        (48.0, 12.0, [0.35, -0.12, -0.3], [0.1, 0.2, 0.4]),
    ]
    return tuple(
        map(
            np.array,
            zip(
                *[
                    (m + (rng.uniform(-1, 1) if i >= 3 else 0), n, c, b)
                    for i in range(12)
                    for m, n, c, b in [p[i % 3]]
                ]
            ),
        )
    )


def reference(kind, prec, args):
    a, b, c, d = args
    opts = lal.CreateDict()
    ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
    ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
    if prec:
        ls.SimInspiralWaveformParamsInsertPhenomXPrecVersion(opts, prec)
    if kind == "xp":
        hp, hc = ls.SimInspiralChooseFDWaveform(
            a * lal.MSUN_SI,
            b * lal.MSUN_SI,
            *c,
            *d,
            dist,
            0.3,
            0.2,
            0.0,
            0.0,
            0.0,
            df,
            20.0,
            2048.0,
            20.0,
            opts,
            ls.IMRPhenomXP,
        )
        return np.stack([x.data.data[band] for x in (hp, hc)])
    aligned = kind == "xhm"
    spins = [0.0, 0.0, c[2], 0.0, 0.0, d[2]] if aligned else [*c, *d]
    obj = ls.SimInspiralChooseFDModes(
        a * lal.MSUN_SI,
        b * lal.MSUN_SI,
        *spins,
        df,
        20.0,
        2048.0,
        20.0,
        0.0 if aligned else 0.2,
        dist,
        0.3,
        opts,
        ls.IMRPhenomXHM if aligned else ls.IMRPhenomXPHM,
    )

    def get(l, m):
        x = ls.SphHarmFrequencySeriesGetMode(obj, l, m).data.data
        assert len(x) == 2 * mid + 1
        return x

    if aligned:
        return np.stack([get(l, -m)[mid + bins] for l, m in modes])
    return np.stack([get(l, m)[mid + np.r_[-bins[::-1], bins]] for l, m in lms])


def gate(kind, prec, out):
    t = clock()
    ref = np.stack([reference(kind, prec, p) for p in zip(*args)])
    assert out.shape == ref.shape and np.isfinite(out).all() and np.isfinite(ref).all()
    rel = np.linalg.norm(out - ref, axis=-1) / np.linalg.norm(ref, axis=-1)
    total = np.linalg.norm(out - ref, axis=(1, 2)) / np.linalg.norm(ref, axis=(1, 2))
    print(
        "gate",
        kind,
        prec,
        clock() - t,
        total.max(),
        rel.max(),
        np.unravel_index(rel.argmax(), rel.shape),
        *rel.max(0),
    )
    return rel.max() < 1e-3


def ripple(kind):
    import jax
    import jax.numpy as jnp
    from RIFT.likelihood.jax_ile import ripple_modes as rm
    from ripplegw.waveforms.cbc.IMRPhenomX.IMRPhenomXP import gen_IMRPhenomXP_hphc

    assert jax.default_backend() == "gpu" and jax.config.x64_enabled
    print("backend", jax.devices()[0].device_kind, jax.__version__)
    f = jnp.asarray(bins * df)
    adapter = rm.RippleXPHMModes(
        (np.arange(2 * mid) - mid) * df, 20.0, 800.0 - df, 20.0, dist_mpc=400.0
    )

    def xp(a, b, c, d):
        eta = a * b / (a + b) ** 2
        theta = jnp.array([(a + b) * eta**0.6, eta, *c, *d, 400.0, 0.0, 0.2, 0.3])
        return jnp.stack(gen_IMRPhenomXP_hphc(f, theta, 20.0))

    def aligned(a, b, c, d):
        w = adapter._pwf22(a, b, c[2], d[2], 20.0)
        h = adapter._gethlm(f * adapter._msec(a, b), w, phi0=0.0, ell_mm_pairs=modes)
        return (
            jnp.stack([(-1) ** l * h[l, m] for l, m in modes])
            * (a + b) ** 2
            * adapter._MRSUN
            * adapter._MTSUN
            / (400.0 * adapter._MPC)
        )

    def twist(a, b, c, d, seeds):
        # Defer the view rotation to the detector response.
        with patch.object(
            adapter._X, "apply_polarization_rotation", lambda z, hp, hc: (hp, hc)
        ):
            hp, hn = adapter.twist_seeds(f, a, b, c, d, seeds)
        return jnp.concatenate([hn[:, ::-1], hp], axis=1)

    if kind == "xphm":
        gen = jax.jit(jax.vmap(lambda *p: adapter.coprecessing_seeds(f, *p)))
        rotate = jax.jit(jax.vmap(twist))
    else:
        gen = jax.jit(jax.vmap(xp if kind == "xp" else aligned))

    def run():
        t = clock()
        inputs = jax.device_put(args)
        h = jax.block_until_ready(gen(*inputs))
        t1 = clock()
        if kind == "xphm":
            h = jax.block_until_ready(rotate(*inputs, h))
        t2 = clock()
        y = np.asarray(h)
        return y, [t1 - t, t2 - t1, clock() - t2, clock() - t]

    return run, dict(xp=222, xhm=0, xphm=223)[kind]


def main():
    global df, mid, bins, band, args
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["native", "ripple"])
    parser.add_argument("seconds", type=int, choices=[8, 16])
    parser.add_argument("kinds", nargs="+", choices=["xp", "xhm", "xphm"])
    opt = parser.parse_args()
    if not __debug__:
        raise RuntimeError("assertions required")
    df = 1 / opt.seconds
    mid = 2048 * opt.seconds
    band = slice(20 * opt.seconds, 800 * opt.seconds)
    bins = np.arange(band.start, band.stop)
    args = points()
    failed = []
    for kind in opt.kinds:
        print("start", opt.backend, opt.seconds, kind)
        run, prec = (ripple if opt.backend == "ripple" else native)(kind)
        out, t = run()
        print("cold", kind, *t)
        if not gate(kind, prec, out):
            failed.append(kind)
            continue
        for i in range(7):
            y, t = run()
            assert np.allclose(out, y, atol=1e-34, rtol=1e-10)
            print("warm", kind, i, *t)
    if failed:
        raise RuntimeError(f"failed {failed}")


def native(kind):
    import cupy as cp
    from RIFT.likelihood import (
        gpu_waveform_xphm as X,
        gpu_waveform_xhm as HM,
        gpu_waveform_xphm_hm as full,
    )

    print("backend", cp.cuda.runtime.getDeviceProperties(0)["name"], cp.__version__)
    a, b, c, d = args
    grid = (20.0, 20.0, df, band.stop)

    def sync():
        cp.cuda.get_current_stream().synchronize()
        return clock()

    def run():
        t = sync()
        if kind == "xp":
            h = cp.stack(
                X.imrphenomxp_nnlo_polarizations(
                    a, b, c, d, dist, 0.3, 0.2, *grid, f_max=2048.0, xp=cp
                ),
                axis=1,
            )[:, :, band]
        elif kind == "xhm":
            h = HM.imrphenomxhm_modes(
                a,
                b,
                c[:, 2],
                d[:, 2],
                dist,
                0.0,
                *grid,
                f_max=2048.0,
                modes=modes,
                xp=cp,
                two_sided=False,
            )[:, :, band]
        else:
            seeds = full.seeds_nnlo(
                a, b, c, d, dist, 0.2, *grid, f_max=2048.0, inclination=0.3, xp=cp
            )
        t1 = sync()
        if kind == "xphm":
            h0, mf, w, p = seeds
            hp, hn = full.twist_nnlo(
                h0[:, :, band], mf[:, band], w, p, xp=cp, two_sided=False
            )
            h = cp.concatenate([hn[:, :, ::-1], hp], axis=2)
        t2 = sync()
        y = cp.asnumpy(h)
        return y, [t1 - t, t2 - t1, clock() - t2, clock() - t]

    return run, 0 if kind == "xhm" else 102


if __name__ == "__main__":
    main()

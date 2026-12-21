"""Compare two LAL installations in separate processes, preserving both signs."""

import argparse
from pathlib import Path
import importlib.metadata as md
import numpy as np
import lal, lalsimulation as ls
import benchmark_native_resident as b


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory", type=Path, help="scratch directory, allow 2 GiB across runs"
    )
    folder = parser.parse_args().directory
    folder.mkdir(parents=True, exist_ok=True)
    if not __debug__:
        raise RuntimeError("assertions required")
    v = md.version("lalsuite")
    print("version", v, lal.__version__, ls.__version__, np.__version__)
    assert v in ["7.26", "8.0.2"]
    for T in [8, 16]:
        b.df = 1 / T
        b.mid = T * 2048
        b.band = slice(20 * T, 800 * T)
        b.bins = np.arange(b.band.start, b.band.stop)
        for kind, prec in [
            ("xp", 102),
            ("xp", 222),
            ("xhm", 0),
            ("xphm", 102),
            ("xphm", 223),
            ("xphm", 320),
            ("xpnr", 0),
            ("symmetric", 0),
        ]:
            tag = f"{T}_{kind}_{prec}"

            def one(p):
                if kind not in ["xpnr", "symmetric"]:
                    return b.reference(kind, prec, p)
                a, m, c, d = p
                opts = lal.CreateDict()
                ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
                ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
                if kind == "symmetric":
                    ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(
                        opts, 0
                    )
                obj = ls.SimInspiralChooseFDModes(
                    a * lal.MSUN_SI,
                    m * lal.MSUN_SI,
                    *c,
                    *d,
                    b.df,
                    20.0,
                    2048.0,
                    20.0,
                    0.2,
                    b.dist,
                    0.3,
                    opts,
                    ls.IMRPhenomXPNR,
                )
                return np.stack(
                    [
                        ls.SphHarmFrequencySeriesGetMode(obj, *lm).data.data[
                            b.mid + np.r_[-b.bins[::-1], b.bins]
                        ]
                        for lm in b.lms
                    ]
                )

            x = np.stack([one(p) for p in zip(*b.points())])
            assert np.isfinite(x).all()

            def report(name, y):
                e = np.linalg.norm(x - y, axis=-1) / np.linalg.norm(y, axis=-1)
                print(
                    name,
                    tag,
                    np.linalg.norm(x - y) / np.linalg.norm(y),
                    e.max(),
                    np.unravel_index(e.argmax(), e.shape),
                )

            if v == "8.0.2":
                report("version-change", np.load(folder / ("7.26_" + tag + ".npy")))
            if kind == "symmetric":
                report("asymmetry-off", np.load(folder / (v + f"_{T}_xpnr_0.npy")))
            with (folder / (v + "_" + tag + ".npy")).open("xb") as dest:
                np.save(dest, x)
            print("saved", tag)


if __name__ == "__main__":
    main()

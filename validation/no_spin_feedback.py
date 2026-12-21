"""CPU-only analytic no-spin workflow. Run in a fresh directory with Code on PYTHONPATH."""
import json
import os
from pathlib import Path
import random
import runpy
import subprocess
import sys
import numpy as np

from RIFT.misc import fit_feedback as ff, puff_batch as pb

BIN = Path(ff.__file__).resolve().parents[2] / "bin"
if sys.argv[1:2] == ["worker"]:
    seed = int(sys.argv[2])
    np.random.seed(seed)
    random.seed(seed)
    sys.modules["cupy"] = None
    sys.argv = [str(BIN/"util_ConstructIntrinsicPosterior_GenericCoordinates.py"), *sys.argv[3:]]
    runpy.run_path(sys.argv[0], run_name="__main__")
    sys.exit(0)


def measured(x, shoulder):
    assert x.shape[1] == 8 and not x[:, 2:].any()
    mc, eta = ff.coordinates(x, ["mc", "eta"]).T
    u, v = (mc-25)/.6, (eta-.215)/.009
    main = -.5*(u**2 + v**2)
    bump = -.5*(((u-1.6)/.45)**2 + ((v+1.5)/.55)**2)
    if shoulder == 2:
        # Narrow feature after the two smooth controls. Never select on the result.
        bump = np.log(8.) - .5*(((u-1.5)/.14)**2 + ((v+1.)/.14)**2)
    ln = 80 + (np.logaddexp(main, bump) if shoulder else main)
    return np.column_stack((-np.ones(len(x)), x, ln, np.full(len(x), .01), np.ones((len(x), 2))))


def run(args, log):
    with open(log, "w") as f:
        subprocess.run([sys.executable, *args], check=True, stdout=f, stderr=subprocess.STDOUT)


def fit(data, k, seed, shoulder):
    name = f"overlap-grid-{k}"
    np.savetxt("all.net", data)
    run([Path(__file__).resolve(), "worker", str(seed+k), "--fname", "all.net",
         "--fname-output-integral", name, "--fname-output-samples", name,
         "--parameter", "mc", "--parameter", "eta", "--fit-method", "rf", "--no-plots",
         "--mc-range", "[22,28]", "--eta-range", "[0.17,0.248]", "--internal-use-lnL",
         "--sampler-method", "AV", "--posterior-unique-draw", "--n-max", "2000000",
         "--n-eff", "1200", "--n-output-samples", "400", "--internal-puff-grid", str(k)],
        f"cip{k}.log")
    x, _ = pb.grid(Path(name+".xml.gz"))
    assert len(x) == 400, len(x)
    folder = Path(f"iteration_{k}_ile")
    folder.mkdir()
    rows = measured(x, shoulder)
    np.savetxt(folder/"CME_out-1.xml_0_.dat", rows)
    np.savetxt(f"posterior_samples-{k}.dat", x, header=" ".join(ff.fc.KEY))
    w = ff.prepare(Path("."), k, "xml.gz", 1)
    return rows, json.loads((w/"report.json").read_text())


def trial(seed, shoulder):
    root = Path.cwd()
    folder = root/f"case-{seed}-{int(shoulder)}"
    folder.mkdir()
    os.chdir(folder)
    mc, eta = np.random.default_rng(seed).uniform([22.,.17], [28.,.248], (300,2)).T
    mt = mc / eta**.6
    m1 = mt*(1+np.sqrt(1-4*eta))/2
    train = measured(np.column_stack((m1, mt-m1, np.zeros((len(mt),6)))), shoulder)
    for k in (1,2):
        rows, info = fit(train, k, seed, shoulder)
        train = np.vstack([train, rows])
        print(seed, shoulder, k, info["raw_ess"], flush=True)
    for mode in ("ordinary", "corrected", "residual"):
        sub = folder/mode
        sub.mkdir()
        extra = [] if mode == "ordinary" else [
            "--fit-puff-mode", mode, "--fit-puff-fraction", ".25", "--fit-puff-min-ess-fraction", ".05"]
        run([BIN/"util_ParameterPuffball.py", "--parameter", "mc", "--parameter", "eta",
             "--inj-file", "overlap-grid-2.xml.gz", "--inj-file-out", sub/"proposal",
             "--puff-factor", ".3", "--random-seed", str(seed), *extra], sub/"puff.log")
        puff, _ = pb.grid(sub/"proposal.xml.gz")
        assert len(puff) >= 300
        if mode != "ordinary":
            import shutil
            shutil.copyfile("fit_weights-1/puff.npz", sub/"puff.npz")
        os.chdir(sub)
        for k in (1,2):
            for path in [*folder.glob(f"overlap-grid-{k}.*"), folder/f"iteration_{k}_ile", folder/f"fit_weights-{k}"]:
                Path(path.name).symlink_to(path)
        _, info = fit(np.vstack([train, measured(puff[:300], shoulder)]), 3, seed, shoulder)
        stats = ff.assess(Path("."), 3, "xml.gz", 1, None, ["mc","eta"], .3, 2, .02)
        assert len(train) == 1100
        stats.update(mode=mode, seed=seed, shoulder=shoulder, next_ess=info["raw_ess"],
                     next_scatter=info["residual_std"], next_shift=max(info["direct_mb"].values()))
        print(json.dumps(stats), flush=True)
        Path("comparison.json").write_text(json.dumps(stats,indent=2))
        os.chdir(folder)
    os.chdir(root)


cases = (0, 1, 2)
if sys.argv[1:2] == ["--narrow-only"]:
    cases = (2,)
    sys.argv.pop(1)
for arg in sys.argv[1:]:
    for case in cases:
        trial(int(arg), case)

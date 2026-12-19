"""Exercise the actual classic DAG writer with and without placement."""
import os
from pathlib import Path
import subprocess
import sys

import pytest

from RIFT.misc import cip_placement

CODE = Path(__file__).resolve().parents[1]


def build(root, specs, staged=False):
    lal = pytest.importorskip("lal")
    from RIFT import lalsimutils
    root.mkdir()
    p = lalsimutils.ChooseWaveformParams()
    p.m1, p.m2 = 30 * lal.MSUN_SI, 20 * lal.MSUN_SI
    lalsimutils.ChooseWaveformParams_array_to_xml([p], fname=str(root / "input"))
    (root / "ile").write_text("X --n-eff 20 --time-marginalization --vectorized --gpu --force-xpy\n")
    (root / "cip").write_text(
        "2 --fit-method=quadratic --parameter mc --parameter delta_mc --mc-range [25,26] "
        "--eta-range [0.240,0.245] --n-output-samples 8 --n-eff 150 --n-max 100000 "
        "--lnL-shift-prevent-overflow 90\n"
        "1 --fit-method rf --parameter mc --parameter eta --n-output-samples 8\n")
    (root / "test").write_text("X --parameter mc --method JS\n")
    env = dict(os.environ, SINGULARITY_RIFT_IMAGE="/unused.sif",
               SINGULARITY_BASE_EXE_DIR="/usr/local/bin", OMP_NUM_THREADS="1",
               OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    env["PATH"] = os.pathsep.join([str(CODE / "bin"), str(Path(sys.executable).parent), env["PATH"]])
    env["PYTHONPATH"] = str(CODE) + os.pathsep + env.get("PYTHONPATH", "")
    cmd = [sys.executable, str(CODE / "bin/create_event_parameter_pipeline_BasicIteration"),
           "--working-directory", str(root), "--input-grid", str(root / "input.xml.gz"),
           "--ile-args", str(root / "ile"), "--cip-args-list", str(root / "cip"),
           "--test-args", str(root / "test"), "--n-iterations", "3",
           "--n-samples-per-job", "8", "--ile-n-events-to-analyze", "2",
           "--cip-explode-jobs", "2", "--cip-explode-jobs-dag", "--cip-explode-jobs-flat",
           "--last-iteration-extrinsic", "--last-iteration-extrinsic-nsamples", "2"]
    if staged:
        (root / "frames").mkdir()
        cmd += ["--use-singularity", "--use-osg-cip", "--frames-dir", str(root / "frames")]
    for spec in specs:
        cmd += ["--cip-placement", spec]
    proc = subprocess.run(cmd, cwd=root, env=env, text=True, capture_output=True, timeout=90)
    assert proc.returncode == 0, proc.stdout + proc.stderr


@pytest.mark.parametrize("staged", [False, True])
def test_generated(tmp_path, staged):
    off, on = tmp_path / "off", tmp_path / "on"
    backend = "cupy" if staged else "numpy"
    build(off, [], staged)
    build(on, ["2:rf:5", f"2:gp-matern-{backend}:6:128"], staged)
    for path in off.glob("*.sub"):
        assert "placement_" not in path.name
        assert path.read_text().replace(str(off), "ROOT") == (
            (on / path.name).read_text().replace(str(on), "ROOT"))
    assert (on / "test.sub").read_text().count("posterior_samples-") == 2

    lines = [line.split() for line in next(on.glob("*.dag")).read_text().splitlines()]
    jobs = {line[1]: line[2] for line in lines if line and line[0] == "JOB"}
    edges = [(line[1], line[3]) for line in lines if line and line[0] == "PARENT"]
    macros = {line[1]: dict(item.split("=", 1) for item in line[2:])
              for line in lines if line and line[0] == "VARS"}
    for model in ("rf", "gp_matern_" + backend):
        name = "placement_2_" + model
        fit = f"CIP_{name}.sub"
        sub = (on / fit).read_text()
        assert sub.count("--fit-method") == 1 and "--parameter delta_mc" in sub
        assert "--fit-load" not in sub and "--not-worker" not in sub
        assert "overlap-grid" not in sub and "iteration_2_cip" not in sub
        assert "initialdir = " + str(on / name) in sub
        if model == "rf":
            assert "--fit-method rf" in sub and "--n-output-samples 5" in sub
        else:
            assert "--gp-matern-projection " + backend in sub
            assert "--gp-matern-max-train-points 128" in sub
            if staged:
                assert "request_gpus = 1" in sub
        ile = f"ILE_{name}.sub"
        measure = (on / ile).read_text()
        assert name + ".xml.gz" in measure and "overlap-grid" not in measure
        if staged:
            assert "../all.net" in sub and "--fname=./" in sub
            assert str(on / name / (name + ".xml.gz")) in measure
        proposal, = [key for key in jobs if jobs[key] == fit]
        assert [jobs[a] for a, b in edges if b == proposal] == ["test.sub"]
        workers = [b for a, b in edges if a == proposal]
        assert len(workers) == 3 and all(jobs[b] == ile for b in workers)
        assert sorted(int(macros[b]["macroevent"].strip('"')) for b in workers) == [0, 2, 4]
        assert sum(int(macros[b]["macrongroup"].strip('"')) for b in workers) == (
            5 if model == "rf" else 6)
        for worker in workers:
            child, = [b for a, b in edges if a == worker]
            assert jobs[child] == "join.sub" and macros[child]["macroiteration"] == '"2"'


@pytest.mark.parametrize("specs", [["0:rf:1"], ["3:rf:1"], ["2:rf:0"], ["2:rf:1:1"],
                                    ["1:gp-matern-cupy:2"], ["1:rf:2", "1:rf:1"],
                                    ["1:gp-matern-cupy:2:4", "1:gp-matern-numpy:2:4"]])
def test_invalid(specs):
    with pytest.raises(ValueError):
        cip_placement.schedule(specs, 0, 3)


def test_independent_model():
    lane, = cip_placement.schedule(["2:rf:4"], 0, 3)[2]
    stage = ("--fit-method gp-matern --gp-matern-projection=cupy --gp-matern-max-train-points 20 "
             "--n-output-samples=10 --fit-save-gp my_fit --parameter mc")
    args = cip_placement.arguments(stage, lane)
    assert args == "--parameter mc --no-plots --n-output-samples 4 --fit-method rf"
    for conflict in ("--integrate-prior", "--fit-load-quadratic=file", "--fname-output-samples=x",
                     "--no-save-samples", "--save-hyperfile-only", "--fit-load-gp x"):
        with pytest.raises(ValueError):
            cip_placement.arguments(stage + " " + conflict, lane)


def test_reference_pipeline(tmp_path):
    """Render the GW150914 production configuration without submitting."""
    pytest.importorskip("lal")
    from test_rf_transverse_pipeline_build import REF_INI, _build

    ini = tmp_path / "placement.ini"
    # The build fixture uses an empty cache and never accesses strain.
    ini.write_text(REF_INI.read_text().replace(
        "internal-truncate-files-for-osg-file-transfer=True",
        "internal-truncate-files-for-osg-file-transfer=False").replace(
        "[rift-pseudo-pipe]", '[rift-pseudo-pipe]\ncip-placement=["2:rf:64","2:gp-matern-cupy:64:256"]'))
    proc, root = _build(tmp_path, ini)
    assert proc.returncode == 0, proc.stdout[-2000:]
    for model in ("rf", "gp_matern_cupy"):
        fit = (root / f"CIP_placement_2_{model}.sub").read_text()
        assert "--n-output-samples 64" in fit and "--fit-load" not in fit
        assert "--fit-method rf" in fit if model == "rf" else "--gp-matern-projection cupy" in fit
        for name in ("ILE", f"ILE_placement_2_{model}"):
            sub = (root / (name + ".sub")).read_text()
            for flag in ("--gpu", "--vectorized", "--time-marginalization", "--force-xpy"):
                assert flag in sub.split()

"""Exercise the actual classic DAG writer with and without placement."""
import os
from pathlib import Path
import shlex
import subprocess
import sys

import pytest

from RIFT.misc import cip_placement

CODE = Path(__file__).resolve().parents[1]


def build(root, specs, staged=False, ascii_grid=False, select=None, single=False, target=False, feedback=False):
    lal = pytest.importorskip("lal")
    from RIFT import lalsimutils
    root.mkdir()
    p = lalsimutils.ChooseWaveformParams()
    p.m1, p.m2 = 30 * lal.MSUN_SI, 20 * lal.MSUN_SI
    lalsimutils.ChooseWaveformParams_array_to_xml([p], fname=str(root / "input"))
    (root / "ile").write_text("X --seed 20261111 --n-eff 20 --time-marginalization --vectorized --gpu --force-xpy\n")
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
    env["RIFT_HYPERPIPELINE_FORMAT"] = "1" if ascii_grid else "0"
    if ascii_grid:
        if specs:
            cmd.append("--cip-placement-training-box")
        from RIFT.misc import hyperpipeline_io
        hyperpipeline_io.write_grid_from_P_list(str(root / "input.dat"), [p],
                                                 hyperpipeline_io.build_column_list())
        cmd[cmd.index("--input-grid")+1] = str(root / "input.dat")
        cmd[cmd.index("--ile-n-events-to-analyze")+1] = "1"
    if target:
        (root / "puff").write_text("X --parameter mc --parameter eta --parameter s1z --parameter s2z --puff-factor 0.35\n")
        cmd += ["--cip-placement-puff", "2:3:801", "--puff-args", str(root / "puff"),
                "--puff-cadence", "1", "--puff-max-it", "2"]
    if feedback:
        cmd += ["--puff-exe", str(CODE/"bin/util_ParameterPuffball.py")]
        (root / "test").write_text("X --parameter mc --parameter eta --method lame --iteration $(macroiteration) "
                                   "--fit-feedback veto --fit-shuffled-prefix --min-raw-fraction .25 --max-shift-mb 2")
        (root / "puff").write_text("X --parameter mc --parameter eta --puff-factor .2 "
                                   "--fit-puff-fraction .25 --fit-puff-min-ess-fraction .05 --random-seed 42")
        cmd += ["--puff-args", str(root / "puff"), "--puff-cadence", "1", "--puff-max-it", "2"]
    if single:
        cmd[cmd.index("--ile-n-events-to-analyze")+1] = "1"
        cmd += ["--ile-n-events-to-analyze-first", "3"]
    if staged == "cip-only":
        cmd += ["--use-osg-cip"]
    elif staged:
        (root / "frames").mkdir()
        cmd += ["--use-singularity", "--use-osg-cip", "--frames-dir", str(root / "frames")]
    if select:
        cmd += ["--cip-placement-select", select]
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
    seeds = {20261111}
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
        if not staged:
            assert "integrate_likelihood_extrinsic_batchmode" in measure
        post, = [line[3:] for line in lines if line[:3] == ["SCRIPT", "POST", proposal]]
        check, status, grid, export, expected = post
        assert status == "$RETURN"
        assert grid == str(on / name / (name + ".xml.gz"))
        assert export == str(on / name / (name + "+annotation_export.dat"))
        Path(grid).write_bytes(b"grid")
        for rc, supply, ok in [(0, 0, False), (0, int(expected)-1, False),
                               (1, expected, False), (0, expected, True)]:
            Path(export).write_text(f"# header\n{float(expected):e} {float(supply):e} 2 2\n")
            result = subprocess.run([check, str(rc), grid, export, expected])
            assert (result.returncode == 0) == ok
        assert [jobs[a] for a, b in edges if b == proposal] == ["test.sub"]
        workers = [b for a, b in edges if a == proposal]
        assert "--seed $(macroplacementseed)$(process)" in measure
        for node in workers:
            for copy in range(2):
                value = int(macros[node]["macroplacementseed"].strip('"') + str(copy))
                assert value not in seeds and 0 <= value < 2**32
                seeds.add(value)
        assert len(workers) == 3 and all(jobs[b] == ile for b in workers)
        assert sorted(int(macros[b]["macroevent"].strip('"')) for b in workers) == [0, 2, 4]
        assert sum(int(macros[b]["macrongroup"].strip('"')) for b in workers) == (
            5 if model == "rf" else 6)
        for worker in workers:
            child, = [b for a, b in edges if a == worker]
            assert jobs[child] == "join.sub" and macros[child]["macroiteration"] == '"2"'


def test_js_uses_only_primary_posteriors(tmp_path):
    pytest.importorskip("lal")
    root = tmp_path / "js"
    build(root, ["2:rf:5", "2:gp-matern-numpy:6:128"], select="2:3", target=True)
    job = dict(line.split(" = ", 1) for line in (root / "test.sub").read_text().splitlines()
               if " = " in line)
    args = job["arguments"].strip('"').replace("$(macroiteration)", "3").replace(
        "$(macroiterationlast)", "2")
    env = dict(os.environ, PYTHONPATH=str(CODE) + os.pathsep + os.environ.get("PYTHONPATH", ""),
               OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    def decision():
        return subprocess.run([sys.executable, job["executable"], *shlex.split(args)],
                              cwd=root, env=env, capture_output=True, text=True, timeout=60)

    def write_samples(path, center):
        path.write_text("# mc\n" + "".join(f"{center + i/100}\n" for i in range(32)))

    # Adversarial samples and annotations must not enter the JS calculation.
    for lane in root.glob("placement_*"):
        if not lane.is_dir():
            continue
        write_samples(lane / "posterior_samples-3.dat", 900)
        (lane / (lane.name + "+annotation.dat")).write_text("invalid\n")
    write_samples(root / "posterior_samples-2.dat", 25)
    write_samples(root / "posterior_samples-3.dat", 25)
    yes = decision()
    assert yes.returncode == 1 and (root / "INTRINSIC_CONVERGED").exists(), yes.stdout + yes.stderr
    (root / "INTRINSIC_CONVERGED").unlink()
    write_samples(root / "posterior_samples-3.dat", 50)
    no = decision()
    assert no.returncode == 0 and not (root / "INTRINSIC_CONVERGED").exists(), no.stdout + no.stderr


@pytest.mark.parametrize("specs", [["0:rf:1"], ["3:rf:1"], ["2:rf:0"], ["2:rf:1:1"],
                                    ["1:gp-matern-cupy:2"], ["1:rf:2", "1:rf:1"],
                                    ["1:gp-matern-cupy:2:4", "1:gp-matern-numpy:2:4"]])
def test_invalid(specs):
    with pytest.raises(ValueError):
        cip_placement.schedule(specs, 0, 3)


def test_cip_only_transfer(tmp_path):
    root = tmp_path / "mixed"
    build(root, ["2:rf:5"], "cip-only")
    for job in ("CIP_placement_2_rf", "CIP_worker0"):
        sub = (root / (job + ".sub")).read_text()
        assert "../all.net" in sub and "--fname=./" in sub
        assert "--fname-output-samples=./" in sub
    assert str(root / "placement_2_rf") in (root / "ILE_placement_2_rf.sub").read_text()


def test_ascii_grid(tmp_path):
    root = tmp_path / "ascii"
    build(root, ["1:rf:2"], ascii_grid=True)
    sub = (root / "ILE_placement_1_rf.sub").read_text()
    assert "integrate_likelihood_extrinsic_batchmode" in sub
    assert "--sim-grid " + str(root / "placement_1_rf/placement_1_rf.dat") in sub
    assert "RIFT_HYPERPIPELINE_FORMAT=1" in sub
    for path in root.glob("CIP*.sub"):
        assert ("--internal-placement-training-box" in path.read_text()) == ("placement_" in path.name)


def test_seed_split():
    args, first = cip_placement.seeded_ile("--seed=17", 12)
    assert args == "--seed $(macroplacementseed)$(process)"
    _, second = cip_placement.seeded_ile("--seed 17", 12)
    assert next(first) == next(second)
    seeds = [int(str(prefix) + str(copy)) for prefix in [next(first) for _ in range(100)]
             for copy in range(12)]
    assert len(set(seeds)) == 1200 and max(seeds) < 2**32 and 17 not in seeds
    assert cip_placement.seeded_ile("--n-eff 3", 2) == ("--n-eff 3", None)


def test_independent_model():
    lane, = cip_placement.schedule(["2:rf:4"], 0, 3)[2]
    stage = ("--fit-method gp-matern --gp-matern-projection=cupy --gp-matern-max-train-points 20 "
             "--n-output-samples=10 --fit-save-gp my_fit --parameter mc")
    args = cip_placement.arguments(stage, lane)
    assert args == "--parameter mc --no-plots --n-output-samples 4 --fit-method rf"
    quoted = ("--fit-save-gp 'path to fit' --contingency-unevolved-neff=quadpuff "
              "--internal-bound-factor-if-n-eff-small 2 --eta-range '[0.1, 0.2]'")
    assert cip_placement.arguments(quoted, lane) == (
        "--eta-range '[0.1, 0.2]' --no-plots --n-output-samples 4 --fit-method rf")
    for conflict in ("--integrate-prior", "--fit-load-g=x", "--fit-method", "--check-good-enough", "--fit-load-quadratic=file", "--fname-output-samples=x",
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
        "[rift-pseudo-pipe]", '[rift-pseudo-pipe]\ncip-placement=["2:rf:64","2:gp-matern-cupy:64:256"]\ncip-placement-select=["2:16"]\ncip-placement-puff=["2:8:801"]'))
    proc, root = _build(tmp_path, ini)
    assert proc.returncode == 0, proc.stdout[-2000:]
    assert "--internal-puff-grid 1" in (root / "CIP_worker0.sub").read_text()
    assert "placement_2_puff.xml.gz" in (root / "ILE_placement_2_puff.sub").read_text()
    for model in ("rf", "gp_matern_cupy"):
        fit = (root / f"CIP_placement_2_{model}.sub").read_text()
        assert "--internal-placement-training-box" in fit
        assert "--n-output-samples 64" in fit and "--fit-load" not in fit
        assert "--fit-method rf" in fit if model == "rf" else "--gp-matern-projection cupy" in fit
        assert "--internal-placement-committee" in fit
        assert "--count 16" in (root / "placement_2_selected.sub").read_text()
        for name in ("ILE", "ILE_placement_2_selected"):
            sub = (root / (name + ".sub")).read_text()
            for flag in ("--gpu", "--vectorized", "--time-marginalization", "--force-xpy"):
                assert flag in sub.split()

def test_bounded_proposals():
    import numpy as np

    seen = []
    def predict(x):
        seen.append(x)
        return np.sum(x, axis=1)
    bounded = cip_placement.limit_to_training_box(predict, [[1, -0.3], [3, 0.1]])
    assert np.isneginf(bounded([[2, 0.45], [0, 0], [np.nan, 0]])).all()
    assert not seen
    np.testing.assert_allclose(bounded([[2, 0], [4, 1], [3, 0.1]]), [2, -np.inf, 3.1])
    np.testing.assert_equal(seen[0], [[2, 0], [3, 0.1]])
    with pytest.raises(ValueError):
        bounded([1])
    with pytest.raises(ValueError):
        cip_placement.limit_to_training_box(predict, [[1, np.nan]])


def test_primary_cannot_enable_placement_bound(tmp_path):
    pytest.importorskip("lal")
    driver = CODE / "bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py"
    proc = subprocess.run([sys.executable, str(driver), "--internal-placement-training-box",
                           "--fname", "all.net", "--fname-output-integral", "overlap-grid-1",
                           "--fname-output-samples", "overlap-grid-1"], cwd=tmp_path, text=True,
                          capture_output=True, env=dict(os.environ, PYTHONPATH=str(CODE)), timeout=90)
    assert proc.returncode == 2 and "isolated placement jobs only" in proc.stderr, proc.stderr


@pytest.mark.parametrize("ascii_grid", [True, False])
def test_joint_dag(tmp_path, ascii_grid):
    root, control = tmp_path / "joint", tmp_path / "control"
    specs = ["2:rf:5", "2:gp-matern-numpy:6:4"]
    build(root, specs, staged=True, ascii_grid=ascii_grid, select="2:3")
    build(control, specs, staged=True, ascii_grid=ascii_grid)
    for path in control.glob("*.sub"):
        if "placement_" not in path.name:
            assert path.read_text().replace(str(control), "ROOT") == (
                (root / path.name).read_text().replace(str(root), "ROOT"))
    assert [p.name for p in root.glob("ILE_placement*.sub")] == ["ILE_placement_2_selected.sub"]
    lines = [s.split() for s in next(root.glob("*.dag")).read_text().splitlines()]
    jobs = {line[1]: line[2] for line in lines if line and line[0] == "JOB"}
    edges = [(line[1], line[3]) for line in lines if line and line[0] == "PARENT"]
    selector, = [node for node in jobs if jobs[node] == "placement_2_selected.sub"]
    assert sorted(jobs[a] for a, b in edges if b == selector) == [
        "CIP_placement_2_gp_matern_numpy.sub", "CIP_placement_2_rf.sub"]
    workers = [b for a, b in edges if a == selector]
    assert len(workers) == (3 if ascii_grid else 2)
    assert all(jobs[w] == "ILE_placement_2_selected.sub" for w in workers)
    assert all([jobs[b] for a, b in edges if a == w] == ["join.sub"] for w in workers)


def test_selection_requires_pair():
    placements = cip_placement.schedule(["1:rf:5", "2:rf:3", "2:gp-matern-cupy:6:4"], 0, 3)
    for specs in (["1:3"], ["2:0"], ["2:3", "2:4"], ["2:10"], ["2:bad"]):
        with pytest.raises(ValueError):
            cip_placement.selection_schedule(specs, placements)
    with pytest.raises(ValueError):
        cip_placement.arguments("--internal-placement-comm", placements[1][0])


def test_frozen_forest():
    import numpy as np
    from sklearn.ensemble import ExtraTreesRegressor
    from RIFT.misc.placement_selection import forest_arrays, forest_predict

    rng = np.random.default_rng(42)
    x = rng.normal(size=(512, 6))
    model = ExtraTreesRegressor(n_estimators=21, random_state=17).fit(
        x, np.sin(x[:, 1]) + x[:, 2]**2, sample_weight=rng.random(len(x)))
    query = rng.normal(size=(100, 6))
    mean, spread = forest_predict(forest_arrays(model), query)
    np.testing.assert_allclose(mean, model.predict(query))
    np.testing.assert_allclose(spread, np.std([t.predict(query) for t in model.estimators_], axis=0))


def test_selection_excludes_duplicates():
    import numpy as np
    from RIFT.misc.placement_selection import choose

    x = np.array([1., 2., 3., 3.000001, 4., 6.])[:, None]
    args = (x, x[:1], x[1:2], x, x, np.ones(6), np.ones(6), np.ones(6))
    picks, _ = choose(*args, 3, 5)
    assert picks[0] == 5 and sorted(picks) == [2, 4, 5]
    with pytest.raises(ValueError, match="distinct"):
        choose(*args, 4, 5)
    x[5] = np.nan
    with pytest.raises(ValueError, match="finite"):
        choose(*args, 1, 5)


@pytest.mark.parametrize("ascii_grid", [True, False])
def test_joint_selection_end_to_end(tmp_path, ascii_grid):
    import json
    import numpy as np
    from sklearn.ensemble import ExtraTreesRegressor
    lal = pytest.importorskip("lal")
    from RIFT import lalsimutils
    from RIFT.interpolators.cached_matern_gp import CachedMaternMean
    from RIFT.misc import hyperpipeline_io as io, placement_selection as select

    def grid(name, masses):
        base = str(tmp_path / name)
        points = []
        for mass in masses:
            p = lalsimutils.ChooseWaveformParams()
            p.m1, p.m2 = mass * lal.MSUN_SI, 20 * lal.MSUN_SI
            points.append(p)
        if ascii_grid:
            io.write_grid_from_P_list(base, points, io.build_column_list(), lal_module=lal)
            return base + ".dat"
        lalsimutils.ChooseWaveformParams_array_to_xml(points, fname=base)
        return base + ".xml.gz"

    measured = grid("measured", [35, 30])
    archive = tmp_path / "all.net"
    if ascii_grid:
        archive.write_bytes(Path(measured).read_bytes())
    else:
        archive.write_text("1 35 20 0 0 0 0 0 0 211 0.1\n2 30 20 0 0 0 0 0 0 213 0.1\n")
    primary = grid("primary", [31])
    train = np.array([[30.], [35.]])
    rf = ExtraTreesRegressor(n_estimators=10, random_state=2).fit(train, [3, 5])
    gp = CachedMaternMean(x_train=train, alpha=[1, 1], feature_mean=0, feature_scale=1,
                          length_scale=1, constant=1, target_mean=0, target_scale=1, backend="numpy")
    args = ["--archive", str(archive), "--primary", primary, "--count", "3", "--digits", "5"]
    for name, model, masses in [("rf", rf, [30, 31, 32]), ("gp", gp, [32, 33, 34])]:
        path = grid(name, masses)
        select.snapshot(model, path, archive, ["m1"], train, np.array(masses)[:, None], 210)
        args.extend(["--" + name, path, "--" + name + "-count", "3"])
    out = tmp_path / ("selected.dat" if ascii_grid else "selected.xml.gz")
    args.extend(["--output", str(out)])
    select.main(args)
    receipt = json.loads((tmp_path / "selection.json").read_text())
    assert sorted(receipt["picks"]) == [2, 4, 5]
    assert all(c["gp"] > 210 and c["rf"] >= 213 for c in receipt["candidates"])
    if ascii_grid:
        masses = select.ascii_points(out)[:, 0]
    else:
        points = lalsimutils.xml_to_ChooseWaveformParams_array(str(out))
        masses = [p.m1 / lal.MSUN_SI for p in points]
    np.testing.assert_allclose(masses, np.array([30, 31, 32, 32, 33, 34])[receipt["picks"]])
    archive.write_bytes(archive.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="stale"):
        select.main(args)


def test_periodic_coverage():
    import numpy as np
    from RIFT.misc.placement_selection import coverage_distance
    train = np.array([[0., -1.], [np.pi, 1.]])
    d = coverage_distance(train, np.array([[2*np.pi - 0.01, -1.]]), {0: 2*np.pi})
    np.testing.assert_allclose(d, [0.02/np.pi])


@pytest.mark.parametrize("factor", ["disagreement", "spread", "coverage", "lower"])
def test_joint_score_rewards_each_factor(factor):
    import numpy as np
    from RIFT.misc.placement_selection import choose
    # Same separation from primary and same scores except the tested factor.
    points = np.array([[-1.], [1.]])
    measured, primary = np.array([[4.]]), np.array([[0.]])
    training = np.array([[-3.], [3.]])
    x = points.copy()
    rf, gp, spread = np.ones((3, 2))
    if factor == "disagreement":
        gp[1] += 2
    if factor == "spread":
        spread[1] += 2
    if factor == "coverage":
        x[1] = 0
    if factor == "lower":
        gp[1] += 2
        rf[1] += 2
    args = (points, measured, primary, training, x, rf, gp, spread, 1, 5)
    assert choose(*args)[0] == [1]
    assert choose(*args, inside=[True, False])[0] == [0]


def test_xml_single_point_after_batched_seed_grid(tmp_path):
    root = tmp_path / "single"
    build(root, ["1:rf:3"], single=True)
    for name in ("ILE.sub", "ILE_placement_1_rf.sub"):
        sub = (root / name).read_text()
        assert "integrate_likelihood_extrinsic_batchmode" in sub
        assert "--n-events-to-analyze $(macrongroup)" in sub


def test_placement_ile_guards():
    args = "--time-marginalization --vectorized --gpu --force-xpy"
    assert cip_placement.check_ile(args) == args
    assert cip_placement.check_ile(args.replace("--force-xpy", "")).strip().endswith("--force-xpy")
    for flag in ("--time-marginalization", "--vectorized", "--gpu"):
        with pytest.raises(ValueError):
            cip_placement.check_ile(args.replace(flag, ""))
    for bad in ("--zero-likelihood", "--calibration-dump-responsibilities"):
        with pytest.raises(ValueError):
            cip_placement.check_ile(args + " " + bad)
    for seed in ("--seed '17'", '--seed="17"', "--seed 17"):
        assert cip_placement.seeded_ile(seed, 1)[0] == "--seed $(macroplacementseed)$(process)"
    for seed in ("--seed 5 --seed 5", "--seed -1", "--seed $(process)"):
        with pytest.raises(ValueError):
            cip_placement.seeded_ile(seed, 1)


def test_disagreement_cannot_hide_large_likelihood_gap():
    import numpy as np
    from RIFT.misc.placement_selection import choose
    # A sparse candidate with high tree spread and GP optimism can outrank
    # plausible points on percentile scores alone.
    points = np.array([[-2.], [2.], [4.], [-4.], [6.], [-6.]])
    measured, primary = np.array([[10.]]), np.array([[0.]])
    training = np.array([[-10.], [10.]])
    x = np.array([[-10.], [10.], [0.], [8.], [9.], [-9.]])
    rf = np.array([260., 259., 205., 204., 203., 202.])
    gp = rf.copy()
    gp[2] = 300
    spread = np.array([1., 1., 10., 2., 3., 4.])
    args = (points, measured, primary, training, x)
    for offset in (0, -10000, 10000):
        picks, rows = choose(*args, rf + offset, gp + offset, spread, 2, 5)
        assert sorted(picks) == [0, 1]
        assert rows[2]["likelihood_factor"] == pytest.approx(np.exp(-54), abs=0)


def test_feedback_reference_pipeline(tmp_path):
    """Pseudo-pipe passes the native PUFF executable explicitly."""
    from test_rf_transverse_pipeline_build import REF_INI, _build
    ini = tmp_path / "feedback.ini"
    ini.write_text(REF_INI.read_text().replace(
        "internal-truncate-files-for-osg-file-transfer=True",
        "internal-truncate-files-for-osg-file-transfer=False").replace(
        "[rift-pseudo-pipe]", '[rift-pseudo-pipe]\n'
        'manual-extra-test-args=" --fit-feedback report --min-raw-fraction .3 --max-shift-mb 2 --fit-shuffled-prefix "\n'
        'manual-extra-puff-args=" --fit-puff-fraction .25 --fit-puff-min-ess-fraction .1 --random-seed 21 "'))
    proc, root = _build(tmp_path, ini)
    assert proc.returncode == 0, proc.stdout[-3000:]
    assert "convergence_test_fit.py" in (root/"test.sub").read_text()
    assert "--fit-puff-fraction" in (root/"PUFF.sub").read_text()
    assert "--fit-limit" in (root/"fit_weights.sub").read_text()

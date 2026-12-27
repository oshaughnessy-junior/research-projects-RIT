"""Zero-spin control and false convergence with known likelihood ratios."""
import json
import os
import shlex
from pathlib import Path
import subprocess
import sys

import numpy as np
import pytest

from RIFT.misc import fit_feedback as ff, puff_batch as pb

BIN = Path(__file__).resolve().parents[1] / "bin"


def grid(root, k, tilt, count=80):
    import lal
    from RIFT import lalsimutils as ls
    rng = np.random.default_rng(104)
    points = []
    for _ in range(count):
        p = ls.ChooseWaveformParams()
        p.m1, p.m2 = (np.array([36., 20.]) + rng.normal(size=2)) * lal.MSUN_SI
        p.s1x = p.s1y = p.s1z = p.s2x = p.s2y = p.s2z = 0.
        points.append(p)
    stem = root / f"overlap-grid-{k}"
    ls.ChooseWaveformParams_array_to_xml(points, fname=str(stem))
    path = stem.with_suffix(".xml.gz")
    x, _ = pb.grid(path)
    np.savetxt(root / f"posterior_samples-{k}.dat", x, header=" ".join(ff.fc.KEY))
    pb.freeze(path, np.full(count, 15.), 5., 2.)
    rows = np.column_stack((np.arange(count), x, 10 + tilt*(x[:, 0]-36),
                            np.full(count, .01), np.ones((count, 2))))
    folder = root / f"iteration_{k}_ile"
    folder.mkdir()
    np.savetxt(folder / "CME_out-0-1-0.xml_0_.dat", rows[::-1])
    subprocess.run([sys.executable, BIN/"util_RIFT_fit_feedback.py", "--iteration", str(k),
                    "--fit-suffix", "xml.gz", "--fit-copies", "1"], cwd=root, check=True)
    return x


def test_copies_and_exploration():
    rng = np.random.default_rng(1)
    x = rng.normal(size=(50, 8))
    rows = np.column_stack((x, np.zeros(50), np.ones(50)))
    other = rows.copy()
    other[:, 8] = np.log(3.)
    y = ff.measured(x, np.zeros(50), np.vstack([rows, other[::-1]]), 2)
    np.testing.assert_allclose(y[:, 8], np.log(2))
    np.testing.assert_allclose(y[:, 9], np.sqrt(10)/4)
    other[0] = other[1]
    with pytest.raises(ValueError):
        ff.measured(x, np.zeros(50), np.vstack([rows, other]), 2)
    flat = np.full(50, 1/50)
    assert not len(ff.select(flat, 50, .4, "residual", .1, 4)[0])
    mass = flat/2
    mass[0] += .5
    assert not len(ff.select(mass, 50, .4, "corrected", .9, 4)[0])
    assert np.all(ff.select(mass, 50, .4, "residual", .01, 4)[1] == 0)
    assert ff.gaussian_kl((x, mass), (x, mass)) == pytest.approx(0, abs=1e-10)


@pytest.mark.parametrize("tilt", [0., 1.])
def test_native_feedback(tmp_path, tilt):
    x = grid(tmp_path, 1, 0.)
    grid(tmp_path, 2, tilt)
    grid(tmp_path, 3, 0.)
    marker = tmp_path / "stop"
    def test(mode, *extra):
        cmd = [sys.executable, BIN/"convergence_test_fit.py", "--fit-feedback", mode,
               "--min-raw-fraction", ".01", "--max-shift-mb", "1000",
               "--samples", "posterior_samples-3.dat", "--samples", "posterior_samples-2.dat",
               "--iteration", "3", "--parameter", "mc", "--parameter", "eta",
               "--write-file-on-success", marker, *extra]
        return subprocess.run(cmd, cwd=tmp_path).returncode
    assert test("report") == 1 and marker.exists()
    marker.unlink()
    assert test("veto") == int(not tilt)
    assert marker.exists() == (not tilt)
    marker.unlink(missing_ok=True)
    report = json.loads((tmp_path/"fit_convergence-3.json").read_text())
    assert report["ordinary_stop"] and report["reliable"]
    assert (report["corrected"] > .02) == bool(tilt)
    assert test("report", "--always-succeed") == 0 and not marker.exists()
    if not tilt:
        return
    for mode in ("corrected", "residual"):
        subprocess.run([sys.executable, BIN/"util_ParameterPuffball.py", "--parameter", "mc",
                        "--parameter", "eta", "--inj-file", "overlap-grid-3.xml.gz",
                        "--inj-file-out", mode, "--puff-factor", "0.2", "--random-seed", "11",
                        "--fit-puff-fraction", ".25", "--fit-puff-mode", mode,
                        "--fit-puff-min-ess-fraction", ".01"], cwd=tmp_path, check=True)
        with np.load(tmp_path/"fit_weights-2/puff.npz") as audit:
            assert len(np.unique(audit["slots"])) == 20
            assert x[audit["parents"], 0].mean() > x[:, 0].mean()
        assert len(pb.grid(tmp_path/(mode+".xml.gz"))[0]) == len(x)
    with (tmp_path/"overlap-grid-2.xml.gz").open("ab") as f:
        f.write(b"changed")
    assert test("veto") == 2 and not marker.exists()


@pytest.mark.parametrize("ascii_grid", [False, True])
def test_builder(tmp_path, ascii_grid):
    from test_cip_placement import build
    root = tmp_path / "workflow"
    build(root, [], ascii_grid=ascii_grid, feedback=True)
    assert "convergence_test_fit.py" in (root/"test.sub").read_text()
    assert "--internal-puff-grid 1" in (root/"CIP_worker0.sub").read_text()
    assert next(root.glob("*.dag")).read_text().count("fit_weights.sub") == 2
    for name in ("test.sub", "PUFF.sub", "fit_weights.sub"):
        job = (root/name).read_text()
        assert "--fit-copies 2" in job and "--fit-limit 8" in job
    if not ascii_grid:
        assert "convergence_test_fit.py" not in (root/"convert.sub").read_text()

    # Run the rendered jobs, including actual DAG macro expansion, without Condor.
    from RIFT.misc import hyperpipeline_io as hp
    import lal
    from RIFT import lalsimutils as ls

    def run(name, k, rc=0):
        fields = dict(line.split(" = ", 1) for line in (root/name).read_text().splitlines()
                      if " = " in line)
        def expand(text):
            return (text.strip('"').replace("$(macroiteration)", str(k))
                    .replace("$(macroiterationlast)", str(k-1))
                    .replace("$(macroiterationnext)", str(k+1)))
        proc = subprocess.run([sys.executable, fields["executable"],
                               *shlex.split(expand(fields["arguments"]))],
                              env=dict(os.environ, RIFT_HYPERPIPELINE_FORMAT=str(int(ascii_grid))),
                              cwd=expand(fields["initialdir"]), capture_output=True, text=True)
        assert proc.returncode == rc, (fields, proc.stdout[-900:], proc.stderr[-900:])

    suffix = "dat" if ascii_grid else "xml.gz"
    rng = np.random.default_rng(12)
    x = np.zeros((20,8))
    x[:, :2] = rng.uniform([32, 18], [39, 24], size=(20,2))
    for k in (1,2,3):
        path = root/f"overlap-grid-{k}.{suffix}"
        post = root/f"posterior_samples-{k}.dat"
        if ascii_grid:
            hp.write_table(str(path), hp.build_column_list(), np.column_stack((np.zeros((20,2)), x)))
            post.symlink_to(path)
        else:
            points = []
            for row in x:
                p = ls.ChooseWaveformParams()
                p.m1, p.m2 = row[:2]*lal.MSUN_SI
                p.s1x = p.s1y = p.s1z = p.s2x = p.s2y = p.s2z = 0.
                points.append(p)
            ls.ChooseWaveformParams_array_to_xml(points, fname=str(path))
            np.savetxt(post, x, header=" ".join(ff.fc.KEY))
        if k == 3:
            break
        serial, write = pb.grid(path)
        for j in range(2):
            worker = root/f"iteration_{k-1}_cip/overlap-grid-{k}-{j}.{suffix}"
            write(worker, np.arange(j, 20, 2))
            pb.freeze(worker, np.ones(10), 0., 1.)
            raw = root/f"iteration_{k}_ile/CME_out-0-17-{j}.xml_0_.dat"
            if ascii_grid:
                hp.write_table(str(raw), hp.build_column_list(),
                               np.column_stack((np.ones((8,2)),serial[:8])))
            else:
                np.savetxt(raw, np.column_stack((np.arange(8), serial[:8], np.ones((8,4)))))
        run("fit_weights.sub", k)
    for k in (1, 2):
        run("PUFF.sub", k)
        assert (root/f"fit_weights-{k}/puff.npz").is_file()
    run("test.sub", 3, 1)
    assert json.loads((root/"fit_convergence-3.json").read_text())["passed"]


def test_prefix_is_explicit(tmp_path):
    k = 1
    x = grid(tmp_path, k, 0.)
    folder = tmp_path/"fit_weights-1"
    folder.rename(tmp_path/"complete")
    rowfile = next((tmp_path/"iteration_1_ile").glob("CME*.dat"))
    rows = np.loadtxt(rowfile)[-30:]
    np.savetxt(rowfile, rows)
    with pytest.raises(ValueError, match="coverage"):
        ff.prepare(tmp_path, k, "xml.gz", 1)
    ff.prepare(tmp_path, k, "xml.gz", 1, 30)
    _, coords, _, mass = ff.fc.load_weights(folder, tmp_path/"overlap-grid-1.xml.gz")
    np.testing.assert_array_equal(coords, x[:30])
    np.testing.assert_allclose(mass, np.full(30, 1/30))
    rows[0, 9] += 1
    np.savetxt(rowfile, rows)
    with pytest.raises(ValueError, match="changed"):
        ff.prepare(tmp_path, k, "xml.gz", 1, 30)


def test_nested_fetch_reordered_and_capped(tmp_path):
    from RIFT.misc import hyperpipeline_io as hp
    inner = tmp_path/"iteration_4_cip"
    inner.mkdir()
    (tmp_path/"internal_fetch_from_4.json").write_text("{}")
    x = np.zeros((18,8))
    x[:,0], x[:,1] = np.arange(30.,48.), 20.
    rows = np.column_stack((np.arange(18.), np.ones(18), x))
    def save(path, body):
        hp.write_table(str(path), hp.build_column_list(), body)
    save(inner/"overlap-grid-2.dat", rows[:2])
    save(inner/"overlap-grid-10.dat", rows)
    workers = inner/"iteration_9_cip"
    workers.mkdir()
    for j in (0,1):
        path = workers/f"overlap-grid-10-{j}.dat"
        save(path, rows[j::2])
        pb.freeze(path, rows[j::2,0], 0., 1.)
    ids = [15, 2, 8, 1, 17, 12]
    save(tmp_path/"overlap-grid-5.dat", rows[ids])
    ile = tmp_path/"iteration_5_ile"
    ile.mkdir()
    measured = rows[ids[::-1]]
    measured[:,0] += 3.
    save(ile/"CME_out-0-1-0.xml_0_.dat", measured)
    folder = ff.prepare(tmp_path, 5, "dat", 1)
    _, _, delta, _ = ff.fc.load_weights(folder, tmp_path/"overlap-grid-5.dat")
    np.testing.assert_array_equal(delta, np.full(6, 3.))

"""Adversarial parent association and native selector -> puff round trip."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import numpy as np

from RIFT.misc.puff_target import select_parents

CODE = Path(__file__).resolve().parents[1]


def fixture():
    rng = np.random.default_rng(821)
    n = 100
    x = rng.uniform(-.12, .12, (n, 8))
    x[:, 0] += 36.
    x[:, 1] += 19.
    # Same masses and five identical spin coordinates. Require all eight.
    x[1, :-1] = x[0, :-1]
    x[2, 2] = 0.
    fit = 900. - 2 * np.arange(n)
    # Repeated event ID is deliberate: only physical keys identify a row.
    ile = np.column_stack((np.zeros(n), x, fit + np.arange(n) / 10,
                           np.full(n, .17), np.full(n, 100), np.full(n, 10)))
    return x, fit, ile


class TargetTest(unittest.TestCase):
    def test_relative_not_absolute_and_real4_precision(self):
        x, fit, ile = fixture()
        ile[:, 1:9] = x.astype(np.float32)
        chosen = select_parents(x, fit, ile[::-1], 10, 71)
        np.testing.assert_array_equal(np.sort(chosen), np.arange(90, 100))
        # Keep one of the near-identical mass/spin rows, never its twin.
        ile[1, 9] += 20
        chosen = select_parents(x, fit, ile[::-1], 1, 71, fraction=.01)
        np.testing.assert_array_equal(chosen, [1])

    def test_reproducibility_and_shift_invariance(self):
        x, fit, ile = fixture()
        for strategy in ('top', 'local'):
            a = select_parents(x, fit, ile, 7, 17, strategy=strategy)
            b = select_parents(x, fit + 1024, ile[::-1], 7, 17, strategy=strategy)
            np.testing.assert_array_equal(a, b)
            self.assertEqual(len(np.unique(a)), 7)

    def test_local_prefers_supported_region_over_isolated_spike(self):
        # Deliberately aligned: several intrinsic dimensions have zero variance.
        x = np.zeros((100, 8))
        x[:, 0] = 40.
        x[:, 1] = 20 + np.arange(100) / 100
        fit = np.zeros(100)
        residual = np.full(100, -20.)
        residual[0] = 5.
        residual[30:60] = 4.
        ile = np.column_stack((np.zeros(100), x, residual, np.ones((100, 3))))
        top, = select_parents(x, fit, ile, 1, 101, fraction=.01)
        local, = select_parents(x, fit, ile, 1, 101, fraction=.01,
                                strategy="local", neighbors=4)
        self.assertEqual(top, 0)
        self.assertIn(local, range(30, 60))
        for k in (0, len(x)):
            with self.assertRaises(ValueError):
                select_parents(x, fit, ile, 1, 101, strategy="local", neighbors=k)

    def test_bad_associations(self):
        x, fit, ile = fixture()
        bad_fit = fit.copy()
        bad_fit[1] = np.nan
        for f, rows in [(bad_fit, ile), (fit[:-1], ile), (np.r_[fit, 0], ile),
                        (fit, ile[1:]), (fit, ile[:, :-1]),
                        (fit, np.vstack((ile[1:], ile[1])))]:
            with self.assertRaises(ValueError):
                select_parents(x, f, rows, 2, 17)
        for column in range(1, 10):
            rows = ile.copy()
            if column == 9:
                rows[0, column] = np.inf
            else:
                rows[0, column] += .002
            with self.assertRaises(ValueError, msg=str(column)):
                select_parents(x, fit, rows, 2, 17)
        invalid = ile.copy()
        invalid[3, 10] = -1
        with self.assertRaises(ValueError):
            select_parents(x, fit, invalid, 1, 17)
        x[1] = x[0]
        ile[1] = ile[0]
        with self.assertRaises(ValueError):
            select_parents(x, fit, ile, 2, 17)

    def test_invalid_budget(self):
        x, fit, ile = fixture()
        for n, fraction in [(11, .1), (0, .1), (1, 0), (1, 1.2), (1, np.nan)]:
            with self.assertRaises(ValueError):
                select_parents(x, fit, ile, n, 17, fraction=fraction)

    def test_native_handoff(self):
        import lal
        from RIFT import lalsimutils as lsu
        x, fit, ile = fixture()
        points = []
        for i, row in enumerate(x):
            p = lsu.ChooseWaveformParams()
            p.m1, p.m2 = row[:2] * lal.MSUN_SI
            p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z = row[2:]
            p.fmin = 19.
            p.phiref = i / 100.
            points.append(p)
        env = dict(os.environ, GW_SURROGATE='', PYTHONPATH=str(CODE))
        env.pop('RIFT_HYPERPIPELINE_FORMAT', None)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def cli(name, *args, success=True):
                result = subprocess.run([sys.executable, str(CODE / 'bin' / name), *args],
                                        cwd=tmp, env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)

            def read(name):
                rows = lsu.xml_to_ChooseWaveformParams_array(str(root / name))
                return np.array([[p.m1/lal.MSUN_SI, p.m2/lal.MSUN_SI, p.s1x, p.s1y,
                                  p.s1z, p.s2x, p.s2y, p.s2z, p.fmin, p.phiref] for p in rows])

            lsu.ChooseWaveformParams_array_to_xml(points, fname=str(root / 'parents'))
            np.savetxt(root / 'fit.dat', fit)
            np.savetxt(root / 'ile.dat', ile[::-1])
            args = ['util_TargetPuffParents.py', '--parents', 'parents.xml.gz',
                    '--fit-log-likelihood', 'fit.dat', '--ile', 'ile.dat',
                    '--output', 'selected.xml.gz', '--count', '10', '--seed', '42']
            cli(*args)
            selected = read('selected.xml.gz')
            from RIFT.misc.puff_batch import freeze
            freeze(root / "parents.xml.gz", fit, 0., 1.)
            bound = args.copy()
            bound[3:5] = ["--frozen-export", "parents.xml.gz"]
            bound[8] = "keyed.xml.gz"
            cli(*bound)
            np.testing.assert_array_equal(selected, read("keyed.xml.gz"))
            order = np.argsort(selected[:, -1])
            np.testing.assert_allclose(selected[order], read('parents.xml.gz')[-10:], rtol=2e-7)
            cli('util_ParameterPuffball.py', '--inj-file', 'selected.xml.gz',
                '--covariance-inj-file', 'parents.xml.gz', '--inj-file-out', 'children',
                '--random-seed', '801', '--puff-factor', '0.35',
                '--parameter', 'mc', '--parameter', 'eta',
                '--parameter', 's1z', '--parameter', 's2z')
            children = read('children.xml.gz')
            self.assertEqual(children.shape, selected.shape)
            fixed = [2, 3, 5, 6, 8, 9]
            np.testing.assert_allclose(children[:, fixed], selected[:, fixed], rtol=2e-7)
            self.assertTrue(np.all(np.any(children[:, [4, 7]] != selected[:, [4, 7]], axis=1)))
            # A capped XML and an uncapped fit stream must not be silently zipped.
            np.savetxt(root / 'fit.dat', np.r_[fit, 0])
            args[8] = 'bad.xml.gz'
            cli(*args, success=False)
            self.assertFalse((root / 'bad.xml.gz').exists())


def test_measured_support_and_repeated_copies():
    import pytest
    from RIFT.misc.puff_batch import targets
    x, fit, ile = fixture()
    # A spike must survive every repeat and have supporting neighbors.
    data = ile[:, 1:11].copy()
    data[:, 8] = fit - 1
    data[:, 9] = .2
    data[0, 8] = fit[0] + 40
    pool, info = targets(x, fit, data, 1)
    assert info["fallback"] and len(pool) == len(x)
    data[:, 8] = fit + 2
    repeat = data.copy()
    repeat[0, 8] = fit[0] - 2
    both = np.vstack((repeat, data))
    pool, info = targets(x, fit, both[::-1], 2)
    assert not info["fallback"] and 0 not in pool
    np.testing.assert_equal(pool, targets(x, fit, both, 2)[0])
    for rows in (both[:-1], np.vstack([both, data[0]]), np.vstack([both[1:], data[1]])):
        with pytest.raises(ValueError, match="incomplete"):
            targets(x, fit, rows, 2)
    both[0, 9] = -1
    with pytest.raises(ValueError, match="uncertainty"):
        targets(x, fit, both, 2)


def test_frozen_worker_identity(tmp_path):
    import pytest
    from RIFT.misc import hyperpipeline_io as hp
    from RIFT.misc.puff_batch import freeze, frozen_values
    x, fit, _ = fixture()
    workers = []
    for i, ids in enumerate((np.arange(0, len(x), 2), np.arange(1, len(x), 2))):
        p = tmp_path / f"parents-{i}.dat"
        hp.write_table(str(p), hp.build_column_list(),
                       np.column_stack((fit[ids], np.zeros(len(ids)), x[ids])))
        freeze(p, .5 * fit[ids] - 90., 90, .5)
        workers.append(p)
    np.testing.assert_allclose(frozen_values(workers[::-1], x[::-1]), fit[::-1])
    with pytest.raises(ValueError, match="missing"):
        frozen_values(workers[:1], x)
    with pytest.raises(ValueError, match="invalid frozen"):
        freeze(workers[0], fit, 0, 1)
    with pytest.raises(ValueError, match="scale"):
        freeze(workers[0], fit[::2], 0, np.inf)
    workers[0].write_bytes(workers[0].read_bytes() + b"\n")
    with pytest.raises(ValueError, match="stale"):
        frozen_values(workers, x)


def test_native_dag_batch(tmp_path):
    import json
    import lal
    from RIFT import lalsimutils as ls
    from RIFT.misc.puff_batch import freeze, grid
    from test_cip_placement import build
    import shlex

    for ascii_grid in (True, False):
        root = tmp_path / str(ascii_grid)
        build(root, [], ascii_grid=ascii_grid, target=True)
        assert "--internal-puff-grid 1" in (root / "CIP_worker0.sub").read_text()
        assert "placement_" not in (root / "test.sub").read_text()
        assert "placement_" not in (root / "evidence.sub").read_text()
        dag = [s.split() for s in next(root.glob("*.dag")).read_text().splitlines()]
        jobs = {line[1]: line[2] for line in dag if line and line[0] == "JOB"}
        edges = [(line[1], line[3]) for line in dag if line and line[0] == "PARENT"]
        target, = [key for key in jobs if jobs[key] == "placement_2_puff.sub"]
        assert [jobs[a] for a, b in edges if b == target] == ["test.sub"]
        nodes = [b for a, b in edges if a == target]
        assert len(nodes) == (3 if ascii_grid else 2)
        for n in nodes:
            assert jobs[n] == "ILE_placement_2_puff.sub"
            assert [jobs[b] for a, b in edges if a == n] == ["join.sub"]
        job = dict(line.split(" = ", 1) for line in (root / jobs[target]).read_text().splitlines()
                   if " = " in line)
        sub = [sys.executable, job["executable"], *shlex.split(job["arguments"].strip('"'))]
        cfg = json.loads(Path(sub[-1]).read_text())
        assert cfg["copies"] == 2
        from RIFT.misc import hyperpipeline_io as hp
        x, fit, ile = fixture()
        x, fit, ile = x[:10], fit[:10], ile[:8]
        suffix = cfg["suffix"]
        def save(path, ids):
            if ascii_grid:
                hp.write_table(str(path), hp.build_column_list(),
                               np.column_stack((fit[ids], np.zeros(len(ids)), x[ids])))
            else:
                points = []
                for row in x[ids]:
                    p = ls.ChooseWaveformParams()
                    p.m1, p.m2 = row[:2] * lal.MSUN_SI
                    p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z = row[2:]
                    points.append(p)
                ls.ChooseWaveformParams_array_to_xml(points, fname=str(path))
        for i in (1, 2):
            save(root / f"overlap-grid-{i}.{suffix}", np.arange(len(x)))
        for i in range(2):
            path = root / "iteration_0_cip" / f"overlap-grid-1-{i}.{suffix}"
            ids = np.arange(i, len(x), 2)
            save(path, ids)
            freeze(path, fit[ids], 0, 1)
        for i in range(2):
            path = root / "iteration_1_ile" / f"CME_out-0-17-{i}.xml_0_.dat"
            data = np.column_stack((ile[:, 9:11], x[:len(ile)]))
            if ascii_grid:
                hp.write_table(str(path), hp.build_column_list(), data[::-1])
                hp.write_table(str(root / "all.net"), hp.build_column_list(), data)
            else:
                np.savetxt(path, ile[::-1])
                np.savetxt(root / "all.net", ile)
        def run():
            return subprocess.run(sub, cwd=job["initialdir"], timeout=90, text=True,
                                  env=dict(os.environ, PYTHONPATH=str(CODE),
                                           RIFT_HYPERPIPELINE_FORMAT=str(int(ascii_grid))),
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        result = run()
        assert result.returncode == 0, result.stdout[-2000:]
        child, _ = grid(Path(cfg["output"]))
        receipt = json.loads((Path(cfg["output"]).parent / "puff.json").read_text())
        assert receipt["exported"] == 10 and receipt["scheduled"] == 8
        assert len(np.unique(child, axis=0)) == 3
        assert not set(map(tuple, child.round(5))) & set(map(tuple, x.round(5)))
        path.unlink()
        bad = run()
        assert bad.returncode and "incomplete" in bad.stdout


def test_puff_schedule_rejects_unmeasured_grids():
    import pytest
    from RIFT.misc.cip_placement import puff_schedule
    for specs in (["1:2:3"], ["2:0:3"], ["4:2:3"], ["2:1:-1"], ["3:2:9", "3:2:10"]):
        with pytest.raises(ValueError):
            puff_schedule(specs, 0, 4)
    with pytest.raises(ValueError):
        puff_schedule(["2:1:3"], 1, 4)


def test_repeated_physical_parent_has_one_vote():
    import pytest
    from RIFT.misc.puff_batch import targets
    x, fit, ile = fixture()
    data = ile[:, 1:11]
    A = np.vstack((x, x[5]))
    y = np.append(fit, fit[5])
    observed = np.vstack((data, data[5]))
    _, receipt = targets(A, y, observed, 1)
    assert len(receipt["parent_rows"]) == len(x)
    y[-1] += 1
    with pytest.raises(ValueError, match="conflicting"):
        targets(A, y, observed, 1)


if __name__ == '__main__':
    unittest.main()

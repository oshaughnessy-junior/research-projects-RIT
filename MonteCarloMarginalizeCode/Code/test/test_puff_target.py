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


if __name__ == '__main__':
    unittest.main()

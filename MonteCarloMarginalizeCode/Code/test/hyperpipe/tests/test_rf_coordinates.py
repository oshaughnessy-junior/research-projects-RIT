"""Invariants for the optional Hyperpipe RF feature."""
import unittest

import numpy as np

from RIFT.hyperpipe.rf_coordinates import _crossfit, _pilot, discover


class Discovery(unittest.TestCase):
    def setUp(self):
        self.x = np.random.default_rng(41).normal(size=(576, 8))
        self.y = -np.sum((self.x[:, :2] + self.x[:, 2:4])**2, axis=1)
        self.names = list('abcdefgh')

    def test_weighted_leaves(self):
        x = self.x.copy()
        x[::2] = x[1::2]
        w = np.linspace(.1, 10, len(x))
        folds = np.array_split(np.arange(len(x)), 3)
        h = _crossfit(x, self.y, w, folds, 9)
        self.assertFalse(h.diagonal().any())
        for k, ids in enumerate(folds):
            train = np.setdiff1d(np.arange(len(x)), ids)
            model = _pilot(x[train], self.y[train], w[train], 9+k)
            np.testing.assert_allclose((h @ self.y)[ids], model.predict(x[ids]), atol=1e-10)
            self.assertEqual(h[ids][:, ids].nnz, 0)

    def test_recovers_subset(self):
        p, info = discover(self.x, self.y, None, self.names, ['a,b,c,d,e,f'], 41)
        self.assertIn(list('abcd'), [t['columns'] for t in info['trials']])
        self.assertIsNotNone(p)
        np.testing.assert_allclose(p.matrix @ p.matrix, p.matrix, atol=1e-10)
        new = np.random.default_rng(12).normal(size=(200, 8))
        z = p.append(new)
        np.testing.assert_array_equal(z[:, :-1], new)
        target = np.sum((new[:, :2] + new[:, 2:4])**2, axis=1)
        self.assertGreater(np.corrcoef(z[:, -1], target)[0, 1], .95)

    def test_null_and_duplicate_rows(self):
        x = np.repeat(self.x, 2, axis=0)
        p, report = discover(x, np.zeros(len(x)), None, self.names, ['a,b'], 1)
        self.assertIsNone(p)
        self.assertEqual(report['training']+report['validation'], len(self.x))

    def test_fit_pair_only(self):
        x = self.x.copy()
        truth = -(x[:, 2] + .6*x[:, 5])**2
        p, report = discover(x, truth, None, self.names, ['f,c'], 4, rotate=True)
        self.assertEqual(report['selected'], 0)
        self.assertEqual(p.indices, (2, 5))
        z = p.transform(x)
        self.assertEqual(z.shape, x.shape)
        np.testing.assert_array_equal(x, self.x)
        keep = [0, 1, 3, 4, 6, 7]
        np.testing.assert_array_equal(z[:, keep], x[:, keep])
        np.testing.assert_allclose(z[:, p.indices] @ p.matrix.T, x[:, p.indices], atol=1e-12)
        self.assertAlmostEqual(np.linalg.det(p.matrix), 1.)
        self.assertAlmostEqual(p.matrix[1, 0]/p.matrix[0, 0], .6, delta=.05)
        self.assertIsNone(discover(x, 0*truth, None, self.names, ['a,b'], rotate=True)[0])
        with self.assertRaises(ValueError):
            discover(x, truth, None, self.names, ['a,b,c'], rotate=True)

    def test_window_cutoff_and_scoring(self):
        ids = np.random.default_rng(4).permutation(
            np.unique(self.x.astype('f'), axis=0, return_index=True)[1])
        n = len(ids)//5
        v, t = ids[:n], ids[n:]
        y = self.y.copy()*5
        y[v[0]] = 1000.  # A validation outlier cannot set the cutoff.
        cutoff = y[t].max() - 15
        y[v[1]] = cutoff
        _, report = discover(self.x, y, None, self.names, ['a,b'], 4, rotate=True, window=15)
        self.assertEqual(report['local_training'], sum(y[t] >= cutoff))
        used = v[y[v] >= cutoff]
        self.assertEqual(report['local_validation'], len(used))
        base = _pilot(self.x[t], y[t], np.full(len(t), 1e6), 4)
        expected = np.mean((base.predict(self.x[used])-y[used])**2)
        self.assertAlmostEqual(report['baseline_mse'], expected)
        _, full = discover(self.x, y, None, self.names, ['a,b'], 4, rotate=True)
        self.assertFalse(np.allclose(report['trials'][0]['matrix'], full['trials'][0]['matrix']))
        _, shifted = discover(self.x, y+128., None, self.names, ['a,b'], 4, rotate=True, window=15)
        self.assertEqual(shifted['local_training'], report['local_training'])

    def test_sparse_and_invalid_windows(self):
        p, report = discover(self.x, self.y, None, self.names, ['a,b'], rotate=True, window=1e-8)
        self.assertIsNone(p)
        self.assertEqual(report['reason'], 'sparse window')
        for w in (0, -1, np.nan, np.inf):
            with self.assertRaises(ValueError):
                discover(self.x, self.y, None, self.names, ['a,b'], rotate=True, window=w)
        with self.assertRaises(ValueError):
            discover(self.x, self.y, None, self.names, ['a,b'], window=15)

    def test_bad_input(self):
        for group in ('a', 'a,a', 'a,missing'):
            with self.assertRaises(ValueError):
                discover(self.x, self.y, None, self.names, [group])
        with self.assertRaises(ValueError):
            discover(self.x[:10], self.y[:10], None, self.names, ['a,b'])


if __name__ == '__main__':
    unittest.main()

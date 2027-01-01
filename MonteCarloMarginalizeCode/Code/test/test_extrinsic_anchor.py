"""Regression checks for the experimental six-dimensional anchor method."""

import numpy as np
import unittest

from RIFT.likelihood.extrinsic_anchor import (
    Anchor,
    bridge,
    draw_anchor,
    predict,
    transfer,
)


class TestAnchor(unittest.TestCase):
    def test_prior_and_reproducibility(self):
        def constant(x):
            assert np.all((0 <= x) & (x <= 1))
            return np.zeros(len(x))

        a = draw_anchor(constant, n=16384, seed=991)
        assert abs(a.log_normalizer) < 0.04
        np.testing.assert_allclose(a.samples.mean(axis=0), 0.5, atol=0.04)
        assert not a.samples.flags.writeable
        b = draw_anchor(constant, n=16384, seed=991)
        np.testing.assert_array_equal(a.samples, b.samples)
        self.assertAlmostEqual(
            transfer(a, lambda x: constant(x) + 1000).log_ratio, 1000
        )

    def test_exact_discrete_bridge_and_prediction(self):
        # Uniform prior on three states and exact posterior frequencies.
        a = np.array([6, 3, 3])
        b = np.array([2, 4, 6])

        def model(counts, offset):
            def evaluate(x):
                return np.log(counts[(3 * x[:, 0]).astype(int)]) + offset

            x = np.zeros((12, 6))
            x[:, 0] = np.repeat((np.arange(3) + 0.5) / 3, counts)
            return Anchor(x, evaluate(x), np.log(4) + offset, 12), evaluate

        left, f = model(a, 0.0)
        right, g = model(b, 0.21)
        self.assertAlmostEqual(bridge(left, right, f, g), 0.21)
        self.assertAlmostEqual(bridge(right, left, g, f), -0.21)
        self.assertAlmostEqual(transfer(left, g).log_ratio, 0.21)
        self.assertAlmostEqual(
            predict([left, right], g, min_ess_fraction=0.1, max_weight=1),
            right.log_normalizer,
        )

    def test_linear_average_and_overlap_guard(self):
        x = np.zeros((512, 6))
        x[0, 0] = 1

        def flat(x):
            return np.zeros(len(x))

        anchors = [Anchor(x, flat(x), np.log(z), 512) for z in (1, 9)]
        self.assertAlmostEqual(predict(anchors, flat), np.log(5))
        with self.assertRaisesRegex(ValueError, "overlap"):
            predict(anchors, lambda x: 100 * x[:, 0])
        with self.assertRaisesRegex(ValueError, "no anchors"):
            predict([], flat)
        with self.assertRaisesRegex(ValueError, "equal counts"):
            bridge(anchors[0], Anchor(x[:-1], flat(x[:-1]), 0, 511), flat, flat)

    def test_bad_callback(self):
        for bad in [lambda x: 0.0, lambda x: np.full(len(x), np.nan)]:
            with self.assertRaisesRegex(ValueError, "finite"):
                draw_anchor(bad, n=4, seed=1)


if __name__ == "__main__":
    unittest.main()

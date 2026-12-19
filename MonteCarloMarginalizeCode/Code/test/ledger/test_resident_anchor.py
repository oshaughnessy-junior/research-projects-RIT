"""Checks that do not need a GPU or an event."""
import numpy as np
import pytest
from RIFT.ledger.backends import engine_settings, get_backend
from RIFT.ledger.backends.cupy_anchor import angles, partition
from RIFT.ledger.controller import anchor_summary
from RIFT.likelihood.extrinsic_anchor import Anchor, draw_angular_anchor


@pytest.mark.parametrize("target", [[1, 3], [101, 2], [1e-22, 1e4]])
@pytest.mark.parametrize("cutoff", [-100., 0., 110.])
def test_exact_strata(target, cutoff):
    # Two equal prior atoms. Source likelihood [1,3], fresh proposal [2/3,1/3].
    a, b = target
    bank = Anchor(np.zeros((4, 5)), np.log([1, 3, 3, 3]), np.log(2), 4)
    left, right, diag = partition(
        bank, np.log([a, b, b, b]), np.log([a, a, b]), np.log([1, 1, 3]),
        np.log([.75, .75, 1.5]), cutoff)
    assert np.isclose(np.exp(bank.log_normalizer + diag.log_ratio), np.exp(left).sum(), atol=0)
    assert np.isclose(np.exp(left[0]) + np.exp(right[:2]).sum(), a / 2, atol=0)
    assert np.isclose(np.exp(left[1:]).sum() + np.exp(right[2]), b / 2, atol=0)


def test_angular_prior_and_seed():
    def draw(seed):
        return draw_angular_anchor(lambda x: np.full(len(x), 11.), n=256, seed=seed)
    bank = draw(7)
    assert np.isclose(bank.log_normalizer, 11)
    assert np.array_equal(bank.samples, draw(7).samples)
    assert not np.array_equal(bank.samples, draw(8).samples)
    assert bank.samples.shape == (256, 5)
    assert np.all((bank.samples >= 0) & (bank.samples <= 1))
    assert np.allclose(angles([[.5, .5, 0., .25, .75]], np),
                       np.array([1, 0, 1.5, 1, .25])[:, None] * np.pi)


def test_banks():
    rows = {(1, 0, 0): dict(status="OK", lnL=1, point={})}
    groups = [dict(lnZ=0), dict(lnZ=np.log(3))]
    for i in range(2):
        rows[2, i, 0] = dict(status="OK", anchor=dict(source=[1, 0, 0], bank=str(i)))
    assert np.isclose(anchor_summary(rows, 2, groups)["stream_se"], .5)
    rows[2, 0, 1] = rows[2, 1, 0]
    with pytest.raises(ValueError):
        anchor_summary(rows, 2, groups)
    del rows[2, 0, 0]
    with pytest.raises(ValueError):
        anchor_summary(rows, 2, groups)
    rows[2, 0, 1] = dict(status="OK")
    with pytest.raises(ValueError):
        anchor_summary(rows, 2, groups)


def test_settings():
    assert engine_settings("cupy-anchor", environ={}) == engine_settings("cupy-noloop-2dsky", environ={})
    assert get_backend("cupy-anchor").name == "cupy-anchor"

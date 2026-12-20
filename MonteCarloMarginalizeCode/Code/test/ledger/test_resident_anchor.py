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


def test_local_anchors_are_learning_only_and_replayable():
    from RIFT.ledger.backends.cupy_anchor import Neighborhoods

    rows = {(1, 0, i): dict(status="OK", point=[25+i, 15, 0, 0, .02*i, 0, 0, 0],
                            lnL=float(i)) for i in range(16)}
    refs = Neighborhoods(rows, 2)
    assert len(set(k for k, _, _ in refs.sources)) == 4
    for s in range(2):
        for i, (key, point, _) in enumerate(refs.sources):
            assert refs.nearest(point)[0] == key
            rows[2, s, i] = dict(status="OK", point=point, lnL=1e6,
                                  anchor=dict(source=key, bank=f"{s}-{i}"))
    groups = [dict(lnZ=1.)] * 2
    summary = anchor_summary(rows, 2, groups, local=True)
    assert len(summary["banks"]) == 8
    assert summary == anchor_summary(dict(reversed(list(rows.items()))), 2, groups, local=True)
    rows[2, 1, 0]["anchor"]["bank"] = "0-0"
    with pytest.raises(ValueError):
        anchor_summary(rows, 2, groups, local=True)
    rows[2, 1, 0]["anchor"] = dict(source=refs.sources[1][0], bank="1-0")
    with pytest.raises(ValueError):
        anchor_summary(rows, 2, groups, local=True)


def test_local_guards():
    from RIFT.ledger.backends.cupy_anchor import Neighborhoods

    backend = get_backend("cupy-local-anchor")
    assert backend.local
    with pytest.raises(ValueError):
        backend.initialize([], {})
    with pytest.raises(ValueError):
        Neighborhoods({}, 2)
    with pytest.raises(ValueError):
        Neighborhoods({(1, 0, i): dict(status="OK", lnL=1., point=[30, 20]+[0]*6)
                       for i in range(6)}, 2)

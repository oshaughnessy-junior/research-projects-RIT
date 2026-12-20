from types import SimpleNamespace

import numpy as np
import pytest

from anchor_similarity import response, similarities, unit, waveform


def test_phase_and_mode_order():
    def mode(z):
        return SimpleNamespace(data=SimpleNamespace(data=np.array([z])))
    a = waveform({2: mode(1j), 1: mode(1)})
    b = waveform({1: mode(1), 2: mode(1j)})
    c = waveform({1: mode(-1), 2: mode(-1j)})
    assert np.allclose(similarities(a, [b, c]), [1, -1])
    with pytest.raises(ValueError):
        similarities(a, [waveform({1: mode(1)})])


def test_detector_affinity_and_proposal_correction():
    a = response(np.log([1, 3]) + 1000, np.log([3, 1]))
    assert np.allclose(a, np.sqrt([.5, .5]))
    b = response([0, -2000], [0, 0])
    assert np.allclose(similarities(((), a), [((), a), ((), b)]), [1, np.sqrt(.5)])
    with pytest.raises(ValueError):
        unit(np.zeros(2))

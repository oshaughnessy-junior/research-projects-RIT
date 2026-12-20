"""tfwaves bridge contracts without model downloads or detector dependencies."""
from dataclasses import replace
import os
from types import SimpleNamespace

import numpy as np
import pytest

from RIFT.LISA import emri_tfwaves as tf
from RIFT.LISA.emri_observation import AETObservation, distance_curve


def observation(device='cpu'):
    return AETObservation(dt=tf.DT, samples=tf.N, first_sample=tf.N,
                          bins=[np.arange(95, 106)]*8, psd=np.full((3, 88), 2.),
                          device=device)


@pytest.mark.parametrize('device', ['cpu', 'gpu'])
@pytest.mark.parametrize('tail', [0, 7])
def test_transfer_and_fallback(device, tail):
    if device == 'gpu' and os.getenv('RIFT_EMRI_GPU_TEST') != '1':
        pytest.skip('requires physical CUDA')
    obs = observation(device)
    xp = obs.xp
    rng = np.random.default_rng(261226755)
    size = obs.offsets[8-tail]

    def complex_array(shape):
        return rng.normal(size=shape)+1j*rng.normal(size=shape)

    a = complex_array((size, 6))
    m = complex_array((size, 3, 6))
    y = rng.normal(size=(tail, 3, tf.N))
    prepared = tf.PreparedResponse(1, obs.bins, a, m, y)
    model = prepared.evaluate(obs)
    assert model.shape == (3, 88) and isinstance(model, xp.ndarray)
    expected = np.stack([matrix @ v for matrix, v in zip(m, a)], axis=1)*tf.DAY
    if tail:
        dense = [tf.DT*np.fft.rfft(row)[:, 95:106] for row in y]
        expected = np.hstack([expected]+dense)
    expected *= np.sqrt(2/tf.DAY)
    host = xp.asnumpy if device == 'gpu' else np.asarray
    np.testing.assert_allclose(host(model), expected, rtol=1e-11, atol=1e-10)
    data = xp.asarray(.9*expected)
    moments = obs.distance_moments(data, model)
    curve = distance_curve(moments, xp.asarray([.8, 1., 1.2]), device=device)
    truth = [-.5*np.linalg.norm(.9*expected-expected/x)**2 for x in (.8, 1., 1.2)]
    np.testing.assert_allclose(host(curve), truth, rtol=1e-11)
    with pytest.raises(ValueError, match='support'):
        replace(prepared, bins=obs.bins[:-1]+(tuple(range(96, 107)),)).evaluate(obs)
    with pytest.raises(ValueError, match='epoch'):
        replace(prepared, first_day=2).evaluate(obs)
    with pytest.raises(ValueError, match='dimensions'):
        replace(prepared, arms=a[:-1]).evaluate(obs)


def test_switch_reuses_trajectory_and_checks_support(monkeypatch, tmp_path):
    source = tf.kerr.KerrSource(1e6, 10., .8, 7., .1, 1., 1., 2., 1., 2., 0., 0.)
    obs = observation()
    orbit = tmp_path/'orbit'
    orbit.touch()
    versions = {'tfwaves': '1.0.0', 'fastemriwaveforms': '2.0.0',
                'fastlisaresponse': '1.1.17', 'lisaanalysistools': '1.2.8'}
    monkeypatch.setattr(tf, 'version', versions.__getitem__)
    monkeypatch.setattr(tf.kerr, '_verify', lambda *args: None)
    calls = []

    def strain(t, ssb):
        assert ssb and t[0] == 2*tf.DAY-tf.PAD*tf.DT
        assert t[-1] == 9*tf.DAY+(tf.PAD-1)*tf.DT
        return np.full(len(t), 1-2j)

    wave = SimpleNamespace(compute_frequencies=lambda mid: np.full((1, 8), 100/tf.DAY),
                           compute_strain=strain)
    monkeypatch.setattr(tf, '_trajectory', lambda *args: wave)

    def window(w, src, path, mid, strips, keep):
        assert w is wave and src == source
        calls.append(mid)
        np.testing.assert_array_equal(strips[0], keep)
        return np.ones((11, 6)), np.ones((11, 3, 6))

    def response(a, start, count, path, src):
        assert start == 2*tf.N-tf.PAD and count == 7
        np.testing.assert_array_equal(a, 1+2j)
        return np.ones((7, 3, tf.N))

    monkeypatch.setattr(tf, '_window', window)
    monkeypatch.setattr(tf.kerr, '_response', response)
    args = source, [(2, 2, 0, 0)], orbit, obs
    prepared = tf.prepare_tfwaves(*args, dense_tail_days=7)
    assert calls == [1.5*tf.DAY] and prepared.tail.shape[0] == 7
    assert tf.prepare_tfwaves(*args).tail.shape[0] == 0
    assert len(calls) == 9
    wave.compute_frequencies = lambda mid: np.full((1, 8), 101/tf.DAY)
    with pytest.raises(ValueError, match='support changed'):
        tf.prepare_tfwaves(*args)
    with pytest.raises(ValueError, match='seven'):
        tf.prepare_tfwaves(*args, dense_tail_days=1)

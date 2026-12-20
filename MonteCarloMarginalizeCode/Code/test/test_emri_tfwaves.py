"""tfwaves bridge contracts without model downloads or detector dependencies."""
from dataclasses import replace
import os
import sys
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
                           integrator_spline_t=np.array([0., 10*tf.DAY]),
                           integrator_spline_phase_coeff=np.zeros((1, 3, 8)),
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
    wave.integrator_spline_phase_coeff[0, 0, 1] = 2*np.pi*10*tf.DAY
    with pytest.raises(ValueError, match='Nyquist'):
        tf.prepare_tfwaves(*args, dense_tail_days=7)
    assert len(calls) == 9
    wave.integrator_spline_phase_coeff.fill(0.)
    wave.compute_frequencies = lambda mid: np.full((1, 8), 101/tf.DAY)
    with pytest.raises(ValueError, match='support changed'):
        tf.prepare_tfwaves(*args)
    with pytest.raises(ValueError, match='seven'):
        tf.prepare_tfwaves(*args, dense_tail_days=1)


@pytest.mark.parametrize('field', range(4))
def test_bad_modal_input_rejected_before_tf_sanitization(field, monkeypatch):
    # The first amplitude was silently zeroed by tfwaves in the original fault test.
    modal = [np.ones((2, 1), complex) for _ in range(4)]
    modal[field][0, 0] = np.nan
    wave = SimpleNamespace(compute_amplitudes_and_phases_derivatives=lambda tau: modal)
    # Model the upstream method that masks bad inputs by returning finite zeros.
    stft = SimpleNamespace(_response=SimpleNamespace(), _build_response=lambda *a: None,
                           _build_response_splines=lambda: None,
                           compute_arm_response_tf=lambda **kw: (np.zeros((11, 6)),
                                                                 np.arange(11), np.zeros(11, int)),
                           _get_tdi_matrix=lambda *a: np.ones((11, 1, 3, 6)))
    kernels = SimpleNamespace(ObservationConfig=lambda *a: None, TimeToTFWaveform=lambda *a: stft)
    monkeypatch.setitem(sys.modules, 'tfwaves', SimpleNamespace(stft=kernels))
    source = SimpleNamespace(qS=1., phiS=2.)
    with pytest.raises(ValueError, match='modal input'):
        tf._window(wave, source, 'orbit', 1.5*tf.DAY, np.tile(np.arange(11), (2, 1)), np.arange(11))


def test_strict_arm_merge_and_faults():
    strips = np.array([np.arange(11), np.arange(1, 12)])
    keep = np.arange(12)
    wave = SimpleNamespace(compute_amplitudes_and_phases_derivatives=lambda tau:
                           [np.ones((2, 1))]*4, fact_amplitude_plus=1., fact_amplitude_cross=0.)
    edges = np.ones((2, 6))
    stft = SimpleNamespace(t_bins=np.array([1.]), half_window_time=1., w_sum=1., dt=1.,
                           response_splines={'fplusfcross': lambda t: (edges, edges),
                                             'demidrec': lambda t: (edges, edges*0)},
                           f_bins=keep)
    carrier = np.ones((2, 11, 1, 6))
    kernels = SimpleNamespace(
        _fit_affine_endpoints=lambda a, *args, **kw: (a, a*0),
        _compute_td_kernels=lambda f, a, p, freq, fdot, d, *args, **kw: (carrier, d, 0., 0.))
    arms = tf._strict_arms(stft, wave, strips, keep, kernels)
    np.testing.assert_array_equal(arms[:, 0], [1]+[2]*10+[1])
    carrier[0, 1, 0, 0] = np.inf
    with pytest.raises(ValueError, match='arm kernel'):
        tf._strict_arms(stft, wave, strips, keep, kernels)
    carrier.fill(1.)
    stft.w_sum = 0.
    with np.errstate(divide='ignore'):
        with pytest.raises(ValueError, match='arm contribution'):
            tf._strict_arms(stft, wave, strips, keep, kernels)


@pytest.mark.parametrize('location', ['before', 'leading pad', 'between midpoints', 'trailing pad'])
def test_nyquist_over_full_padded_tail(location):
    # Quadratic carrier 4*f_peak*u*(1-u) on just one DOP853 segment.
    # Both ends are safe and the peak falls outside all midpoint checks.
    a, b = 2*tf.DAY, 9*tf.DAY
    width = tf.PAD*tf.DT
    times = np.array([0., a-width, a, 3*tf.DAY-100., 3*tf.DAY+100., b, b+width])
    idx = {'before': 0, 'leading pad': 1, 'between midpoints': 3, 'trailing pad': 5}[location]
    coeff = np.zeros((len(times)-1, 3, 8))
    # For m=2, integrate the carrier in normalized segment coordinates.
    scale = np.pi*np.diff(times)[idx]*.21
    coeff[idx, 0, 1:4] = scale*np.array([2/3, -2/3, 4/3])
    wave = SimpleNamespace(integrator_spline_t=times, integrator_spline_phase_coeff=coeff)
    if location == 'before':
        tf._check_tail(wave, [(2, 2, 0, 0)], 9, 7)
    else:
        with pytest.raises(ValueError, match='Nyquist'):
            tf._check_tail(wave, [(2, 2, 0, 0)], 9, 7)


def test_independent_parity_rejects_consistent_biased_device_reduction():
    from emri.compare_tfwaves import check_parity

    grid = np.linspace(.6, 1.4, 40001)
    data = np.ones((3, 88), complex)
    model = data*(1+.01j)
    moments = observation().distance_moments(data, model)
    truth = observation().log_likelihood(data, model)
    check_parity(data, model, grid, model, moments, distance_curve(moments, grid), truth)
    moments[1] += 1e-5
    # A curve recalculated from these same device moments agrees but is biased.
    with pytest.raises(AssertionError):
        check_parity(data, model, grid, model, moments, distance_curve(moments, grid), truth)


def test_adaptive_drift_boundary_and_floor():
    centers = np.full((16, 2), 100.1)
    assert tf.adaptive_tail_days(centers) == 7
    centers[5:, 1] = 108.05  # Rounding would trigger too early.
    assert tf.adaptive_tail_days(centers) == 7
    centers[5:, 1] = 108.1
    assert tf.adaptive_tail_days(centers) == 12
    assert tf.adaptive_tail_days(-centers) == 12
    assert tf.adaptive_tail_days(centers[4:]) == 12
    assert tf.adaptive_tail_days(centers[:2]) == 2
    centers[1, 0] = np.nan
    with pytest.raises(ValueError):
        tf.adaptive_tail_days(centers)


@pytest.mark.parametrize('jump,expected_blocks', [
    (0, [(1, 8), (9, 4)]), (2, [(3, 8), (11, 2)]), (10, [(6, 7)])])
def test_adaptive_blocks_and_support(monkeypatch, tmp_path, jump, expected_blocks):
    source = tf.kerr.KerrSource(1e6, 10., .8, 7., .1, 1., 1., 2., 1., 2., 0., 0.)
    centers = np.full(12, 100.)
    centers[jump+1:] += 8.
    bins = [np.arange(int(v)-5, int(v)+6) for v in centers]
    obs = AETObservation(dt=tf.DT, samples=tf.N, first_sample=tf.N, bins=bins,
                         psd=np.ones((3, 132)))
    versions = {'tfwaves': '1.0.0', 'fastemriwaveforms': '2.0.0',
                'fastlisaresponse': '1.1.17', 'lisaanalysistools': '1.2.8'}
    monkeypatch.setattr(tf, 'version', versions.__getitem__)
    monkeypatch.setattr(tf.kerr, '_verify', lambda *args: None)
    wave = SimpleNamespace(compute_frequencies=lambda mid: centers[None, :]/tf.DAY,
                           integrator_spline_t=np.array([0., 14*tf.DAY]),
                           integrator_spline_phase_coeff=np.zeros((1, 3, 8)),
                           compute_strain=lambda t, ssb: np.ones_like(t, complex))
    monkeypatch.setattr(tf, '_trajectory', lambda *args: wave)
    sparse, dense = [], []

    def window(w, src, orbit, mid, strips, keep):
        sparse.append(int(mid/tf.DAY))
        return np.ones((11, 6)), np.ones((11, 3, 6))

    def response(strain, start, count, path, src):
        day, rem = divmod(start+tf.PAD, tf.N)
        assert rem == 0 and len(strain) == count*tf.N+2*tf.PAD
        dense.append((day, count))
        y = np.zeros((count, 3, tf.N))
        y[:, :, 0] = np.arange(day, day+count)[:, None]
        return y

    monkeypatch.setattr(tf, '_window', window)
    monkeypatch.setattr(tf.kerr, '_response', response)
    args = source, [(2, 2, 0, 0)], tmp_path, obs
    with pytest.raises(ValueError, match='either'):
        tf.prepare_tfwaves(*args, adaptive=True, dense_tail_days=7)
    model = tf.prepare_tfwaves(*args, adaptive=True)
    assert dense == expected_blocks
    first = dense[0][0]
    assert sparse == list(range(1, first))
    output = model.evaluate(obs)
    assert output.shape == obs.shape
    np.testing.assert_allclose(output[0, (first-1)*11::11],
                               np.arange(first, 13)*tf.DT*np.sqrt(4/tf.DAY))


@pytest.mark.parametrize('device', ['cpu', 'gpu'])
def test_leakage_diagnostic(device):
    from emri.leakage import diagnostic
    if device == 'gpu' and os.getenv('RIFT_EMRI_GPU_TEST') != '1':
        pytest.skip('requires requested CuPy device')
    obs = observation(device)
    xp = obs.xp
    h = xp.ones(obs.shape, dtype=xp.complex128)
    w = h.copy()
    # A phase-quadrature residual has zero linear distance projection.
    w[:, :11] += 1j
    proxy, flags = diagnostic(obs, h, w)
    np.testing.assert_array_equal(flags, np.arange(2, 9))
    np.testing.assert_array_equal(proxy, np.zeros(8))
    w[:, :11] += .01
    proxy, flags = diagnostic(obs, h, w)
    np.testing.assert_array_equal(flags, np.arange(1, 9))
    assert proxy[0] == pytest.approx(2.576*.01*np.sqrt(33))
    w[0, 0] = xp.nan
    with pytest.raises(ValueError, match='diagnostic'):
        diagnostic(obs, h, w)

def test_all_modes_week_retains_unique_union(monkeypatch, tmp_path):
    source = tf.kerr.KerrSource(1e6, 10., .8, 7., .1, 1., 1., 2., 1., 2., 0., 0.)
    keep = np.arange(95, 110)
    obs = AETObservation(dt=tf.DT, samples=tf.N, first_sample=tf.N,
                         bins=[keep]*8, psd=np.ones((3, 8*len(keep))))
    args = source, [(2, 2, 0, 0), (3, 3, 0, 0)], tmp_path, obs
    for options in ({}, {'adaptive': True}, {'dense_tail_days': 7, 'all_modes': 1}):
        with pytest.raises(ValueError, match='all_modes'):
            tf.prepare_tfwaves(*args, **dict({'all_modes': True}, **options))
    versions = {'tfwaves': '1.0.0', 'fastemriwaveforms': '2.0.0',
                'fastlisaresponse': '1.1.17', 'lisaanalysistools': '1.2.8'}
    monkeypatch.setattr(tf, 'version', versions.__getitem__)
    monkeypatch.setattr(tf.kerr, '_verify', lambda *args: None)
    wave = SimpleNamespace(
        compute_frequencies=lambda t: np.tile([[100.], [104.]], (1, len(t)))/tf.DAY,
        integrator_spline_t=np.array([0., 10*tf.DAY]),
        integrator_spline_phase_coeff=np.zeros((1, 3, 8)),
        compute_strain=lambda t, ssb: np.zeros(len(t), complex))
    monkeypatch.setattr(tf, '_trajectory', lambda *args: wave)
    calls = []

    def window(wave, source, path, mid, strips, bins):
        np.testing.assert_array_equal(bins, keep)
        calls.append(strips)
        return np.ones((len(bins), 6)), np.ones((len(bins), 3, 6))

    monkeypatch.setattr(tf, '_window', window)
    monkeypatch.setattr(tf.kerr, '_response', lambda *args: np.zeros((7, 3, tf.N)))
    tf.prepare_tfwaves(*args, dense_tail_days=7)
    union = tf.prepare_tfwaves(*args, dense_tail_days=7, all_modes=True)
    assert len(calls) == 2 and len(union.tail) == 7
    np.testing.assert_array_equal(calls[0], [keep[:11], keep[-11:]])
    np.testing.assert_array_equal(calls[1], [keep, keep])
    assert union.evaluate(obs).shape == obs.shape

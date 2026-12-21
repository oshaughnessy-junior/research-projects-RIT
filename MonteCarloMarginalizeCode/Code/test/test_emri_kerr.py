"""CPU CI, optional physical CUDA parity, and Paper 5 distance regressions."""
from dataclasses import replace
import os
import sys
from types import SimpleNamespace

import numpy as np
import pytest

from RIFT.LISA import emri_kerr as kerr
from RIFT.LISA.emri_observation import AETObservation, distance_curve
from emri import source1 as s


def observation(device='cpu', **kwargs):
    params = dict(samples=10, dt=.25, first_sample=20, bins=[[1, 4], [2]],
                  psd=np.array([[1., 2., 3.], [2., 4., 8.], [3., 9., 27.]]))
    params.update(kwargs)
    return AETObservation(device=device, **params)


@pytest.mark.parametrize('device', ['cpu', 'gpu'])
def test_projection_and_batched_residual(device):
    if device == 'gpu' and os.getenv('RIFT_EMRI_GPU_TEST') != '1':
        pytest.skip('enable on a CUDA host with RIFT_EMRI_GPU_TEST=1')
    obs = observation(device)
    xp = obs.xp
    rng = np.random.default_rng(123)
    y = rng.normal(size=(4, 2, 3, 10))
    result = xp.concatenate([obs.project(xp.asarray(y[:, i]), first_sample=20+10*i)
                             for i in range(2)], axis=-1)
    assert result.shape == (4, 3, 3)
    if device == 'gpu':
        import cupy
        assert isinstance(result, cupy.ndarray)
        with pytest.raises(TypeError):
            obs.project(y[:, 0], first_sample=20)
    # Slow direct DFT with independent channel weights, including nonzero phases.
    psd = np.array([[1., 2., 3.], [2., 4., 8.], [3., 9., 27.]])
    expected = np.stack([y[:, i] @ np.exp(-2j*np.pi*k*np.arange(10)/10)
                         for i, k in [(0, 1), (0, 4), (1, 2)]], axis=-1)
    expected *= .25*np.sqrt(4/2.5/psd)
    to_host = np.asarray if device == 'cpu' else xp.asnumpy
    np.testing.assert_allclose(to_host(result), expected, atol=1e-13)
    data = result[0]
    values = obs.log_likelihood(data, result)
    np.testing.assert_allclose(to_host(values), [-.5*np.linalg.norm(expected[0]-z)**2
                                                 for z in expected], atol=1e-12)
    ratios = xp.asarray([.6, 1., 1.4])
    curve = distance_curve(obs.distance_moments(data, result[1]), ratios, device=device)
    direct = obs.log_likelihood(data, result[1]/ratios[:, None, None])
    np.testing.assert_allclose(to_host(curve), to_host(direct), atol=1e-12)
    if device == 'gpu':
        assert isinstance(values, xp.ndarray) and isinstance(curve, xp.ndarray)


@pytest.mark.parametrize('kwargs', [
    dict(bins=[[0, 1], [2]]), dict(bins=[[1, 5], [2]]), dict(bins=[[1, 1], [2]]),
    dict(bins=[[2, 1], [2]]), dict(bins=[[1., 2.], [2]]), dict(psd=np.zeros((3, 3))),
    dict(psd=np.full((3, 3), np.nan)), dict(psd=np.ones((3, 4))), dict(samples=9),
    dict(first_sample=-1), dict(dt=-1.), dict(device='auto')])
def test_invalid_observation(kwargs):
    with pytest.raises(ValueError):
        observation(**kwargs)


def test_bad_data_and_epoch():
    obs = observation()
    for first in [10, 21, 40]:
        with pytest.raises(ValueError):
            obs.project(np.ones((3, 10)), first_sample=first)
    with pytest.raises(TypeError):
        obs.project(np.zeros((3, 10), dtype=np.float32), first_sample=20)
    data = np.zeros(obs.shape, complex)
    with pytest.raises(ValueError):
        obs.log_likelihood(data, data[:, :1])
    with pytest.raises(ValueError):
        obs.distance_moments(data, np.full_like(data, np.nan))
    with pytest.raises(ValueError):
        distance_curve(np.ones(3), np.array([0.]))


def test_source1_pooled_and_daily_control():
    total = s.EARLY+s.LATE
    for label, moments in [('dense', np.array([total[0], 0., 0.])), ('sparse', total),
                           ('hybrid', s.EARLY+s.REPLACEMENT), ('day497', s.DAY497)]:
        result = s.score(moments)
        np.testing.assert_allclose(result, s.EXPECTED[label], atol=1e-6, rtol=0)
        assert (result[1] < .1 and abs(result[2]) < .1) == (label != 'day497')


def test_kerr_input_checks(tmp_path):
    with pytest.raises(ValueError):
        replace(s.SOURCE, a=0.)
    for modes in [[], s.MODES*2, [(2, -2, 0, 0)], [(2, 2, 1, 0)]]:
        with pytest.raises(ValueError):
            next(kerr.dense_days(s.SOURCE, modes, None, first_day=1, stop_day=2))
    with pytest.raises(ValueError, match='interval'):
        next(kerr.dense_days(s.SOURCE, s.MODES, None, first_day=0, stop_day=2))
    orbit = tmp_path/'unverified.h5'
    orbit.write_bytes(b'bad data')
    with pytest.raises(ValueError, match='digest'):
        next(kerr.dense_days(s.SOURCE, s.MODES, orbit, first_day=1, stop_day=2))


def test_absolute_orbit_and_response_conventions(monkeypatch):
    first = 511*kerr.N-kerr.PAD
    strain = np.full(2*kerr.N+2*kerr.PAD, 2+3j)
    times = np.arange(0, 3*kerr.DAY+600, 600.)
    received = []

    class Orbit:
        def __init__(self, filename, force_backend):
            assert (filename, force_backend) == ('orbit', 'cpu')

        def configure(self, t_arr):
            np.testing.assert_array_equal(t_arr, times+first*kerr.DT)
            self.t = t_arr

    class Response:
        tdi_base_links = range(48)

        def __init__(self, **kw):
            np.testing.assert_array_equal(kw.pop('orbits').t, times)
            assert kw == dict(sampling_frequency=.4, num_pts=len(strain), order=25,
                              tdi='2nd generation', tdi_chan='AET', force_backend='cpu')

        def get_projections(self, a, lon, lat, t0):
            np.testing.assert_array_equal(a, strain)
            received.append((lon, lat, t0))

        def get_tdi_delays(self):
            return np.arange(3*len(strain), dtype=float).reshape(3, -1)

    monkeypatch.setitem(sys.modules, 'lisatools.detector', SimpleNamespace(Orbits=Orbit))
    monkeypatch.setitem(sys.modules, 'fastlisaresponse', SimpleNamespace(pyResponseTDI=Response))
    out = kerr._response(strain, first, 2, 'orbit', s.SOURCE)
    assert received == [(5.2355, np.pi/2-1.4099, 5120.)]
    assert out.shape == (2, 3, kerr.N)
    assert out[1, 2, -1] == 3*len(strain)-kerr.PAD-1

def test_kerr_generation_guards(monkeypatch, tmp_path):
    """Check FEW arguments, early termination and Nyquist without a waveform install."""
    orbit = tmp_path/'orbit'
    orbit.touch()
    end = 2*kerr.DAY+kerr.PAD*kerr.DT
    tr = SimpleNamespace(integrator_spline_t=np.array([0., end]),
                         integrator_spline_phase_coeff=np.zeros((1, 3, 8)))
    gen = SimpleNamespace(end_time=end, inspiral_generator=tr)
    gen.ls, gen.ms, gen.ks, gen.ns = zip(*s.MODES)

    hp = np.ones(int(end/kerr.DT))

    class Wave:
        waveform_generator = gen

        def __init__(self, model, **kw):
            assert model == 'FastKerrEccentricEquatorialFlux'
            assert kw['force_backend'] == 'cpu' and not kw['flip_output']

        def __call__(self, *args, **kw):
            assert args[5:7] == (1., 1.8685) and args[12] == 0.
            assert kw['mode_selection'] == s.MODES and kw['include_minus_mkn']
            return hp, np.full_like(hp, 2.)

    monkeypatch.setattr(kerr, '_verify', lambda *args: None)
    versions = {'fastemriwaveforms': '2.2.1.post1', 'fastlisaresponse': '1.1.17',
                'lisaanalysistools': '1.2.8'}
    monkeypatch.setattr(kerr, 'version', versions.__getitem__)
    manager = SimpleNamespace(try_get_local_file=lambda name: name)
    monkeypatch.setitem(sys.modules, 'few', SimpleNamespace(get_file_manager=lambda: manager))
    monkeypatch.setitem(sys.modules, 'few.waveform', SimpleNamespace(GenerateEMRIWaveform=Wave))
    monkeypatch.setitem(sys.modules, 'few.utils.constants', SimpleNamespace(YRSID_SI=31558149.))

    def response(a, first, count, path, source):
        assert first == kerr.N-kerr.PAD and count == 1
        assert a.size == kerr.N+2*kerr.PAD
        np.testing.assert_array_equal(a, 1+2j)
        return [np.zeros((3, kerr.N))]

    monkeypatch.setattr(kerr, '_response', response)

    def generate():
        return list(kerr.dense_days(s.SOURCE, s.MODES, orbit, first_day=1, stop_day=2))

    assert [day for day, _ in generate()] == [1]
    for bad_end in (end-1, np.nan, np.inf):
        gen.end_time = bad_end
        with pytest.raises(ValueError, match='ends before'):
            generate()
    gen.end_time = end
    for index in (kerr.N-kerr.PAD, kerr.N, -1):
        hp[index] = np.nan
        with pytest.raises(ValueError, match='padded Kerr strain'):
            generate()
        hp[index] = 1.
    tr.integrator_spline_phase_coeff[0, 0, 1] = 2*np.pi*end
    with pytest.raises(ValueError, match='Nyquist'):
        generate()

"""Signed-frequency precomputation through the ordinary CPU NoLoop evaluator."""
import lal
import lalsimulation as ls
import numpy as np
import pytest
from types import SimpleNamespace

from RIFT import lalsimutils as lsu
from RIFT.likelihood import factored_likelihood as fl
from RIFT.likelihood import helicity


def test_window_shift_matches_ordinary_precompute(monkeypatch):
    """The projected Q uses detector arrival time, not an absolute epoch ratio."""
    monkeypatch.setattr(
        helicity.fl, "ComputeArrivalTimeAtDetector",
        lambda det, phi, theta, event_time: event_time + 3.0)
    params = SimpleNamespace(phi=.2, theta=.4, deltaT=.25)
    data = SimpleNamespace(epoch=100.0)
    mode = SimpleNamespace(epoch=90.0)
    assert helicity._window_shift(100.0, 2.0, params, data, "H1", mode) == 364


def test_precompute_uses_waveform_epoch_not_rholm_epoch(monkeypatch):
    """The overlap wrapper must derive rho_epoch from the projected waveform."""
    calls = []
    waveform = SimpleNamespace(data=SimpleNamespace(length=16), epoch=90.0,
                               f0=0., deltaF=.25, sampleUnits=None, name="h")
    rholm = SimpleNamespace(data=SimpleNamespace(length=16), epoch=10.0)
    data = SimpleNamespace(epoch=100.0, deltaF=.25)
    params = SimpleNamespace(fmin=20., deltaF=.25, deltaT=.25,
                             phi=.2, theta=.4)
    params.copy = lambda: SimpleNamespace(fmin=params.fmin, deltaF=params.deltaF,
                                          deltaT=params.deltaT, phi=params.phi,
                                          theta=params.theta)
    monkeypatch.setattr(helicity, "_project", lambda bank, sign: bank)
    monkeypatch.setattr(helicity.fl, "ComputeArrivalTimeAtDetector",
                        lambda det, phi, theta, event_time: event_time + 3.0)
    monkeypatch.setattr(helicity.fl, "ComputeModeCrossTermIP",
                        lambda *args, **kwargs: {((2, 2), (2, 2)): 1.})
    def fake_q(*args, **kwargs):
        calls.append((args[-2], args[-1]))
        return {(2, 2): rholm}
    monkeypatch.setattr(helicity.fl, "ComputeModeIPTimeSeries", fake_q)
    def fake_full(*args, **kwargs):
        kwargs["hlm_transform"]({(2, 2): waveform}, {(2, 2): waveform}, params)
        return (None, {((2, 2), (2, 2)): 1.},
                {((2, 2), (2, 2)): 1.}, {"H1": {(2, 2): rholm}}, None, None)
    monkeypatch.setattr(helicity.fl, "PrecomputeLikelihoodTerms", fake_full)
    helicity.precompute(100., 2., params, {"H1": data}, {"H1": object()}, 2, 800.)
    assert calls == [(364, 16), (364, 16)]


def test_frequency_sign_and_conjugate():
    """An independent time-domain pair must give opposite signed peaks."""
    n = 256
    t = np.arange(n) / n
    x = np.exp(2j*np.pi*7*t)
    y = 0.6j*np.exp(-2j*np.pi*23*t)
    series = lal.CreateCOMPLEX16TimeSeries(
        'tone', lal.LIGOTimeGPS(0), 0., 1./n, lal.DimensionlessUnit, n)
    series.data.data = x+y
    h = {0: lsu.DataFourier(series)}
    series.data.data = (x+y).conj()
    hc = {0: lsu.DataFourier(series)}
    for sign, want in [(1, x), (-1, y)]:
        a, b = helicity.project_modes(h, hc, sign)
        for got, truth in [(a, want), (b, want.conj())]:
            recovered = np.fft.ifft(np.fft.ifftshift(got[0].data.data))*n
            np.testing.assert_allclose(recovered, truth, atol=1.e-13, rtol=0.)
    with pytest.raises(ValueError, match="sign"):
        helicity.project_modes(h, hc, 0)
    with pytest.raises(ValueError, match="matching"):
        helicity.project_modes(h, {}, 1)


def _data():
    p = lsu.ChooseWaveformParams()
    p.approx = ls.IMRPhenomXPHM
    p.m1, p.m2 = 36*lal.MSUN_SI, 29*lal.MSUN_SI
    p.s1x, p.s1y, p.s1z = .3, .1, .2
    p.s2x, p.s2y, p.s2z = -.2, .1, -.1
    p.fmin = p.fref = 20.
    p.deltaT, p.deltaF = 1./2048, .25
    p.dist = 400e6 * lal.PC_SI
    p.radec, p.tref = True, 1400000000.
    p.phi, p.theta, p.psi, p.incl, p.phiref = 1.1, .3, .4, .6, .2
    data = {}
    for det in ("H1", "V1"):
        source = p.copy()
        source.detector = det
        data[det] = lsu.non_herm_hoff(source)
    return p, data, {det: ls.SimNoisePSDaLIGOZeroDetHighPower for det in data}


@pytest.mark.parametrize("prune,truncate", [(None, False), (1.e-4, True)])
def test_reconstruct_noloop(prune, truncate):
    p, data, psd = _data()
    options = dict(analyticPSD_Q=True, inv_spec_trunc_Q=truncate, T_spec=.5,
                   verbose=False, quiet=True, skip_interpolation=True,
                   ignore_threshold=prune, no_memory=False,
                   extra_waveform_kwargs=dict(fd_L_frame=True, fd_alignment_postevent_time=1))
    terms = helicity.precompute(p.tref, .15, p, data, psd, 4, 800., **options)
    _, u, v, q, _, _ = fl.PrecomputeLikelihoodTerms(
        p.tref, .15, p.copy(), data, psd, 4, 800., **options)
    packed = {det: fl.PackLikelihoodDataStructuresAsArrays(
        list(q[det]), None, q[det], u[det], v[det]) for det in q}
    baseline = tuple({d: packed[d][i] for d in packed} for i in (0, 5, 3, 4, 7))
    rebuilt = terms.pack()
    for det in data:
        for new, orig in zip(rebuilt, baseline):
            scale = np.max(np.abs(orig[det]))
            np.testing.assert_allclose(new[det], orig[det], atol=1.e-12*scale, rtol=0.)
    inclinations = np.array([.1, .6, 1.5, 2.8])
    ext = p.copy()
    ext.incl = inclinations
    for name in ("phi", "theta", "phiref", "psi", "dist"):
        setattr(ext, name, np.full(len(inclinations), getattr(p, name)))

    def score(arrays, series):
        return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
            fl.marginalization_time_grid(.02, p.deltaT), ext, *arrays,
            Lmax=4, array_output=True, xpy=np, return_lnLt=series)

    for series in (True, False):
        ref = score(baseline, series)
        assert np.all(np.isfinite(ref)) and np.max(np.abs(ref)) > 1.
        np.testing.assert_allclose(score(rebuilt, series), ref, rtol=0., atol=1.e-8)
    no_mix = score(terms.pack("positive"), True) + score(terms.pack("negative"), True)
    assert np.max(np.abs(no_mix-score(baseline, True))) > 1.e-4
    with pytest.raises(ValueError, match="IP_factory"):
        helicity.precompute(p.tref, .15, p, data, psd, 4, 800., IP_factory=object())


def test_signed_power_against_lal_polarizations():
    """Swapping the two signs would pass coherent recombination. Test each separately."""
    p, data, psd = _data()
    p.incl = p.phiref = 0.
    terms = helicity.precompute(
        p.tref, .15, p, data, psd, 4, 800., analyticPSD_Q=True, verbose=False,
        quiet=True, ignore_threshold=None, no_memory=False, skip_interpolation=True,
        extra_waveform_kwargs=dict(fd_L_frame=True, fd_alignment_postevent_time=1))
    f = np.arange(p.fmin, 800., p.deltaF)
    frequencies = lal.CreateREAL8Vector(len(f))
    frequencies.data = f
    weights = np.array([1./psd["H1"](x) for x in f])
    phi = .2
    for iota in (.6, 1.5, 2.7):
        hp, hc = ls.SimInspiralChooseFDWaveformSequence(
            phi, p.m1, p.m2, p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z, p.fref,
            fl.distMpcRef*1.e6*lal.PC_SI, iota, p.to_lal_dict(), p.approx, frequencies)
        for sign, component in [(1, "positive"), (-1, "negative")]:
            lookup, _, u, _, _ = terms.pack(component)
            y = np.array([lal.SpinWeightedSphericalHarmonic(iota, -phi, -2, int(l), int(m))
                          for l, m in lookup["H1"]])
            power = np.abs(hp.data.data - 1j*sign*hc.data.data)**2
            # The direct sequence and conditioned FD modes use different tapers.
            np.testing.assert_allclose((y.conj() @ u["H1"] @ y).real,
                                       2*p.deltaF * np.sum(weights*power), rtol=.01, atol=0.)


def test_precompute_rejects_unvalidated_engine_routes():
    """Unsupported resident/TD and custom-IP routes fail before any engine work."""
    params = SimpleNamespace(fmin=20., deltaF=.25, deltaT=.25)
    params.copy = lambda: params
    for name in ("IP_factory", "td_gs_contexts"):
        with pytest.raises(ValueError, match=name):
            helicity.precompute(
                100., 2., params, {}, {}, 2, 800., **{name: object()})

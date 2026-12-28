"""Unit tests for the simultaneous slow-rotation + finite-arm response."""
from __future__ import division, print_function

import numpy as np
import lal
import lalsimulation as lalsim

from RIFT.likelihood import factored_likelihood_rotating_freqresponse as combined
from RIFT.likelihood import factored_likelihood as fl
from RIFT.likelihood import factored_likelihood_freqresponse as flfr
from RIFT.likelihood import slowrot_freqresponse as sfr
from RIFT import lalsimutils as lsu

if not getattr(fl, "numba_on", True):
    fl.lalylm = np.vectorize(lal.SpinWeightedSphericalHarmonic, otypes=[complex])


def test_compound_index_set_carries_exact_nonzero_harmonics():
    a0 = combined.compound_index_set(Qmax=4, p_max=0)
    a1 = combined.compound_index_set(Qmax=4, p_max=1)
    assert len(a0) == 50
    assert len(a1) == 112
    assert len(a0) == len(set(a0))
    assert len(a1) == len(set(a1))
    for b, p, n in a1:
        assert abs(n) <= combined.response_harmonic_width(b) + p


def test_basis_harmonics_reconstruct_frequency_response_coefficients():
    rng = np.random.RandomState(20260909)
    nsamp = 5
    ra = rng.uniform(0.0, 2.0 * np.pi, nsamp)
    dec = np.arcsin(rng.uniform(-1.0, 1.0, nsamp))
    psi = rng.uniform(0.0, np.pi, nsamp)
    tref = 1126259462.4
    qmax = 4
    C = combined.combined_response_coefficients_vector(
        'H1', ra, dec, psi, tref, p_max=0, Qmax=qmax, L_arm=40000.0)
    gmst0 = float(lal.GreenwichMeanSiderealTime(lal.LIGOTimeGPS(tref)))

    worst = 0.0
    for dt in (0.0, 1234.0, 7200.0):
        post = lambda n: np.exp(1j * n * 2.0 * np.pi * combined.flwr.F_SIDEREAL * dt)
        for i in range(nsamp):
            geom = sfr.finite_size_geometry(
                'H1', ra[i], dec[i], psi[i],
                gmst=gmst0 + 2.0 * np.pi * combined.flwr.F_SIDEREAL * dt,
                L_arm=40000.0)
            want = {0: geom['F0']}
            want.update({1 + q: beta for q, beta in enumerate(sfr.finite_size_beta(geom, qmax))})
            for b in range(qmax + 2):
                got = sum(C.get((b, 0, n), np.zeros(nsamp))[i] * post(n)
                          for n in range(-qmax - 2, qmax + 3))
                worst = max(worst, abs(got - want[b]))
    assert worst < 1e-11, "compound sidereal reconstruction error %g" % worst


def test_delay_order_extends_each_frequency_basis_width_without_leakage():
    ra = np.array([0.7, 2.4])
    dec = np.array([-0.3, 0.8])
    psi = np.array([0.2, 1.1])
    qmax = 3
    pmax = 2
    C = combined.combined_response_coefficients_vector(
        'L1', ra, dec, psi, 1126259462.4, pmax, Qmax=qmax, L_arm=40000.0)
    allowed = set(combined.compound_index_set(qmax, pmax))
    assert set(C).issubset(allowed)
    for b in range(qmax + 2):
        for p in range(pmax + 1):
            edge = combined.response_harmonic_width(b) + p
            assert all(abs(n) <= edge for bb, pp, n in C if bb == b and pp == p)


def test_compound_likelihood_reduces_to_freqresponse_at_zero_rotation_rate():
    """Exercise waveform generation, compound packing, and the shared NoLoop contraction."""
    fsample = 1024.0
    event_time = 1000000000.0
    t_window = 0.08
    fmax = 400.0
    psig = lsu.ChooseWaveformParams(
        fmin=30.0, radec=True, incl=0.3, phiref=0.0, theta=0.2, phi=1.0,
        psi=0.4, m1=30 * lal.MSUN_SI, m2=25 * lal.MSUN_SI, detector='H1',
        dist=200e6 * lal.PC_SI, deltaT=1.0 / fsample, tref=event_time,
        deltaF=0.5)
    data = {'H1': lsu.non_herm_hoff(psig)}
    psd = {'H1': lalsim.SimNoisePSDaLIGOZeroDetHighPower}

    _, ct_f, ctv_f, rho_f, meta_f = flfr.PrecomputeLikelihoodTermsFreqResponse(
        event_time, t_window, psig, data, psd, 2, fmax, Qmax=0, L_arm=40000.0,
        analyticPSD_Q=True, verbose=False, quiet=True, skip_interpolation=True)
    lk_f, rho_arr_f, u_f, v_f, ep_f = flfr.pack_freqresponse_arrays(
        meta_f, rho_f, ct_f, ctv_f)

    _, ct_c, ctv_c, rho_c, meta = combined.PrecomputeLikelihoodTermsRotatingFreqResponse(
        event_time, t_window, psig, data, psd, 2, fmax, Qmax=0, L_arm=40000.0,
        p_max=1, f_sidereal=0.0, analyticPSD_Q=True, verbose=False, quiet=True,
        skip_interpolation=True)
    lk_c, rho_arr_c, u_c, v_c, ep_c = combined.pack_rotating_freqresponse_arrays(
        meta, rho_c, ct_c, ctv_c)

    pvec = psig.manual_copy()
    for name, val in [('phi', 1.0), ('theta', 0.2), ('incl', 0.7),
                      ('phiref', 0.9), ('psi', 0.5)]:
        setattr(pvec, name, np.full(2, val))
    pvec.dist = np.full(2, 300e6 * lal.PC_SI)
    pvec.tref = event_time
    pvec.deltaT = 1.0 / fsample
    tvals = np.linspace(-0.04, 0.04, 64)

    want = flfr.DiscreteFactoredLogLikelihoodFreqResponseNoLoop(
        tvals, pvec, meta_f, lk_f, rho_arr_f, u_f, v_f, ep_f, Lmax=2,
        array_output=True, time_interp='cubic')
    got = combined.DiscreteFactoredLogLikelihoodRotatingFreqResponseNoLoop(
        tvals, pvec, meta, lk_c, rho_arr_c, u_c, v_c, ep_c, Lmax=2,
        array_output=True, time_interp='cubic')
    worst = float(np.max(np.abs(got - want)))
    assert got.shape == want.shape
    assert worst < 1e-8, "compound zero-rotation limit mismatch %g" % worst

    ip = lsu.ComplexIP(30.0, fmax, fsample / 2.0, data['H1'].deltaF,
                       psd['H1'], True, False, 0.0)
    half_dd = 0.5 * ip.ip(data['H1'], data['H1']).real
    assert np.max(got) <= half_dd + 1e-7, "zero-rate compound likelihood violates bound"

    _, ct_w, ctv_w, rho_w, meta_w = combined.PrecomputeLikelihoodTermsRotatingFreqResponse(
        event_time, t_window, psig, data, psd, 2, fmax, Qmax=0, L_arm=40000.0,
        p_max=1, f_sidereal=combined.flwr.F_SIDEREAL, analyticPSD_Q=True,
        verbose=False, quiet=True, skip_interpolation=True)
    lk_w, rho_arr_w, u_w, v_w, ep_w = combined.pack_rotating_freqresponse_arrays(
        meta_w, rho_w, ct_w, ctv_w)
    got_w = combined.DiscreteFactoredLogLikelihoodRotatingFreqResponseNoLoop(
        tvals, pvec, meta_w, lk_w, rho_arr_w, u_w, v_w, ep_w, Lmax=2,
        array_output=True, time_interp='cubic')
    assert np.all(np.isfinite(got_w))
    assert np.max(got_w) <= half_dd + 1e-7, "rotating finite-arm likelihood violates bound"



# ---------------------------------------------------------------------------
# Absolute arrival time, against LAL's own long-arm injection.  A test that injects with
# RIFT's response, or that has one detector and maximizes over time, cannot see an offset.
# ---------------------------------------------------------------------------
_TREF = 1000000000.0
_RA, _DEC, _PSI, _PHIREF = 1.2, 0.3, 0.5, 0.0


def _source(m1, m2, incl, dist_mpc, fmin, fsample, deltaF):
    P = lsu.ChooseWaveformParams(
        fmin=fmin, radec=True, incl=incl, phiref=_PHIREF, theta=_DEC, phi=_RA, psi=_PSI,
        m1=m1 * lal.MSUN_SI, m2=m2 * lal.MSUN_SI, detector='H1',
        dist=dist_mpc * 1e6 * lal.PC_SI, deltaT=1.0 / fsample, tref=_TREF, deltaF=deltaF)
    P.approx = lalsim.GetApproximantFromString("IMRPhenomD")
    return P


def _psd_function(fill):
    """Scalar S(f) from one of LAL's series-filling 3G noise curves."""
    s = lal.CreateREAL8FrequencySeries('psd', lal.LIGOTimeGPS(0), 0.0, 0.125,
                                       lal.SecondUnit, 8 * 4096 + 1)
    fill(s, 5.0)
    f = 0.125 * np.arange(s.data.length)
    S = np.where(s.data.data > 0, s.data.data, np.inf)
    return lambda x: float(np.interp(x, f, S))


def _sigma(P):
    """(epoch, h_+ - i h_x) as a time series, from the modes the likelihood uses."""
    hlms, _ = fl.internal_hlm_generator(P.manual_copy(), 2, verbose=False, quiet=True)
    first = next(iter(hlms.values()))
    sigma = sum(np.fft.ifft(np.fft.ifftshift(h.data.data)) / P.deltaT
                * lal.SpinWeightedSphericalHarmonic(P.incl, -P.phiref, -2, l, m)
                for (l, m), h in hlms.items())
    return float(first.epoch), sigma


def _packed(spectrum, epoch, dt):
    """RIFT frequency series from a numpy-ordered continuum spectrum."""
    n = spectrum.size
    d = lal.CreateCOMPLEX16FrequencySeries('d', epoch, 0.0, 1.0 / (n * dt),
                                           lsu.lsu_HertzUnit, n)
    d.data.data[:] = np.fft.fftshift(spectrum)
    return d


def _lal_injection(P, arms):
    """{det: packed FD data} from SimDetectorStrainREAL8TimeSeries with arm lengths `arms`.

    LAL's detector is placed at the site and orientation of the cached one; the polarizations
    come from the modes the likelihood uses, and the transforms are numpy's.
    """
    e0, sigma = _sigma(P)
    n, dt = sigma.size, P.deltaT
    epoch = lal.LIGOTimeGPS(_TREF) + e0
    f_std = np.fft.fftfreq(n, dt)
    pols = []
    for x in (sigma.real, -sigma.imag):
        s = lal.CreateREAL8TimeSeries('h', epoch, 0.0, dt, lal.StrainUnit, n)
        s.data.data[:] = x
        pols.append(s)
    out = {}
    for det, L_arm in arms.items():
        src = lal.cached_detector_by_prefix[det].frDetector
        fd = lal.FrDetector()
        for key in ('vertexLongitudeRadians', 'vertexLatitudeRadians', 'vertexElevation',
                    'xArmAltitudeRadians', 'xArmAzimuthRadians', 'yArmAltitudeRadians',
                    'yArmAzimuthRadians'):
            setattr(fd, key, getattr(src, key))
        fd.name, fd.prefix = 'LONGARM', det
        fd.xArmMidpoint = fd.yArmMidpoint = 0.5 * L_arm
        detector = lal.Detector()
        lal.CreateDetector(detector, fd, lal.LALDETECTORTYPE_IFODIFF)
        strain = lalsim.SimDetectorStrainREAL8TimeSeries(
            pols[0], pols[1], _RA, _DEC, _PSI, detector)
        assert strain.data.length >= n
        out[det] = _packed(dt * np.fft.fft(strain.data.data[:n]) * np.exp(
            -2j * np.pi * f_std * float(strain.epoch - epoch)), epoch, dt)
    return out


def _half_dd(P, data, psd, fmax):
    return sum(0.5 * lsu.ComplexIP(P.fmin, fmax, 0.5 / P.deltaT, d.deltaF, psd[k], True,
                                   False, 0.0).ip(d, d).real for k, d in data.items())


def _at_truth(P):
    pvec = P.manual_copy()
    for name in ('phi', 'theta', 'incl', 'phiref', 'psi', 'dist'):
        setattr(pvec, name, np.full(1, getattr(P, name)))
    pvec.tref = _TREF
    return pvec


def _peak(tvals, vals):
    """(time, lnL) of the sub-sample maximum."""
    from scipy.interpolate import InterpolatedUnivariateSpline
    sp = InterpolatedUnivariateSpline(tvals, vals, k=4)
    t = np.append(sp.derivative().roots(), tvals[np.argmax(vals)])
    i = np.argmax(sp(t))
    return float(t[i]), float(sp(t[i]))


def _lnL_t(kind, tvals, P, data, psd, fmax, arms, Qmax, f_sidereal=combined.flwr.F_SIDEREAL):
    """lnL(t) at the true sky from one of the maintained NoLoop likelihoods."""
    args = (_TREF, 0.05, P.manual_copy(), data, psd, 2, fmax)
    kw = dict(analyticPSD_Q=True, verbose=False, quiet=True, skip_interpolation=True)
    ev = dict(Lmax=2, time_interp='cubic')
    if kind == 'long-wavelength':
        _, ct, ctv, rho, _, _ = fl.PrecomputeLikelihoodTerms(
            *args, analyticPSD_Q=True, verbose=False, quiet=True, ignore_threshold=None)
        packed = {d: fl.PackLikelihoodDataStructuresAsArrays(
            list(rho[d]), None, rho[d], ct[d], ctv[d]) for d in data}
        lk, U, V, rA, ep = [{d: packed[d][i] for d in data} for i in (0, 3, 4, 5, 7)]
        return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
            tvals, _at_truth(P), lk, rA, U, V, ep, xpy=np, return_lnLt=True, **ev)[0]
    kw.update(Qmax=Qmax, L_arm=arms)
    if kind == 'finite-size':
        _, ct, ctv, rho, meta = flfr.PrecomputeLikelihoodTermsFreqResponse(*args, **kw)
        return flfr.DiscreteFactoredLogLikelihoodFreqResponseNoLoop(
            tvals, _at_truth(P), meta, *flfr.pack_freqresponse_arrays(meta, rho, ct, ctv),
            array_output=True, **ev)[0]
    assert kind == 'rotation+finite-size'
    _, ct, ctv, rho, meta = combined.PrecomputeLikelihoodTermsRotatingFreqResponse(
        *args, p_max=0, f_sidereal=f_sidereal, **kw)
    return combined.DiscreteFactoredLogLikelihoodRotatingFreqResponseNoLoop(
        tvals, _at_truth(P), meta,
        *combined.pack_rotating_freqresponse_arrays(meta, rho, ct, ctv),
        array_output=True, **ev)[0]


def test_lnL_peaks_at_the_true_time_for_a_lal_long_arm_injection():
    """Both finite-size likelihoods recover LAL's arrival time, not one offset by L/c."""
    fmax, arms = 1024.0, {'H1': 40000.0}
    P = _source(15, 13, 0.4, fl.distMpcRef, 60.0, 4096.0, 0.25)
    data = _lal_injection(P, arms)
    psd = {'H1': lalsim.SimNoisePSDaLIGOZeroDetHighPower}
    tvals = np.arange(-20, 21) * P.deltaT
    for kind in ('finite-size', 'rotation+finite-size'):
        tpk, _ = _peak(tvals, _lnL_t(kind, tvals, P, data, psd, fmax, arms, 2))
        print("%-22s lnL peaks %+8.3f us from truth (L/c = %.1f us)"
              % (kind, tpk * 1e6, arms['H1'] / lal.C_SI * 1e6))
        assert abs(tpk) < 5e-6, "%s lnL peaks %g s from the true time" % (kind, tpk)


def test_unequal_arm_network_recovers_a_lal_injection_at_the_true_sky():
    """C1 (40 km) + E1 (10 km) + K1 (40 km), BNS at SNR 100, data from LAL.

    One arrival time serves the whole network, so an L/c error differs between detectors
    (100 us here) and time marginalization cannot absorb it: it costs about 7 nats at the
    true sky, more than leaving the finite-size response out altogether.
    """
    fmax, arms = 1024.0, {'C1': 40000.0, 'E1': 10000.0, 'K1': 40000.0}
    ce = _psd_function(lalsim.SimNoisePSDCosmicExplorerP1600143)
    psd = {'C1': ce, 'E1': _psd_function(lalsim.SimNoisePSDEinsteinTelescopeP1600143),
           'K1': ce}
    P = _source(1.6, 1.4, 1.05, 100.0, 50.0, 8192.0, 1.0 / 32)
    # SNR goes as 1/distance: rescale to 100
    snr = np.sqrt(2.0 * _half_dd(P, _lal_injection(P, arms), psd, fmax))
    P.dist *= snr / 100.0
    data = _lal_injection(P, arms)
    half_dd = _half_dd(P, data, psd, fmax)
    tvals = np.arange(-40, 41) * P.deltaT
    loss = {}
    for kind in ('finite-size', 'long-wavelength'):
        tpk, val = _peak(tvals, _lnL_t(kind, tvals, P, data, psd, fmax, arms, 4))
        loss[kind] = half_dd - val
        print("%-16s 0.5<d|d> - max_t lnL(true sky) = %8.4f of %.1f, peak at %+.2f us"
              % (kind, loss[kind], half_dd, tpk * 1e6))
    assert abs(half_dd - 5000.0) < 1.0
    assert -1e-3 < loss['finite-size'] < 1.0, loss
    assert loss['long-wavelength'] > loss['finite-size'] + 0.3, loss


def _rotating_photon_path_injection(P, det, L_arm, f_sidereal):
    """Data from a detector turning at `f_sidereal`, integrated sample by sample.

    Each arm's strain is the wave averaged along the photon's round trip, less one L/c, with
    the arms oriented as at that sample.  The geocenter delay is held at its _TREF value, as
    in a p_max=0 template.  No transfer function or RIFT response basis enters.
    """
    from scipy.interpolate import make_interp_spline
    e0, sigma = _sigma(P)
    n, dt, up = sigma.size, P.deltaT, 4
    S, Z = np.fft.fft(sigma), np.zeros(n * up, complex)
    Z[:n // 2], Z[-(n // 2) + 1:] = S[:n // 2], S[-(n // 2) + 1:]
    scale = np.max(np.abs(sigma))
    fine = np.fft.ifft(Z) * up / scale
    wave = make_interp_spline(np.arange(n * up) * dt / up, np.stack([fine.real, -fine.imag], 1),
                              k=5, check_finite=False)
    response, x_arm, y_arm, _ = sfr.detector_geometry(det, L_arm=L_arm)
    t = e0 + np.arange(n) * dt
    gmst = float(lal.GreenwichMeanSiderealTime(lal.LIGOTimeGPS(_TREF)))
    X, Y, nhat = sfr._triad(_DEC, _PSI, gmst + 2.0 * np.pi * f_sidereal * t - _RA)
    geo = float(fl.ComputeArrivalTimeAtDetector(det, _RA, _DEC, _TREF)) - _TREF
    T = L_arm / lal.C_SI
    node, weight = np.polynomial.legendre.leggauss(6)
    strain = np.zeros(n)
    for arm, sign in ((x_arm, 0.5), (y_arm, -0.5)):
        a, px, py = nhat @ arm, X @ arm, Y @ arm
        h = 0.0
        for z, w in zip(node, weight):
            tau = 0.5 * T * (1.0 + z)
            for phase_time in (-T + tau + a * tau, tau + a * (T - tau)):     # out, back
                u = t - e0 - geo + phase_time
                h = h + 0.25 * w * np.where((u > 0) & (u < (n - 1) * dt), wave(u).T, 0.0)
        strain += sign * scale * ((px ** 2 - py ** 2) * h[0] + 2.0 * px * py * h[1])
    return {det: _packed(dt * np.fft.fft(strain), lal.LIGOTimeGPS(_TREF) + e0, dt)}


def test_rotation_with_finite_size_at_a_rate_where_both_matter():
    """The compound likelihood against a rotating long-arm detector, at 1000x sidereal.

    At the real rate a short segment barely rotates, so the test above cannot tell whether
    the finite-size weights and the sidereal harmonics compose correctly.
    """
    fmax, arms, rate = 1024.0, {'C1': 40000.0}, 1000.0 * combined.flwr.F_SIDEREAL
    P = _source(1.6, 1.4, 1.05, 100.0, 80.0, 4096.0, 1.0 / 8)
    psd = {'C1': lalsim.SimNoisePSDaLIGOZeroDetHighPower}
    data = _rotating_photon_path_injection(P, 'C1', arms['C1'], rate)
    snr = np.sqrt(2.0 * _half_dd(P, data, psd, fmax))
    data['C1'].data.data *= 100.0 / snr                     # to SNR 100
    P.dist *= snr / 100.0
    half_dd = _half_dd(P, data, psd, fmax)
    tvals = np.arange(-20, 21) * P.deltaT
    loss = {}
    for label, kind, L, f in (('both', 'rotation+finite-size', arms, rate),
                              ('finite-size only', 'finite-size', arms, None),
                              ('rotation only', 'rotation+finite-size', {'C1': 1.0}, rate)):
        tpk, val = _peak(tvals, _lnL_t(kind, tvals, P, data, psd, fmax, L, 2, f_sidereal=f))
        loss[label] = half_dd - val
        print("%-17s 0.5<d|d> - max_t lnL = %8.3f of %.0f, peak at %+8.2f us"
              % (label, loss[label], half_dd, tpk * 1e6))
        if label == 'both':
            assert abs(tpk) < 2e-6, "lnL peaks %g s from the true time" % tpk
    assert loss['both'] > -1e-3, loss
    assert min(loss['finite-size only'], loss['rotation only']) > loss['both'] + 1.0, loss

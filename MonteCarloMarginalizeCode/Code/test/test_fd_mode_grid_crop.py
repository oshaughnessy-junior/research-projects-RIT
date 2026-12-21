"""Frequency-domain modes on a grid whose sample count is not a power of two.

SimInspiralChooseFDModes pads its two-sided grid to a power of two, with f=0 at the middle sample.
hlmoft and hlmoff_for_LISA cut it to the requested length; a cut that does not keep f=0 in the middle
shifts the whole template in frequency (341 Hz at 3 s, 2048 Hz).  The reference is LAL's
polarizations at an explicit list of frequencies, which involves no grid."""
import numpy as np
import pytest
import lal
import lalsimulation as lalsim

import RIFT.lalsimutils as lsu
import RIFT.likelihood.factored_likelihood as fl
from RIFT.LISA.lalsimutils_compat import hlmoff_for_LISA

TREF, SRATE, FMIN, FMAX, RHO = 1400000000., 2048, 20., 800., 15.
RA, DEC, PSI, INCL, PHIREF = 1.1, 0.3, 0.4, 0.6, 0.2
SPINS = {"precessing": (0.3, 0.1, 0.2, -0.2, 0.1, -0.1), "aligned": (0., 0., 0.3, 0., 0., -0.1)}


def _params(spins, T, incl=0., phiref=0.):
    P = lsu.ChooseWaveformParams()
    P.approx = lalsim.IMRPhenomXPHM
    P.m1, P.m2 = 36. * lal.MSUN_SI, 29. * lal.MSUN_SI
    P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z = SPINS[spins]
    P.fmin = P.fref = FMIN
    P.deltaT, P.deltaF = 1. / SRATE, 1. / T
    P.dist = fl.distMpcRef * 1e6 * lsu.lsu_PC
    P.incl, P.phiref, P.tref, P.radec = incl, phiref, TREF, False
    return P


def _polarizations(spins, T):
    """Bins k in the band, and h+, hx there."""
    k = np.arange(int(FMIN * T), int(FMAX * T))
    P = _params(spins, T, INCL, PHIREF)
    freqs = lal.CreateREAL8Vector(len(k))
    freqs.data = k / T
    hp, hc = lalsim.SimInspiralChooseFDWaveformSequence(
        P.phiref, P.m1, P.m2, P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z, P.fref, P.dist, P.incl,
        P.to_lal_dict(), P.approx, freqs)
    return k, hp.data.data, hc.data.data


@pytest.mark.parametrize("T", [4, 3])
@pytest.mark.parametrize("spins", sorted(SPINS))
def test_lnL_at_the_true_parameters_is_half_rho_squared(spins, T):
    """Protects: ln L of an FD-mode template at any segment length.  Oracle: analytic, on data LAL's
    polarizations make without noise."""
    N, t0 = T * SRATE, TREF + 1.5 - T
    k, hp, hc = _polarizations(spins, T)
    psd = np.array([lalsim.SimNoisePSDaLIGOZeroDetHighPower(max(f, 5.)) for f in np.arange(N // 2 + 1) / T])
    signal, rho2 = {}, 0.
    for det in ("H1", "L1"):
        site = lalsim.DetectorPrefixToLALDetector(det)
        fp, fc = lal.ComputeDetAMResponse(site.response, RA, DEC, PSI, lal.GreenwichMeanSiderealTime(TREF))
        delay = TREF + lal.TimeDelayFromEarthCenter(site.location, RA, DEC, TREF) - t0
        signal[det] = (fp * hp + fc * hc) * np.exp(-2j * np.pi * k / T * delay)
        rho2 += 4. / T * np.sum(np.abs(signal[det])**2 / psd[k])
    scale = RHO / np.sqrt(rho2)
    data, psds = {}, {}
    for det, h in signal.items():
        data[det] = lal.CreateCOMPLEX16FrequencySeries("d", lal.LIGOTimeGPS(t0), 0., 1. / T, lal.DimensionlessUnit, N)
        d = np.zeros(N, dtype=complex)
        d[N // 2 + k], d[N // 2 - k] = scale * h, scale * np.conj(h)
        data[det].data.data = d
        psds[det] = lal.CreateREAL8FrequencySeries("S", lal.LIGOTimeGPS(0), 0., 1. / T, lal.DimensionlessUnit, N // 2 + 1)
        psds[det].data.data = psd
    _, U, V, Q, _, _ = fl.PrecomputeLikelihoodTerms(
        TREF, 0.15, _params(spins, T), data, psds, 4, FMAX, verbose=False, quiet=True, skip_interpolation=True,
        ignore_threshold=None, no_memory=False, extra_waveform_kwargs=dict(fd_L_frame=True, fd_alignment_postevent_time=1))
    packed = {det: fl.PackLikelihoodDataStructuresAsArrays(list(Q[det]), None, Q[det], U[det], V[det]) for det in Q}

    class Extrinsic:
        phi, theta, phiref, incl, psi = (np.array([x]) for x in (RA, DEC, PHIREF, INCL, PSI))
        dist, radec, tref, deltaT = np.array([_params(spins, T).dist / scale]), True, TREF, 1. / SRATE

    lookup, u, v, q, epoch = ({det: packed[det][i] for det in packed} for i in (0, 3, 4, 5, 7))
    lnL_t = fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        fl.marginalization_time_grid(0.02, 1. / SRATE), Extrinsic, lookup, q, u, v, epoch, Lmax=4,
        array_output=True, xpy=np, time_interp="sinc", return_lnLt=True)
    assert abs(np.max(np.real(lnL_t)) - RHO**2 / 2) < 0.1            # 112.48 against 112.5 at both lengths


@pytest.mark.parametrize("T", [4, 3])
def test_LISA_modes_sum_to_the_polarizations(T):
    """Protects: the frequency labels of hlmoff_for_LISA's modes.  Oracle: LAL's polarizations."""
    N = T * SRATE
    k, hp, hc = _polarizations("aligned", T)
    want = np.zeros(N, dtype=complex)
    want[N // 2 + k], want[N // 2 - k] = hp - 1j * hc, np.conj(hp) - 1j * np.conj(hc)
    # LAL's modes use the azimuth pi/2 - phiref
    got = sum(h.data.data * lal.SpinWeightedSphericalHarmonic(INCL, np.pi / 2 - PHIREF, -2, int(l), int(m))
              for (l, m), h in hlmoff_for_LISA(_params("aligned", T), Lmax=4).items())
    got = np.where(want != 0, got, 0)
    overlap = abs(np.vdot(want, got)) / np.sqrt(np.vdot(want, want).real * np.vdot(got, got).real)
    assert overlap > 0.999

"""Dense SpinTaylor and XPNR mode input for a resident array backend.

Generation and twist-up use LAL on the CPU. Return unconditioned J-frame
modes in ascending LAL order, with both signs of frequency preserved.
"""

import numpy as np
from RIFT.likelihood.gpu_waveform_xphm_hm import LMS


def lal_modes(
    model,
    m1,
    m2,
    chi1,
    chi2,
    distance,
    phi_ref,
    inclination,
    f_min,
    f_ref,
    delta_f,
    n_freq,
    *,
    xp=np,
):
    """One intrinsic point. Masses in solar masses and distance in metres.

    n_freq includes both DC and the positive Nyquist bin on the half-grid.
    The even FFT removes +Nyquist and zeros its unpaired negative partner.
    The XPNR reference is deliberately pinned to the tested simulation release.
    """
    import lal
    import lalsimulation as ls

    if model not in ("SpinTaylor320", "XPNR"):
        raise ValueError("choose SpinTaylor320 or XPNR explicitly")
    if model == "XPNR" and ls.__version__ != "7.0.1":
        raise RuntimeError("XPNR requires tested LALSimulation 7.0.1 (LALSuite 8.0.2)")
    if delta_f <= 0 or n_freq < 2 or not 0 < f_min <= (n_freq - 1) * delta_f:
        raise ValueError("invalid grid")
    opts = lal.CreateDict()
    ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
    ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
    if model == "SpinTaylor320":
        ls.SimInspiralWaveformParamsInsertPhenomXPrecVersion(opts, 320)
        approx = ls.IMRPhenomXPHM
    else:
        ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(opts, 1)
        approx = ls.IMRPhenomXPNR
    modes = ls.SimInspiralChooseFDModes(
        m1 * lal.MSUN_SI,
        m2 * lal.MSUN_SI,
        *chi1,
        *chi2,
        delta_f,
        f_min,
        delta_f * (n_freq - 1),
        f_ref,
        phi_ref,
        distance,
        inclination,
        opts,
        approx,
    )
    out = np.empty((len(LMS), 2 * (n_freq - 1)), dtype=np.complex128)
    for j, lm in enumerate(LMS):
        h = ls.SphHarmFrequencySeriesGetMode(modes, *lm)
        if h is None or h.deltaF != delta_f or h.data.length != out.shape[1] + 1:
            raise ValueError(f"missing mode or unexpected grid for {lm}")
        out[j] = h.data.data[:-1]
    out[:, 0] = 0.0
    if not np.isfinite(out).all():
        raise ValueError("non-finite LAL modes")
    return xp.asarray(out)


def paired_arrays(h, xp=np):
    """Return h and FT(conj(h(t))) without any relation between m and -m."""
    n = h.shape[-1]
    if n % 2:
        raise ValueError("need even FFT length")
    return h, xp.conj(h[..., (-xp.arange(n)) % n])


def conditioned_modes(P, model, *, xp=np, standoff=0.8):
    """Dense, precessing BBH fixture matching hlmoft's default 0.9 centering.

    P supplies physical parameters and the FFT grid, model selects the
    generator explicitly. Return H, FT(conjugate time series), epoch seconds.
    This narrow adapter does not forward arbitrary waveform overrides.
    """
    import lal
    import lalsimulation as ls
    from RIFT import lalsimutils as lsu
    from RIFT.likelihood.gpu_waveform_xphm_hm import imrphenomxphm_nnlo_modes

    if model not in ("NNLO102", "SpinTaylor320", "XPNR"):
        raise ValueError("unsupported waveform model")
    if P.approx != (ls.IMRPhenomXPNR if model == "XPNR" else ls.IMRPhenomXPHM):
        raise ValueError("model and approximant disagree")
    if not (
        0 < standoff < 1 and P.fref > 0 and P.fmin > 0 and P.deltaT > 0 and P.deltaF > 0
    ):
        raise ValueError("require explicit positive reference, grid and start")
    if np.linalg.norm([P.s1x, P.s1y, P.s2x, P.s2y]) < 1e-10:
        raise ValueError("only the precessing frame is supported here")
    n = round(1 / (P.deltaF * P.deltaT))
    if n % 2 or not np.isclose(n * P.deltaF * P.deltaT, 1.0, rtol=0.0, atol=1e-12):
        raise ValueError("require an even FFT grid")
    f0 = standoff * P.fmin
    fmax = 0.5 / P.deltaT
    args = (
        P.m1 / lal.MSUN_SI,
        P.m2 / lal.MSUN_SI,
        [P.s1x, P.s1y, P.s1z],
        [P.s2x, P.s2y, P.s2z],
        P.dist,
        P.phiref,
    )
    grid = (f0, P.fref, P.deltaF, n // 2 + 1)
    if model == "NNLO102":
        h = imrphenomxphm_nnlo_modes(
            *args, *grid, inclination=P.incl, f_max=fmax, xp=xp
        )[0, :, :-1]
        h[:, 0] = 0.0
    else:
        h = lal_modes(model, *args, P.incl, *grid, xp=xp)
    freq = xp.abs(xp.arange(n) - n // 2) * P.deltaF
    rise = xp.clip((freq / P.fmin - standoff) / (1 - standoff), 0.0, 1.0)
    y = xp.fft.ifft(
        xp.fft.ifftshift(h * (0.5 - 0.5 * xp.cos(np.pi * rise)), axes=-1), axis=-1
    )
    roll = int(n * (1 - 0.9))
    y = xp.roll(y, -roll, axis=-1)
    nt = max(int(0.01 * n), int(1 / (P.fmin * P.deltaT)))
    end = min(nt, max(1, int(1 / P.deltaT)))
    spin = ls.SimInspiralFinalBlackHoleSpinBound(P.s1z, P.s2z)
    t = ls.SimInspiralMergeTimeBound(P.m1, P.m2) + ls.SimInspiralRingdownTimeBound(
        P.m1 + P.m2, spin
    )
    i = min(n - end, int(n * 0.9) + int((t + 3 / P.fmin) / P.deltaT))
    if nt > i:
        raise ValueError("FFT too short for conditioning")
    y[:, :nt] *= 0.5 - 0.5 * xp.cos(np.pi * xp.arange(nt) / nt)
    y[:, i : i + end] *= (0.5 - 0.5 * xp.cos(np.pi * xp.arange(end) / end))[::-1]
    y[:, i + end :] = 0
    opening = None
    if model == "XPNR":
        opts = lal.CreateDict()
        ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(opts, 0.0)
        ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(opts, 0.0)
        ls.SimInspiralWaveformParamsInsertPhenomXAntisymmetricWaveform(opts, 1)
        opening = lsu._xpnr_reference_opening_angle(P, opts, f0, fmax)
    a, b, g = lsu.extract_JL_angles(P, return_inverse=True, opening_angle=opening)
    # The static pi/2 polarization cancels the historical overall minus.
    rot = xp.asarray(
        [
            [
                lal.WignerDMatrix(l, m, k, -g - np.pi / 2, -b, -a) if l == ll else 0j
                for ll, k in LMS
            ]
            for l, m in LMS
        ]
    )
    h = rot @ xp.fft.fftshift(xp.fft.fft(y, axis=-1), axes=-1)
    return (*paired_arrays(h, xp), -(n - roll) * P.deltaT)

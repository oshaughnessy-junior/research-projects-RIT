"""Issue 559: the FD-mode branch of hlmoft rolls by a whole number of samples, so the
epoch must describe that roll.  A 4 s, 4096 Hz buffer with fd_alignment_postevent_time=2
falls back to fd_centering_factor=0.9: the roll is 1638 samples, not 1638.4, and the epoch
must be -(16384-1638)/4096 s, not -3.6 s.  The phase check compares the absolute-time
Fourier transform against a 16 s buffer, where the nominal fraction is an exact integer."""
import numpy as np
import pytest
import lal
import lalsimulation as lalsim

import RIFT.lalsimutils as lsu


def _h22(T, srate=4096, post=2.):
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = 40 * lal.MSUN_SI, 30 * lal.MSUN_SI
    P.s1z, P.s2z = 0.3, -0.1
    P.fmin = P.fref = 20.
    P.deltaT, P.deltaF = 1. / srate, 1. / T
    P.dist = 400e6 * lal.PC_SI
    P.approx = lalsim.IMRPhenomXHM
    h = lsu.hlmoft(P, Lmax=2, fd_alignment_postevent_time=post)[(2, 2)]
    return np.asarray(h.data.data), float(h.epoch), h.deltaT


def _abs_ft(h, epoch, dt):
    f = np.fft.fftfreq(len(h), dt)
    return f, np.exp(-2j * np.pi * f * epoch) * np.fft.fft(h) * dt


def test_epoch_matches_integer_roll():
    _, epoch, dt = _h22(4.)
    # LIGOTimeGPS holds integer nanoseconds, so -3.60009765625 s is stored to 1 ns
    assert abs(epoch - (-(16384 - 1638) * dt)) < 1e-9
    assert abs(epoch - (-3.6)) > 9e-5              # the former nominal-fraction value


@pytest.mark.parametrize("T,srate", [(4., 4096), (2., 4096), (4., 16384)])
def test_fourier_phase_matches_long_buffer(T, srate):
    h, e, dt = _h22(T, srate)
    hr, er, _ = _h22(16., srate)
    f, H = _abs_ft(h, e, dt)
    step = int(round(16. / T))
    Hr = _abs_ft(hr, er, dt)[1][::step]
    sel = (np.abs(f) > 30) & (np.abs(f) < 300)
    ph = np.unwrap(np.angle(H[sel] / Hr[sel]))
    w = np.sqrt(np.abs(Hr[sel])**2)
    slope = np.polyfit(f[sel], ph, 1, w=w)[0]
    # 0.4 sample at 4096 Hz is 97.7 us; require the label offset below 2 us
    assert abs(slope / (2 * np.pi)) < 2e-6

"""Opt-in tfwaves 1.0.0 equatorial Kerr response on frozen daily AET support."""
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path

import numpy as np

from . import emri_kerr as kerr
from .emri_kerr import DT, DAY, N, PAD


@dataclass(frozen=True)
class PreparedResponse:
    """Host intermediates for one fixed source, before TDI contraction and whitening."""
    first_day: int
    bins: tuple
    arms: np.ndarray
    transfer: np.ndarray
    tail: np.ndarray

    def evaluate(self, observation):
        """Return a packed complex128 template on the observation's device."""
        obs = observation
        if (obs.dt != DT or obs.samples != N or obs.first_sample != self.first_day*N
                or len(self.bins) != len(obs.offsets)-1):
            raise ValueError('observation epoch, cadence or duration mismatch')
        if self.tail.shape not in ((0, 3, N), (7, 3, N)) or self.tail.dtype != np.float64:
            raise ValueError('expected zero or seven dense AET windows')
        count = len(self.bins)-len(self.tail)
        if count < 1:
            raise ValueError('missing sparse windows')
        size = obs.offsets[count]
        if self.arms.shape != (size, 6) or self.transfer.shape != (size, 3, 6):
            raise ValueError('invalid sparse response dimensions')
        xp = obs.xp
        # Sum the six link responses, then convert normalized STFT to dt*rFFT units.
        arms = xp.asarray(self.arms, dtype=xp.complex128)
        transfer = xp.asarray(self.transfer, dtype=xp.complex128)
        spectrum = xp.sum(transfer*arms[:, None, :], axis=-1).T*DAY
        packed = obs.whiten_prefix(spectrum, self.bins[:count])
        if not len(self.tail):
            return packed
        if any(not np.array_equal(got, expected) for got, expected in
               zip(self.bins[count:], obs.bins[count:])):
            raise ValueError('dense tail support mismatch')
        parts = [packed]
        for i, window in enumerate(self.tail, count):
            parts.append(obs.project(xp.asarray(window), first_sample=(self.first_day+i)*N))
        return xp.concatenate(parts, axis=1)


def _trajectory(source, modes, stop):
    from few import get_file_manager
    from few.utils.constants import YRSID_SI
    for name, digest in kerr.ASSETS.items():
        kerr._verify(get_file_manager().try_get_local_file(name), digest)
    from tfplugins import EMRIWaveformKerr

    class DailyKerr(EMRIWaveformKerr):
        def compute_amplitudes(self, tau):
            # The plugin squeezes a singleton time dimension.
            return super().compute_amplitudes(tau).reshape(len(modes), len(tau))

    args = source.few_args()
    wave = DailyKerr(modes, *args[:11], dt=DT, T=(stop+2)*DAY/YRSID_SI,
                     Phi_phi0=args[11], Phi_theta0=args[12], Phi_r0=args[13])
    if list(wave.specific_modes) != modes:
        raise ValueError('tfwaves changed the requested Kerr modes')
    if not np.isfinite(wave.t[-1]) or wave.t[-1] < stop*DAY+PAD*DT:
        raise ValueError('trajectory ends before the padded observation')
    return wave


def _window(wave, source, orbit, midpoint, strips, keep):
    """Isolate the version-specific tfwaves singleton-window and bin conventions."""
    from tfwaves.stft import ObservationConfig, TimeToTFWaveform

    class FrozenWindow(TimeToTFWaveform):
        def get_nonzero_indices(self, f_tau, di):
            return strips[:, :, None], np.array([0])

    stft = FrozenWindow(np.ones(N), N, 1/DT, wave,
                        ObservationConfig(str(orbit), midpoint-DAY, 3*N))
    stft._build_response(np.pi/2-source.qS, source.phiS)
    stft._build_response_splines()
    stft.t_bins = np.array([midpoint])
    stft._response.t = stft.t_bins
    stft.t_start = 0.
    arms, f, t = stft.compute_arm_response_tf(di=5, approx_level=2)
    order = np.argsort(f)
    if np.any(t != 0) or not np.array_equal(f[order], keep):
        raise ValueError('tfwaves changed the fixed support')
    matrix = stft._get_tdi_matrix('AET2')[f, t]
    if not np.isfinite(arms).all() or not np.isfinite(matrix).all():
        raise ValueError('nonfinite arm response or transfer matrix')
    return arms[order], matrix[order]


def prepare_tfwaves(source, modes, orbit, observation, *, dense_tail_days=0):
    """Prepare sparse arms on CPU. Use dense_tail_days=7 for a dense final week.

    A changed carrier union is outside this fixed-support approximation.
    Never silently change the data bins or select a different backend.
    """
    if not isinstance(source, kerr.KerrSource):
        raise TypeError('expected KerrSource')
    modes = kerr._checked_modes(modes)
    modes = [(l, m, n) for l, m, _, n in modes]
    first, remainder = divmod(observation.first_sample, N)
    stop = first+len(observation.bins)
    if (observation.dt != DT or observation.samples != N or remainder
            or first < 1 or stop > 518):
        raise ValueError('expected complete padded mission days')
    if (type(dense_tail_days) is not int or dense_tail_days not in (0, 7)
            or dense_tail_days >= stop-first):
        raise ValueError('choose zero or seven tail days and at least one sparse day')
    orbit = Path(orbit).resolve(strict=True)
    kerr._verify(orbit, kerr.ORBIT_SHA)
    required = [('tfwaves', '1.0.0'), ('fastemriwaveforms', '2.0.0')]
    if dense_tail_days:
        required.extend([('fastlisaresponse', '1.1.17'), ('lisaanalysistools', '1.2.8')])
    for name, wanted in required:
        if version(name) != wanted:
            raise ImportError(f'tfwaves reference requires {name}=={wanted}')
    wave = _trajectory(source, modes, stop)
    mid = (np.arange(first, stop)+.5)*DAY
    centers = np.asarray(wave.compute_frequencies(mid)).reshape(len(modes), len(mid)).T*DAY
    if not np.isfinite(centers).all() or np.any(centers <= 5) or np.any(centers >= N//2-5):
        raise ValueError('invalid or out-of-band carrier')
    bands = np.rint(centers).astype(int)[:, :, None]+np.arange(-5, 6)
    for day, (band, keep) in enumerate(zip(bands, observation.bins), first):
        if not np.array_equal(np.unique(band), keep):
            raise ValueError(f'carrier support changed on day {day}')
    arms, matrices = [], []
    for j in range(len(mid)-dense_tail_days):
        a, m = _window(wave, source, orbit, mid[j], bands[j], observation.bins[j])
        arms.append(a)
        matrices.append(m)
    tail = np.empty((0, 3, N))
    if dense_tail_days:
        start = (stop-dense_tail_days)*N-PAD
        times = (start+np.arange(dense_tail_days*N+2*PAD))*DT
        # tfplugins returns hp-i hc. FLR takes hp+i hc at absolute mission times.
        strain = np.conj(wave.compute_strain(times, ssb=True))
        if strain.shape != times.shape or not np.isfinite(strain).all():
            raise ValueError('invalid dense tail strain')
        tail = kerr._response(strain, start, dense_tail_days, orbit, source)
    return PreparedResponse(first, observation.bins, np.concatenate(arms),
                            np.concatenate(matrices), tail)

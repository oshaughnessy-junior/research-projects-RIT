"""Opt-in tfwaves 1.0.0 equatorial Kerr response on frozen daily AET support."""
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path

import numpy as np

from . import emri_kerr as kerr
from .emri_kerr import DT, DAY, N, PAD


def adaptive_tail_days(centers):
    """Frozen source-1 rule. Input is (day, mode) unrounded midpoint bins."""
    centers = np.asarray(centers, dtype=float)
    if centers.ndim != 2 or not centers.size or not np.isfinite(centers).all():
        raise ValueError('expected finite daily carrier centers')
    n = len(centers)
    crossings = np.flatnonzero(np.any(np.abs(np.diff(centers, axis=0)) >= 8., axis=1))
    start = min(max(0, n-7), int(crossings[0]) if crossings.size else n)
    return n-start


@dataclass(frozen=True)
class PreparedResponse:
    """Host intermediates for one fixed source, before TDI contraction and whitening."""
    first_day: int
    bins: tuple
    arms: np.ndarray
    transfer: np.ndarray
    tail: np.ndarray
    adaptive: bool = False

    def evaluate(self, observation):
        """Return a packed complex128 template on the observation's device."""
        obs = observation
        if (obs.dt != DT or obs.samples != N or obs.first_sample != self.first_day*N
                or len(self.bins) != len(obs.offsets)-1):
            raise ValueError('observation epoch, cadence or duration mismatch')
        if self.tail.ndim != 3 or self.tail.shape[1:] != (3, N) or self.tail.dtype != np.float64:
            raise ValueError('invalid dense AET windows')
        count = len(self.bins)-len(self.tail)
        if self.adaptive:
            if count < 0 or len(self.tail) < min(7, len(self.bins)):
                raise ValueError('invalid adaptive tail length')
        elif count < 1 or len(self.tail) not in (0, 7):
            raise ValueError('expected sparse prefix and zero or seven dense windows')
        size = obs.offsets[count]
        if self.arms.shape != (size, 6) or self.transfer.shape != (size, 3, 6):
            raise ValueError('invalid sparse response dimensions')
        xp = obs.xp
        parts = []
        if count:
            # Sum the six link responses, then convert normalized STFT to dt*rFFT units.
            arms = xp.asarray(self.arms, dtype=xp.complex128)
            transfer = xp.asarray(self.transfer, dtype=xp.complex128)
            spectrum = xp.sum(transfer*arms[:, None, :], axis=-1).T*DAY
            packed = obs.whiten_prefix(spectrum, self.bins[:count])
            parts.append(packed)
        if not len(self.tail):
            return parts[0]
        if any(not np.array_equal(got, expected) for got, expected in
               zip(self.bins[count:], obs.bins[count:])):
            raise ValueError('dense tail support mismatch')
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


def _finite(label, *values):
    if not all(np.isfinite(value).all() for value in values):
        raise ValueError(f'nonfinite {label}')


def _strict_arms(stft, wave, strips, keep, kernels):
    """Single midpoint, level 2. Check each mode *before* merging shared bins.

    tfwaves 1.0.0 compute_arm_response_tf calls nan_to_num before returning.
    Use its endpoint fits and TD kernels directly so invalid modes cannot vanish.
    """
    mid = stft.t_bins
    modal = wave.compute_amplitudes_and_phases_derivatives(mid)
    _finite('modal input', *modal)
    shape = (len(strips), 1)
    if len(modal) != 4 or any(v.shape != shape for v in modal):
        raise ValueError('unexpected modal input dimensions')
    half = stft.half_window_time
    edges = np.array([mid[0]-half, mid[0]+half])

    def fit(key):
        for endpoints in stft.response_splines[key](edges):
            _finite('response endpoints', endpoints)
            yield kernels._fit_affine_endpoints(
                endpoints[:1], endpoints[1:], edges[0], edges[1], eval_at=mid[0])

    plus, cross = fit('fplusfcross')
    fp = np.conj(np.asarray(wave.fact_amplitude_plus)).reshape(-1, 1, 1, 1)
    fc = np.conj(np.asarray(wave.fact_amplitude_cross)).reshape(-1, 1, 1, 1)
    value, slope = (fp*p + fc*c for p, c in zip(plus, cross))
    _finite('polarization response', value, slope)
    frequencies = stft.f_bins[strips[..., None]]

    def link(delay):
        carrier, k0, k1, shift = kernels._compute_td_kernels(
            frequencies, *modal, *delay, mid, half, approx_level=2)
        _finite('arm kernel', carrier, k0, k1, shift)
        return carrier*((value-slope*shift)*k0 + slope*k1)

    emitter, receiver = fit('demidrec')
    contributions = (link(emitter)-link(receiver))/stft.w_sum/stft.dt
    _finite('arm contribution', contributions)
    bins, inverse = np.unique(strips.ravel(), return_inverse=True)
    if not np.array_equal(bins, keep):
        raise ValueError('tfwaves changed the fixed support')
    arms = np.zeros((len(bins), 6), dtype=np.complex128)
    np.add.at(arms, inverse, contributions.reshape(-1, 6))
    return arms


def _window(wave, source, orbit, midpoint, strips, keep):
    from tfwaves import stft as kernels

    config = kernels.ObservationConfig(str(orbit), midpoint-DAY, 3*N)
    stft = kernels.TimeToTFWaveform(np.ones(N), N, 1/DT, wave, config)
    stft._build_response(np.pi/2-source.qS, source.phiS)
    stft._build_response_splines()
    stft.t_bins = np.array([midpoint])
    stft._response.t = stft.t_bins
    stft.t_start = 0.
    arms = _strict_arms(stft, wave, strips, keep, kernels)
    matrix = stft._get_tdi_matrix('AET2')[np.asarray(keep), 0]
    _finite('arm response or transfer matrix', arms, matrix)
    return arms, matrix


def _check_tail(wave, modes, stop, days):
    """Include both guards and whole FEW polynomials straddling the edges."""
    start = (stop-days)*DAY-PAD*DT
    end = stop*DAY+PAD*DT
    times = np.asarray(wave.integrator_spline_t)
    coeff = np.asarray(wave.integrator_spline_phase_coeff)
    if (times.ndim != 1 or len(times) < 2 or not np.isfinite(times).all()
            or np.any(np.diff(times) <= 0) or times[0] > start or times[-1] < end
            or coeff.shape != (len(times)-1, 3, 8)):
        raise ValueError('invalid spline coverage for padded tail')
    i = np.searchsorted(times, start, side='right')-1
    j = np.searchsorted(times, end)
    bound = kerr._carrier_frequency_bound(times[i:j+1]-times[i], coeff[i:j],
                                          modes, end-times[i])
    if 2*DT*bound >= 1:
        raise ValueError('retained Kerr carrier reaches Nyquist in padded tail')


def prepare_tfwaves(source, modes, orbit, observation, *, dense_tail_days=0, adaptive=False,
                     all_modes=False):
    """Prepare sparse arms on CPU. Choose a fixed final week or adaptive=True.

    With all_modes=True and dense_tail_days=7, sum every mode at each
    unique retained bin before the fixed final week.
    A changed carrier union is outside this fixed-support approximation.
    Never silently change the data bins or select a different backend.
    """
    if not isinstance(source, kerr.KerrSource):
        raise TypeError('expected KerrSource')
    lmkn = kerr._checked_modes(modes)
    modes = [(l, m, n) for l, m, _, n in lmkn]
    first, remainder = divmod(observation.first_sample, N)
    stop = first+len(observation.bins)
    if (observation.dt != DT or observation.samples != N or remainder
            or first < 1 or stop > 518):
        raise ValueError('expected complete padded mission days')
    if type(adaptive) is not bool or (adaptive and dense_tail_days):
        raise ValueError('choose either adaptive or fixed tail')
    if (type(dense_tail_days) is not int or dense_tail_days not in (0, 7)
            or dense_tail_days >= stop-first):
        raise ValueError('choose zero or seven tail days and at least one sparse day')
    if type(all_modes) is not bool or (all_modes and (adaptive or dense_tail_days != 7)):
        raise ValueError('all_modes requires a fixed seven-day tail')
    orbit = Path(orbit).resolve(strict=True)
    kerr._verify(orbit, kerr.ORBIT_SHA)
    required = [('tfwaves', '1.0.0'), ('fastemriwaveforms', '2.0.0')]
    if dense_tail_days or adaptive:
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
    if adaptive:
        dense_tail_days = adaptive_tail_days(centers)
    if dense_tail_days:
        _check_tail(wave, lmkn, stop, dense_tail_days)
    arms, matrices = [], []
    for j in range(len(mid)-dense_tail_days):
        keep = observation.bins[j]
        strips = np.tile(keep, (len(modes), 1)) if all_modes else bands[j]
        a, m = _window(wave, source, orbit, mid[j], strips, keep)
        arms.append(a)
        matrices.append(m)
    tail = np.empty((dense_tail_days, 3, N))
    for offset in range(0, dense_tail_days, 8):
        count = min(8, dense_tail_days-offset)
        start = (stop-dense_tail_days+offset)*N-PAD
        times = (start+np.arange(count*N+2*PAD))*DT
        # tfplugins returns hp-i hc. FLR takes hp+i hc at absolute mission times.
        strain = np.conj(wave.compute_strain(times, ssb=True))
        if strain.shape != times.shape or not np.isfinite(strain).all():
            raise ValueError('invalid dense tail strain')
        tail[offset:offset+count] = kerr._response(strain, start, count, orbit, source)
    return PreparedResponse(first, observation.bins,
                            np.concatenate(arms) if arms else np.empty((0, 6), complex),
                            np.concatenate(matrices) if matrices else np.empty((0, 3, 6), complex),
                            tail, adaptive)

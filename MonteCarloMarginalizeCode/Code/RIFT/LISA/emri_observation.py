"""Fixed-support, rectangular AET observations with diagonal one-sided noise.

Input frequency indices are positive rFFT bins, never RIFT packed indices.
Setup uses host metadata. Arrays entering numerical methods must already
reside on the selected backend. GPU requests never fall back to NumPy.
"""
import numpy as np


def _backend(device):
    if device == 'cpu':
        return np
    if device != 'gpu':
        raise ValueError("device must be 'cpu' or 'gpu'")
    import cupy
    if cupy.cuda.runtime.getDeviceCount() < 1:
        raise RuntimeError('no CUDA device')
    return cupy


class AETObservation:
    """Pack adjacent equal-duration windows in chronological, then bin order.

    bins contains one sorted unique integer vector per window. psd has shape
    (3, total_selected_bins) in that order. No DC or Nyquist contributions.
    first_sample is measured from the absolute orbit epoch.
    """

    def __init__(self, *, dt, samples, first_sample, bins, psd, device='cpu'):
        if type(samples) is not int or samples < 4 or samples % 2:
            raise ValueError('samples must be even and at least four')
        if type(first_sample) is not int or first_sample < 0:
            raise ValueError('invalid first sample')
        if type(dt) not in (int, float) or not np.isfinite(dt) or dt <= 0:
            raise ValueError('invalid cadence')
        self.dt, self.samples, self.first_sample = dt, samples, first_sample
        indices = [np.asarray(row) for row in bins]
        if not indices or any(row.ndim != 1 or not row.size or row.dtype.kind not in 'iu'
                              or row[0] < 1 or row[-1] >= samples//2
                              or np.any(row[1:] <= row[:-1]) for row in indices):
            raise ValueError('expected unique increasing interior bins per window')
        self.bins = tuple(tuple(map(int, row)) for row in indices)
        self.offsets = tuple(map(int, np.cumsum([0]+[len(row) for row in indices])))
        psd = np.asarray(psd)
        if (psd.shape != self.shape or psd.dtype.kind not in 'fiu'
                or not np.isfinite(psd).all() or np.any(psd <= 0)):
            raise ValueError('invalid packed diagonal AET PSD')
        weights = np.sqrt((4./(dt*samples))/psd.astype(np.float64))
        if not np.isfinite(weights).all() or not (weights > 0).all():
            raise ValueError('invalid whitening weights')
        xp = self.xp = _backend(device)
        self._bins = xp.asarray(np.concatenate(indices).astype(np.int64))
        self._weights = xp.asarray(weights)

    @property
    def shape(self):
        return (3, self.offsets[-1])

    def _array(self, a, dtype):
        if not isinstance(a, self.xp.ndarray) or a.dtype != dtype:
            raise TypeError(f'expected {dtype} array on {self.xp.__name__} backend')
        if self.xp is not np and a.device.id != self._weights.device.id:
            raise ValueError('array and observation are on different CUDA devices')
        if not bool(self.xp.isfinite(a).all()):
            raise ValueError('nonfinite observation or model')

    def project(self, aet, *, first_sample):
        """Whiten one time-domain A,E,T window, optionally batched (..., 3, N)."""
        self._array(aet, np.float64)
        if aet.shape[-2:] != (3, self.samples) or type(first_sample) is not int:
            raise ValueError('invalid AET window')
        window, offset = divmod(first_sample-self.first_sample, self.samples)
        if offset or not 0 <= window < len(self.offsets)-1:
            raise ValueError('unaligned or out-of-range epoch')
        sl = slice(self.offsets[window], self.offsets[window+1])
        spectrum = self.dt*self.xp.fft.rfft(aet, axis=-1)
        return spectrum[..., self._bins[sl]] * self._weights[:, sl]

    def whiten_prefix(self, spectrum, bins):
        """Whiten packed dt*rFFT coefficients on a verified prefix of the support."""
        self._array(spectrum, np.complex128)
        n = len(bins)
        if (not 1 <= n <= len(self.bins) or spectrum.shape != (3, self.offsets[n])
                or any(not np.array_equal(a, b) for a, b in zip(bins, self.bins))):
            raise ValueError('sparse prefix support mismatch')
        return spectrum*self._weights[:, :self.offsets[n]]

    def log_likelihood(self, data, model):
        """Return -||data-model||²/2 per model on packed whitened arrays."""
        self._array(data, np.complex128)
        self._array(model, np.complex128)
        if data.shape != self.shape or model.shape[-2:] != self.shape:
            raise ValueError('packed AET shape mismatch')
        return -.5*self.xp.sum(self.xp.abs(data-model)**2, axis=(-2, -1))

    def distance_moments(self, data, model):
        """Return (dd, d·r, rr) for r=model-data, a single fixed template."""
        self._array(data, np.complex128)
        self._array(model, np.complex128)
        if data.shape != self.shape or model.shape != self.shape:
            raise ValueError('expected one packed data and model pair')
        r = model-data
        dot = self.xp.vdot
        return self.xp.stack((dot(data, data).real, dot(data, r).real, dot(r, r).real))


def distance_curve(moments, ratios, *, device='cpu'):
    """Evaluate the residual log likelihood for positive D/D0 without a template cube."""
    xp = _backend(device)
    for arr in (moments, ratios):
        if not isinstance(arr, xp.ndarray) or arr.dtype != np.float64:
            raise TypeError('expected double precision arrays on the requested backend')
        if not bool(xp.isfinite(arr).all()):
            raise ValueError('nonfinite curve input')
    if moments.shape != (3,) or ratios.ndim != 1 or not ratios.size or bool((ratios <= 0).any()):
        raise ValueError('invalid moments or distance ratios')
    dd, dr, rr = moments
    u = ratios-1
    return -.5*((dd*u-2*dr)*u+rr)/ratios**2

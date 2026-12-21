"""Optional CPU Kerr reference for complete 2.5 s cadence, equal-arm TDI-2 days."""
from dataclasses import dataclass, fields
import hashlib
from importlib.metadata import version
from pathlib import Path

import numpy as np

from .few_adapter import _carrier_frequency_bound

DT = 2.5
DAY = 86400
N = 34560
PAD = 3600
ORBIT_SHA = 'e280b528be65d98f9aae0c646afefa37d9023fc06e3d9cfe790009f8d9bea90a'
ASSETS = {
    'KerrEccEqFluxData.h5': 'db332e617223a650eb9f890c610e928afd095edea1454b544ad06651c03a5014',
    'ZNAmps_l10_m10_n55_DS2Outer.h5': '3236d8b5eff618242291e9eeb24638dbbbb82fac464ae575dc3f2ba158c54834',
}


@dataclass(frozen=True)
class KerrSource:
    """FEW detector-frame masses (solar), distance (Gpc), angles (radians)."""
    M: float
    mu: float
    a: float
    p0: float
    e0: float
    distance: float
    qS: float
    phiS: float
    qK: float
    phiK: float
    phi0: float
    radial0: float

    def __post_init__(self):
        for field in fields(self):
            x = getattr(self, field.name)
            if isinstance(x, bool) or not isinstance(x, (float, int)) or not np.isfinite(x):
                raise ValueError(field.name)
        if not (self.M > self.mu > 0 and 0 < self.a < 1 and self.p0 > 0
                and 0 <= self.e0 < 1 and self.distance > 0
                and 0 <= self.qS <= np.pi and 0 <= self.qK <= np.pi):
            raise ValueError('invalid prograde equatorial Kerr source')

    def few_args(self):
        return (self.M, self.mu, self.a, self.p0, self.e0, 1., self.distance,
                self.qS, self.phiS, self.qK, self.phiK, self.phi0, 0., self.radial0)


def _verify(path, digest):
    if path is None:
        raise FileNotFoundError('prefetch the pinned Kerr assets before evaluation')
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1048576), b''):
            h.update(block)
    if h.hexdigest() != digest:
        raise ValueError(f'asset digest mismatch: {path}')


def _response(strain, first, count, orbit, source):
    from fastlisaresponse import pyResponseTDI
    from lisatools.detector import Orbits
    # Interpolate at absolute mission times, then give FLR a local block clock.
    o = Orbits(filename=str(orbit), force_backend='cpu')
    o.configure(t_arr=np.arange(0, (count+1)*DAY+600, 600.) + first*DT)
    o.t = o.t - first*DT
    r = pyResponseTDI(sampling_frequency=1/DT, num_pts=len(strain), order=25,
                      tdi='2nd generation', orbits=o, tdi_chan='AET', force_backend='cpu')
    if len(r.tdi_base_links) != 48:
        raise RuntimeError('expected second-generation TDI links')
    r.get_projections(strain, source.phiS, np.pi/2-source.qS, t0=5120.)
    aet = np.asarray(r.get_tdi_delays())
    if aet.shape != (3, count*N+2*PAD) or not np.isfinite(aet[:, PAD:-PAD]).all():
        raise ValueError('invalid TDI response')
    return aet[:, PAD:-PAD].reshape(3, count, N).transpose(1, 0, 2)


def _checked_modes(modes):
    modes = [tuple(mode) for mode in modes]
    if not modes or any(len(mode) != 4 or any(type(v) is not int for v in mode)
                        for mode in modes) or len(set(modes)) != len(modes):
        raise ValueError('supply unique integer (l,m,k,n) modes')
    if any(not (2 <= l <= 10 and 0 < m <= l and k == 0 and abs(n) <= 55)
           for l, m, k, n in modes):
        raise ValueError('expected positive-m equatorial modes')
    return modes


def dense_days(source, modes, orbit, *, first_day, stop_day, block_days=8):
    """Yield (absolute day, AET) for [first_day, stop_day). Day zero supplies padding."""
    if not isinstance(source, KerrSource):
        raise TypeError('expected KerrSource')
    if not all(type(i) is int for i in (first_day, stop_day, block_days)) or not (
            1 <= first_day < stop_day <= 518 and 1 <= block_days <= 8):
        raise ValueError('invalid padded observation interval')
    modes = _checked_modes(modes)
    orbit = Path(orbit).resolve(strict=True)
    _verify(orbit, ORBIT_SHA)
    for name, wanted in [('fastemriwaveforms', '2.2.1.post1'), ('fastlisaresponse', '1.1.17'),
                         ('lisaanalysistools', '1.2.8')]:
        if version(name) != wanted:
            raise ImportError(f'reference requires {name}=={wanted}')
    from few import get_file_manager
    from few.waveform import GenerateEMRIWaveform
    from few.utils.constants import YRSID_SI
    for name, digest in ASSETS.items():
        _verify(get_file_manager().try_get_local_file(name), digest)
    wave = GenerateEMRIWaveform('FastKerrEccentricEquatorialFlux', force_backend='cpu',
                                frame='detector', return_list=True, flip_output=False,
                                sum_kwargs={'output_type': 'td', 'pad_output': True})
    hp, hc = wave(*source.few_args(), T=(stop_day+2)*DAY/YRSID_SI, dt=DT,
                  mode_selection=modes, include_minus_mkn=True, batch_size=-1)
    gen = wave.waveform_generator
    if sorted(zip(gen.ls, gen.ms, gen.ks, gen.ns)) != sorted(modes):
        raise RuntimeError('FEW changed the retained mode list')
    tr = gen.inspiral_generator
    span = stop_day*DAY + PAD*DT
    # min(finite_length, nan) silently keeps the finite value.
    end = float(gen.end_time)
    if not np.isfinite(end) or min(len(hp)*DT, len(hc)*DT, end) < span:
        raise ValueError('trajectory ends before the padded observation')
    bound = _carrier_frequency_bound(tr.integrator_spline_t, tr.integrator_spline_phase_coeff,
                                     modes, span)
    if 2*DT*bound >= 1:
        raise ValueError('retained Kerr carrier reaches Nyquist')
    for day in range(first_day, stop_day, block_days):
        count = min(block_days, stop_day-day)
        first = day*N-PAD
        sl = slice(first, first+count*N+2*PAD)
        strain = hp[sl]+1j*hc[sl]
        if strain.shape != (count*N+2*PAD,) or not np.isfinite(strain).all():
            raise ValueError('invalid padded Kerr strain')
        for i, aet in enumerate(_response(strain, first, count, orbit, source)):
            yield day+i, aet

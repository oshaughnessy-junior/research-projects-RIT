"""Opt-in circular components for the ordinary, frequency-diagonal CPU likelihood.

Signed frequency refers to the LAL FFT of h_plus - i h_cross. See DESIGN_helicity.md.
"""
from dataclasses import dataclass

import lal
import numpy as np

from . import factored_likelihood as fl


def _window_shift(event_time_geo, t_window, params, data, detector, mode):
    """Return the same rounded Q-window offset used by ordinary precompute."""
    rho_epoch = data.epoch - mode.epoch
    t_det = fl.ComputeArrivalTimeAtDetector(
        detector, params.phi, params.theta, event_time_geo)
    t_shift = float(t_det) - float(t_window) - float(rho_epoch)
    return int(t_shift / params.deltaT + 0.5)


def _project(bank, sign):
    """Copy one frequency half of each LAL series. Exclude DC and Nyquist."""
    if sign not in (-1, 1):
        raise ValueError("sign must be +1 or -1")
    result = {}
    for key, series in bank.items():
        n = series.data.length
        if n < 4 or n % 2:
            raise ValueError("expected an even two-sided FFT grid")
        keep = slice(n // 2 + 1, n) if sign == 1 else slice(1, n // 2)
        out = lal.CreateCOMPLEX16FrequencySeries(
            series.name, series.epoch, series.f0, series.deltaF, series.sampleUnits, n)
        out.data.data[:] = 0.
        out.data.data[keep] = series.data.data[keep]
        result[key] = out
    return result


def project_modes(hlms, hlms_conj, sign):
    """Return projected modes and their time conjugates, leaving inputs intact."""
    if not hlms or hlms.keys() != hlms_conj.keys():
        raise ValueError("expected matching nonempty mode banks")
    for mode, series in hlms.items():
        partner = hlms_conj[mode]
        if (series.data.length != partner.data.length or
                series.deltaF != partner.deltaF or series.epoch != partner.epoch):
            raise ValueError("inconsistent mode and conjugate grids")
    return _project(hlms, sign), _project(hlms_conj, -sign)


@dataclass
class Component:
    """Signed-frequency overlaps and Gram matrices, keyed by detector."""
    Q: dict
    U: dict


@dataclass
class HelicityTerms:
    """Unmodified full precompute and two component calculations from one waveform."""
    full: tuple
    positive: Component
    negative: Component

    def pack(self, component="coherent"):
        """Return lookup, Q, U, V, epoch for NoLoop. Isolated terms are diagnostics."""
        if component not in ("coherent", "positive", "negative"):
            raise ValueError("expected coherent, positive or negative")
        _, _, V, Q = self.full[:4]
        lookup, q, u, v, epoch = {}, {}, {}, {}, {}
        for det, modes in Q.items():
            def arrays(part):
                return fl.PackLikelihoodDataStructuresAsArrays(
                    list(modes), None, part.Q[det], part.U[det], V[det])
            first = self.negative if component == "negative" else self.positive
            pack = arrays(first)
            lookup[det], u[det], v[det], q[det], epoch[det] = (
                pack[i] for i in (0, 3, 4, 5, 7))
            if component == "coherent":
                # Time conjugation reflects the frequency axis, so all V is mixed.
                other = arrays(self.negative)
                u[det] += other[3]
                q[det] += other[5]
            else:
                v[det].fill(0.)
        return lookup, q, u, v, epoch


def precompute(event_time_geo, t_window, P, data_dict, psd_dict, Lmax, fMax,
               *, analyticPSD_Q=False, inv_spec_trunc_Q=False, T_spec=0.,
               internal_fast_precompute=True, **kwargs):
    """Compute signed Q and U on the ordinary full bank's exact mode and time grid.

    Uses the same keyword arguments and mode selection as PrecomputeLikelihoodTerms
    for the standard CPU frequency-domain path. The input P is copied.
    """
    for name in ("IP_factory", "td_gs_contexts", "hlm_transform",
                 "calibration_realizations", "cal_correction"):
        if kwargs.get(name) is not None:
            raise ValueError(f"helicity precompute does not support {name}")
    for name in ("return_calibration_crossterms", "analytic_calibration"):
        if kwargs.get(name):
            raise ValueError(f"helicity precompute does not support {name}")
    kwargs.pop("hlm_transform", None)
    params = P.copy()
    if any(round(P.fmin / d.deltaF) < 1 for d in data_dict.values()):
        raise ValueError("helicity precompute requires DC excluded")
    signed = {}

    def split(hlms, hlms_conj, P):
        # The original banks are retained for the ordinary pruning and mixed V.
        # Neither signed U nor Q needs the time-conjugate copies.
        for sign in (1, -1):
            signed[sign] = _project(hlms, sign)
        return hlms, hlms_conj

    weights = dict(analyticPSD_Q=analyticPSD_Q, inv_spec_trunc_Q=inv_spec_trunc_Q,
                   T_spec=T_spec)
    full = fl.PrecomputeLikelihoodTerms(
        event_time_geo, t_window, params, data_dict, psd_dict, Lmax, fMax,
        hlm_transform=split, internal_fast_precompute=internal_fast_precompute,
        **weights, **kwargs)

    def overlaps(bank):
        q, u = {}, {}
        for det, modes in full[3].items():
            selected = {key: bank[key] for key in modes}
            key = next(iter(modes))
            data = data_dict[det]
            start = data.epoch - selected[key].epoch
            shift = _window_shift(event_time_geo, t_window, params, data, det,
                                  selected[key])
            band = (psd_dict[det], params.fmin, fMax, .5 / params.deltaT)
            u[det] = fl.ComputeModeCrossTermIP(
                selected, selected, *band, params.deltaF, verbose=False,
                same_waveform_Q=internal_fast_precompute, **weights)
            q[det] = fl.ComputeModeIPTimeSeries(
                selected, data, *band, shift, int(2 * t_window / params.deltaT),
                **weights)
            if any(q[det][k].epoch != modes[k].epoch for k in modes):
                raise ValueError("projected Q time grid differs from full precompute")
        return Component(q, u)

    return HelicityTerms(full, overlaps(signed[1]), overlaps(signed[-1]))

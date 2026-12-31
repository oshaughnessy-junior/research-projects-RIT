"""Heterodyned row precompute Q_lm(t), U, V for precessing IMRPhenomXPHM.  Experimental, opt-in.

Precession mixes the coprecessing modes, so the ratio of one inertial mode at two points is not
smooth in frequency.  Each coprecessing mode is a smooth multiple of a reference, and so are the
twist factors.  An output mode is therefore written as

    h_lm(+f) = sum_c Cp[lm, c](f) r_c(f),      h_lm(-f) = sum_c Cn[lm, c](f) conj(r_c(f)),

over the pairs c = (l, m') of the same l.  C holds the trial point's coprecessing mode over the
reference r_c, times the Wigner and Euler factors, times the static J-to-L rotation.  C is
evaluated at a few hundred frequency nodes and carried between them by a cubic spline.  Sums over
the full grid involve only r_c, the data and the PSD, and are done once per event:

    Q_lm(t) = conj(Cp) . T+ + conj(Cn) . T-,       U = C^H S C,       V = the same with +-f exchanged.

A row then costs the same at any segment length.  Conventions are those of lalsimutils.hlmoft and
factored_likelihood.PrecomputeLikelihoodTerms.  Hlmoft's tapers in time are applied to the
reference modes, not to the trial's: a trial mode whose arrival time at some frequency falls in a
taper while the reference's does not (or the reverse) differs there.

Rows the approximations fail on go to ``lean_precompute.worker``, RIFT's own numbers.  The three
tests come from C and the reference (``coefficients``' third output), not from a comparison with RIFT.
A reference near the posterior keeps most rows off that route: 91% to 97% of the frozen
version's rows in six events, but 69% and 72% in two of 12 events of a blind test.

Use with the resident ledger engine: ``rift-run --resident-precompute heterodyne-modes`` (engine
settings precompute, hetero_ref_row, hetero_n_bins, hetero_n_refs).  The reference is the best row
of the earlier versions (``version_reference``), and the first version runs on lean;
--resident-hetero-ref-row fixes one reference for the whole run instead.  With
``--resident-hetero-n-refs K`` (K > 1), each version builds a deterministic medoid bank of up to K
references via farthest-first traversal in standardized (mc, eta, chi_eff, chi_p) coordinates
(``version_references``, ``SummaryBank``), falling back to lean only when no bank member passes
all three limits.
Measurements: RIFT_roboto_paper analyses/ledger_speed_20261221/prechet.
"""
import json
import math
import time
import types

import numpy as np

from RIFT.ledger.backends.lean_precompute import _XPHM_MIN_INPLANE, _XPHM_MODES as COPREC, _wigner_terms

N_BINS_DEFAULT = 256
N_REFS_DEFAULT = 1
N_REFS_MAX = 16
DEFAULT_DELTA_LNL = 15.0
# Rows above any limit take the lean route.  With the best row as reference they hold ln L within 0.05 nat, but
# for a few rows in 1000; an error e in the modes moves ln L by about e times the SNR, or more far from the peak.
MAX_NODE_ERROR = 0.003
MAX_TAPER_ERROR = 0.002
# A reference whose signal ends just above fmin has little power of its own at higher frequencies, and the
# tapers move some of the power at fmin there.  A lighter row multiplies that by a large ratio.  This holds
# ln L to about 0.1 nat at SNR 20 for references several times heavier than the rows.
MAX_LEAK_ERROR = 0.005
# Above this mass ratio LAL's precession angles can swing within 1 Hz, between the nodes, where the
# error estimate does not see it: such rows take the lean route, and none is a version's reference.
MAX_MASS_RATIO = 0.99
FLOOR = 1e-2                        # of the reference amplitude's power law
_BLOCK = 16                         # nodes; a cardinal spline falls by 0.27 per node


def _within_limits(err):
    nodes, taper, leak = err
    return nodes <= MAX_NODE_ERROR and taper <= MAX_TAPER_ERROR and leak <= MAX_LEAK_ERROR


class NodeMeasure(object):
    """x(f) = f/(4 fmax) - (f/fmin)^(-2/3), scaled to run from 0 to 1 over the band; nodes are
    uniform in x.  Of ten such combinations tried on three events this gave the least
    interpolation error at 20 Hz to 3.6 kHz."""

    def __init__(self, fmin, fmax):
        self.f = np.linspace(fmin, fmax, 200000)
        x = 0.25 * self.f / fmax - (self.f / fmin) ** (-2. / 3)
        self.x = (x - x[0]) / (x[-1] - x[0])

    def freq(self, x):
        return np.interp(x, self.x, self.f)

    def __call__(self, f):
        return np.interp(f, self.f, self.x)


# ---- waveform at arbitrary frequencies (lalsimulation) ----------------------------------------

def _vector(freqs):
    import lal

    v = lal.CreateREAL8Vector(len(freqs))
    v.data = freqs
    return v


def _spins(P):
    return P.m1, P.m2, P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z


def jframe_from_lal(P, freqs, c, ms=None):
    """LAL's J-frame modes (l, m) at +freqs made by the coprecessing pair c = (l, +-m') alone."""
    import lalsimulation as lalsim

    l, mp = c
    opts = P.to_lal_dict_extended(extra_args_dict={})
    pick = lalsim.SimInspiralCreateModeArray()
    lalsim.SimInspiralModeArrayActivateMode(pick, l, mp)
    lalsim.SimInspiralModeArrayActivateMode(pick, l, -mp)
    lalsim.SimInspiralWaveformParamsInsertModeArray(opts, pick)
    v = _vector(freqs)
    return np.array([lalsim.SimIMRPhenomXPHMFrequencySequenceOneMode(
        v, l, m, *_spins(P), P.dist, P.incl, P.phiref, P.fref, opts)[0].data.data
        for m in (range(-l, l + 1) if ms is None else ms)])


def jframe_from_twist(P, freqs, cs):
    """The same modes for every c in cs from one coprecessing mode and one set of angles each
    (the relations of lean_precompute.xphm_modes)."""
    import lal
    import lalsimulation as lalsim

    v, params, strict = _vector(freqs), lal.CreateDict(), lal.CreateDict()
    lalsim.SimInspiralWaveformParamsInsertPhenomXPHMPrecModes(params, 1)
    # raises where the MSA angles do not exist, instead of returning meaningless ones (see xphm_modes)
    lalsim.SimInspiralWaveformParamsInsertPhenomXPrecVersion(strict, 222)
    angles, out = {}, []
    for l, mp in cs:
        if mp not in angles:
            a, g, cb = [x.data for x in lalsim.SimIMRPhenomXPMSAAngles(v, *_spins(P), P.incl, P.fref, mp, strict)]
            if not np.isfinite(a.sum() + g.sum() + cb.sum()):
                raise FloatingPointError("non-finite IMRPhenomXPHM angles")
            powers = [np.cumprod(np.vstack([np.ones(len(cb))] + [np.sqrt(np.abs(1 + s * cb) / 2)] * 8), axis=0)
                      for s in (1, -1)]
            angles[mp] = np.exp(-1j * a), np.exp(1j * mp * g), powers
        z, phase, (cos, sin) = angles[mp]
        h = lalsim.SimIMRPhenomXPHMFrequencySequenceOneMode(
            v, l, -mp, *_spins(P), P.dist, P.incl, P.phiref, P.fref, params)[0].data.data * phase * np.conj(z) ** l
        d = np.array([sum(k * cos[p] * sin[2 * l - p] for k, p in _wigner_terms(l, m, -mp)) for m in range(-l, l + 1)])
        out.append(h * d * np.cumprod(np.vstack([np.ones(len(z))] + [z] * (2 * l)), axis=0))
    return out


def jframe_modes(P, freqs, cs):
    if np.sqrt(P.s1x ** 2 + P.s1y ** 2 + P.s2x ** 2 + P.s2y ** 2) >= _XPHM_MIN_INPLANE:
        try:
            return jframe_from_twist(P, freqs, cs)
        except (RuntimeError, FloatingPointError):      # no MSA angles here: LAL falls back to others
            pass
    return [jframe_from_lal(P, freqs, c) for c in cs]


def static_rotations(P, Lmax, L_frame):
    """{l: D [m_out, m_in]} from LAL's J-frame modes to those lalsimutils.hlmoft returns."""
    import lal
    import RIFT.lalsimutils as lsu

    ls = range(2, Lmax + 1)
    if L_frame and np.sqrt(P.s1x ** 2 + P.s1y ** 2 + P.s2x ** 2 + P.s2y ** 2) >= 1e-10:
        a, b, g = lsu.extract_JL_angles(P, return_inverse=True)
        return {l: np.array([[lal.WignerDMatrix(l, m, k, -g - np.pi / 2, -b, -a) for k in range(-l, l + 1)]
                             for m in range(-l, l + 1)]) for l in ls}
    if L_frame:
        return {l: np.diag([1j ** m for m in range(-l, l + 1)]) for l in ls}
    return {l: -np.eye(2 * l + 1, dtype=complex) for l in ls}


# ---- summary data -------------------------------------------------------------------------------

class ModesEvent(object):
    """Summary data for one event and one reference point.  Arguments mirror PrecomputeLikelihoodTerms."""

    def __init__(self, P_ref, data_dict, psd_dict, Lmax, fMax, event_time, t_window, n_bins=N_BINS_DEFAULT,
                 waveform_kwargs=None, n_fine=2000):
        import lal
        import scipy.fft
        from scipy.interpolate import CubicSpline
        import RIFT.lalsimutils as lsu
        import RIFT.likelihood.factored_likelihood as fl
        from RIFT.ledger.backends.hetero_precompute import _WindowNUFFT

        self.kw = dict(waveform_kwargs or {})
        self.Lmax = Lmax
        self.co = [c for c in COPREC if c[0] <= Lmax]
        self.modes = [(l, m) for l in range(2, Lmax + 1) for m in range(-l, l + 1)]
        self.detectors = list(data_dict)
        d0 = data_dict[self.detectors[0]]
        self.N, self.deltaF = N, df = d0.data.length, d0.deltaF
        half, nc, nn = N // 2, len(self.co), n_bins + 1
        P = self._prepare(P_ref)
        dt = P.deltaT
        kmin, kmax = int(round(P.fmin / df)), min(int(round(fMax / df)), half - 1)
        # n_bins + 1 nodes carry the coefficients.  A cubic spline B takes them to about n_fine grid
        # nodes, between which they are linear.  B is folded into the summary data.
        x = NodeMeasure(kmin * df, kmax * df)
        xc = np.linspace(0, 1, nn)
        self.f_nodes = np.clip(x.freq(xc), kmin * df, kmax * df)
        fine = np.unique(np.clip(np.round(x.freq(np.linspace(0, 1, max(n_fine, 4 * n_bins) + 1)) / df).astype(np.int64),
                                 kmin, kmax))
        B = CubicSpline(xc, np.eye(nn))(x(fine * df))
        self.B_half = CubicSpline(xc[::2], np.eye(len(xc[::2])))(xc[1::2])
        nf, lo, hi = len(fine), fine[:-1], fine[1:]
        k = np.arange(kmin, kmax)
        b = np.repeat(np.arange(nf - 1), hi - lo)
        u = (k - lo[b]) / (hi - lo)[b].astype(float)
        starts, fine_bins = lo - kmin, types.SimpleNamespace(lo_node=np.arange(nf - 1), n_nodes=nf)
        # reference modes on the full grid from the generator's start frequency, with hlmoft's tapers
        ks = np.arange(int(np.ceil(P.fmin * self.kw.get("fd_standoff_factor", 0.9) / df - 1e-9)), half)
        ref, self.ref_nodes, self.t_ref = self._reference(P, ks * df)
        self._taper_cache = {}
        raw, ref = [h[:, kmin - ks[0]:kmax - ks[0]] for h in (ref, self._taper(P, ref, ks))]
        self.w_ref = self._window(P)[self._time_index(self.t_ref)]
        self.epoch = -(N - self.n_roll) * dt
        self.N_window = nw = int(2 * t_window / dt)
        self.T, self.S, self.epochs = {}, {}, {}
        self.power, total = np.zeros((nc, nn)), 0.0
        for det in self.detectors:
            data = data_dict[det]
            w = 2 * df * lsu.ComplexIP(P.fmin, fMax, 1. / 2 / dt, df, psd_dict[det], False, False, 0.0).weights2side[half + k]
            total = total + w
            t_det = fl.ComputeArrivalTimeAtDetector(det, P.phi, P.theta, event_time)
            rho_epoch = data.epoch - lal.LIGOTimeGPS(self.epoch)
            shift = int(float(float(t_det) - float(t_window) - float(rho_epoch)) / dt + 0.5)
            series = lal.LIGOTimeGPS(rho_epoch)             # accumulated as DataRollBins does
            series += shift * dt
            self.epochs[det] = float(series)
            # overlap integrands of both signs of frequency; the second is conjugated so that both
            # carry exp(2 pi i f t), and conjugated back after the sum
            I = np.stack([np.conj(ref) * data.data.data[half + k] * w, np.conj(ref * data.data.data[half - k]) * w])
            nufft = _WindowNUFFT(N, shift - self.n_roll, nw)
            T = np.empty((2, nc, nn, nw), dtype=np.complex64)
            for s in (0, 1):
                for c in range(nc):
                    spread = nufft.node_matrix(k, I[s, c], fine_bins, b, u) @ B
                    t = (nufft.G * scipy.fft.ifft(spread, axis=0)[nufft.pick]).T * nufft.scale
                    T[s, c] = np.conj(t) if s else t
            self.T[det] = {l: T[:, [c for c in range(nc) if self.co[c][0] == l]].reshape(-1, nw) for l in range(2, Lmax + 1)}
            pair = np.conj(ref)[:, None] * ref[None] * w
            s0, s1, s2 = [np.add.reduceat(pair * h, starts, axis=-1) for h in ((1 - u) ** 2, u * (1 - u), u ** 2)]
            d = np.zeros((nc, nc, nf), dtype=complex)
            d[..., :-1] += s0
            d[..., 1:] += s2
            SB = d[..., None] * B
            SB[..., :-1, :] += s1[..., None] * B[1:]
            SB[..., 1:, :] += s1[..., None] * B[:-1]
            S = np.tensordot(B, SB, axes=(0, 2)).reshape(nn * nc, nc, nn).transpose(0, 2, 1).reshape(nn * nc, nn * nc)
            blocks = [(slice(i * nc, min(i + _BLOCK, nn) * nc), slice(max(i - _BLOCK, 0) * nc, min(i + 2 * _BLOCK, nn) * nc))
                      for i in range(0, nn, _BLOCK)]
            self.S[det] = [(r, c, S[r, c].copy()) for r, c in blocks]
            self.power += np.real(np.einsum("ccf,fe->ce", d, np.abs(B)))
        # power the tapers moved between frequencies: the tapered reference less its untapered self times
        # the window at the stationary-phase time, summed over the grid points nearest each node
        near = np.searchsorted(0.5 * (self.f_nodes[1:] + self.f_nodes[:-1]), k * df)
        moved = ref - raw * [np.interp(k * df, self.f_nodes, x) for x in self.w_ref]
        self.raw_power, self.moved_power = [np.array([np.bincount(near, np.abs(x) ** 2 * total, nn) for x in h])
                                            for h in (raw, moved)]

    def _prepare(self, P):
        import RIFT.lalsimutils as lsu
        import RIFT.likelihood.factored_likelihood as fl

        P = P.manual_copy()
        P.dist = fl.distMpcRef * 1e6 * lsu.lsu_PC
        P.deltaF = self.deltaF
        if P.fref == 0:
            P.fref = P.fmin
        return P

    def _reference(self, P, f):
        """Reference modes at f and at the nodes, and their arrival times at the nodes.

        The reference of the pair (l, m') is made from the coprecessing (2, 2) mode alone, at the same
        orbital frequency: its amplitude, and m'/2 times its phase.  It has no precession angles, which
        can swing within 1 Hz near equal masses, and no zero, which the (2, 1), (3, 3) and (3, 2) modes
        can have.  Above the model's cutoff frequency the phase goes on linearly and the amplitude as a
        power law small beside the merger's, so that a lighter trial's ratio stays smooth there."""
        import lal
        import lalsimulation as lalsim
        from scipy.interpolate import CubicSpline

        lo, hi = f[0] / 2, 2 * f[-1]                    # 2 f / m' for every pair
        mc = (P.m1 * P.m2) ** 0.6 / (P.m1 + P.m2) ** 0.2 / lal.MSUN_SI * lal.MTSUN_SI
        # enough points to unwrap the phase: 4 per half cycle of twice the leading phase plus 0.4 s of delay
        x = np.geomspace(lo, hi, 20000)
        cycles = (2 * 3.0 / 128 * ((np.pi * mc * lo) ** (-5.0 / 3) - (np.pi * mc * x) ** (-5.0 / 3)) / np.pi + 0.8 * (x - lo))
        g = np.interp(np.linspace(0, cycles[-1], int(4 * cycles[-1]) + 2000), cycles, x)
        params = lal.CreateDict()
        lalsim.SimInspiralWaveformParamsInsertPhenomXPHMPrecModes(params, 1)
        h = lalsim.SimIMRPhenomXPHMFrequencySequenceOneMode(
            _vector(g), 2, -2, *_spins(P), P.dist, P.incl, P.phiref, P.fref, params)[0].data.data
        last = np.flatnonzero(h)[-1]
        amplitude = np.abs(h) / np.interp(self.f_nodes[0], g, np.abs(h))
        phase = CubicSpline(g[:last + 1], np.unwrap(np.angle(h[:last + 1])))
        slope = phase.derivative()

        def at(x, m):
            y = 2.0 * x / m
            z = np.minimum(y, g[last])
            total = 0.5 * m * (phase(z) + slope(g[last]) * (y - z))
            return (np.hypot(np.interp(y, g, amplitude), FLOOR * (x / self.f_nodes[0]) ** (-7. / 6)) * np.exp(1j * total),
                    -slope(z) / (2 * np.pi))

        full = [at(f, m)[0] for _, m in self.co]
        nodes, times = zip(*(at(self.f_nodes, m) for _, m in self.co))
        return np.array(full), np.array(nodes), np.array(times)

    def _window(self, P):
        """hlmoft's start and end tapers for P, on the model's time axis: zero at index 0, periodic."""
        from RIFT.ledger.backends.lean_precompute import _time_window

        win = _time_window(P, self.N, self.centering, self.kw.get("fd_end_taper_max_time", 1.0),
                           not self.kw.get("no_condition"), self._taper_cache)
        return np.roll(win, self.n_roll)

    def _time_index(self, t):
        return np.mod(np.round(t / self.dt).astype(np.int64), self.N)

    def _taper(self, P, h, k):
        """hlmoft's high-pass and time tapers on modes h[c, k] at positive grid frequencies k.  The
        centring roll is undone, so the phase convention of the input is kept."""
        kw, N = self.kw, self.N
        self.dt, self.centering = P.deltaT, kw.get("fd_centering_factor", 0.9)
        post = kw.get("fd_alignment_postevent_time")
        if post and post < N * self.dt / 2:
            self.centering = 1 - post / (N * self.dt)
        self.n_roll = int(N * (1 - self.centering))
        if kw.get("no_condition"):
            return h
        s = kw.get("fd_standoff_factor", 0.9)
        rise = np.clip((k * self.deltaF / P.fmin - s) / (1 - s), 0, 1)
        H = np.zeros((len(h), N), dtype=complex)
        H[:, k] = h * (0.5 - 0.5 * np.cos(np.pi * rise))
        return np.fft.fft(np.fft.ifft(H, axis=1) * self._window(P), axis=1)[:, k]

    # ---- one row ---------------------------------------------------------------------------------
    def _error_from_ratios(self, h, win):
        """(e_nodes, e_taper, e_leak) of mode ratios h against the reference's nodes and time window."""
        miss = taper = norm = leak = raw = 0.0
        for x, w, t, w_ref, w_moved, w_raw in zip(h, self.power, self.t_ref, self.w_ref, self.moved_power, self.raw_power):
            miss += 2 * np.sum(np.abs(x[:, 1::2] - x[:, ::2] @ self.B_half.T) ** 2 * w[1::2])
            square = np.sum(np.abs(x) ** 2, axis=0)
            power = square * w
            norm += np.sum(power)
            leak += np.sum(square * w_moved)
            raw += np.sum(square * w_raw)
            y = x[np.argmax(np.sum(np.abs(x) ** 2 * w, axis=1))]
            slope = np.angle(y[1:] * np.conj(y[:-1])) / (2 * np.pi * np.diff(self.f_nodes))
            t = t - np.concatenate([slope[:1], 0.5 * (slope[1:] + slope[:-1]), slope[-1:]])
            taper += np.sum(power * (win[self._time_index(t)] - w_ref) ** 2)
        return float(np.sqrt(miss / norm)), float(np.sqrt(taper / norm)), float(np.sqrt(leak / raw))

    def _pack_coefficients(self, h, rot):
        Cp, Cn = {}, {}
        for l in range(2, self.Lmax + 1):
            m = np.arange(-l, l + 1)
            p = np.stack([x for x, c in zip(h, self.co) if c[0] == l], axis=1)
            sign = np.stack([(-1.0) ** (l + m + c[1]) for c in self.co if c[0] == l], axis=1)[..., None]
            n = sign * np.conj(p[::-1])
            Cp[l], Cn[l] = [(rot[l] @ y.reshape(2 * l + 1, -1)).reshape(y.shape) for y in (p, n)]
        return Cp, Cn

    def coefficients(self, P):
        """(Cp, Cn, (e_nodes, e_taper, e_leak)).  Cp and Cn are {l: [2l+1, coprecessing modes of l, nodes]}.

        The errors are relative norms weighted by the reference's power: e_nodes, of C against its
        spline through every second node; e_taper, of the reference's time tapers against the
        trial's, each at the arrival time stationary phase gives; e_leak, of what the tapers moved
        between frequencies in the reference, which C then scales as if it were signal."""
        P = self._prepare(P)
        rot = static_rotations(P, self.Lmax, bool(self.kw.get("fd_L_frame")))
        h = [x / r for x, r in zip(jframe_modes(P, self.f_nodes, self.co), self.ref_nodes)]
        err = self._error_from_ratios(h, self._window(P))
        Cp, Cn = self._pack_coefficients(h, rot)
        return Cp, Cn, err

    def evaluate(self, Cp, Cn):
        """{det: (Q [mode, t], U, V)} in the order self.modes."""
        nn, nc, nm = len(self.f_nodes), len(self.co), len(self.modes)
        A = np.zeros((2, nn, nc, nm), dtype=complex)
        im = ic = 0
        rows = {}
        for l in range(2, self.Lmax + 1):
            k = Cp[l].shape[1]
            for s, C in enumerate((Cp, Cn)):
                A[s, :, ic:ic + k, im:im + 2 * l + 1] = C[l].transpose(2, 1, 0)
            im, ic = im + 2 * l + 1, ic + k
            rows[l] = np.conj(np.concatenate([C[l].reshape(2 * l + 1, -1) for C in (Cp, Cn)], axis=1)).astype(np.complex64)
        A = A.reshape(2, nn * nc, nm)
        both = np.concatenate([A[0], np.conj(A[1])], axis=1)     # one summary matrix acts on Cp and conj(Cn)
        bra = np.conj(both).T
        out = {}
        for det in self.detectors:
            Y = np.empty_like(both)
            for r, c, S in self.S[det]:
                Y[r] = S @ both[c]
            M = bra @ Y
            U = M[:nm, :nm] + np.conj(M[nm:, nm:])
            V = M[nm:, :nm] + np.conj(M[:nm, nm:])
            out[det] = (np.concatenate([rows[l] @ self.T[det][l] for l in rows]), U, V)
        return out


# ---- multi-reference medoid bank --------------------------------------------------------------

def _intrinsic_coords(point):
    """(mc, eta, chi_eff, chi_p) from an 8-column intrinsic row [m1, m2, s1x, s1y, s1z, s2x, s2y, s2z]."""
    m1, m2, s1x, s1y, s1z, s2x, s2y, s2z = (float(x) for x in point[:8])
    if m1 < m2:
        m1, m2 = m2, m1
        s1x, s1y, s1z, s2x, s2y, s2z = s2x, s2y, s2z, s1x, s1y, s1z
    mtot = m1 + m2
    if mtot <= 0.0 or m1 <= 0.0 or m2 <= 0.0:
        raise ValueError(f"non-positive masses in intrinsic point {point[:2]!r}")
    eta = (m1 * m2) / (mtot * mtot)
    mc = mtot * (eta ** 0.6)
    chi_eff = (m1 * s1z + m2 * s2z) / mtot
    q = m2 / m1
    s1p = math.hypot(s1x, s1y)
    s2p = math.hypot(s2x, s2y)
    chi_p = max(s1p, ((4.0 * q + 3.0) / (4.0 + 3.0 * q)) * q * s2p)
    return (mc, eta, chi_eff, chi_p)


def _coord_scales(coords):
    """Robust per-coordinate scales for (mc, eta, chi_eff, chi_p) with safe positive floors."""
    arr = np.asarray(coords, dtype=np.float64)
    if arr.ndim != 2 or arr.shape[1] != 4 or len(arr) == 0:
        raise ValueError(f"expected non-empty (N, 4) coordinate array, got shape {arr.shape}")
    med_mc = float(np.median(arr[:, 0]))
    floors = np.array([max(1e-4 * abs(med_mc), 1e-6), 1e-3, 1e-2, 1e-2], dtype=np.float64)
    if len(arr) < 2:
        return floors
    q75, q25 = np.percentile(arr, [75.0, 25.0], axis=0)
    iqr_sigma = (q75 - q25) / 1.3489795003921634
    std = np.std(arr, axis=0)
    raw = np.where(iqr_sigma > 0.0, iqr_sigma, std)
    return np.maximum(raw, floors)


class SummaryBank(object):
    """Multi-reference bank of ModesEvent summaries for heterodyne-modes precompute.

    Each reference has standardized intrinsic coordinates (mc, eta, chi_eff, chi_p).  For a trial
    row, references are ranked by Euclidean distance in those coordinates (deterministic tie-break
    by reference index) and tried in order until one passes the three error limits.
    Node-frequency modes for the trial point are computed once and reused across bank members.
    """

    def __init__(self, ref_rows, make_params, data_dict, psd_dict, Lmax, fMax, event_time, t_window,
                 n_bins=N_BINS_DEFAULT, waveform_kwargs=None, n_fine=2000, scales=None,
                 max_tries=None, eager=False):
        if not ref_rows:
            raise ValueError("SummaryBank requires at least one reference row")
        self.ref_rows = [[float(x) for x in r[:8]] for r in ref_rows]
        self._make_params = make_params
        self._data_dict = data_dict
        self._psd_dict = psd_dict
        self.Lmax = int(Lmax)
        self.fMax = float(fMax)
        self.event_time = float(event_time)
        self.t_window = float(t_window)
        self.n_bins = int(n_bins)
        self.kw = dict(waveform_kwargs or {})
        self.n_fine = int(n_fine)
        self.ref_coords = np.array([_intrinsic_coords(r) for r in self.ref_rows], dtype=np.float64)
        if scales is not None:
            sc = np.asarray(scales, dtype=np.float64)
            if sc.shape != (4,) or not np.all(np.isfinite(sc)) or np.any(sc <= 0.0):
                raise ValueError(f"scales must be 4 positive finite numbers, got {scales!r}")
            self.scales = sc
        else:
            self.scales = _coord_scales(self.ref_coords)
        self.max_tries = None if max_tries is None else int(max_tries)
        if self.max_tries is not None and self.max_tries < 1:
            raise ValueError(f"max_tries must be >= 1 or None, got {max_tries!r}")
        self._events = [None] * len(self.ref_rows)
        self.hits = [0] * len(self.ref_rows)
        self.fallbacks = 0
        self.checks = 0
        if eager:
            self.build_all()

    def event(self, idx):
        ev = self._events[idx]
        if ev is None:
            P_ref = self._make_params(self.ref_rows[idx])
            ev = ModesEvent(P_ref, self._data_dict, self._psd_dict, self.Lmax, self.fMax,
                            self.event_time, self.t_window, n_bins=self.n_bins,
                            waveform_kwargs=self.kw, n_fine=self.n_fine)
            self._events[idx] = ev
        return ev

    def build_all(self):
        for idx in range(len(self.ref_rows)):
            self.event(idx)
        return self

    def rank_references(self, row):
        """Reference indices ordered by ascending distance in standardized (mc, eta, chi_eff, chi_p),
        with deterministic tie-breaking by reference index."""
        c = np.array(_intrinsic_coords(row), dtype=np.float64)
        d2 = np.sum(((self.ref_coords - c) / self.scales) ** 2, axis=1)
        remaining = list(range(len(self.ref_rows)))
        order = []
        while remaining:
            best_d2 = min(float(d2[j]) for j in remaining)
            tol = 1e-12 * max(1.0, best_d2) + 1e-15
            pick = next(j for j in remaining if float(d2[j]) <= best_d2 + tol)
            order.append(pick)
            remaining.remove(pick)
        return order

    def evaluate_row(self, row, P):
        """Try ranked references against the three error limits.

        Returns (arrays, ev, ref_idx, err) on success, or (None, None, None, best_err) if no
        reference in the bank passes them.
        """
        order = self.rank_references(row)
        if self.max_tries is not None:
            order = order[:self.max_tries]
        shared = None
        best_err = None
        for idx in order:
            ev = self.event(idx)
            self.checks += 1
            if type(ev).coefficients is ModesEvent.coefficients:
                if shared is None or not np.array_equal(ev.f_nodes, shared[4]):
                    P_prep = ev._prepare(P)
                    rot = static_rotations(P_prep, ev.Lmax, bool(ev.kw.get("fd_L_frame")))
                    raw_modes = jframe_modes(P_prep, ev.f_nodes, ev.co)
                    win = ev._window(P_prep)
                    shared = (P_prep, rot, raw_modes, win, ev.f_nodes)
                _, rot, raw_modes, win, _ = shared
                h = [x / r for x, r in zip(raw_modes, ev.ref_nodes)]
                err = ev._error_from_ratios(h, win)
                if all(math.isfinite(v) for v in err) and (best_err is None or max(err) < max(best_err)):
                    best_err = err
                if _within_limits(err):
                    Cp, Cn = ev._pack_coefficients(h, rot)
                    arrays = ev.evaluate(Cp, Cn)
                    self.hits[idx] += 1
                    return arrays, ev, idx, err
            else:
                Cp, Cn, err = ev.coefficients(P)
                if all(math.isfinite(v) for v in err) and (best_err is None or max(err) < max(best_err)):
                    best_err = err
                if _within_limits(err):
                    arrays = ev.evaluate(Cp, Cn)
                    self.hits[idx] += 1
                    return arrays, ev, idx, err
        self.fallbacks += 1
        return None, None, None, best_err

    def stats(self):
        return {
            "n_refs": len(self.ref_rows),
            "built": sum(ev is not None for ev in self._events),
            "hits": list(self.hits),
            "fallbacks": int(self.fallbacks),
            "checks": int(self.checks),
        }


# ---- worker for the resident ledger engine ----------------------------------------------------
# Contract of _cpu_precompute._worker_precompute_row: (packed, t_pre) with
# packed[det] = (q_t, u, v, epoch, lms), or ({"_error": str}, t_pre).  packed["_route"] names the
# route the row took, "modes" or "lean".  cfg["hetero_ref_row"] is the row's reference: the run's fixed
# one, or that of the row's version, which the backend passes with the row (None: lean).  With
# hetero_n_refs > 1, cfg["hetero_ref_rows"] holds the version's medoid bank and packed["_hetero_ref_idx"]
# names the bank member that evaluated the row on the "modes" route.

_EVENTS = {}
_BANKS = {}


def check_config(cfg):
    """ValueError for a configuration this module does not cover."""
    from RIFT.ledger.backends import lean_precompute

    name = lean_precompute.check_config(cfg)
    if name != "IMRPhenomXPHM":
        raise ValueError(f"heterodyne-modes precompute covers IMRPhenomXPHM, not {name} (fail-closed)")
    if (cfg.get("extra_waveform_kwargs") or {}).get("extra_waveform_args"):
        raise ValueError("heterodyne-modes precompute does not apply extra LAL waveform arguments (fail-closed)")
    if float(cfg.get("inv_spec_trunc_time", 0.0)) != 0.0:
        raise ValueError("heterodyne-modes precompute does not apply inverse-spectrum truncation (fail-closed)")
    if not 2 <= int(cfg["l_max"]) <= 4:
        raise ValueError("heterodyne-modes precompute needs l_max 2, 3 or 4 (fail-closed)")
    n_refs = cfg.get("hetero_n_refs")
    if n_refs is not None:
        if isinstance(n_refs, bool) or float(n_refs) != int(float(n_refs)) or not 1 <= int(float(n_refs)) <= N_REFS_MAX:
            raise ValueError(f"heterodyne-modes precompute needs hetero_n_refs in 1..{N_REFS_MAX}, got {n_refs!r} (fail-closed)")


def _event_for(cp_, cfg):
    P = cp_._make_waveform_params(cfg["hetero_ref_row"], dict(cfg, grid_columns=None), cp_._W_DT, cp_._W_DF)
    args = (int(cfg["l_max"]), float(cp_._W_FMAX), float(cfg["event_time"]),
            float(cfg["internal_data_storage_window_half"]), int(cfg["hetero_n_bins"]))
    kw = dict(cfg.get("extra_waveform_kwargs") or {})
    key = json.dumps([id(cp_._W_DATA), id(cp_._W_PSD), [float(x) for x in cfg["hetero_ref_row"]], P.fmin, P.fref,
                      P.deltaT, P.deltaF, args, {k: repr(v) for k, v in sorted(kw.items())}])
    if key not in _EVENTS:
        while len(_EVENTS) > 1:                     # one reference per version: keep the last two
            del _EVENTS[next(iter(_EVENTS))]
        _EVENTS[key] = ModesEvent(P, cp_._W_DATA, cp_._W_PSD, *args, waveform_kwargs=kw)
    return _EVENTS[key]


def _bank_for(cp_, cfg):
    ref_rows = [[float(x) for x in r[:8]] for r in cfg["hetero_ref_rows"]]
    scales = cfg.get("hetero_ref_scales")
    if scales is not None:
        scales = [float(x) for x in scales]
    base_cfg = dict(cfg, grid_columns=None)
    P0 = cp_._make_waveform_params(ref_rows[0], base_cfg, cp_._W_DT, cp_._W_DF)
    args = (int(cfg["l_max"]), float(cp_._W_FMAX), float(cfg["event_time"]),
            float(cfg["internal_data_storage_window_half"]), int(cfg["hetero_n_bins"]))
    kw = dict(cfg.get("extra_waveform_kwargs") or {})
    key = json.dumps([id(cp_._W_DATA), id(cp_._W_PSD), ref_rows, scales, P0.fmin, P0.fref,
                      P0.deltaT, P0.deltaF, args, {k: repr(v) for k, v in sorted(kw.items())}])
    if key not in _BANKS:
        while len(_BANKS) > 1:                      # one bank per version: keep the last two (mixed/replay lease)
            del _BANKS[next(iter(_BANKS))]
        make_params = lambda r: cp_._make_waveform_params(r, base_cfg, cp_._W_DT, cp_._W_DF)
        _BANKS[key] = SummaryBank(ref_rows, make_params, cp_._W_DATA, cp_._W_PSD, *args,
                                  waveform_kwargs=kw, scales=scales)
    return _BANKS[key]


def _earlier_version_rows(run_dir, version):
    """First-line-per-key rows of versions strictly earlier than ``version``, in shard-name order."""
    from RIFT.ledger.backends._sky_proposal import _shard_rows

    first = {}
    for r in _shard_rows(run_dir):
        if r.get("status") == "INVALID":
            continue
        try:
            key = (int(r["v"]), int(r["s"]), int(r["i"]))
        except (KeyError, TypeError, ValueError):
            continue
        if key[0] < int(version):
            first.setdefault(key, r)
    return first.values()


def version_reference(run_dir, version):
    """(key, point) of the reference for rows of ``version``: the OK row of earlier versions with the
    largest ln L and mass ratio up to MAX_MASS_RATIO, the lowest key on a tie.  None if there is none, as for the first version.  Those
    versions are complete before ``version`` has a lease, so every engine, restart, replay and final
    stage reads the same row (as _sky_proposal.target_reference).  A key's row is its first line in
    shard-name order, as Run.ledger reads it, so verify_references expects the same row."""
    return _best_row(_earlier_version_rows(run_dir, version))


def _near_equal_mass(point):
    return min(point[:2]) > MAX_MASS_RATIO * max(point[:2])


def _best_row(rows):
    best = None
    for r in rows:
        lnl = r.get("lnL")
        if r.get("status") != "OK" or lnl is None or not math.isfinite(float(lnl)) or _near_equal_mass(r["point"]):
            continue
        key = tuple(int(r[k]) for k in "vsi")
        if best is None or (-float(lnl), key) < best[0]:
            best = (-float(lnl), key), [float(x) for x in r["point"]]
    return None if best is None else (best[0][1], best[1])


def select_references(rows, n_refs=N_REFS_DEFAULT, delta_lnL=DEFAULT_DELTA_LNL, return_scales=False):
    """Deterministically select up to ``n_refs`` well-separated reference rows from ``rows``.

    Medoid 0 is the exact ``_best_row`` (largest ln L, lowest (v, s, i) key on a tie, mass ratio
    up to MAX_MASS_RATIO).  Remaining medoids are picked by greedy farthest-first traversal in
    standardized (mc, eta, chi_eff, chi_p) coordinates over top-likelihood candidates (within
    ``delta_lnL`` of max ln L, falling back to top rows if fewer than ``n_refs`` qualify), with
    deterministic tie-breaking by (-lnL, key).  Returns ``[(key, point), ...]`` (or ``(refs, scales)``
    when ``return_scales=True``).
    """
    if isinstance(n_refs, bool) or float(n_refs) != int(float(n_refs)) or int(float(n_refs)) < 1:
        raise ValueError(f"n_refs must be a positive integer, got {n_refs!r}")
    n_refs = int(float(n_refs))
    valid = []
    for r in rows:
        lnl = r.get("lnL")
        if r.get("status") != "OK" or lnl is None or not math.isfinite(float(lnl)) or _near_equal_mass(r["point"]):
            continue
        key = tuple(int(r[k]) for k in "vsi")
        pt = [float(x) for x in r["point"]]
        valid.append(((-float(lnl), key), pt))
    if not valid:
        return ([], None) if return_scales else []
    valid.sort(key=lambda item: item[0])
    # Deduplicate identical 8-column points, keeping the highest-lnL / lowest-key representative.
    dedup = []
    seen_pts = set()
    for item in valid:
        sig = tuple(item[1][:8])
        if sig not in seen_pts:
            seen_pts.add(sig)
            dedup.append(item)
    valid = dedup
    if n_refs == 1 or len(valid) == 1:
        refs = [(valid[0][0][1], valid[0][1])]
        if return_scales:
            scales = _coord_scales(np.array([_intrinsic_coords(valid[0][1])], dtype=np.float64)).tolist()
            return refs, scales
        return refs
    max_lnl = -valid[0][0][0]
    pool = [item for item in valid if (-item[0][0]) >= max_lnl - float(delta_lnL)]
    if len(pool) < n_refs:
        pool = valid[:min(len(valid), n_refs)]
    coords = np.array([_intrinsic_coords(pt) for _, pt in pool], dtype=np.float64)
    scales = _coord_scales(coords)
    Z = coords / scales
    target = min(n_refs, len(pool))
    selected = [0]
    min_d2 = np.sum((Z - Z[0]) ** 2, axis=1)
    min_d2[0] = -1.0
    for _ in range(1, target):
        max_d2 = float(np.max(min_d2))
        tol = 1e-12 * max(1.0, max_d2) + 1e-15
        # pool is sorted by (-lnL, key), so the first index within tolerance of max_d2 is deterministic.
        pick = next(j for j in range(len(pool)) if min_d2[j] >= max_d2 - tol)
        selected.append(pick)
        d2_new = np.sum((Z - Z[pick]) ** 2, axis=1)
        min_d2 = np.minimum(min_d2, d2_new)
        min_d2[pick] = -1.0
    refs = [(pool[j][0][1], pool[j][1]) for j in selected]
    if return_scales:
        return refs, scales.tolist()
    return refs


def version_references(run_dir, version, n_refs=N_REFS_DEFAULT, delta_lnL=DEFAULT_DELTA_LNL, return_scales=False):
    """Multi-reference counterpart of ``version_reference`` for rows of ``version``.

    Reads completed rows of earlier versions (same first-line-per-key rule as ``version_reference``)
    and returns up to ``n_refs`` deterministic medoid references ``[(key, point), ...]`` (empty list
    when no earlier version has a valid row, as for version 1).
    """
    return select_references(_earlier_version_rows(run_dir, version), n_refs=n_refs,
                             delta_lnL=delta_lnL, return_scales=return_scales)


def verify_references(rows, per_version, n_refs=N_REFS_DEFAULT):
    """Check the reference each row names (``hetero_ref``) against the ledger, and count the rows of
    each version by the route their precompute took."""
    n_refs = int(n_refs or 1)
    want, bad, routes = {}, {}, {}
    for (v, _s, _i), r in rows.items():
        if r.get("status") != "OK":
            continue
        count = routes.setdefault(str(v), {})
        count[str(r.get("precompute"))] = count.get(str(r.get("precompute")), 0) + 1
        if per_version:
            if v not in want:
                earlier = (x for k, x in rows.items() if k[0] < v)
                if n_refs > 1:
                    got = select_references(earlier, n_refs=n_refs)
                    want[v] = None if not got else [list(k) for k, _ in got]
                else:
                    got = _best_row(earlier)
                    want[v] = None if got is None else list(got[0])
            rec = r.get("hetero_ref")
            if n_refs > 1:
                ok_ref = (rec is None) if want[v] is None else (rec in want[v])
            else:
                ok_ref = rec == want[v]
            if not ok_ref:
                bad.setdefault(str(v), dict(recorded=rec, want=want[v]))
    return dict(routes=routes, versions_wrong=bad, ok=not bad)


def worker(args):
    import RIFT.ledger.backends._cpu_precompute as cp_
    import RIFT.likelihood.factored_likelihood as fl
    from RIFT.ledger.backends import lean_precompute

    row, overrides = args
    if cp_._W_CFG is None or cp_._W_DATA is None or cp_._W_PSD is None:
        raise RuntimeError("CPU precompute worker was not initialized with frame/PSD data")
    cfg = dict(cp_._W_CFG, **overrides) if overrides else cp_._W_CFG
    t0 = time.monotonic()
    try:
        check_config(cfg)
        ref = cfg.get("hetero_ref_row")
        ref_rows = cfg.get("hetero_ref_rows")
        n_refs = int(cfg.get("hetero_n_refs") or 1)
        use_bank = ref_rows is not None or n_refs > 1
        if ref == "version" and not ref_rows:
            raise ValueError("a heterodyne-modes row came without its version's reference (fail-closed)")
        P = cp_._make_waveform_params(row, cfg, cp_._W_DT, cp_._W_DF)
        if P.lambda1 or P.lambda2:
            raise ValueError("heterodyne-modes precompute has no tides, and this row has tidal deformability (fail-closed)")
        if P.eccentricity or P.meanPerAno:
            raise ValueError("heterodyne-modes precompute does not support eccentric rows (fail-closed)")
        N = cp_._W_DATA[next(iter(cp_._W_DATA))].data.length
        if N & (N - 1):                             # as lean, or a run would mix refused rows with others
            raise ValueError(f"heterodyne-modes precompute needs a power of two samples, got {N} (fail-closed)")
        arrays = None
        ev = None
        ref_idx = None
        if use_bank:
            if ref_rows and not _near_equal_mass(row):
                try:
                    bank = _bank_for(cp_, cfg)
                    arrays, ev, ref_idx, _ = bank.evaluate_row(row, P)
                except (ArithmeticError, LookupError, RuntimeError, ValueError) as exc:
                    print("[heterodyne-modes] %s: %s; this row takes lean" % (type(exc).__name__, str(exc)[:200]), flush=True)
        elif ref is not None and not _near_equal_mass(row):
            try:
                ev = _event_for(cp_, cfg)
                Cp, Cn, miss = ev.coefficients(P)
                if _within_limits(miss):
                    arrays = ev.evaluate(Cp, Cn)
            except (ArithmeticError, LookupError, RuntimeError, ValueError) as exc:
                print("[heterodyne-modes] %s: %s; this row takes lean" % (type(exc).__name__, str(exc)[:200]), flush=True)
        if arrays is None:
            packed = lean_precompute.worker(args)[0]
            return (packed if "_error" in packed else dict(packed, _route="lean")), float(time.monotonic() - t0)
        order = lean_precompute._mode_order(ev.modes, arrays[ev.detectors[0]][1], cfg.get("ignore_threshold"), ev.detectors)
        ix, q_factor, packed = np.ix_(order, order), int(cfg.get("q_time_pregrid_factor", 1)), {}
        for det, (Q, U, V) in arrays.items():
            Q = np.asarray(Q[order], dtype=np.complex128)
            if q_factor > 1:
                Q, _ = fl.build_reflected_q_pregrid(Q, factor=q_factor, xpy=np)
            q_t, u, v = (np.ascontiguousarray(a, dtype=np.complex128) for a in (Q.T, U[ix], V[ix]))
            if not (np.all(np.isfinite(q_t)) and np.all(np.isfinite(u)) and np.all(np.isfinite(v))):
                return {"_error": f"Non-finite Q/U/V arrays for detector {det}"}, float(time.monotonic() - t0)
            packed[det] = (q_t, u, v, ev.epochs[det], [ev.modes[i] for i in order])
        out = dict(packed, _route="modes")
        if ref_idx is not None:
            out["_hetero_ref_idx"] = int(ref_idx)
        return out, float(time.monotonic() - t0)
    except Exception as exc:
        return {"_error": f"{type(exc).__name__}: {str(exc)[:200]}"}, float(time.monotonic() - t0)


def worker_init(event_cfg):
    import RIFT.ledger.backends._cpu_precompute as cp_

    cp_._worker_init(event_cfg)
    _EVENTS.clear()
    _BANKS.clear()

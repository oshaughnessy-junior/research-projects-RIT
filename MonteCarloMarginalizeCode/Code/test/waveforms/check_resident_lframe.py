"""Manual GPU check including both FT signs and the tuned XPNR reference frame."""

import numpy as np
import cupy as cp
import lal
import lalsimulation as ls
from RIFT import lalsimutils as lsu
from RIFT.likelihood.lal_precessing_modes import conditioned_modes, LMS
from benchmark_native_resident import points, dist


from RIFT.likelihood import gpu_precompute as gp, factored_likelihood as fl
from scipy.special import logsumexp
from scipy.stats import qmc

tref = 1126259462.0
detectors = ["H1", "L1"]
dt = 1 / 4096
times = np.arange(-128, 129) * dt
mpc = 1e6 * lal.PC_SI
nl = fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop
inj = np.array([1.0, 0.2, 0.7, 0.9, 0.4])


def inject(h):
    ra, dec, psi, inc, phase = inj
    y = np.array(
        [lal.SpinWeightedSphericalHarmonic(inc, -phase, -2, *key) for key in LMS]
    )
    ht = np.fft.ifft(np.fft.ifftshift(y @ h))
    D = {}
    for det in detectors:
        F = fl.ComplexAntennaFactor(det, ra, dec, psi, tref)
        delay = lal.TimeDelayFromEarthCenter(
            ls.DetectorPrefixToLALDetector(det).location, ra, dec, lal.LIGOTimeGPS(tref)
        )
        D[det] = fractional((F * ht).real, delay)
    rho = np.sqrt(sum(2 * df * np.sum(abs(x) ** 2 * w) for x in D.values()))
    return {d: x * 20 / rho for d, x in D.items()}, 400 * rho / 20


def rows(d, seed=None):
    u = qmc.Sobol(
        6, scramble=True, seed=seed if seed is not None else 410
    ).random_base2(9 if seed is not None else 6)
    x, y, z, v, b, r = u.T
    out = np.column_stack(
        [
            2 * np.pi * x,
            np.arcsin(2 * y - 1),
            np.pi * z,
            np.arccos(2 * v - 1),
            2 * np.pi * b,
            d * (0.75**3 + r * (1.6**3 - 0.75**3)) ** (1 / 3),
        ]
    )
    if seed is None:
        special = np.tile(np.r_[inj, d], (5, 1))
        special[1:, 2] = [0.0, np.pi / 4, np.pi / 2, np.pi * 0.99]
        out = np.vstack([special, out])
    return out


def fractional(x, delay):
    y = np.fft.rfft(x) * np.exp(-2j * np.pi * np.fft.rfftfreq(len(x), dt) * delay)
    y[-1] = 0
    return np.fft.fftshift(np.fft.fft(np.fft.irfft(y)))


def likelihood(H, C, D, distance, xp):
    Q, U, V = {}, {}, {}
    n = H.shape[-1]
    for det in detectors:
        q, u, v = gp.compound_precompute_arrays(
            0.4 * H[None],
            0.4 * C[None],
            D[det],
            w,
            df,
            dt,
            n - 256,
            512,
            backend=xp,
            return_device=True,
        )
        Q[det], U[det], V[det] = q[0], u[0, 0], v[0, 0]
    assert isinstance(Q["H1"], xp.ndarray)

    def value(r, raw):
        P = lsu.ChooseWaveformParams()
        P.tref = tref
        P.deltaT = dt
        P.radec = True
        for key, x in zip(["phi", "theta", "psi", "incl", "phiref", "dist"], r.T):
            setattr(P, key, xp.asarray(x * mpc if key == "dist" else x))
        out = nl(
            times,
            P,
            {det: np.array(LMS) for det in detectors},
            Q,
            U,
            V,
            {det: tref - 256 * dt for det in detectors},
            Lmax=4,
            xpy=xp,
            time_interp="sinc",
            return_lnLt=raw,
        )
        assert isinstance(out, xp.ndarray)
        return cp.asnumpy(out)

    x = value(rows(distance), True)
    y = value(rows(distance, 411), False)
    assert x.shape == (69, 257) and y.shape == (512,)
    return x, y, logsumexp(y) - np.log(len(y) * (times[-1] - times[0]))


def compare(P, opts, H, C, reference, model, *, native=False):
    global w, df
    df = P.deltaF
    n = H.shape[-1]
    f = (np.arange(n) - n // 2) * df
    band = (np.abs(f) >= 25) & (np.abs(f) < 800)
    w = np.zeros(n)
    w[band] = [1 / ls.SimNoisePSDaLIGOZeroDetHighPower(abs(x)) for x in f[band]]

    def stack(ref):
        return tuple(np.stack([b[k].data.data for k in LMS]) for b in ref)

    host = stack(reference)
    D, distance = inject(host[0])
    expected = likelihood(*host, D, distance, np)

    def difference(candidate):
        return np.array([np.max(np.abs(x - y)) for x, y in zip(expected, candidate)])

    delta = difference(likelihood(H, C, D, distance, cp))
    print("NoLoop", int(1 / df), model, P.m1 / lal.MSUN_SI, *delta)
    if model == "XPNR":
        other = lsu.std_and_conj_hlmoff(
            P,
            4,
            fd_L_frame=True,
            fd_standoff_factor=0.8,
            extra_waveform_args=dict(opts, PhenomXAntisymmetricWaveform=0),
        )
        control = difference(likelihood(*stack(other), D, distance, np))
        print("symmetric", int(1 / df), P.m1 / lal.MSUN_SI, *control)
        assert np.isfinite(control).all() and control[0] > 1e-4
    return np.all(
        delta < ([0.05, 0.05, 0.01] if native or model == "NNLO102" else 1e-7)
    )


def check(p, T, model, *, native=False):
    a, b, c, d = p
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = a * lal.MSUN_SI, b * lal.MSUN_SI
    P.s1x, P.s1y, P.s1z = c
    P.s2x, P.s2y, P.s2z = d
    P.deltaF, P.deltaT = 1 / T, 1 / 4096
    P.phiref, P.incl, P.dist = 0.2, 0.3, dist
    P.fmin, P.fref = 25.0, 20.0
    P.approx = ls.IMRPhenomXPNR if model == "XPNR" else ls.IMRPhenomXPHM
    opts = dict(PhenomXHMThresholdMband=0.0, PhenomXPHMThresholdMband=0.0)
    if model != "XPNR":
        opts["PhenomXPrecVersion"] = 320 if model == "SpinTaylor320" else 102
    H, C, epoch = conditioned_modes(P, model, xp=cp)
    reference = lsu.std_and_conj_hlmoff(
        P, 4, fd_L_frame=True, fd_standoff_factor=0.8, extra_waveform_args=opts
    )
    errors = []
    for gpu, bank in zip([H, C], reference):
        assert abs(float(bank[2, 2].epoch) - epoch) < 1e-9
        ref = np.stack([bank[lm].data.data for lm in LMS])
        errors.append(
            np.max(
                np.linalg.norm(cp.asnumpy(gpu) - ref, axis=1)
                / np.linalg.norm(ref, axis=1)
            )
        )
    print("paired", T, model, a, *errors)
    return compare(P, opts, H, C, reference, model, native=native) and np.all(
        np.array(errors) < (1e-3 if native or model == "NNLO102" else 1e-10)
    )


if __name__ == "__main__":
    if not __debug__ or fl.cupy is not cp or fl.distMpcRef != 1000:
        raise RuntimeError("require CuPy NoLoop and assertions")
    print("path", nl.__name__, ls.__version__, cp.__version__)
    passes = [
        check(p, T, m)
        for T in [8, 16]
        for m in ["XPNR", "SpinTaylor320", "NNLO102"]
        for p in list(zip(*points()))[:3]
    ]
    if not all(passes):
        raise RuntimeError("conditioned parity failed")

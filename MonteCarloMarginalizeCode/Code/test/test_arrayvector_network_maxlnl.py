"""Regression tests for Issue #236: DiscreteFactoredLogLikelihoodViaArrayVector
must offset time marginalization by the per-sample accumulated network maximum
after summing all detectors, rather than by the last detector's own maximum inside
the detector loop.
"""
import numpy as np
import pytest
import lal

import RIFT.likelihood.factored_likelihood as fl
import RIFT.lalsimutils as lalsimutils


def _make_synthetic_inputs(n_ext=3, n_time=65, dt=1.0 / 4096.0, det_scales=None, dist_mpc=100.0):
    if det_scales is None:
        det_scales = {"H1": 5.0, "L1": 5.0}
    tref = 1126259462.4
    tvals = (np.arange(n_time) - n_time // 2) * dt

    P = lalsimutils.ChooseWaveformParams()
    P.deltaT = dt
    P.tref = tref
    P.phi = np.linspace(0.4, 2.2, n_ext)
    P.theta = np.linspace(-0.4, 0.5, n_ext)
    P.phiref = np.linspace(0.1, 1.3, n_ext)
    P.incl = np.linspace(0.3, 1.2, n_ext)
    P.psi = np.linspace(0.2, 1.1, n_ext)
    P.dist = np.full(n_ext, dist_mpc * 1.0e6 * lal.PC_SI)

    # Wide rholm buffer so detector time delays stay cleanly in-bounds.
    n_buf = 2048
    epoch_offset = -1024 * dt
    t_buf = np.arange(n_buf) * dt + epoch_offset
    lookup = {}
    rholms = {}
    ctU = {}
    ctV = {}
    epoch = {}
    for det, scale in det_scales.items():
        lookup[det] = [(2, 2)]
        # Smooth localized Gaussian pulse in complex rholm so time integral is well-posed.
        pulse = scale * np.exp(-0.5 * (t_buf / (6.0 * dt)) ** 2) * (1.0 + 0.25j)
        rholms[det] = np.asarray([pulse], dtype=np.complex128)
        ctU[det] = np.asarray([[1.0 + 0.0j]], dtype=np.complex128)
        ctV[det] = np.asarray([[0.0 + 0.0j]], dtype=np.complex128)
        epoch[det] = tref + epoch_offset
    return tvals, P, lookup, rholms, ctU, ctV, epoch


def _reference_lnL_network(tvals, P, lookup, rholms, ctU, ctV, epoch):
    """Direct per-sample, per-detector reference matching DiscreteFactoredLogLikelihoodViaArrayVector."""
    npts = len(tvals)
    n_ext = len(P.phi)
    dt = P.deltaT
    dist_mpc = P.dist / (lal.PC_SI * 1e6)
    lnL_net = np.zeros((n_ext, npts), dtype=np.float64)
    for det in rholms:
        U = ctU[det]
        V = ctV[det]
        Ylms_vec = fl.ComputeYlmsArrayVector(lookup[det], P.incl, -P.phiref)
        F_vec = fl.lalF(det, P.phi, P.theta, P.psi, P.tref)
        t_det = fl.lalT(det, P.phi, P.theta, P.tref)
        t_ref = epoch[det]
        for i in range(n_ext):
            tfirst = float(t_det[i]) + tvals[0]
            ifirst = int(round((float(tfirst) - t_ref) / dt) + 0.5)
            det_rho = np.zeros((len(lookup[det]), npts), dtype=np.complex64)
            for k in range(len(lookup[det])):
                det_rho[k] = rholms[det][k][ifirst:ifirst + npts]
            Ylms = Ylms_vec.T[i].T
            F = complex(F_vec.T[i])
            d_ratio = dist_mpc[i] / fl.distMpcRef
            term2 = (F * np.conj(F) * np.dot(np.conj(Ylms), np.dot(U, Ylms))
                     + F * F * np.dot(Ylms, np.dot(V, Ylms)))
            term2 = -np.real(np.sum(term2)) / 4.0 / (d_ratio ** 2)
            term1 = np.real(np.dot(np.conj(F * Ylms), det_rho)) / d_ratio
            lnL_net[i] += term1 + term2
    m = np.max(lnL_net, axis=-1, keepdims=True)
    return m[:, 0] + np.log(fl.my_simps(np.exp(lnL_net - m), dx=dt, axis=-1))


def test_arrayvector_float64_high_snr_no_overflow(monkeypatch):
    """On float64 platforms (RiftFloat=float64), a loud first detector + quiet last detector
    must not overflow exp(lnL_array - max(lnL_last)) to +inf."""
    monkeypatch.setattr(fl, "RiftFloat", np.float64)
    # H1 contributes ~+1200 nats, L1 contributes ~+10 nats -> diff > 709.8 overflows float64 exp
    # if offset by L1's max instead of the accumulated H1+L1 max.
    args = _make_synthetic_inputs(n_ext=3, det_scales={"H1": 4000.0, "L1": 10.0}, dist_mpc=100.0)
    got = fl.DiscreteFactoredLogLikelihoodViaArrayVector(*args)
    ref = _reference_lnL_network(*args)
    assert np.all(np.isfinite(got)), f"non-finite output on float64 high-SNR network: {got}"
    assert np.allclose(got, ref, rtol=1e-12, atol=1e-10)


def test_arrayvector_float64_deep_negative_first_det_no_underflow(monkeypatch):
    """On float64 platforms, a large negative quadratic term in detector 1 paired with
    a modest detector 2 must not underflow exp(lnL_array - max(lnL_last)) to 0 (-inf)."""
    monkeypatch.setattr(fl, "RiftFloat", np.float64)
    args = _make_synthetic_inputs(n_ext=3, det_scales={"H1": 0.0, "L1": 0.0}, dist_mpc=0.5)
    # Make H1 have large U (huge negative term2 ~ -1500) and L1 have small U (~ -1).
    args[4]["H1"] = np.asarray([[2.0e5 + 0.0j]], dtype=np.complex128)
    args[4]["L1"] = np.asarray([[1.0 + 0.0j]], dtype=np.complex128)
    got = fl.DiscreteFactoredLogLikelihoodViaArrayVector(*args)
    ref = _reference_lnL_network(*args)
    assert np.all(np.isfinite(got)), f"underflowed to -inf on float64 network: {got}"
    assert np.allclose(got, ref, rtol=1e-12, atol=1e-10)


def test_arrayvector_low_amplitude_matches_reference():
    """At moderate amplitude across 3 detectors, output matches direct reference to float precision."""
    args = _make_synthetic_inputs(n_ext=5, det_scales={"H1": 12.0, "L1": 9.0, "V1": 6.0}, dist_mpc=200.0)
    got = fl.DiscreteFactoredLogLikelihoodViaArrayVector(*args)
    ref = _reference_lnL_network(*args)
    assert got.shape == (5,)
    assert np.allclose(got, ref, rtol=1e-12, atol=1e-10)


def test_arrayvector_hoists_simpson_outside_detector_loop(monkeypatch):
    """Simpson integration runs once on the accumulated network sum, not per detector per sample."""
    calls = []
    real_simps = fl.my_simps

    def counting_simps(*a, **kw):
        calls.append(1)
        return real_simps(*a, **kw)

    monkeypatch.setattr(fl, "my_simps", counting_simps)
    args = _make_synthetic_inputs(n_ext=4, det_scales={"H1": 5.0, "L1": 5.0, "V1": 5.0})
    fl.DiscreteFactoredLogLikelihoodViaArrayVector(*args)
    assert len(calls) == 1


def test_arrayvector_empty_batch_returns_empty():
    args = _make_synthetic_inputs(n_ext=0, det_scales={"H1": 5.0, "L1": 5.0})
    got = fl.DiscreteFactoredLogLikelihoodViaArrayVector(*args)
    assert got.shape == (0,)

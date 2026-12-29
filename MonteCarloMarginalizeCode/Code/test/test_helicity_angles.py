"""Independent checks of the circular proposal against torus quadrature and LAL."""
import lal
import numpy as np
import pytest
from scipy.special import i0e

from RIFT.likelihood.helicity_angles import (
    dominant_harmonic, draw_angles, log_angle_density,
)
from RIFT.likelihood.joint_angle_peak_local import eval_g


@pytest.mark.parametrize("sign", [-1, 1])
def test_lal_single_harmonic_and_normalization(sign):
    """Infer the peak from the field, checking both angle signs and the Jacobian."""
    def mode(phi, psi):
        response = lal.CachedDetectors[lal.LHO_4K_DETECTOR].response
        f = complex(*lal.ComputeDetAMResponse(response, 1.1, .3, psi, .5))
        y = lal.SpinWeightedSphericalHarmonic(np.arccos(sign * .75), -phi, -2, 2, 2*sign)
        return f*y

    reference = mode(.91, .13)
    grid = 2*np.pi*np.arange(16)/16
    likelihood = np.array([[(mode(phi, u/2)/reference).real for u in grid]
                           for phi in grid]) * 60
    table = np.fft.fft2(likelihood) / likelihood.size
    s, center, kappa = dominant_harmonic(table[2, 1], table[2, -1])
    assert s == sign
    np.testing.assert_allclose(kappa, 60)
    rng = np.random.default_rng(400)
    phi, psi, log_w = draw_angles(rng, 512, s, center, kappa, 0.)
    ll = 60 * np.array([(mode(p, u)/reference).real for p, u in zip(phi, psi)])
    np.testing.assert_allclose(ll + log_w, 60 + np.log(i0e(60)), atol=1.e-11, rtol=0)
    assert np.mean(ll) > 59
    phi_grid = 2*np.pi*np.arange(13)[:, None]/13
    psi_grid = np.pi*np.arange(256)/256
    q = np.exp(log_angle_density(phi_grid, psi_grid, s, center, kappa, .23))
    np.testing.assert_allclose(q.mean(axis=1) * 2*np.pi**2, 1., atol=2.e-13, rtol=0)


def test_joint_density_odd_modes_and_branch_coupling():
    """A full-orbit odd mode splits the otherwise identical phase copies."""
    rng = np.random.default_rng(503)
    n = 40_000
    signs = np.tile([-1, 1], n//2)
    center = np.where(signs == 1, .9, -.7)
    phi, psi, log_w = draw_angles(rng, n, signs, center, 29., .15)
    assert np.all((phi >= 0) & (phi < 2*np.pi) & (psi >= 0) & (psi < np.pi))
    np.testing.assert_allclose(log_w + log_angle_density(phi, psi, signs, center, 29., .15),
                               -np.log(2*np.pi**2))
    p, u = np.meshgrid(2*np.pi*np.arange(128)/128, 2*np.pi*np.arange(128)/128)
    for s in [-1, 1]:
        mask = signs == s
        c = np.zeros((5, 5), dtype=complex)
        c[2, 2+s] = 14.5*np.exp(-1j * center[mask][0])
        c[3, 2+s] = .7 * s
        c[2, 2-s] = .14j
        c[4, 4] = -.08
        # Score the complete angular likelihood, including the opposite branch.
        samples = np.exp(eval_g(c, phi[mask], 2*psi[mask]) + log_w[mask] - 29.)
        ref = np.exp(eval_g(c, p.ravel(), u.ravel()) - 29.)
        for cut, grid_cut in [(1., 1.), (np.cos(phi[mask]), np.cos(p.ravel()))]:
            terms = samples * cut
            error = abs(terms.mean() - np.mean(ref * grid_cut))
            assert error < 6 * terms.std() / np.sqrt(len(terms))
        assert np.mean(samples * np.cos(phi[mask])) * s > 0


def test_tails_and_mixture_endpoints():
    rng = np.random.default_rng(130)
    for kappa, fraction in [(0., 0.), (0., .1), (4., 1.)]:
        _, _, log_w = draw_angles(rng, 128, 1, -7., kappa, fraction)
        np.testing.assert_allclose(log_w, 0., atol=1.e-15)
    q = log_angle_density([0, np.pi/2], 0., -1, 0., 1.e5, .05)
    assert np.isfinite(q).all()
    assert q[0] > q[1]
    np.testing.assert_allclose(q[1], np.log(.05 / (2*np.pi**2)))


@pytest.mark.parametrize("args", [(0, 0., 2., .1), (1, np.nan, 2., .1),
                                  (1, 1., -1., .1), (-1, 0., 1., 1.1)])
def test_invalid_parameters(args):
    with pytest.raises(ValueError):
        draw_angles(np.random.default_rng(0), 2, *args)
    with pytest.raises(ValueError):
        log_angle_density(0., 0., *args)


@pytest.mark.parametrize("sign", [-1, 1])
def test_joint_angle_sampler(sign):
    from RIFT.likelihood.helicity_angles import JointAngles
    n = 32
    phi, psi = np.meshgrid(2*np.pi*np.arange(n)/n, np.pi*np.arange(n)/n)
    field = 5*np.cos(2*(phi+sign*psi)-.01) + 1.7*np.cos(phi+4*psi)
    model = JointAngles(field,sign)
    expected = np.exp(field)/np.exp(field).mean()
    np.testing.assert_allclose(np.exp(-model.log_ratio(phi,psi)),.1+.9*expected,
                               atol=1.e-12,rtol=0)
    x,y,w = model.draw(np.random.default_rng(42),100000)
    assert np.all((0<=x)&(x<2*np.pi)&(0<=y)&(y<np.pi))
    # The first orbital harmonic of the nodal weights is damped by the
    # Fourier transform of the triangular kernel.
    target = .9*np.mean(expected*np.exp(1j*(phi+4*psi)))*np.sinc((1-4*sign)/n)**2*np.sinc(2/n)**2
    assert abs(np.mean(np.exp(1j*(x+4*y)))-target) < .012
    assert abs(np.mean(np.exp(w))-1) < .025
    with pytest.raises(ValueError):
        JointAngles(field,sign,0)


def test_refine_grid():
    from RIFT.likelihood.helicity_angles import refine_log_grid
    def table(a,b):
        u = 2*np.pi*np.arange(a)[:,None]/a
        p = 2*np.pi*np.arange(b)/b
        return 700*np.sin(8*p-2*u) - 6*np.cos(3*p+u) + np.sin(2*p) - 600
    for n in [17,20]:
        np.testing.assert_allclose(refine_log_grid(table(5,n),4,96),
                                   table(96,96),rtol=0,atol=2.e-11)
    with pytest.raises(ValueError):
        refine_log_grid(table(5,16),4,96)

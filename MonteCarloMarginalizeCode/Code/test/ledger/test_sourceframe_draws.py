"""Conditional distance draws must match the prior in the marginalized likelihood."""
import numpy as np
import pytest
from scipy.integrate import cumulative_trapezoid
from scipy.stats import kstest

from RIFT.ledger import extrinsic, extrinsic_batch


def test_sourceframe_conditional_draws():
    """Direct redshift quadrature tests the Jacobian, normalization and conditional CDF."""
    from astropy import units as u
    from astropy.cosmology import Planck15, z_at_value

    lo, hi, ref = 1., 750., 1000.
    density = extrinsic.distance_log_density("cosmo_sourceframe", lo, hi)
    zmin, zmax = [z_at_value(Planck15.luminosity_distance, d*u.Mpc).value for d in (lo, hi)]
    z = np.linspace(zmin, zmax, 65537)
    dist = Planck15.luminosity_distance(z).value
    p = Planck15.differential_comoving_volume(z).value / (1 + z)
    p /= cumulative_trapezoid(p, z)[-1]
    rng = np.random.default_rng(312026)
    for snr, peak in [(0.,100.), (5.,700.), (20.,400.), (40.,100.)]:
        k = snr**2 * peak/ref
        r = snr**2 * (peak/ref)**2
        ll = k*(ref/dist) - .5*r*(ref/dist)**2
        cdf = cumulative_trapezoid(p*np.exp(ll-ll.max()), z, initial=0.)
        truth = ll.max() + np.log(cdf[-1])
        cdf /= cdf[-1]
        for batch in (False, True):
            n = 512
            draw = extrinsic_batch.draw_distance if batch else extrinsic.draw_distance
            d, ln = draw(np.full(n,k), np.full(n,r), lo, hi, ref, density,
                         rng.random((n,2)) if batch else rng)
            assert np.all((lo <= d) & (d <= hi))
            np.testing.assert_allclose(ln, truth, atol=1e-4, rtol=0)
            assert kstest(np.interp(d, dist, cdf), 'uniform').pvalue > 1e-3


def test_invalid_distance_prior():
    with pytest.raises(ValueError):
        extrinsic.distance_log_density('unknown', 1., 750.)
    with pytest.raises(ValueError):
        extrinsic.distance_log_density('cosmo_sourceframe', 0., 750.)

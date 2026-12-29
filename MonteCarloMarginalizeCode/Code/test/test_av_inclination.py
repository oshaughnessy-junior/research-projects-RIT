"""Exercise actual AV output before and after its in-place fair draw."""
import numpy as np
import pytest

from RIFT.integrators.mcsamplerAdaptiveVolume import MCSampler, xpy_default, identity_convert
from RIFT.integrators.rvs_record import RvsRecord
from RIFT.likelihood.av_inclination import av_inclination


def run_av(cosine, thin=False):
    s = MCSampler(n_chunk=4096)
    # AV draws use its module backend even on a device host. Match fair draw to it.
    xp = s.xpy = xpy_default
    s.identity_convert = identity_convert
    lo, hi = (-1., 1.) if cosine else (0., np.pi)
    s.add_parameter("inclination", pdf=None, left_limit=lo, right_limit=hi,
                    prior_pdf=lambda x: np.full_like(x, .5) if cosine else .5*np.sin(x),
                    adaptive_sampling=True)
    s.add_parameter("y", pdf=None, left_limit=0., right_limit=1.,
                    prior_pdf=np.ones_like, adaptive_sampling=True)

    def logl(x, y):
        z = x if cosine else xp.cos(x)
        return xp.log(1. + .8*z) + .1*y

    state = np.random.get_state()
    try:
        np.random.seed(8321)
        result = s.integrate_log(logl, "inclination", "y", nmax=8200, neff=100,
                                 n=4096, no_protect_names=True, verbose=False,
                                 igrand_fairdraw_samples=thin, igrand_fairdraw_samples_max=7)
    finally:
        np.random.set_state(state)
    return s, result


@pytest.mark.parametrize("cosine", [True, False])
def test_actual_av(cosine):
    s, result = run_av(cosine)
    rec = s.samples()
    before = {k: x.copy() for k, x in rec.columns.items()}
    branches, diag = av_inclination(s, result, cosine_sampler=cosine, log_offset=31.)
    assert diag["trunc_p"] == result[3]["trunc_p"]
    assert diag["retained_rows"] == len(rec)
    w = np.exp(before["log_integrand"] + before["log_joint_prior"] - before["log_joint_s_prior"])
    x = before["inclination"]
    pos = (x if cosine else np.cos(x)) > 0.
    for name, use in (("positive", pos), ("negative", ~pos)):
        a = branches[name]
        assert a["count"] == use.sum()
        assert a["lnL"] == pytest.approx(31.+np.log(w[use].sum()/len(w)), abs=1e-10)
        assert a["ess"] == pytest.approx(w[use].sum()**2/(w[use]**2).sum())
    assert np.logaddexp(*(b["lnL"] for b in branches.values())) == pytest.approx(result[0]+31.)
    for k, x in before.items():
        np.testing.assert_array_equal(x, rec.columns[k])
    with pytest.raises(ValueError, match="declared coordinate"):
        av_inclination(s, result, cosine_sampler=not cosine)


def test_refuses_thinning_and_pooling():
    s, result = run_av(True, thin=True)
    assert len(s.samples()) == 7 and s.samples().rows_are_resampled()
    with pytest.raises(ValueError, match="fair draw"):
        av_inclination(s, result, cosine_sampler=True)
    s, result = run_av(True)
    s.set_samples(RvsRecord.pooled(s.samples().columns, [False], [len(s.samples())]))
    with pytest.raises(ValueError, match="unpooled"):
        av_inclination(s, result, cosine_sampler=True)


def test_rejects_stale_collapsed_or_corrupt():
    s, result = run_av(True)
    with pytest.raises(ValueError, match="pass log integral"):
        av_inclination(s, (result[0]+1, *result[1:]), cosine_sampler=True)
    bad = dict(result[3], live_volume_collapsed=True)
    with pytest.raises(ValueError, match="collapsed"):
        av_inclination(s, (*result[:3], bad), cosine_sampler=True)
    s.samples().columns["inclination"][0] = np.nan
    with pytest.raises(ValueError, match="sampled inclination"):
        av_inclination(s, result, cosine_sampler=True)


def test_edge_on_and_empty_side():
    s, result = run_av(False)
    x = s.samples().columns["inclination"]
    x[:] = np.pi/2
    branches, _ = av_inclination(s, result, cosine_sampler=False)
    assert branches["positive"] == {"lnL": None, "ess": 0., "count": 0}
    assert branches["negative"]["lnL"] == pytest.approx(result[0])
    assert branches["negative"]["count"] == len(x)


def test_weak_side_and_incomplete_record():
    s, result = run_av(True)
    rec = s.samples()
    x = rec.columns["inclination"]
    pos = x > 0.
    rec.columns["log_integrand"][pos] -= 1200
    weights = rec.log_weights()
    rel = np.exp(weights-weights.max())
    raw = weights.max()+np.log(rel.mean())
    stats = dict(result[3]["av_stopping_statistics"], kish=rel.sum()**2/(rel@rel))
    info = dict(result[3], av_stopping_statistics=stats)
    changed = (raw, result[1], result[2], info)
    branches, _ = av_inclination(s, changed, cosine_sampler=True)
    assert branches["positive"]["lnL"] == pytest.approx(
        np.logaddexp.reduce(weights[pos])-np.log(len(x)))
    assert branches["positive"]["ess"] > 1
    rec.columns["inclination"] = x[:-1]
    with pytest.raises(ValueError, match="unaligned|incomplete"):
        av_inclination(s, changed, cosine_sampler=True)

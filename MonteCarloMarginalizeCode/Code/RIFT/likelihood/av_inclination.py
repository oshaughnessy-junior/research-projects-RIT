"""Opt-in inclination diagnostic for a single unthinned classic AV pass.

Call immediately after integrate_log(..., igrand_fairdraw_samples=False),
before the driver changes the sampled coordinates, weights or offsets.
The split inherits AV's live-volume truncation. An empty side has no measured
log likelihood. Never use this diagnostic as an independent coverage test.
"""
import numpy as np


def av_inclination(sampler, result, *, cosine_sampler, log_offset=0.):
    """Return (branches, diagnostics) without changing AV's estimator or draws.

    Pass the original AV result tuple. log_offset is an additive restoration
    to the *returned* lnL. Both branches carry their original prior masses.
    ESS is Kish's count on retained importance weights, not AV's stop metric.
    Supports the full inclination domain in either radians or cosine only.
    """
    from RIFT.integrators.mcsamplerAdaptiveVolume import MCSampler, COVERAGE_UNSEEN_WARN

    if not isinstance(sampler, MCSampler):
        raise ValueError("expected a classic AV sampler")
    if not isinstance(cosine_sampler, (bool, np.bool_)):
        raise ValueError("specify whether AV sampled cos(iota)")
    lo, hi = (-1., 1.) if cosine_sampler else (0., np.pi)
    if (sampler.llim.get("inclination"), sampler.rlim.get("inclination")) != (lo, hi):
        raise ValueError("expected the full inclination range in the declared coordinate")

    rec = sampler.samples()
    if rec is None or rec.internal or rec.provenance.pooled or rec.rows_are_resampled():
        raise ValueError("need one unpooled AV retained set before fair draw")
    n = len(rec)
    if (not n or rec.provenance.resampled_blocks != [False]
            or rec.provenance.block_sizes != [n] or rec.provenance.n_retained != n):
        raise ValueError("unknown or incomplete AV retention history")
    for key in ("inclination", "log_integrand", "log_joint_prior", "log_joint_s_prior"):
        if key not in rec.columns or np.shape(rec.columns[key]) != (n,):
            raise ValueError("missing or unaligned AV column " + key)

    raw, _, _, info = result
    if info.get("live_volume_collapsed", True):
        raise ValueError("AV live volume collapsed or verdict missing")
    stats = info.get("av_stopping_statistics", {})
    if stats.get("retained_rows") != n or info.get("n_live_final") != n:
        raise ValueError("AV result and retained record disagree on count")
    trunc = float(info.get("trunc_p", np.nan))
    if not 0. <= trunc <= 1.:
        raise ValueError("missing or invalid AV truncation diagnostic")
    x = np.asarray(rec.columns["inclination"], dtype=float)
    if not np.all((lo <= x) & (x <= hi)):
        raise ValueError("invalid sampled inclination")
    positive = x > 0. if cosine_sampler else x < np.pi/2
    w = rec.log_weights()
    if not np.isfinite(w).all() or not np.isfinite([raw, log_offset, raw + log_offset]).all():
        raise ValueError("invalid AV weights or normalization")

    # AV's retained sampling density already accounts for its normalization.
    # Validate against the pass scalar and divide both sums by the same count.
    peak = w.max()
    scaled = np.exp(w - peak)
    total = scaled.sum()
    check = peak + np.log(total/n)
    if not np.isclose(check, raw, rtol=0., atol=1.e-8):
        raise ValueError("AV retained weights do not reproduce the pass log integral")
    kish = total**2 / np.sum(scaled**2)
    if not np.isclose(kish, stats.get("kish", np.nan), rtol=1.e-8, atol=0.):
        raise ValueError("AV retained weights do not reproduce the pass Kish count")

    branches = {}
    for name, mask in (("positive", positive), ("negative", ~positive)):
        side = w[mask]
        lnL, ess = None, 0.
        if len(side):
            # Shift locally so a weak branch can be thousands of nats down.
            rel = np.exp(side - side.max())
            log_fraction = side.max() - peak + np.log(rel.sum()/total)
            lnL = float(raw + log_offset + log_fraction)
            ess = float(rel.sum()**2 / np.sum(rel**2))
        branches[name] = {"lnL": lnL, "ess": ess, "count": len(side)}
    unseen = float(info.get("unseen_frac_final", np.nan))
    diagnostic = {"retained_rows": n, "trunc_p": trunc,
                  "unseen_frac_final": unseen if np.isfinite(unseen) else None,
                  "coverage_warning": bool(not np.isfinite(unseen) or unseen > COVERAGE_UNSEEN_WARN)}
    return branches, diagnostic

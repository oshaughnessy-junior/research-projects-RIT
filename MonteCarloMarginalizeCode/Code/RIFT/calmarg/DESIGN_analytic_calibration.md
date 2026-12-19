# Analytic FD calibration at fixed source parameters

2026-12-19, codex/analytic-calmarg-o4d, based on rift_O4d 474619c93.

Use the Python API in test/test_analytic_calmarg.py. For each detector,
pass the converted envelope from generate_realizations.node_prior to
analytic.response_basis with the same band limits. Use these columns as
calibration_realizations with analytic_calibration=True and
return_calibration_crossterms=True. Pack Q and both sets of cross terms
as usual. Call NoLoop with cal_method='analytic' and n_cal equal to the
number of columns including the median. Never average these columns as draws.

At fixed distance and phase, write the template as h0 + Bz with independent
unit normal z. The columns of B include the node widths. The integral adds

    (g^T M^-1 g - log det M)/2
    g = B^T (d - h0),  M = I + B^T B

to the median log likelihood. Products use the noise metric. Unlike a fixed
additive glitch basis, B depends on the template. For stationary FD noise
each detector can share one factorization across arrival times. Sum the
independent detector log likelihoods before integrating over common time.
The CPU implementation stores the upper triangle of the Gram matrix.
Long segments can make these weights expensive in memory.

[Alvey et al., Appendix B](https://arxiv.org/pdf/2612.28780) apply this
integral at individual phases for XPHM. Here the derivatives follow RIFT's
exponential phase spline. We omit the response terms proportional to
i deltaA deltaPhi and -A deltaPhi^2/2. The integral is exact for affine
responses. A large phase displacement can matter even for narrow posteriors.
For event validation, draw z from the conditional Gaussian with mean
M^-1 g and covariance M^-1. Compare full and tangent log likelihoods on
those draws. The log mean exponential of their difference estimates the
missing correction. Check weight concentration and repeat with independent
draws. Use full response integration if overlap is poor.

## CPU checks

From MonteCarloMarginalizeCode/Code run

    PYTHONPATH=. python3 -m pytest -q test/test_analytic_calmarg.py
    PYTHONPATH=. python3 test/study_analytic_calmarg.py

On COS-MATH2519 the H1 synthetic binary test used 512 points (two repeated
geometries), 65 times and ten nodes each for amplitude and phase. Seven
warm calls took 112 (111 to 114) microseconds per point for the analytic
path, 299 (296 to 303) for 64 draws and 1190 (1178 to 1204) for 256 draws
(median and range). These compare CPU evaluation costs for the same affine
model, excluding setup. They do not establish equal accuracy or GPU speed.

The separate one-bin test integrates the exponential phase response by
quadrature. At SNR 100 with amplitude width 0.02 and phase width 0.1 rad,
the tangent minus full log likelihood changes from -0.000042 at zero
offset to -0.371 at 0.2 rad. The offset is fixed relative to the template.
A source phase fit could absorb a constant offset. This test isolates
curvature and gives no event-level cutoff.

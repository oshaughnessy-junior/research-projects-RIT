# Analytic FD calibration at fixed source parameters

2026-12-19, codex/analytic-calmarg-o4d, based on rift_O4d 474619c93.

## Batchmode ILE

With an envelope directory and CPU or GPU NoLoop, choose one option.

- `--calibration-analytic-only` integrates the linear response with no draws.
- `--calibration-analytic-correction N` also
  estimates the nonlinear correction with N draws per detector at each
  arrival time. This reference path revisits the frequency bins. Use small
  batches to measure the cost before scaling up.

Both modes require `--time-marginalization --vectorized --gpu --force-xpy`
with explicit distance and orbital phase. Add `--force-gpu-only` to require
CuPy. The device evaluates the Q products, Gram contractions, Gaussian
solves and nonlinear spectral sums. The correction still loops on the host
and synchronizes for diagnostics. Use analytic-only for throughput.

Both paths support nearest, cubic and Lanczos sinc interpolation. For the
nonlinear remainder we apply the same interpolation weights to the complex
frequency shifts before contracting against the response. This respects the
zero padding at both ends of each detector window.

Use Simpson or trapezoid for time integration. Continuous export refines
the likelihood separately, so it cannot fix an under-resolved integral.
The quadratic score term can have twice the bandwidth of Q. The existing
bandlimited and peak-local rules assume the bandwidth of the original
linear term and remain disabled. Existing Monte Carlo
runs keep their original settings. Neither analytic mode uses the ordinary
realization count, adaptive bank growth or its error probe.

## Recover calibration posteriors

Add these options to a pseudo-pipe run with explicit distance and phase.

    --calmarg-envelope-directory /path/to/envelopes --calmarg-analytic-only \
    --calmarg-export-posterior --add-extrinsic --batch-extrinsic \
    --add-extrinsic-time-resampling

For the nonlinear correction replace `--calmarg-analytic-only` with
`--calmarg-analytic-correction N`. Add `--ile-force-gpu` for GPU workers.
Use `--internal-ile-interpolate-time cubic` or `sinc` for continuous
time export. Otherwise the workflow uses grid export. Direct ILE runs need
`--calibration-export-posterior --save-samples` with
`--fairdraw-extrinsic-output --resample-time-marginalization`. Pair
`--interpolate-time cubic` or `sinc` with `--time-posterior-export continuous`.
Grid draws use the same Simpson or trapezoid weights as the integral at
the native time spacing. Nearest interpolation is discontinuous and only
supports grid draws. ILE stops on analytic evaluation or export failures
so a missing event cannot look like a successful run.

Each row of the final `_cal.dat` contains the source parameters and one
draw of the amplitude and phase nodes per detector, conditional on the
arrival time selected for that XML row. The analytic mode samples the
Gaussian conditional directly. The corrected mode resamples the finite
proposal bank with the nonlinear likelihood weights. Concentrated weights
can yield repeated draws. Check convergence across seeds and bank sizes.

## Python interface

See test/test_analytic_calmarg.py. For each detector,
pass the converted envelope from generate_realizations.node_prior to
analytic.response_basis with the same band limits. Use these columns as
calibration_realizations with analytic_calibration=True and
return_calibration_crossterms=True. Pack Q and both sets of cross terms
as usual. Call NoLoop with cal_method='analytic' and n_cal equal to the
number of columns including the median. Never average these columns as draws.

For correction, create one ExponentialCorrection per detector from the same
prior and grid using independent random streams. Pass that dictionary as
cal_correction to both precompute and NoLoop. Each precompute binds the
objects to its own spectra. Keep distinct dictionaries for concurrent
intrinsic points.

At fixed distance and phase, write the template as h0 + Bz with independent
unit normal z. The columns of B include the node widths. The integral adds

    (g^T M^-1 g - log det M)/2
    g = B^T (d - h0),  M = I + B^T B

to the median log likelihood. Products use the noise metric. Unlike a fixed
additive glitch basis, B depends on the template. For stationary FD noise
each detector can share one factorization across arrival times. Sum the
independent detector log likelihoods before integrating over common time.
Precompute stores the upper triangle of the Gram matrix.
Precompute forms the frequency weights in blocks to limit peak memory.

[Alvey et al., Appendix B](https://arxiv.org/pdf/2612.28780) apply this
integral at individual phases for XPHM. Here the derivatives follow RIFT's
exponential phase spline. We omit the response terms proportional to
i deltaA deltaPhi and -A deltaPhi^2/2. The integral is exact for affine
responses. A large phase displacement can matter even for narrow posteriors.
## Conditional correction

The conditional tangent posterior q has mean M^-1 g and covariance M^-1.
The full exponential response can give phase tails much wider than q.
We reserve max(1, floor(N/8)) independent draws for the prior p. With f
their fraction, the proposal density is m = (1-f) q + f p. The prior
component bounds p/m by 1/f. The correction to the analytic log likelihood
is the log of the sample mean of

    exp(ln L_full - ln L_tangent) q / m.

The data term uses the exact exponential remainder in packed frequencies.
The norm drops the tangent phase quadratic because phase preserves amplitude.
We reuse standard normals across points and times for consistent resampling.
The reported integration error excludes this shared Monte Carlo error and
any linearization error. Inspect the minimum weight ESS and maximum absolute
correction across all points and times, including points with little support.
Repeat with independent seeds and compare to full bank integration when
the correction is large or weights concentrate. The driver never switches
methods automatically.

## Checks

From MonteCarloMarginalizeCode/Code run

    PYTHONPATH=. python3 -m pytest -q test/test_analytic_calmarg.py
    PYTHONPATH=. python3 test/study_analytic_calmarg.py

On a CUDA worker, require GPU parity and forced-device ILE export with

    RIFT_TEST_CUDA=1 PYTHONPATH=. python3 -m pytest -q test/test_analytic_calmarg.py -k 'device_parity or continuous_calibration_export'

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

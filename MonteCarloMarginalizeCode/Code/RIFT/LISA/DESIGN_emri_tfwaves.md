# Opt-in sparse Kerr response

This Python backend extends the [dense reference](DESIGN_emri_kerr.md).
It does not register a CLI option or change ILE defaults. It supports one
prograde equatorial trajectory at a time. The calling code chooses a fixed
observation before evaluating models.

```python
from RIFT.LISA.emri_tfwaves import prepare_tfwaves

prepared = prepare_tfwaves(source, modes, orbit, obs, dense_tail_days=7)
template = prepared.evaluate(obs)
log_l = obs.log_likelihood(whitened_data, template)
```

Omit both switches for a fully sparse response. Use `dense_tail_days=7`
after at least one sparse day or pass `adaptive=True` alone. The latter
keeps at least the last seven days dense (all days for shorter records).
It also includes the earlier day of the first consecutive pair where
any one harmonic moves at least eight unrounded midpoint Fourier bins
and every remaining day. This uses only the predicted tracks, before
evaluating the likelihood. Generate a new
response when the source, modes, orbit or time interval changes. Changing
distance alone permits reuse of the distance moments from the dense API.
All comparisons assume the same fixed diagonal PSD and rectangular windows.

## Dependencies and conventions

Use an isolated Python 3.12 environment with
[tfwaves 1.0.0](https://gitlab.in2p3.fr/lisa-apc/tfwaves/-/tree/1.0.0)
(commit `c0ee8bc7ba6d211923c4fd8d51667cefdc336663`, emriwaveform extra)
and fastemriwaveforms 2.0.0. Pre-stage the same two model files and orbit
as for the dense reference. The dense tail also requires the CPU extensions
fastlisaresponse 1.1.17 and lisaanalysistools 1.2.8. Keep the full dense
reference in its own environment with FEW 2.2.1.post1. On the test host
the sparse environment could see the detector packages through a trailing
site-packages entry after its own FEW installation.

The adapter uses the pinned tfwaves response spline and transfer matrix
internals. Each daily window has an absolute midpoint and exactly one
time bin. We restore the singleton amplitude axis and select eleven
frequency bins per positive-m harmonic, centered on the nearest midpoint
bin. We check the merged union against the observation on every day.
A support mismatch raises an error. An inference driver must handle this
case explicitly, for example with a dense evaluation on the same support.
Never discard the proposal or redefine the data mask in response to it.

The CPU stage computes level-2 arm responses and AET2 transfer matrices.
The tfwaves 1.0.0 high-level arm routine replaces NaNs before returning.
We call the pinned endpoint fits and TD kernels directly and reject
nonfinite modal inputs, response endpoints, polarization weights, kernel
outputs and individual arm contributions before accumulating overlapping
frequency bins. We also check the merged arms and transfer matrices.

For a dense tail we apply the same conservative FEW carrier bound as
the dense reference. We include both padding regions and every entire
spline interval that overlaps them or the retained days. The adapter
rejects incomplete coverage or a bound reaching Nyquist before sampling
the strain. This can reject a marginal interval outside the precise
endpoint and does not guarantee that response sidebands are resolved.

The hybrid evaluates the dense tail in blocks of up to eight days at full cadence from the same
trajectory, conjugates the plugin strain to hp+i hc and applies the
padded TDI-2 response. It never substitutes reference bins. The device
stage contracts six arms, converts normalized STFT coefficients to
continuous Fourier amplitudes, projects any dense windows, whitens and
evaluates the residual. GPU mode requires a CuPy observation. Supply
data on that same device. The GPU path includes explicit host transfers.
It does not accelerate FEW, orbital splines, arm generation or link delays.

## Source 1 replay

The optional runner uses the archive described in the dense reference.
Also stage `days.npy` (the chronological 517 dense AET windows) and
`psd.npy` (the archived 3 by 17279 diagonal Sangria PSD array, saved by
`np.save("psd.npy", np.load("dense-day.npz")["psd"])`). The runner verifies
the original predictions, reference and PSD against their SHA-256 digests.
Use an empty output directory. Prepared files contain arrays only and
are specific to this source and mask. Keep them outside Git.

From MonteCarloMarginalizeCode/Code, with that directory on PYTHONPATH,
run the first two commands in the sparse environment. The last two need
NumPy and the RIFT modules, plus CuPy for the GPU run.

```sh
python test/emri/compare_tfwaves.py "$ARCHIVE" "$OUT" --orbit "$ORBIT"
python test/emri/compare_tfwaves.py "$ARCHIVE" "$OUT" --orbit "$ORBIT" --dense-tail-days 7
python test/emri/compare_tfwaves.py "$ARCHIVE" "$OUT" --device cpu
python test/emri/compare_tfwaves.py "$ARCHIVE" "$OUT" --device gpu
```

The prepared response checks include array-level parity against the
original tfwaves predictions. Each device run also constructs a separate
NumPy template from the host inputs. It compares the relative template
error against 1e-12 and checks independently accumulated moments, both
the NumPy likelihood and a second quadratic expansion at all 40001 grid
points, plus direct residual norms at five distances. The absolute
tolerance is 1e-9 for moments and log likelihoods. These checks run
outside the timed section. Device timings cover host input transfer,
projection or contraction, whitening, moments, the 40001-point distance
curve and direct likelihood at truth. They exclude file setup, waveform
preparation and subsequent host scoring. The runner synchronizes CUDA
around each measurement. Report the first evaluation separately from
the next three. Do not interpret these numbers as end-to-end speedups.

The pooled distance scores must match within 0.000001 and the daily
failures must remain 497, 515 and 517 for sparse and 497 for hybrid.
This is a conditional synthetic comparison with no additive noise.
The final-week rule misses one early window. Joint inference, evidence,
and harmonic truncation remain unvalidated.

## Adaptive comparison

See [the frozen protocol](../../test/emri/ADAPTIVE_PROTOCOL.md) for the
calibration and gates. From an empty directory with the same full
`psd.npy` as above and the Code directory on PYTHONPATH, run for each
of n=1,2,5. Use the dense, sparse and scoring interpreters as indicated.

```sh
runner="$CODE/test/emri/adaptive.py"
mkdir "s$n"
"$DENSE" "$runner" "$n" dense --orbit "$ORBIT"
for step in tracks sparse adaptive hybrid; do
    "$SPARSE" "$runner" "$n" "$step" --orbit "$ORBIT"
done
for device in cpu gpu; do
    "$SCORE" "$runner" "$n" "$device"
done
```

The calibration replay reused the prior source 1 dense, sparse and
hybrid arrays and saved `reference.npz` field `cent` as `s1/centers.npy`.
When the adaptive length equals seven, the fixed comparison uses
the same prepared response and the hybrid generation step is optional.
Inspect each device JSON for pooled scores and failed days. Daily text
columns are the log likelihood difference at truth, centered absolute
error p99 and signed distance mean shift in dense posterior SD.
A successful exit checks numerical consistency, not scientific acceptance.

## Frozen all-mode test

Use `prepare_tfwaves(source, modes, orbit, obs, all_modes=True, dense_tail_days=7)`
for the [prospective comparison](../../test/emri/UNION_WEEK.md). Keep the
same union of eleven-bin strips. At every unique retained bin evaluate
each requested mode once. This includes contributions outside a mode's
own strip. Work per sparse window now scales with the product of mode
count and union size. The backend skips sparse evaluation for exactly
the final seven complete days and generates independent dense TDI there.
It requires at least one earlier day and rejects adaptive switching in
this configuration. This option leaves the original sparse path unchanged.

Use the same interpreters, orbit and full PSD as above. Run from a fresh
directory containing psd.npy. The dense step writes the support centers
and reference AET series. The union step sees the centers and PSD and
computes its own strain. The tracks step independently checks mode
rounding across FEW versions.

```sh
runner="$CODE/test/emri/union_week.py"
for n in 101 102 103 104; do
    mkdir "s$n"
    "$DENSE" "$runner" "$n" dense --orbit "$ORBIT"
    "$SPARSE" "$runner" "$n" union --orbit "$ORBIT"
    "$SPARSE" "$runner" "$n" tracks
    "$SCORE" "$runner" "$n" cpu
    "$SCORE" "$runner" "$n" gpu
done
```

Apply both distance gates to the union model's daily and pooled outputs.
A clean exit alone only establishes numerical consistency. Report all
cases including failures. See Paper 5 PR #402 for the holdout results.

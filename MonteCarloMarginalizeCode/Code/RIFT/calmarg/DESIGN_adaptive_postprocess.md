# Adaptive calibration posterior reweighting

Use this exporter on a pre-calibration posterior with sampled geocentric
times. It reweights each source row at its saved time. Both the
fixed-response denominator and every calibration curve in the numerator use
that same time, with Bilby's detector time delays and the archived strain,
PSDs, and waveform settings.

## Build a pipeline

Add these options to the existing event's `[rift-pseudo-pipe]` block. Use the
same event data, waveform, and calibration envelopes as the pre-calibration
analysis. Set the number of curves and batch size for your event and memory
budget.

```ini
add-extrinsic=True
add-extrinsic-time-resampling=True
calibration-reweighting=True
calibration-reweighting-adaptive=True
calibration-reweighting-batchsize=200
calibration-reweighting-count=2000
calibration-reweighting-initial-extra-args="--adaptive-calibration-seed 15043 --adaptive-calibration-pilot-points 4 --adaptive-calibration-pilot-curves 2000"
```

Supply `bilby-pickle-file` for an existing data dump or `bilby-ini-file` to
generate it as part of the DAG. Use the BasicIteration or Hyperpipe builder.
All submit and execute hosts must use a RIFT version that includes this
exporter. Use batches for OSG so that Condor transfers the adaptive files in
`weight_files/`.
For OSG with a pre-existing pickle, pass
`--calibration-reweighting-envelope-directory` pointing to the matching
envelopes named by detector, such as `H1.txt`. The builder stages those files.

## Reweight an existing posterior

Run the standalone worker in a fresh output directory containing a copy or
symlink of the original posterior. This example assumes RIFT text samples.
Pass the waveform arguments from the native reweighter's submit file for the
event, including any explicit approximation, frequency bounds, and frame
options.

```bash
calibration_reweighting.py \
  --posterior_sample_file extrinsic_posterior_samples.dat \
  --data_dump_file /path/to/calmarg_data_dump.pickle \
  --use_rift_samples True --fmin 20 --fref 20 \
  --waveform_approximant IMRPhenomXPHM \
  --adaptive-calibration --number_of_calibration_curves 2000 \
  --adaptive-calibration-pilot-points 4 \
  --adaptive-calibration-pilot-curves 2000 \
  --adaptive-calibration-seed 15043
```

When envelopes are staged in `./cal_envelopes/`, pass
`--use_local_cal_files`. Use `--dump_cal_realization` to append a spline
parameter draw conditional on each accepted source row at its stored time.

The worker chooses a small set of rows per batch for the pilot. It pools
normalized curve likelihoods at those rows, then tempers and shrinks a Gaussian
fit. A fresh bank drawn from 90% fitted Gaussian and 10% original prior is
used across the batch, including the pilot rows. Every draw contributes
its likelihood times the original-prior to full-mixture density ratio.
The sum is divided by the evaluation draw count. Calibration nodes are
joint across detectors within each draw.

The adaptive archive records the input and envelope hashes, correction
conventions, options and seed, pilot row indices, proposal parameters, the
evaluation bank hash, and per-row log weights, curve ESS and largest curve
shares. The merge prints the outer source-posterior ESS. Curve ESS measures
the concentration of a single integral. Source ESS measures the concentration
of weights across input rows.

Batched workers write one atomic `weight_files/adaptive_s<start>.npz` per
range. The merge validates contiguous coverage and common input and estimator
provenance before writing `weights.dat` and `reweighted_posterior_samples.dat`.
Pass `--adaptive-calibration` to `combine_weights_and_rejection_sample.py`
when combining by hand. The unbatched worker writes the same final products
plus `adaptive_calibration.npz`. A retry recomputes the whole batch from its
seed. Run each independent seed in a separate output directory.

Compare relative log weights, largest curve shares, outer ESS, and weighted
science marginals across independent seeds. Investigate held-out rows that
dominate the source weights. Curve ESS around five can be usable at an
individual row. Roughly ten to fifteen effective curves per row is an
operating target, with adequacy judged by repeatability and source overlap.
The output time marginal is an importance reweighting of the saved input
times and depends on their support.

## GW250114 fixed-time check on 2026-12-17

Using RIFT base `950788159dbbf2917d30403547d0811a34d25341`, I compared
three independent adaptive seeds (15043–15045, 2,000 pilot curves and 2,000
evaluation curves per seed) with two independent 10,000-curve prior banks
(seeds 25011401 and 25011411). Both arms used the archived two-detector
IMRPhenomXPHM reweighter inputs and evaluated the stored times. The native
fixed-prior arm used `--data-integration-window-half 0`. Local validation
used Bilby 2.7.1 and LALSuite 7.26. The archived pickle needed local import
aliases for relocated Bilby and Astropy classes.

The first panel uses the 12 archived diagnostic rows from the experiment
associated with Condor cluster 574828508. The second uses sorted indices
from Python's `random.Random(29174).sample(range(986757), 96)` applied to
the original pre-calibration text posterior. The comparisons use held-out
rows except for outer ESS and weighted CDFs, which use all rows in each
panel. The reference averages the two prior estimates in linear weight.

| Measure | 12-row diagnostic panel | 96 random source rows |
|---|---:|---:|
| Held-out median curve ESS across the three adaptive seeds | 475–539 | 607–641 |
| Largest share of any held-out calibration integral | 4.0% | 6.5% |
| Maximum seed standard deviation of centered held-out log weights | 0.042 nats | 0.072 nats |
| Maximum absolute centered log-weight difference from reference | 0.071 nats | 0.136 nats |
| Outer ESS, adaptive | 10.56–10.67 | 82.4–83.5 |
| Outer ESS, prior | 10.57–10.61 | 83.4–83.5 |

On the random rows the largest absolute differences in weighted CDF
probability across adaptive seeds were 0.0060 for detector-frame chirp
mass, 0.0063 for luminosity distance, 0.0055 for effective spin, and 0.0071
for geocentric time. The merge produced 36–48 accepted rows per seed from
those 96 inputs. The check measures Monte Carlo effects on two finite
panels. It leaves full-event posterior overlap and production cost unmeasured.

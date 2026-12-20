# Residual-targeted puff in classic RIFT

## Add a supplementary batch

Add `--cip-placement-puff 2:128:801` to an ordinary puff configuration on
`util_RIFT_pseudo_pipe.py` or `create_event_parameter_pipeline_BasicIteration`.
This requests 128 additional ILE points in iteration 2 with proposal seed
801. Iterations start at zero. Repeat the option for later iterations.
The first possible target is two iterations after the start.
The option defaults off and can run alongside RF and GP placement.

CIP in iteration 0 records predictions for grid 1 at export. ILE in
iteration 1 measures that grid. After the normal convergence barrier, the
new job reads those measurements and creates children for iteration 2.
Only fresh ILE rows from the children enter consolidation. The usual
puff cadence, primary posterior, evidence inputs and convergence test
stay separate. Later fits see more measurements. An early stop can skip
the new job.

Use a fresh run directory with raw ILE files accessible to the workflow
host. Install the updated CIP on all workers, including container images.
Install `util_TargetPuffBatch.py` and `util_ParameterPuffball.py` on the
shared filesystem. Supply ordinary puff arguments and cadence.
The proposal uses the target iteration's puff settings and physical cuts.
Each child receives the usual ILE copies. The seed controls center
selection and jitter. ILE keeps the placement seed policy.

### Association and scoring

The worker writes a numeric `.puff.npz` beside the requested grid. It
records the exact output hash, serialized masses, Cartesian spins and
frozen predictions. It takes only the exported draws and restores any
CIP shift and likelihood scaling. This avoids assigning an uncapped
likelihood list to a shuffled worker join.

ILE can evaluate just a prefix of an interleaved grid. Match the
scheduled prefix to the workers and raw primary ILE rows by both masses
and all six spin components at serialization precision. Require the
expected multiplicity including copies. A repeated physical parent gets
one vote. Missing, ambiguous or conflicting associations stop the job.
Resolve duplicate retry files before restarting. Check that the physical
model, reference frequency and likelihood settings agree across stages.

Subtract the reported uncertainty from each measured log likelihood.
For each parent take the lowest such estimate across copies and subtract
the frozen prediction. Use the positive part of this excess and the mean
positive part over up to 32 nearest other parents. Rank by their
geometric mean. Discount points below the top tenth in conservative
measured log likelihood by the exponential of their difference from
that cutoff. A single unsupported spike gets zero score. This heuristic
uses existing copies and does not schedule confirmation repeats.

Draw centers with replacement from the highest scoring tenth of unique
parents, excluding zero scores. If none qualify, draw uniformly from
all distinct measured parents. Estimate jitter covariance from the entire
preceding grid. Generate four trials per slot, at least 32 in total,
then sample distinct physical children after cuts. Exclude the previous
grid, current primary grid and all.net at the configured intrinsic
precision. Other simultaneous auxiliary batches can overlap.
Insufficient distinct children stop the job before ILE fan-out.

Inspect `placement_2_puff/puff.json` for the parent and output hashes,
row indices, scores and fallback decision. Scores never weight a
posterior. Preserve broad exploration for modes outside the sampled
support.

### Scope

The DAG accepts quasicircular vacuum BBH XML and standard ten-column
Hyperpipe ASCII grids. Use ordinary multivariate puff coordinates with
varying components. The workflow excludes separate ILE grid
deduplication, adaptive ILE counts, extra likelihood factors and
nonstandard intrinsic columns. A custom puff executable must support
the same arguments and file formats.

## Standalone selection

For new exports replace `--fit-log-likelihood paired_lnL.dat` with
`--frozen-export worker.xml.gz` for each worker. The selector verifies
the grid hash and matches the physical rows to its companion snapshot.
The example below uses legacy inputs.

Use this optional two-command refinement step for a quasicircular vacuum BBH
batch with matching frozen CIP predictions and ILE evaluations. It produces
an additional XML grid for the next likelihood evaluation. The regular
BasicIteration puff job runs on a newly proposed grid *before* its ILE
measurements exist. Run this step separately after the measurements arrive.
These standalone commands do not schedule jobs.

### Input contract

* `parents.xml.gz` is a native sim_inspiral grid with one row per parent.
  Keep the same detector-frame mass order, Cartesian spin convention and
  reference frequency for all inputs.
* `paired_lnL.dat` has one frozen fitted marginal log likelihood per line,
  in **exact XML order**, from the fit that proposed these parents. There
  is no identity key in this column. The selector cannot detect an incorrect
  permutation. Verify pairing at export, including block order if combining
  workers. A raw worker `_lnL.dat` may be longer than the capped XML. Verify
  the writer, request cap and annotation counts before constructing the
  paired file. Mismatched lengths are rejected.
* `complete.dat` is a finite 13-column ILE table for the same batch and
  likelihood settings. It contains an ID, both masses, both three-component
  spins, marginal log likelihood, uncertainty and two diagnostics. Row order
  may differ. Matching uses both masses and all spin components. Missing,
  duplicate or ambiguous matches fail. Resolve retries and partial returns
  upstream. Use XML and legacy ILE tables with the standalone selector.

### Example

With 2,048 evaluated parents and a budget of 512 additional evaluations,
reserve 384 for ordinary exploration and try 128 targeted children. Use
new output paths and run in an environment with both executables on PATH.

```sh
set -e
util_TargetPuffParents.py \
  --parents parents.xml.gz --fit-log-likelihood paired_lnL.dat \
  --ile complete.dat --output selected.xml.gz \
  --strategy top --fraction 0.1 --count 128 --seed 801

util_ParameterPuffball.py \
  --inj-file selected.xml.gz --covariance-inj-file parents.xml.gz \
  --inj-file-out targeted-children --random-seed 801 \
  --parameter mc --parameter eta --parameter s1z --parameter s2z \
  --parameter s1x --parameter s1y --parameter s2x --parameter s2y \
  --puff-factor 0.35 --fail-if-empty
```

The first command samples distinct centers uniformly from the top tenth
by ILE minus fitted log likelihood. For neighborhood support, replace
`--strategy top` with `--strategy local --neighbors 32`. Local ranking uses
the geometric mean of a parent's Pareto-smoothed likelihood ratio and
the mean smoothed ratio of its nearest other parents. Distances use
whitened chirp mass, mass ratio, effective spin, aligned spin difference
and Cartesian transverse spin components. Verify the candidate pool is
large enough for the requested count.

The second command measures covariance C on the **entire** parent cloud
in the supplied puff coordinates, then draws one perturbation per selected
seed with covariance `0.35² (C + 0.01 diag(diag(C)))`. The selector's distance
coordinates and the native puff chart are separate. The XML covariance
option requires at least two reference rows and two distinct varying
parameters. Omit fixed spin dimensions in restricted analyses. Use
ordinary nonperiodic coordinates. Mu mode, angular unwrapping and
eccentric-phase transforms are unsupported with this option.
Without the option the native executable estimates covariance from its
seed file as usual.

Apply the run's actual physical and prior bounds via the normal puff
options. Inspect `targeted-children.xml.gz` and check for duplicates against
all existing points. `--force-away` compares to the seed grid. Physical
cuts can reduce the output count. Adjust scheduling to the surviving
children and fill unused budget with ordinary exploration.

Evaluate the new children with the original likelihood configuration.
Keep broad sampling to search for missing support. Combine the new
evaluations with the original training grid for the next fit, and test
the change on independent evaluations. The selected XML contains old
points, and the children are proposals. Neither is an independent
posterior sample. Avoid multiplying targeting scores into posterior weights.

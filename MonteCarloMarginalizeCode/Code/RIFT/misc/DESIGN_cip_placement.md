# Interior placement in classic RIFT

Use these options together on util_RIFT_pseudo_pipe.py or
create_event_parameter_pipeline_BasicIteration to request extra points
for the third ILE pass.

```sh
--cip-placement 2:rf:64 --cip-placement 2:gp-matern-cupy:64:256
```

Iteration numbers start at zero. Each request names a follow-on ILE
iteration, a model and a sample count. The projected Matérn model also
takes an inducing rank. Use gp-matern-numpy for a CPU projection.
The CuPy version requests at least one GPU. These are example budgets.
The option is off by default.

For interior placement, add `--cip-placement-training-box`. Both auxiliary
models then assign zero sampling weight outside the observed minimum
and maximum of each retained fit coordinate. The bounds apply after
coordinate conversion. For instance, individual spin priors can allow
effective spin values well beyond the training range. The box excludes
that extrapolation. It can still include holes, corners and gaps between
modes. A fit can overpredict there. Always measure the proposed points.
The worker must have the corresponding CIP option installed.

## Joint selection at a fixed ILE budget

Add `--cip-placement-select 2:16` to the example to measure 16 extra
points from the combined pool of 128 draws. Both models then apply
the training box automatically. Use one selection budget per paired
iteration. Leave it off to measure each grid independently.

The selector reads numeric snapshots of the two fits and scores each
physical draw under both. The projected mean runs on the CPU for this
short comparison, including for CuPy proposals. Each snapshot names the
hashes of its grid and all.net. Missing rows, stale snapshots and
insufficient distinct draws stop the job. Use a shared filesystem for
this step and install util_SelectPlacement.py on the workflow host.

A candidate must lie inside both training boxes. The selector skips
points already in all.net, the primary grid or the eligible pool.
It compares component masses and all six Cartesian spins at the
configured intrinsic precision. This can exclude points that differ
only in other coordinates, such as tides. It does not compare separate
puff or fetch grids. Use self-contained waveform grids without extra
fit columns or EOS branch sidecars.

For each eligible point, rank the lower predicted log likelihood,
the absolute difference between predictions, the standard deviation
across trees and distance to the nearest retained training point.
Distances use standardized fit coordinates with periodic wrapping.
Divide ranks by the pool size. Multiply the first rank by one plus
the sum of the other three.

Ranks can hide large differences in likelihood. For a budget of K,
take the Kth highest lower prediction as the cutoff. Below the cutoff,
multiply by the exponential of the log likelihood difference from that
cutoff. This keeps an uncertain point far below the peak from winning
on disagreement alone. The factor appears in the selection receipt.
It has no role in posterior weighting.

At each step multiply this score by
`d / (1 + d)`, where d is the nearest distance to the primary grid or
an earlier selection. Scale masses and spins by their standard deviations
in the primary and candidate grids for this distance.

The highest score wins each slot. A single proposer can supply the
entire batch. Tree spread is a heuristic. Neither it nor disagreement
estimates a calibrated error. The private selection.json records
eligible source rows, predictions, scores and selection order. The
selected grid copies physical rows for ordinary ILE. All likelihood
predictions stay out of the measurement join.

## Workflow

Each model fits the preceding all.net independently and draws a small
grid from its fitted posterior. The proposal uses the preceding CIP
stage's coordinates, priors, tempering and integration budget. The selection budget or individual
draw counts fix the ILE batch sizes. Placement drops
the primary stage's quadpuff contingency and low-effective-size export cap.
The fit must supply its own draws. HTCondor and the local backend check
the producer status, grid presence and declared export count before
starting the ILE jobs. Slurm lacks this check.
A small count can still cost a full CIP run.
Draws can repeat or fall outside the well sampled region. Neither model
gets a vote on which posterior to report.

The placement jobs wait for the same preceding barrier as ordinary ILE.
An early convergence stop can skip them. Each writes its own grid and
integral under placement_ITER_MODEL, outside the primary worker directories.
The selector or matching ILE jobs consume that grid. Those jobs write likelihood
rows alongside the ordinary rows for consolidation. A failed proposal
blocks its ILE jobs and thus consolidation.

Use a single nonnegative integer for --seed or omit it. A literal seed initializes a repeatable
sequence of separate seeds for the auxiliary ILE jobs and copies.
Primary jobs retain their configured seeds. Independent counts include repeated
draws. Ordinary grid deduplication does not span the auxiliary grids.

The convergence test still compares primary posterior files. Evidence,
prior normalization and terminal extrinsic jobs keep their original inputs.
Later fits can change because they see additional measured likelihoods.
For a comparison at fixed cost, account for these extra evaluations and
run several seeds per event. Compare both models together, each alone
and the ordinary workflow against independent reference posteriors.
Track missed modes and results in sparse regions alongside JS.

With placement enabled, BasicIteration adds --force-xpy to GPU ILE
arguments if absent so both grids use NoLoop even without CuPy.
Include --time-marginalization --vectorized --gpu --force-xpy explicitly
in hand-written ILE arguments and paired controls. Placement checks the
likelihood flags and uses batchmode by default even for one XML row per job.

## Other ways to add points

This selector works before ILE. It shares the parsimonious tracer's aim
of exploring uncertain regions with few measurements. It ranks existing
physical points. It does not advance tracer particles or fit a surrogate
from a grid paired by position with cumulative all.net.

A complementary experiment would target puff after a measured batch.
Freeze the proposing fit's prediction with each exported parent. Match
returned ILE rows by physical identity, resolve retries and require a
common likelihood convention. Repeat isolated high residuals before
spending a batch on them. Positive ILE minus fit residuals with nearby
support can identify underestimated ridges. Estimate jitter scales from
the full parent cloud. Keep ordinary exploration for modes absent from
both fits. This would need its own job after measurement. The ordinary
puff job runs too early to see these residuals.

Use an ordinary preceding CIP stage and a fresh run directory. The builder
rejects recursive or alternate fit sources, adaptive ILE postscripts and
incompatible output controls. This option belongs to BasicIteration.
The resident workflow has its own scheduling and refinement policy.

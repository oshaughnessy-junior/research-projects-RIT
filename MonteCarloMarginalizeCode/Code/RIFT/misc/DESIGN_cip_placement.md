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

Each model fits the preceding all.net independently and draws a small
grid from its fitted posterior. The proposal uses the preceding CIP
stage's coordinates, priors, tempering and integration budget. The requested
count fixes the ILE batch sizes. Placement drops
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
Only the matching ILE jobs consume that grid. Those jobs write likelihood
rows alongside the ordinary rows for consolidation. A failed proposal
blocks its ILE jobs and thus consolidation.

A literal nonnegative --seed on the ILE command initializes a repeatable
sequence of separate seeds for the auxiliary ILE jobs and copies.
Primary jobs retain their configured seeds. Counts include repeated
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
in hand-written ILE arguments and paired controls.

Use an ordinary preceding CIP stage and a fresh run directory. The builder
rejects recursive or alternate fit sources, adaptive ILE postscripts and
incompatible output controls. This option belongs to BasicIteration.
The resident workflow has its own scheduling and refinement policy.

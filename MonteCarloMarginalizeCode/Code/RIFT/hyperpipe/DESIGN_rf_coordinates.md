# Testing RF coordinates in EOS_POST

With CPU sklearn and `--fit-method rf --rf-seed 42`, add
`--rf-discover-coordinates a,b,c,d` for four like-scaled fit columns.
Repeat the option to nominate other blocks. Omit it to skip discovery.
The experimental path excludes distance tails. It requires finite inputs,
nonnegative errors, at most 24 fit columns and 64 distinct input vectors.

## What the option does

Take up to 4096 distinct float32 inputs, reserving one fifth for validation.
For each of four folds, train 32 ExtraTrees on the other folds. The sparse
matrix H maps training labels to held-out predictions using the weighted
leaf averages. Regress the signed residual (I−H)y on (I−H)F. F contains
linear and quadratic features for the polynomial kernel (1 + x·z)².
The intercept cancels. Use ridge 0.1 and weights 1/(1 + sigma²).
This estimates which quadratic functions the forest would miss in the
same way. The trees depend on y, so this fit provides no calibrated GP
uncertainty.

Use a common scale within each block and standardize nuisance columns.
Try the full block and a subset above the largest drop in quadratic
row norms if it has at least two columns. The largest gap in absolute
eigenvalues, including a terminal zero, sets the projection rank.
Append the squared length in that subspace. A candidate must reduce
paired validation squared error by more than two estimated standard
errors. Choose the lowest passing MSE or leave inputs unchanged.
The RF-DISCOVERY log gives column order, projectors, losses and selection.
Discovery uses seed zero if unspecified. The final forest retains its
usual seed behavior and fits all original labels with 100 trees.

This changes interpolation and can affect inferred posteriors. Physical
samples, priors and integration variables stay fixed. Any frozen predictor must
retain the coordinate transform from the same fit.

## Limits and checks

The threshold is a heuristic. Correlated grids, multiple trials and
poor coverage can defeat it. A squared radius loses sign and may miss
off-center structure. Check independent points near the likelihood peak.
The pilot cap bounds forest sizes. Deduplication still reads the full grid.

From Code with the checkout on PYTHONPATH in a RIFT environment, run

```sh
python test/hyperpipe/tests/test_rf_coordinates.py
python test/hyperpipe/integration/run_rf_coordinate_gate.py
```

The second test runs EOS_POST twice and expects a parser rejection for
a third invocation. On the analytic two-variable sum, held-out log
likelihood RMS fell from 0.152 to 0.033 nat with sklearn 1.6.1.

## Rotating two existing chart axes

Use the alternative option
`--rf-rotate-pair rf_residual_parallel,rf_residual_perpendicular`
with a chart that supplies these implied fit names. For polar fits use
`--rf-rotate-pair chi1_perp,chi2_perp` to rotate just the two radii.
The two options are mutually exclusive. Rotation preserves dimension.

EOS_POST first calls its coordinate plugin on the grid. Discovery works
on those fit columns, after any chart conversion. Diagonalize the
two-by-two quadratic block using the half-angle formula. Reduce the
angle modulo 90 degrees, then compare this candidate and a fixed
45-degree rotation against the original axes using the same validation
rule. The RF-DISCOVERY record lists the learned trial first. A rejected
pair leaves the RF unchanged. There is no search over other pairs.

Each accepted rotation acts on row vectors by right multiplication in
fit-column order. The predictor applies the same matrix after chart
conversion on every batch. Its transpose reverses the transformation.
The physical sampler never leaves its input basis, so its output needs
no inverse or Jacobian. In geometric4 the signed pair describes a weighted
residual of both spins in the total-spin frame.

Run the end-to-end fixture with

```sh
python test/hyperpipe/integration/run_rf_rotation_gate.py
```

It supplies a two-spin plugin through `--supplementary-coordinate-code`
and selects each chart with `--supplementary-coordinate-chart`. Its
`--parameter-nofit` columns are physical masses and spins. The eight
`--parameter-implied` inputs include the two rotated axes. This test
uses a bounded uniform box, 20 Hz and a planted oblique quadratic.
The fixture checks the coordinate plumbing and prediction on unseen
points. Its prior and likelihood are synthetic.

## Learning near the peak

With `--rf-rotate-pair`, add `--rf-rotation-window 15` to restrict the
residual regression and paired validation scores to rows within 15 nats
of the pilot training maximum. The cutoff includes ties and never uses
the validation set to locate the peak. Omit the option for the full
pilot range. The winning angle still applies throughout the fit.

Cross-fitting uses all pilot training rows. Form (I−H)F and (I−H)y
before selecting rows for the regression so the contrasts describe
errors of the full forest. The final forest uses all original fit rows.
The discovery record reports local training and validation counts. Keep
the original axes with fewer than 64 local training or 16 local validation
rows. These are experimental support thresholds. A noisy maximum can
narrow the effective window, and a likelihood cut ignores prior volume.
A global angle may still miss structure that varies across the peak.

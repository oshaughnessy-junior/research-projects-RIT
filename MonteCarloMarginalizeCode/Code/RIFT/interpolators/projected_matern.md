# Experimental projected Matérn mean in CIP

Select `--fit-method gp-matern --gp-matern-projection cupy` for CUDA
training and prediction. Use `numpy` for a CPU check. Leave out
`--gp-matern-projection` for the existing exact fit on a bounded subset.
The projected fitter is independent of periodic kernels. It treats all
features as Euclidean, so check angular seams before using wrapped inputs.

The balanced pilot uses at most `--gp-matern-max-train-points` rows,
also subject to a positive `--cap-points`. This limits the inducing rank.
The pilot sets the centering, scales, anisotropic lengths and noise model.
All rows retained by CIP then enter the projected solve. Observation
errors are standard deviations in log likelihood. The model returns
deterministic means only. Training blocks and prediction blocks use
`--gp-predict-batch-size`. The exact pilot still needs quadratic storage
and cubic factorization time in the rank.

Changing rank changes the statistical model. A small pilot can miss a
narrow mode or smooth a high-weight region even when the solve is stable.
Far from training support the mean tends to the pilot mean. Inspect
held-out residuals near the peak, compare multiple ranks and repeat
production sampling against a verified posterior on every marginal.
Agreement between NumPy and CuPy only checks arithmetic.

Use `--fit-save-gp NAME` to save the model. To reload, select
`--fit-method gp-matern --fit-load-gp NAME.pkl` and optionally
`--gp-predict-backend cupy`. Omit the projection flag on reload.
Prior normalization explicitly skips training when the pipeline copies
the final fit options.

Reload uses the current prediction batch size. A saved model contains
host arrays and rebuilds its device cache on demand. CIP checks coordinate
order and adjusts for the difference between saved and current likelihood
shifts. Generic `--fit-method gp` rejects these files.

For iterative use, validate the draws that carry the most posterior
weight with fresh likelihood evaluations. Check the maximum weight share
and effective sample count alongside marginal divergences. A few large
positive errors can dominate the posterior even after optimizer convergence.
Keep an independent validation set across rounds. A point used to update
the model no longer tests its accuracy.

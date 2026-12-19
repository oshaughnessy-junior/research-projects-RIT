# Experimental periodic fit for CIP

Use `--fit-method gp-periodic` with `--parameter-implied rf_total_azimuth`
in the existing geometric spin chart. Supply the same sampling coordinates,
limits and priors as for the forest. CIP identifies the angle by name.
All other fit coordinates enter as linear variables. This CPU fit supports
one angle in radians and fresh fits only.

The first harmonic distinguishes opposite directions. The second resolves
two lobes per turn. Each sine and cosine pair shares a length scale, so a
change of angular origin preserves distances. The fit whitens the linear
coordinates using the upper third of the training likelihoods. It estimates
scales and noise on deterministic subsets from the upper half.

Each query selects up to 48 neighbors from the full retained grid. The
Matérn model includes a constant component and adds the squared measurement
errors and fitted noise variance to the diagonal. Predictions cannot exceed
the largest local observation plus its error, evaluated as max(y + error).
Neighbor changes can cause jumps. Sparse sectors can bias even high-weight
predictions. Check independent likelihoods there before interpreting a
secondary peak. Python callers can request `return_std=True` for the latent
standard deviation before clipping. Its coverage needs independent checks.

From the Code directory, run
`PYTHONPATH=. python test/interpolators/test_periodic_gp.py` to time the
synthetic two-lobe example. Set BLAS threads to one for CPU comparisons.

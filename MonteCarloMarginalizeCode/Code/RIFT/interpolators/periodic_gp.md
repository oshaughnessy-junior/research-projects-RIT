# Experimental periodic fit for CIP

Select `--fit-method gp-periodic` for a fresh CPU fit. CIP looks up
every final fit column in `lalsimutils.periodic_fit_columns`. This uses
`periodic_params` and includes the signed geometric azimuth without
changing how other tools wrap samples. At least one fit column must
be periodic. Sampling coordinates alone do not determine the fit.

For polar spins, include `--parameter phi1 --parameter phi2` alongside
the other parameters. Both azimuths wrap independently at 2π. The
polar tilts and their cosines remain linear. The geometric chart can
instead use `--parameter-implied rf_total_azimuth`. A π-periodic
coordinate such as `psi` completes its first harmonic in π radians.
Keep the original sampling limits and priors. This fit uses host AV
sampling. The projected Matérn and cached CuPy options select different
models and cannot accelerate this local solve. CIP rejects
`--fit-uncertainty-added` for this fit.

The first harmonic distinguishes opposite directions. The second resolves
two lobes per turn. Each sine and cosine pair shares a length scale, so a
change of angular origin preserves distances. The fit whitens the linear
coordinates using the upper third of the training likelihoods. It estimates
scales and noise on deterministic subsets from the upper half.

Each query selects up to 48 neighbors from the full retained grid. The
Matérn model includes a constant component and adds the squared measurement
errors and fitted noise variance to the diagonal. Predictions cannot exceed
the largest local observation plus its error, evaluated as max(y + error).
The predictor solves one triangle of the local covariance by Cholesky
factorization. Input row order breaks distance ties at the cutoff.
Neighbor changes can cause jumps. Sparse sectors can bias even high-weight
predictions. Check independent likelihoods there before interpreting a
secondary peak. Python callers can request `return_std=True` for the latent
standard deviation before clipping. Its coverage needs independent checks.

From the Code directory, run
`PYTHONPATH=. python test/interpolators/test_periodic_gp.py` to time the
synthetic two-lobe example. Set BLAS threads to one for CPU comparisons.

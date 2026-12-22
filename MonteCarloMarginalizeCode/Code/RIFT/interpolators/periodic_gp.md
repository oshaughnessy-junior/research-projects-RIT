# Periodic GP on rift_O4c

Select `--fit-method gp-periodic` in CIP for a fresh CPU fit.
The default remains `rf`. Each fitted angle takes its period from
`lalsimutils.periodic_fit_columns`. At least one fit column must wrap.
For polar spin coordinates use `--parameter phi1 --parameter phi2`.
For the O4c geometric basis use `--rf-transverse-spin-coordinates geometric4`
with the native fit inputs delta_mc, mu1, mu2, chiMinus, s1x, s1y, s2x and s2y.
The transform supplies rf_total_azimuth. Keep the original priors and AV sampler.

This backport of RIFT PR #584 uses the same local kernel. Each prediction
uses up to 48 neighbors of the query. The first harmonic distinguishes
opposite directions and the second resolves two peaks per turn.
Changing the neighbor set can produce jumps. Check coverage near weak
modes before interpreting the result. Fit saving, reloading and
`--fit-uncertainty-added` are unsupported for this method.

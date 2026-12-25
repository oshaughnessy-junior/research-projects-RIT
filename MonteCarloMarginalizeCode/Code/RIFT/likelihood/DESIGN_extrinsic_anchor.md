# Local extrinsic likelihood ratios

Use this experimental helper to test whether nearby intrinsic points share
extrinsic support. It leaves the ILE driver and sampler selection unchanged.

## Callback contract

Supply a vectorized time-marginalized log likelihood for each intrinsic point.
Convert the six prior quantiles to the NoLoop extrinsic arrays as follows.
Multiply columns 0, 3 and 4 by 2π for RA, polarization and orbital phase.
Use arcsin(2u−1) and arccos(2u−1) for declination and inclination.
Convert the last column to distance in Mpc with
`cbrt(10**3 + u*(1500**3 - 10**3))`. Convert Mpc to SI for the kernel.
Return a finite host vector in input order. Use identical time normalization,
data, priors and angle conventions. Do not marginalize distance or phase again.
The caller may split likelihood evaluations into device-sized chunks.

```python
from RIFT.likelihood.extrinsic_anchor import draw_anchor, transfer, predict, bridge

a = draw_anchor(at_left, n=65536, seed=101)
b = draw_anchor(at_right, n=65536, seed=102)
forward = transfer(a, at_right)
reverse = transfer(b, at_left)
difference = bridge(a, b, at_left, at_right)
held_out = predict([a, b], at_midpoint)
```

## Estimator and limits

The initial sampler uses uniform distance. Its annealed log target adds
the log derivative of the volume quantile with respect to the uniform
distance quantile. Systematic resampling uses the full population.
Symmetric proposals wrap periodic coordinates and reflect bounded ones.
Terminal samples use physical prior quantiles. Their stored likelihoods
exclude the Jacobian because it cancels in the transfer.

For each anchor, multiply its normalizer by the sample mean of target
likelihood divided by source likelihood. Average the products in linear
space. The equal-count bridge solves the two-sided logistic balance equation
for the log ratio using both populations. Only the prediction can omit
a target population.

Check both transfer directions, compare the forward log ratio with the
negative reverse log ratio, and test triangle closure. Inspect raw weight
ESS and the largest weight. The prediction rejects poor observed overlap.
A common missed mode can pass these checks. Reject unstable anchors and
compare with independent high-count held-out runs before trusting absolute
values. Use independent seeds for replicate uncertainty. Resampled rows
share ancestry and targets sharing an anchor have correlated errors.
No posterior fit or deployment decision follows from one successful interval.

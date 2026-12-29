# Circular components of the coherent CPU likelihood

The opt-in Python module `RIFT.likelihood.helicity` separates the two circular
components of a template before the mode inner products. It provides a diagnostic
for constructing a proposal. A sample still receives the full coherent score.

## Frequency convention and cross terms

Take the complex strain to be $h=h_+-i h_\times$ and the antenna factor to be
$F=F_++i F_\times$. At positive physical frequency a detector receives

$$
\tilde s = \tfrac12 F(\tilde h_+-i\tilde h_\times)
          +\tfrac12 F^*(\tilde h_++i\tilde h_\times).
$$

The first term uses positive frequencies of the complex mode bank. The second
uses the conjugate of its negative frequencies. LAL packs the physical frequency
of bin $k$ as $(k-N/2)\Delta f$ for even $N$. Ignore the series' f0 metadata.
The labels returned by the default evaluate_fvals have opposite sign.
The signed-frequency label refers to this FFT convention. In particular, the
positive bank can dominate at *negative* cosine of the inclination. Keep both
frequency signs for every retained $(\ell,m)$.

Write $H^c(f)=H^*(-f)$ for the time conjugate of a mode spectrum.
The masks obey $(P_+H)^c=P_-H^c$. The helper `project_modes` applies the
complementary masks to the two input banks and returns new LAL series.
DC and Nyquist have no assigned handedness. The ordinary analysis band
excludes both. The implementation refuses a lower edge rounded to bin zero.

With a diagonal noise product, $P_+H$ and $P_-H$ are orthogonal. Thus
$Q=Q_++Q_-$ and $U=U_++U_-$. Time conjugation reverses the sign of frequency,
so $V=\langle H^c,H\rangle$ contains only mixed terms. Projecting the strain
onto a detector recombines the two circular components. Adding their individual
log likelihoods loses the mixed norm. It can matter even when the weaker
component carries little power.

## How to call the prototype

From the Code directory, use the ordinary PrecomputeLikelihoodTerms inputs
and the actual waveform frame and pruning options of the reference run.

```python
from RIFT.likelihood import factored_likelihood as fl, helicity

terms = helicity.precompute(tref, window, P, data, psds, lmax, fmax, **options)
lookup, q, u, v, epoch = terms.pack()
lnL = fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
    tvals, P_vec, lookup, q, u, v, epoch, Lmax=lmax)
```

The wrapper copies P. Its hook after waveform generation forms both signed
mode banks once per intrinsic point. The ordinary precompute chooses the
retained modes on the full waveform and supplies the reference tuple
`terms.full`. Both additional Q and U calculations use that same retained
mode set and detector time grid. The wrapper computes the weaker component
directly to avoid cancellation. It needs no additional conjugate copies
because the reference already supplies V.

The default `pack()` adds both computed Q arrays and both U matrices and
keeps the reference V. The calls `pack("positive")` and `pack("negative")`
return individual diagnostic banks with zero V. These component scores
are unsuitable as separate posterior weights. To estimate two marginal
likelihood contributions, partition the **coherent** weights on physical
viewing directions with the proper prior measure and sampling density.
A phase proposal can select a chart conditionally on the sky and inclination
and use the coherent score for the final correction.

## Scope and checks

This reference path pays for the original Q and U and both projected copies.
It shares generation and mode selection. Peak memory and additional transforms
can limit long signals. A future optimized path could compute the two halves
inside a single precompute and eliminate the reference Q and U. Compare it
against this implementation before replacing the reference.

Use the ordinary CPU frequency-diagonal product. Time-domain covariance,
custom inner products, calibration realizations and additional waveform
transforms fall outside this API. A non-diagonal product can couple the two
half spaces. This prototype leaves the ILE driver and GPU kernels unchanged.

Run `PYTHONPATH=. python3 -m pytest -q test/test_helicity.py`. The tests
check a time-domain rotating tone and its conjugate, compare signed power
with independent LAL polarizations, and compare the reconstructed NoLoop
time series and time integral with the usual precompute for precessing
IMRPhenomXPHM. A negative control drops the mixed norm. The precessing
tests include pruning and inverse spectrum truncation.

## Joint angular proposal

A single circular peak can miss secondary structure. At fixed time,
distance, inclination and sky, evaluate the unmarginalized coherent log
likelihood on a periodic grid in (2 psi, phi). For fixed L-frame modes up
to L the maximum harmonic indices are 2 and 2L. The quadratic term sets
both limits. Thus 5 by (4L+1) nodes suffice for Fourier reconstruction
with refine_log_grid. Validate that identity against direct off-grid
evaluations for each new model. A log of an integral generally loses
this property.

JointAngles shears a dense square table into the dominant chart and
draws from its piecewise bilinear density plus uniform coverage. Each
nodal basis is a product of triangular kernels. Draw a node according
to its normalized weight, add independent triangular noise, then invert
the chart. The returned correction evaluates all four neighboring kernels
and the uniform part. This proposal stays valid for an approximate table
when the final draws use direct coherent scores. A dense table per time
and distance is expensive. Measure end-to-end cost before deployment.

## Measure inclination contributions before thinning

Use one coherent likelihood. At every intrinsic point, divide the physical
draws into inclination below π/2 and the rest. Each contribution includes
its prior mass. Adding them in linear units recovers the row likelihood.
A hemisphere is a viewing direction. A projected waveform is a frequency
component. Their correspondence depends on the source and the frame.

On first start, use `rift-run --resident-inclination-branches` with the
tiled CuPy backend and network-2d sky proposal. The engine record stores
the request. Each successful resident shard line carries
`inclination_branches` alongside its key and scalar estimate. The two
entries `positive` and `negative` each carry `count`, `lnL` and `ess`.
The reducer uses sky-corrected weights, independent maxima, the same
executed draw count on both sides and the row's offset. The ordinary
scalar determines stopping. Fused and AV fallback paths reject this option.

For classic AV, call the adapter immediately after one successful
`integrate_log` with `igrand_fairdraw_samples=False`, before changing any
coordinates or densities. Use the full physical range.

    from RIFT.likelihood.av_inclination import av_inclination
    sides, coverage = av_inclination(sampler, result,
        cosine_sampler=True, log_offset=-manual_logarithm_offset)

Set cosine_sampler to False for radians. Supply the additive correction
once. This API checks the retained weights against the returned scalar
and Kish count. The counts describe retained rows. Keep the coverage
diagnostic with the result. Truncation can discard an entire hemisphere.

A null log contribution denotes no measured mass. Treat it as unresolved
when learning proposals. Kish ESS measures weight concentration among
observed draws. Neither a large ESS nor an exact sum proves that a sampler
found both modes. Compare independent seeds on the same parent before
using a branch for learning. Keep the original scalar and apply the
intrinsic importance ratio once to both contributions.

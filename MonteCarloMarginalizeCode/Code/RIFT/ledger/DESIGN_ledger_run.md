# Design: ledger runs (`RIFT/ledger`, `bin/rift-run`)

Status 2026-12-19: three transports (one host, pilots on a shared filesystem, OSPool
pilots), the ILE engine and the resident engine, and the final stage. The evidence and
the wider design are in the paper repository `RIFT_roboto_paper`, under
`analyses/framework_redesign_20261113/` (`DESIGN_estimator.md`, `DESIGN_execution.md`,
gates G2, G3 and G5 to G9).

## Purpose

A conventional RIFT analysis alternates likelihood evaluations with a fit, and reports
draws from the last fit. A ledger run keeps the evaluations and drops the reported fit.
It adapts a proposal with an evaluable density, then measures the posterior and the
evidence by importance weighting, with an error it can check. The run stops on that
measured error.

## Statistical design

An intrinsic point has two blocks (`space.py`): block A is chirp mass, mass
difference and the two aligned spin components; block B is the in-plane spins. A
proposal acts on block A. Block B is drawn from the prior conditional on block A, so
its factors cancel in a weight `L p(A) / q(A)`. With `block_a_coords` "mu" the mixture
is fitted and drawn in (mu1, delta, mu2, s2z) instead (`mu_coords.py`), for low-mass
binaries.

With a tidal prior, block B also holds λ1 and λ2, uniform and independent. The setting
`tidal_block` "lambda_tilde" gives block A a fifth coordinate, Λ̃ = w1 λ1 + w2 λ2, where w1
and w2 are positive functions of δ. Block B keeps the position on the segment of constant Λ̃
inside the prior rectangle. Its prior there is uniform, so it cancels as before.
For t the distance of Λ̃ above its smallest value, and a1, a2 the widths of w1 λ1 and w2 λ2,

    p(Λ̃ | δ) = min(t, a1, a2, a1 + a2 - t) / (a1 a2),

or uniform when one width is zero (a neutron star and a black hole). The mixture learns
√Λ̃, with either `block_a_coords`; a draw with √Λ̃ ≤ 0 is outside the support. The plan has a
`lambda_tilde` column after `s2z`, and a fit needs 100 effective rows instead of 70. That fit
runs on whitened rows, because the variances of chirp mass and Λ̃ are too far apart for
one covariance matrix in scipy.

Use it with `block_a_coords` "mu" for low-mass binaries. On a Gaussian likelihood in (mu1,
mu2) with tidal information, 40 "mc" runs froze at a mean efficiency of 0.18, against
0.64 for 81 "mu" runs. Of the 28 "mc" runs that passed the tail index and n_eff, 10 missed the
high-δ tail by more than four errors; none of the "mu" runs did. The bin and stream checks
were not applied there. On a loud synthetic neutron-star signal, "mc" stopped uncertified at
0.047 and "mu" certified at 0.53.

λ ranges that are both narrow and far from zero leave Λ̃ a thin band that moves with δ, and
almost every draw falls outside it. Use "prior" there.

With an eccentric prior whose eccentricity varies, the opt-in setting `eccentric_block` "adaptive"
replaces the block-B eccentricity prior on fitted versions with a bounded 1-D defensive mixture
(`proposal.EccentricProposal`): a mixture of the uniform prior floor, a truncated Student-t (df = 4),
and a truncated 1-D Gaussian mixture (at most 4 components by BIC) on `[e_min, e_max]` in `e`
(uniform prior) or `ln e` (log-uniform prior, with the exact `-ln e` Jacobian). `meanPerAno`, if
present, stays on its uniform `[0, 2π)` prior. Because every component is normalized on `[e_min, e_max]`,
no eccentricity draw falls outside support, `p(e) / q(e) <= 1 / w_prior` everywhere, and `ln p - ln q`
carries the exact `ln p(e) - ln q(e)` term; `ln_psi` and `own_tail` include each version's eccentricity
density. Draws are deterministic and index-addressable via exact inverse CDF (no SVD).

### Closing a frozen round: `max_refits` (default 0)

One heavy draw can put a frozen round out of reach of its target: the proposal draws a region too
rarely, and that row then holds a large share of the weight. With `--set max_refits=N` the run closes
such a round and fits a new proposal on all its rows. The new version freezes by the usual rule (with `inplane_block` "adaptive", see there), or
learning goes on until one does. `max_learn_versions` counts every version, and a run that reaches it
without a new freeze ends with no certificate. A round is therefore closed only if three versions are
left; set the limit to 20 with `max_refits=2`. The next frozen round makes
its own draws, and only the last round enters the estimate.

A round is closed when it reaches `max_frozen_per_stream` with a check failing, or when its forecast
lies beyond twice that limit. The rule does not ask why. A target that is out of reach for a healthy
proposal also closes rounds, so raise `max_frozen_per_stream` first.

The certificate lists the closed rounds in `abandoned`: ln Z, n_eff, checks, and `lnZ_gap_sigma`, the
certified ln Z minus theirs over the combined error. No check uses it. A round certifies more easily
when it has drawn nothing from a region its proposal undersamples. Its ln Z is then low and the
posterior underweights that region. Refits do not make this bias larger, but they turn failed runs
into certified ones that carry it. The interval in the certificate's `reading` was calibrated on
single rounds.

### Loud precessing signals: `inplane_block` "adaptive" (experimental, opt-in)

Drawing the in-plane spins from the prior caps the frozen round's efficiency when the data
constrain them. The posterior can also have a narrow ridge at large in-plane spin, which rare
single draws then hit with a large weight. With `--set inplane_block=adaptive` the four Cartesian
in-plane components join block A, and the run learns in three stages (`inplane.py`):

| Versions | Proposal |
|---|---|
| 1 to `climb_after` (4) | as above, with the in-plane spins from the prior |
| a `climb` version | no density. CMA-ES climbs of ln L, 12 points a generation, 12 generations, from 6 starts: the best row, then the best row away from every start so far |
| a `fill` version (kind `climb` in the files) | no density. 16 batches of 500 rows. Before each, ln L is fitted to all rows so far. The batch takes candidates whose fitted ln L is within 12 of the largest, each in turn the one farthest from every row with ln L less than 22 below the largest, and from every point that failed or did not converge. Candidates are differences of good rows added to a good row, so they follow a ridge past its evaluated part |
| later versions | 20% the block-A mixture times the in-plane prior, 30% a mixture fitted to a particle cloud of a fit to ln L, 20% one that leaves the secondary's in-plane spin at its prior, 15% one fitted to the cloud while still warm, 15% components where ln L is largest; Student-t throughout |

The plan of these two grows one generation or batch at a time, and its `ln_pq` is -inf. A row takes at
most 1/16 of `n_max_samples` draws (at least 16384), and `replay` leaves these rows out. `verify` does not
draw them again: it refits from the recorded plans.

**Sky proposal and noise.** Run with `--resident-sky-refit version`. The engine then fits a version's sky
proposal at the first 8 rows of its plan; by default it keeps the first version's, and the next two
sentences do not apply. The climb's plan begins with its starts, and the fill's with 8 of the best rows,
apart from each other. With 8 points of one poor climb there, one GW241011 seed got the wrong time-delay
rings, and most of its rows near the peak had about one effective sample. Climbs rank rows by
ln L - 2 sigma. The fits and the coverage check leave out climb and fill rows with sigma above 0.5; the
fit's record gives their number and their largest ln L - 2 sigma (`climb_rows_noisy`, `lnL_noisy`), and the
number it used (`search_rows`). The fill also leaves out such rows of the broad versions: one that reads
high would set the level for all others.

**Why a fill.** The fit reads ln L about 10 too low where it has no rows. The proposal then avoids that
region, and the certificate cannot tell. GW241011 has a second maximum of ln L, as high as the first,
at another mass ratio, secondary spin size and azimuth of both spins. Climbs end at a peak: of six seeds
with 33 climbs each, held on a grid in the secondary's spin, one left no rows there and 6% of the
posterior undersampled more than 300 times. Their dense ends also made the fit worse elsewhere.

The climb is the transverse-spin seed climb of `util_TransverseSeedClimb.py`, with ledger rows as its
objective. Its rows train the ln L fit and never enter ψ, a weight or the estimate. The fit (three
small networks) only shapes a normalized density, so its errors cost efficiency.

A proposal that misses a region reports a good n_eff, because no draw lands there. The freeze
therefore needs three evaluated shaped versions and, besides the tail index of the pooled weights and of the newest version's own
rows, that no known row would hold 25% of a round of `frozen_per_stream` draws under the new
proposal. The climb's and fill's rows count in that check, except those with sigma above 0.5. Once a learning version
has followed a closed round (`max_refits`), the pooled tail index is not asked for: the many rows of the closed
round can set it whatever is fitted next. With `--set inplane_freeze=own-twice` it is not asked
for either once two shaped versions in a row pass on their own rows: a few heavy rows of early versions can hold it
above the limit for many versions. On 16 finished runs over eight numbers that changes no freeze. Three runs over
seven numbers at SNR 60, frozen at 19, 16 and 16, would have frozen at 15, 12 and 12, one of them on a proposal whose
next rows gave 0.73. That one, rerun with the setting, froze at 12 and certified at ln Z 1739.246 ± 0.021 (1739.22 pooled).
The certificate's own checks are the same under either rule. The fit adds a component at up to twelve rows that
come near the limit.

**Cost.** Use it for signals that fail without it. The two versions take up to 8864 rows, the fill's fits take
about three minutes of one core, and three shaped versions follow before a freeze.

**Limits.** A region without rows is missed without any sign in the certificate. Run two seeds and
`rift-run compare` them (below). In a test with two separate peaks, made with the long climb that the fill replaced, the second was found in every run when it held 8% or 34% of
the posterior, and in about half when it held 1%. A single tail draw can still fail a round;
`--set max_refits=2 --set max_learn_versions=20` lets the run start a new
one that has learned from it (above), and `rift-run final --refit-from` does so afterwards. `freeze_check` has no
effect here: the freeze always tests the newest version's own rows. The mixture weights and
thresholds were set on one synthetic event. For precessing priors
without tides or eccentricity only. Each shaped fit takes one to three minutes of one core.
Use `block_a_coords=mu` with it. `verify` refits the networks, so it needs the same
scikit-learn version as well as the same CPU model, and lists a fit made with another as not compared.

| Stage | Rule |
|---|---|
| Version 1 | block A and block B from the prior |
| Learning version | `learn_per_stream` draws on each of `n_streams` streams from the current proposal; with `learn_min_per_stream > 0`, 1-indexed learning version `v` draws `min(learn_per_stream, learn_min_per_stream * 2**(v - 1))` per stream and `psi` weights earlier versions by their draw counts |
| Next proposal | tempered weights against the mean density of all earlier versions (weighted by draw counts when versions differ); a Gaussian mixture of at most four components plus a Student-t (`adapt.py`), plus `EccentricProposal` when `eccentric_block` is "adaptive" |
| Freeze | the temper reaches 1 on two consecutive fits and the tail index is below 0.7; with `freeze_check` "own", also the tail index of the newest learning version's own rows against that version's density, an out-of-sample check |
| Frozen round | draws from the frozen proposal only; no row of it enters a fit, unless the round is closed (`max_refits`) |
| Stop | n_eff, ln Z error, tail index and stream agreement all pass (`estimator.py`) |
| Extension | more draws from the measured efficiency, at most `extension_factor` times the round's size per step |

Every draw of the frozen round counts in the estimate. A draw outside the prior
support, or one whose evaluation failed, has weight zero. Four streams give four
independent estimates; their chi-squared about the common mean is one of the checks.

A run that cannot freeze by `max_learn_versions` ends with no certificate. A run whose last
round reaches `max_frozen_per_stream` with a check failing writes a certificate whose
`certified` field is false. Both exit 4, with no looser rule.

The weights are used raw, and a heavy tail makes ln Z read low: n draws from weights of
tail index k typically miss a fraction of the evidence that falls only as n^-(1-k). The
certificate's `lnZ_tail` estimates that fraction from the generalized Pareto fitted to
the largest weights. Read a certificate as ln Z within [-2 err, +2 err + 3 `lnZ_tail`]
of its value; in simulation that interval missed the truth in at most 4% of certified
rounds for tail indices up to 0.6, and in about 5% at 0.65. `lnZ_tail` is reported and is not a check: in simulation, stopping on it selected the
rounds without a heavy draw and made the certified ln Z worse.

### Two seeds against each other: `rift-run compare`

`rift-run compare --run-dir A --other B` weighs the frozen rows of each run under the other's proposal. Where
p L / (Z q) of a row exceeds 300, the other run undersamples that place 300 times. The weight of such
rows estimates the posterior it has missed; above 1.5% the verdict is "missed mass". The command also gives
ln Z from both rounds as draws of their mixture. It evaluates no likelihood and changes neither run.

**Why a certificate is not enough.** Of 17 runs with at least 2% of the posterior in such a region, the 10
certified ones had drawn no row there. The other 7 had drawn one or two, and those rows failed their checks.

**Measured** on pairs of runs with different seeds, old and new designs: GW241011 in two precession
versions and a synthetic event. A pair counts as flagged if either run is. A "hole" is posterior mass
that the run undersamples more than 300 times, measured with the runs of all other seeds.

| Event | One run with a hole of 2% or more, the other under 1%: flagged | Both under 1%: flagged | Both 2% or more: flagged |
|---|---|---|---|
| GW241011, SpinTaylor | 120 of 130 | 7 of 272 | 2 of 8 |
| GW241011, MSA | 6 of 7 | 4 of 33 | no such pair |
| Synthetic, SNR 60 | 29 of 37 | 0 of 17 | 10 of 15 |

- The rates are rough: the holes come from five combinations of seed and event, and the limit was chosen on
  some of these runs.
- Pairs whose larger hole is 1 to 2% are mostly not flagged: 9 of 42, 8 of 24 and 2 of 20 are.
- The newest design has left no hole of 2%, so the test is unproven on it.
- Comparing ln Z at 1% false alarms finds 32%, 0% and 6% of the holes.

**What agreement means.** If a run finds a region with probability f, both miss it with probability
(1 - f)^2, and two runs that miss the same region agree. A sound partner flags a hole in 78 to 92% of pairs,
not always. So agreement speaks against a region that the search usually finds, and says nothing of one
that it seldom finds. A third seed helps.

**What it compares.** Settings that change the posterior or the value of ln L must be the same, or it refuses:
prior, blocks, likelihood arguments, backend, precompute (the lean ones count as equal), distance grid and time
quadrature. Files are compared
by name only, but if ln Z differs by more than 6 sigma and neither run has missed mass, it refuses too. A round with fewer than 600
effective rows cannot accuse the other run; if the other direction is clean too, the verdict is "no power". `pseudo_pipe --use-osg` refuses
`--set seed=`, so that route cannot make a second seed yet.

**After "missed mass"** neither run is the answer alone. The pooled ln Z is the better estimate: over
such GW241011 pairs its rms error was 0.026, against 0.061 for one run.

## Run directory

`rift-run` keeps the whole state of a run in one directory.

| Path | Content |
|---|---|
| `config.json`, `config.sha256` | seed, sizes, stop rule, prior box, grid header; fixed at the first start |
| `engine.json`, `engine_history.jsonl` | the engine command and its working directory; the hash of each version a start accepted |
| `artifacts/proposal-vNN-<sha16>.json` | one proposal per version, never rewritten; a fitted one names the CPU model of its host (`fitted_on`), `verify` refits it only on that model, and with a fit not compared and nothing differing `verify` exits 2 |
| `plans/plan-vNN-iA-iB.dat` | draws A to B of every stream: point, support flag, `ln p - ln q` |
| `HEAD.json` | state, current version, draws planned per stream |
| `leases/lease-vNN-nK.{dat,json}` | points for one engine process, and their keys |
| `ledger/shard-vNN-nK*.jsonl` | one line per finished key |
| `certificate.json` | the estimate, checks, proposals, plan hashes and configuration; from format 3 the CPU model of the host that wrote it (`certified_on`). On another model `verify` compares what is not a floating-point number, builds the weighted table again, reports the largest difference between the numbers, and exits 2 with nothing differing |
| `posterior_weighted.dat`, `posterior_samples.dat` | the frozen round as hyperpipeline grids: every weighted row, and equal-weight draws |
| `ledger/extr-vNN-nK*.jsonl`, `extrinsic_posterior_samples.dat` | with `--resident-extrinsic-draws K` (CuPy): K extrinsic draws per frozen-round row; joint samples in the production extrinsic file's columns (`extrinsic.py`). `--resident-extrinsic-method batched` draws the time and distance of a row's K draws together after one read of the GPU (`extrinsic_batch.py`): the same times to round-off, distances within a grid cell |
| final stage (`rift-run final`, its own directory) | a copy of a certified run, `final_of` in its config; it draws the extrinsic samples its frozen rows lack and extends that round to a larger `target_n_eff`. Without `extrinsic_posterior_samples.dat` it ends FAILED (exit 4). `--set` takes only `FINAL_SETTINGS`, the keys of how the round grows. With `--refit-from STAGE`, a stopped final stage of the same run, it copies STAGE's rows, fits one more version on all of them with psi weighted by the draws each version made, and runs a new frozen round from that version alone; `refit_of` in its config names STAGE. A run whose frozen round reached its draw limit uncertified can only be refitted, with itself as STAGE, at a target no lower than its own; its draw limit scales with the target, and `final_of` says `certified: false` and lists the `failed_checks`. If that refit reaches its limit too, make a new one from the run with a larger `--set max_frozen_per_stream`; the first one's rows are not reused |

The controller (`controller.py`) is a function of these files. One tick reads them and
does one of three things: fit and publish the next proposal, extend or close the
frozen round, or write leases for the rows still missing. It holds nothing in memory
between ticks, so a killed run resumes from the directory.

## Keys and reproducibility

A key is (version, stream, index). Draw `index` of stream `stream` comes from a
generator seeded with (proposal seed, stream, index), so a plan can be extended without
redrawing it.

A Gaussian or Student-t draw is `mean + L z`, with `L` the Cholesky factor stored in
the proposal artifact. `Generator.multivariate_normal` uses an SVD whose signs depend on the LAPACK build, and
gave different points on two machines (gate G7). Two machines can still differ in a
draw's last bits. The plan file written when a draw is first made is therefore the
record, with its weight, and its hash is recorded. Later ticks read it and never redraw a key.
`rift-run verify` builds the certificate and both posterior tables again from the plan
files and the ledger, and exits 1 if any field or table differs. A certificate of an earlier format is compared
on the fields it holds. On another CPU model the refits differ, and `verify` compares neither them nor the
certificate's floating-point numbers.

The engine reseeds every random stream from (run seed, key) before it evaluates a
point. A row then does not depend on which process produced it or what that
process did before. `rift-run replay` repeats ledger keys in a fresh process and
compares each row's status, ln L, error, sample count and point for equality; it exits
1 on a difference.

## Engine

`engine.py` runs `integrate_likelihood_extrinsic_batchmode` unmodified in one process
per lease. It replaces the per-point call of the AV sampler by a call that reads the
key, reseeds, runs to `n_max_samples` samples with no n_eff target, and appends one
synced row. Data reading, waveforms, precompute and the likelihood are ILE's own code.

The engine follows each point from the entry of ILE's `analyze_event` to its return.
While a point is being worked on, its key and phase (precompute or sampler) are in
`<shard>.inflight`. The row of the sampler call is written when `analyze_event` returns
a finite result.

On an exception in one point ILE either ends the process (a GPU or memory error) or
continues with the next point. The engine writes nothing at the exception. If ILE
continues, the point gets a FAILED line, also when the sampler had already returned.
If the process ends, the key has no line and the transport decides. A lease row ILE
never starts gets no line.

A row whose sampler reported a collapsed live volume is marked `collapsed`. Its ln L is
a lower bound. The certificate gives the count of such rows in the frozen round and
their share of the weight. In the two GW150914 runs they were 1% of rows and held under 1e-7 of
the frozen weight. An OK row carries the point it evaluated, and the
controller checks all eight columns against the key's.

The four NoLoop flags and `--sampler-method AV` are required. Options that call the
sampler twice per point, carry state between points, draw before the key is seeded,
or report a failure as success are refused. So are the glitch-basis options, which add a
constant to ln L that the run does not record. The check resolves each argument against the option names in the ILE script,
because optparse accepts abbreviations. A second sampler call that gets through writes
an INVALID line and ends the process; the controller refuses a ledger that holds one.

After each lease the transport reads the engine log, and at every start it reads all of
them, compressed or not. A line that shows the likelihood off the NoLoop path ends the run in state FAILED,
because such rows must not enter a fit.

Each ln L is one Monte Carlo estimate at a fixed sample count. Its noise is unbiased in
L and enters the weights. Its bias at that count does not average out: gate G2 measured
ln Z low by 0.06 at 4.0e5 samples. The certificate says so, and its ln Z error does not
include that term.

`--resident-backend` replaces the ILE process per lease with a worker (`resident.py`)
that persists across leases and evaluates each point through a backend (`backends/`).
`cupy-noloop-2dsky` is the NoLoop likelihood in CuPy. Its settings are the
`--resident-pilot-*`, `--resident-sky-*`, `--resident-cupy-tile`, `--resident-target-*`,
`--resident-extrinsic-draws`, `--resident-time-quadrature`, `--resident-bandlimited-prune-nats`,
`--resident-integrator` and `--resident-fused-rows` options of `rift-run`. They
are written to `engine.json`, defaults included, at the first start. `cupy_settings` in
`backends/cupy_noloop.py` documents the CuPy ones; `rift-run --help` documents the pilot
ones. One of them, `--resident-time-quadrature`, sets
the rule for each draw's time integral. Under the default, Simpson on the 1/srate grid, a
peak narrower than the grid spacing weights a draw by where its arrival time falls, so
kept extrinsic draws cluster on grid times. `bandlimited` and `peak-local` remove that.
The setting changes the rows.

With the network-2d CuPy backend one engine of a host fits a version's sky proposal and the others wait
for its file (`PilotClaim` in `backends/_sky_proposal.py`). Engines of a second host that shares
the run directory do not wait: they fit their own. Other known limits: a claim left by a killed
engine whose pid was reused holds the others for 600 s, a point whose precompute takes longer than
that makes the waiting engines fit too, and of three or more waiters more than one may then fit.
All cost time only, since every engine fits the same proposal and the first file written is kept.

### Ring bank (experimental)

Select `--resident-backend cupy-noloop-2dsky --resident-sky-proposal ring-bank`.
Use an even `n_max_samples` of at least two. The mode requires at least one detector,
explicit orbital phase, both quadrupole signs, modes through at most degree
four and standard precompute. It supports fixed-budget tiled rows. Fused rows,
adaptive stopping, shared sky fits and extrinsic export are incompatible.
The time rule for measurement stays under `--resident-time-quadrature`.

A worker keeps its CuPy context across leases. Every row builds its own
proposal because the matched-filter peaks depend on the intrinsic point.
For separated sites the [timing pair](backends/DESIGN_ring_frame.md) sets
the sky axes. Every site contributes to the coherent score. A single
site uses a full sphere grid. The timing pair's quadrupole peaks set
the centers of short arrival-time windows.
Independent peaks can be separated by more than the baseline permits.
If the windows contain no physical pair, slide a maximum over the second
detector as the first advances. Recenter both windows on the allowed
pair with largest summed quadrupole power. The row records this in
`ring_bank.coincident_fallback`. Disjoint Q grids still fail the row.
For each physical delay pair, combine all mode correlations with the
antenna factors around its ring. At fixed orientation the complex scalar
a combines inverse distance and polarization. The Gaussian objective is

    Re(conj(a) z) - (h |a|^2 + Re(k a^2)) / 4

Here z is the sum of conjugate antenna and harmonic factors contracted
with Q, h the Hermitian U norm and k the symmetric V contraction.
Solve h a + conj(k a) = 2 z. Reject singular directions. The GPU keeps
one winner per azimuth sector and inclination sign. Native time maxima
guide local search. The configured time integral reranks the candidates.

Keep three centers per sign. At each center, use an angular table for
orbital phase and polarization and bounded local curvature estimates for
the sky and inclination widths. Each side mixes these distributions with
a uniform prior component. The correction uses the full mixture density
within that side. Equal fresh counts give each hemisphere its original
half of the prior. Only fresh draws evaluated by NoLoop enter the estimate.
The pilot and fresh draws use separate random streams. A failed search
fails the row. No candidate or fitted distribution crosses a row boundary.

The shard field `ring_bank` records pilot evaluation counts, profile and
search times, and two log contributions with their Kish effective counts.
The log sum of the two contributions is the row log integral. The row
`ntotal` counts fresh draws alone. The usual pooled Kish sigma is a
diagnostic and can miss a poorly sampled weak side. Inspect both sides
and repeat seeds before relying on branch odds. This path has no shared
sky artifact.

### Fused integrator (opt-in)

`--resident-integrator fused` evaluates a row in three GPU kernels
(`RIFT/likelihood/cuda_ledger_row.cu`, driven by `backends/fused_row.py`) in place of the
tiled CuPy integrator. The first makes each draw and its sky density, harmonics, antenna
factors and self term; the second does the mode sum; the third the time stencil, distance
table and time integral. ln L of a draw equals the NoLoop function's to round-off. Draw i of a row is a
function of the row's key seed and i alone, and the host sums each row over its own draws,
so a row has the same bits whatever rows share the call. `--resident-fused-rows K`
evaluates K lease rows per call. The draws are not those of the tiled integrator: the
setting changes the rows, and both options are engine settings, refused on a resume that
names other values.

It covers sampled phase, time-independent U and V, the `nearest`, `cubic` (with a Q
pregrid) and `sinc` stencils and the Simpson, trapezoid, bandlimited or peak-local time rule.

For `--resident-integrator fused` with `--resident-time-quadrature bandlimited` or
`peak-local`, the third kernel returns the real correlation on the original grid. The
NoLoop adaptive rule classifies each draw and refines the same reflected band-limited
interpolant on the closed window (`bandlimited` by reflected FFT across the full window;
`peak-local` by localizing crests and integrating merged peak intervals with dense
band-limited fallback whenever its tail or structure certificates decline). The GPU
distance kernel evaluates coarse, dense, peak-local interval, and 1-D crest/tail grids
with the fixed-grid interpolator. Both paths keep the original self term, time spacing
and Simpson rule for resolved draws. By default neither prunes angular draws or
prescribes a fixed upsampling factor; the opt-in `--resident-bandlimited-prune-nats`
(>= 20) pre-screens under-resolved draws on a 2x reflected grid via Bernstein's
inequality and skips refinement only when the rigorous integrated upper bound (plus
the largest weight the sky and orientation proposals can give) sits more than that many
nats below the earlier versions' reference `ln L` (recorded in `target_ref` and checked
by `rift-run verify`; the first version is unpruned).
The quadrature batches stay within one intrinsic row so that replay
does not depend on its neighbours. The initial pass processes up to four rows
at a time with up to 16384 draws per row. Target-sigma extensions use the same
per-row bound and still test for convergence at the requested tile boundaries.
Account for the additional correlation
and transform arrays when sizing workers.
If a call of K rows raises an exception, the worker frees that call's memory, runs its first
row alone and the rest of the lease one row per call. A failure that belongs to one row's
point then stops the worker at that row and is charged to it. A failure of the device or of
memory that is still there at the retry is charged to the first row of the call, whichever row
met it, and so is a worker killed inside a call.

### Orientation proposal (experimental, opt-in)

`--resident-angle-proposal ridge`, with the fused integrator, draws inclination $\iota$, orbital
phase $\phi$ and polarization $\psi$ given each draw's sky position. By default all three come
from the prior, and few of those draws land where the likelihood is large.

At fixed $\iota$, $\phi$ and time let $y$ be the point of the plane at angle $2\psi$ and radius
$x = d_{ref}/d$. The likelihood is $\exp(s\cdot y - y\cdot M y/2)$: $s$ comes from the mode sum
over detectors and $M$ from U and V. With the distance integrated out, $2\psi$ follows the
angle of a normal vector with mean $M^{-1}s$ and covariance $M^{-1}$, whose density has a
closed form. The kernel `draw_angles`

1. finds the peak time on a 1 ms grid, over 6 inclinations and 8 phases, and forms the mode
   sums at 16 time samples around it. Intermediate inclinations matter: a precessing source
   seen nearly edge-on can peak at another time in the edge-on and face-on views;
2. weights 64 nodes in $\cos\iota$ by the integrals of those Gaussians over phase and time, and
   draws $\cos\iota$ from the piecewise linear density;
3. does the same for 64 nodes in $\phi$ at that $\iota$;
4. draws $2\psi$ from the mixture of the 16 angle distributions at that $\iota$ and $\phi$.

One draw in ten comes from the prior, so the proposal covers all orientations and no weight
exceeds ten times the prior's. The other kernels score every draw as before, and its weight
carries the full mixture's prior-to-proposal ratio. An approximation in steps 1 to 3 therefore
costs effective samples and does not bias the row, which is why the nodes' weights can be in
single precision; the densities are in double. It uses only the draw's own numbers, so a row keeps the same bits whatever rows
share the call.

The kernel costs about 0.14 s for 65536 draws on an RTX PRO 4000 Blackwell card, where the rest of
a Simpson row takes 0.04 to 0.05 s and a band-limited one 1.5 s or more. With Simpson weights it therefore pays once
it raises the effective samples per draw more than about fourfold. On synthetic signals with a fitted sky
proposal it raised them 21-fold at SNR 8 and by 360 or more at SNR 24 and 80. It needs more
shared memory than a GPU block has at `l_max` 8, and refuses that.

`RIFT/likelihood/DESIGN_helicity.md` describes the same angular structure for a CPU table in
two angles. The option is an engine setting and changes the rows.

The sky proposal's pilot uses the same proposal. Each pilot draw takes its sky from the prior
(stage 1) or the stage-1 fit (stage 2), and then its orientation from the ridge at that sky.
Its weight is the likelihood times both prior-to-proposal ratios, so the fit still targets the
sky posterior. The orientations come from the kernel's generator, keyed by the pilot point's own
seed. `fit_settings` in the proposal file names `angle_proposal` when the option is on, and
a run refuses a file whose setting differs from its own. The default pilot (8 points, 2 stages,
262144 draws each) takes about 27 s per proposal in place of 7 s, on an RTX PRO 4000 Blackwell.
On GW150914 its second stage then has tens of thousands of effective samples per point in place
of tens, so fewer pilot draws should do.

### Heterodyned precompute (experimental)

`--resident-precompute heterodyne` replaces RIFT's row precompute in the CuPy backend by
`backends/hetero_precompute.py`. Each mode is written as a reference mode times a ratio
that is linear between frequency nodes, so the full-grid sums are done once per event.
`--resident-hetero-ref-row` gives the reference point and `--resident-hetero-n-bins` the
number of bins. All three are engine settings: they are written to `engine.json` at the
first start, and a later start that names other values is refused. The certificate
holds the hash of that file.

It is an approximation whose error grows away from the reference point. It covers
aligned-spin approximants with the (2, ±2) modes, drops a row's in-plane spin components
and refuses inverse-spectrum truncation. The sums are kept as sparse matrices onto a coarse
frequency grid (a type-1 non-uniform FFT), so each worker builds its own at its first row.
On a 512 s binary neutron star the build takes 9 s and a row 0.009 s, against 4.1 s for
RIFT's precompute (RIFT_roboto_paper `analyses/alvey_speedups_20261219`).

`rift-run` accepts only the approximants whose rows were compared with RIFT's
(`HETERO_APPROX`, any case). A row made from summary data keeps the reference's epoch, while RIFT places every
waveform's peak at t = 0 to the nearest sample. A row can therefore arrive a whole number
of samples from RIFT's, which moves kept geocentre times by the same amount. Use
`--resident-time-quadrature peak-local` or `bandlimited` with the heterodyne: under the
default an odd offset can change a row by up to ln 2 when the peak is narrower than a
sample, and `rift-run` warns.

Tidal priors are supported for IMRPhenomD_NRTidalv2. A tidal waveform is tapered to zero
at its merger frequency, which falls as the deformability rises, so the reference is the
same model at zero deformability and the ratio carries the tidal phase, amplitude and
taper. The reference point keeps its eight numbers. Rows with power above the reference's
last frequency use RIFT's own precompute.
`rift-run` refuses a tidal prior with any other approximant.

With `--resident-hetero-ref-row version` or `--resident-hetero-n-refs K` (opt-in, 1 to 16;
omitting `--resident-hetero-ref-row` when `--resident-hetero-n-refs` is given implies
`hetero_ref_row = "version"`, and `K > 1` is refused with a fixed `--resident-hetero-ref-row`),
each version selects a deterministic zero-tide aligned medoid
bank of up to K references from earlier versions' top-likelihood rows (starting with the
best row as medoid 0 and adding farther distinct aligned points by greedy farthest-first
traversal in standardized chirp mass, symmetric mass ratio, effective aligned spin and
exchange-symmetric antisymmetric spin `(m1 - m2)(s1z - s2z) / (2 M)`). Version 1 has no
earlier reference and runs on RIFT's own aligned precompute (`stock`). Each trial row in
later versions ranks the bank in those coordinates, evaluates its node-frequency waveform
sequence once, and accepts the first reference passing both frequency support and
`MAX_NODE_ERROR` (PSD-weighted half-density linear interpolation residual); rows failing
every bank member fall back to `stock`. Each row records `precompute` (`heterodyne` or
`stock`) and `hetero_ref`; `rift-run verify` checks the references.

`--resident-precompute heterodyne-modes` (`backends/hetero_modes_precompute.py`) does the same
for precessing IMRPhenomXPHM with l_max up to 4. An inertial mode has no smooth ratio to a
reference, because precession mixes the coprecessing modes. Each inertial mode is written as
a sum over coprecessing reference modes with smooth coefficients, held at
`--resident-hetero-n-bins` + 1 nodes (default 257) and joined by a cubic spline. Three error
estimates come with every row, and a row over any limit takes the `lean` precompute. So
does a row with mass ratio above 0.99: LAL's precession angles can swing there within 1 Hz,
between two nodes.

The reference is new for each version: the row with the largest ln L and a mass ratio up to
0.99 of the earlier versions, which are complete before the version has a lease. Every engine, restart, replay
and final stage reads the same row. The first version has none and runs on `lean`.
`--resident-hetero-ref-row` fixes one reference for the whole run instead.
With `--resident-hetero-n-refs K` (opt-in, 1 to 16, default 1; refused with `--resident-hetero-ref-row`
for K > 1), each version selects a deterministic medoid bank of up to K references from the earlier
versions' top-likelihood rows (starting with the best row as medoid 0 and adding farther rows by
greedy farthest-first traversal in standardized chirp mass, symmetric mass ratio, effective aligned
spin and effective precession spin). Each trial row ranks the bank by distance in those coordinates
and tries references in order (reusing the trial's node-frequency modes across references), falling
back to `lean` only if no reference passes the error limits. Each row records
its route (`precompute`: `modes` or `lean`) and the key of its reference (`hetero_ref`).
`rift-run status` counts the routes by version, and `rift-run verify` checks the references.
With the first two limits 91% to 97% of the frozen version's rows took the fast path in six
events; in a blind test of 12 events two had 69% and 72% (RIFT_roboto_paper
`analyses/ledger_speed_20261221/prechet`).

The three estimates cover the spline (0.003), the difference between the row's time tapers and the
reference's (0.002), and leakage in the reference (0.005). The tapers move some of a mode's power from
fmin to higher frequencies. A reference whose signal ends just above fmin has little else there, and
a lighter row multiplies it by a large ratio. Before the third limit a reference of 1177 solar masses
passed rows of GW200220_061928 (4 s, 20 Hz) that were off by up to 1.14 nat
(RIFT_roboto_paper `analyses/ledger_speed_20261221/multiref`). On 25 public events, 3767 pairs of row and reference
pass all three, and none is off by more than 0.1 nat. 28 are off by more than 0.05 nat. 26 of those are among
the 184 pairs whose reference is at least three times heavier than the row, 25 on GW200224 (SNR 20), where a
reference of 349 solar masses moved its rows by +0.08 nat. The third limit costs 2 in 13854 rows of a best-row
reference (`leakfix` beside it). The aligned-spin `heterodyne` route has no leakage limit.

Limits of heterodyne-modes:

- The taper estimate places tapers at stationary-phase times only. On heavy systems, or
  with fmin 15 to 30 Hz, it can read below its limit while a mode is off by 0.4% to 0.8%:
  rows err by up to 0.045 nat, and at fmin 15 Hz a version's mean row by +0.011. An atypical
  reference moved a whole version by -0.027 nat on GW200220; the best-row references a run
  picks stayed within 0.016.
- The leakage estimate looks at the reference only. A row whose own signal ends near fmin leaks too, and
  a lighter reference does not show it: in a synthetic 4 s event a row of 930 solar masses, 90 nat below
  the peak, was off by 0.8 nat. The error grows with SNR, and rows that share a reference share its sign.
- Rows made before the leakage limit are kept on a resume or a refit, and `verify` does not recompute
  them. `rift-run replay` does; there a row that the limit sends elsewhere shows up as a difference.
- The fast route does not use LAL's multibanding, which RIFT's modes do. At ordinary
  settings the modes agree to 3.5e-4. At fmin 40 Hz, fref 100 Hz, q = 0.05, total mass 266
  to 273 Msun and a negative aligned primary spin, row averages differ by about 0.1 nat and
  single draws by up to 1.4 nat.
- On GW191204 and GW200220 the rows read 0.004 to 0.006 nat high on average. That is a
  ln Z bias comparable to a final stage's error (0.0065), and the certificate does not hold it.

### Lean precompute (opt-in)

`--resident-precompute lean` replaces RIFT's row precompute in the CuPy backend by
`backends/lean_precompute.py`. It returns the same Q, U, V, epoch and mode list to roundoff.
The setting is recorded in `engine.json` and cannot change on a resume. It is a different
setting from the default even though the numbers agree, because the last bits differ.

| Configuration | Route |
|---|---|
| IMRPhenomXPHM, in-plane spin at least 1e-3, no extra LAL arguments | co-precessing modes and angles once, then the twist |
| the same, on rows where LAL cannot set up its MSA angles (up to 0.6% of rows) | LAL's own mode call, which uses NNLO angles there |
| other IMRPhenomXPHM; IMRPhenomXHM, HM, XO4a, XPNR | LAL's own mode call |
| any other approximant, `fmin_backstop`, `force_22_mode`, a tidal prior | refused when the engine starts |
| nonzero lambda1 or lambda2, a sample count that is not a power of two | the row fails |

`--resident-precompute lean-gpu` covers the same configurations with the same numbers to
roundoff. A pool process does what needs LAL: the co-precessing modes, the precession angles,
the time window and the frame rotation, or LAL's own modes where the table says so. The engine
does the twist, the transforms, the overlaps and the pregrid on its GPU, where Q stays. The
kernels are in `RIFT/likelihood/cuda_lean_row.cu`. Only an error of the row marks the row failed;
an error of the device goes to the engine like one in the integration.

One row, two detectors, ms per row on an RTX PRO 4000 Blackwell and one core of a Xeon E5-2670,
2026-12-29. The first three columns are CPU time that the pool's processes share; the last one is
spent in the engine's process, between rows.

| Segment | RIFT's own | `lean` | `lean-gpu`, pool | `lean-gpu`, engine |
|---|---|---|---|---|
| 4 s, 2048 Hz | 605 | 82 | 21 | 10 |
| 8 s, 4096 Hz | 1651 | 218 | 37 | 13 |
| 32 s, 4096 Hz | 7013 | 882 | 125 | 43 |

It pays only where the pool cannot keep up with the engine: when `lean`'s time over the number of
pool processes exceeds the engine's own time per row, about 50 ms with the fused integrator at 8192
draws. On GW150914 (2048 Hz) `lean` keeps up even with two processes, and the two ran at the same speed:
78 and 87 ms per row with eight processes, 102 and 104 with two (`lean` first). Use `lean` there. At
32 s and 4096 Hz, on a synthetic binary of chirp mass 3.5 with eight processes, `lean-gpu` had finished 13475
rows and `lean` 8554 when both runs were stopped after 40 minutes. Eight processes at once each took two to
three times the table's CPU time per row, so use the rule for its direction only. GPU memory grows with the
segment: about 0.6 GB for the table's 32 s row.

Replay and `verify` compare the code with itself. They do not show that this precompute agrees with
RIFT's; `test/ledger/test_lean_precompute.py` does.

LAL's precession angles are ill-conditioned: moving a mass by one unit in the last place
moves its modes by 2e-6 of their norm at the median. The two XPHM routes can differ by a
similar amount at such points. Measurements: RIFT_roboto_paper
`analyses/ledger_speed_20261221/lean`.

### Joint azimuth of the in-plane spins (experimental, opt-in)

The engine setting `joint_azimuth` = "integrated" makes a row the average of the likelihood over
the extrinsic parameters and the common azimuth $\varphi$ of both in-plane spins about $L$.
Such a row is a function of seven intrinsic numbers, which the run samples with `inplane_block` "adaptive-azimuth"
(next section). All spins are given at `--reference-freq` in the
frame of $L$, so the ILE line needs `--internal-waveform-fd-L-frame`.

For the IMRPhenomX precessing models the turn only shifts the orbital phase against the spins.
With $g_{\ell mm'}$ the part of $h_{\ell m}(f>0)$ from co-precessing order $m'$,

$$h_{\ell m}(f>0;\varphi) = e^{-im\varphi}\sum_{m'} e^{-im'\varphi}\, g_{\ell mm'}(f).$$

Each $\ell$ has one even and at most one odd $m'$, so the waveforms at 0 and $\pi$ separate them: 33
filters at `l_max` 4. `split_row` in `lean_precompute.py` takes them from those two calls, or from one
call through the twist where XPHM has MSA angles. `at_azimuths` in `fused_row.py` combines them into the
ordinary Q, U and V at any azimuth, and the kernels are unchanged.

A row (`integrate_azimuths`) uses 32 equally spaced azimuths whose offset its key seed fixes. A pilot of 64 draws at
each azimuth only sets how many blocks of 64 further draws the azimuth gets. ln Z is the log of the mean over
azimuths and sigma is stratified. Sigma has no term for the sum over azimuths, whose error for a Gaussian
of width $s$ at spacing $h$ is at most $2e^{-2\pi^2 s^2/h^2}$: 0.4% when two azimuths carry the likelihood, and
6% at 1.5. Signals louder than those tested may need more azimuths. The sky pilot deals its
draws over the same number of azimuths.

| Check (host build, zero-noise XPHM, 2048 Hz) | SNR 36, 16 s | SNR 60, 4 s |
|---|---|---|
| ln L per draw against the turned waveform, MSA or NNLO | 2e-12 | 3e-12 |
| the same, SpinTaylor angles / XPNR / XO4a | | 7e-3 / 1.3e-2 / 4e-12 |
| ln Z, 64 or 32 turned waveforms (brute force) | 614.748 ± 0.007 | 1769.681 ± 0.007 |
| ln Z, mean of 20 rows of 8192 draws | 614.732 ± 0.003 | 1769.676 ± 0.004 |
| scatter of one row / its own sigma | 0.013 / 0.012 | 0.018 / 0.015 |

Those rows held the sky at its true position. At SNR 36 the means differ by 2.3 standard errors; a longer run at 32 fixed
azimuths gave 614.737 ± 0.002, within 1.4 of the rows. With a sampled sky the check was at SNR 9 only.

The property depends on the model. In a test outside this repository it failed for SEOBNRv5PHM with antisymmetric
modes. So each engine start compares a third waveform, turned by 1 radian, with its prediction for two
binaries, and stops above 1e-3 of its norm. The three models give 1e-5 or less. A residual $r$ costs about
$r^2\mathrm{SNR}^2/2$ in ln L at the peak.

Refused: approximants other than IMRPhenomXPHM, XPNR and XO4a; modes not in the frame of $L$; the
tiled integrator; any precompute but `lean`; ring-bank; calibration marginalization; kept extrinsic draws;
`target_sigma`; `--internal-precompute-ignore-threshold`; fewer than 6144 draws a row. A tidal, eccentric or
aligned-spin point fails its row.

With the ridge proposal these rows look for the peak time at every sample, not on the 1 ms grid. The
kernel's inclination weights use every second sample about that peak (`k += 2` in `cuda_ledger_row.cu`), so a
peak narrower than a sample at an odd offset is missed. Searching every sample makes this rarer and does not remove
it. At SNR 60 and 2048 Hz the lowest of 16 azimuths had 78 effective draws of 768 and the median 400,
against 7 and 57 on the 1 ms grid; at 4096 Hz, 22 and 518 against 12 and 458.

#### The matching block: `inplane_block` "adaptive-azimuth"

    rift-run ... --resident-backend cupy-noloop-2dsky --resident-sky-refit version \
      --resident-integrator fused --resident-angle-proposal ridge --resident-precompute lean \
      --resident-joint-azimuth integrated \
      --set inplane_block=adaptive-azimuth --set block_a_coords=mu

`rift-run` takes the block and the engine setting only together, at the first start and whenever it opens a started
run, and so does each worker. The ledger refuses an averaged row in any other run, and a row that was not averaged
in this one.

**Coordinates.** Block A is (mc, $\delta$, $s_{1z}$, $s_{2z}$, $s_{1p}$, $s_{2x}$, $s_{2y}$): the primary's in-plane size, and
the secondary's in-plane spin along and across it. The last two are its size and the azimuth between the spins in
Cartesian form, which has no edge at $2\pi$ and no singular point at zero size. The eight-number prior $p_8$ does not
depend on the common azimuth, so

$$p_7 = 2\pi s_{1p}\, p_8(\ldots, s_{1p}, 0, s_{2x}, s_{2y}).$$

The climb, the fill, the fit of ln L, the shaped versions, the coverage check, the freeze and the estimate are those of
"adaptive" in seven dimensions. Plans, leases and the points of ledger rows hold `a1y` = 0 and `a1x` > 0, the
reference value. It is no posterior draw.

**Posterior.** The engine also draws one of its azimuths with probability $\hat L_k/\sum\hat L$, and the row records it
(`azimuth`) with the spins turned to it (`turned`). The offset of the azimuths is uniform, so the weight times that
probability has expectation $p_8 L(\varphi)/q$, at any number of azimuths. `posterior_weighted.dat` and
`posterior_samples.dat` hold the turned spins, and a comment line says so; their `lnL` is the averaged one.
No extrinsic draw is kept: `extrinsic_required`, `--resident-extrinsic-draws` and `rift-run final` are refused.

**Certificate.** `joint_azimuth` says that the azimuth was averaged, and gives the number and weight of the rows whose
likelihood covers fewer than two of the engine's 32 azimuths (`azimuths_occupied` in a row). Such rows have an
error that their sigma leaves out.

| Check (Gaussian in the eight numbers; its average is a Bessel function) | ln Z | known |
|---|---|---|
| prior only, 8 / 7 numbers | -0.011 ± 0.013 / 0.001 ± 0.013 | 0 |
| Gaussian, fixed proposal, 8 / 7 numbers | -6.257 ± 0.037 / -6.324 ± 0.032 | -6.297 ± 0.009 |
| Gaussian, whole run, 7 numbers | -6.279 ± 0.019 | -6.297 ± 0.009 |
| its frozen proposal, 64000 new draws | -6.300 ± 0.003 | -6.297 ± 0.009 |

**Measured** at CIT (RTX PRO 4000, 4096 Hz, 16384 draws a row), three seeds each: a synthetic signal of SNR 60 (MSA angles)
and GW241011 (SpinTaylor angles). Efficiency and the undersampled posterior are of the frozen proposals, or for SNR 60 of
all from version 10, under the pooled rows of two to four runs of the same design.

| | SNR 60, 7 numbers | 8 numbers | GW241011, 7 numbers | 8 numbers |
|---|---|---|---|---|
| Certified ln Z | 1739.247, 1739.218, 1739.232 (each ± 0.02) | 1739.22 (pooled) | 587.435, 587.432, 587.440 (± 0.025) | 587.415 (pooled) |
| Efficiency | 0.13 to 0.19 | 0.02 to 0.09 | 0.35, 0.36 | 0.18, 0.19 |
| Undersampled more than 300 times | 0 to 0.13% | 0.25 to 1.9% | 0 | 0 to 0.01% |
| Wall time, s | 8500 to 13000 | 6800 (one run) | 7600 to 12500 | 4300 to 6300 |

The rows of the learning versions dominate the wall time, and each needs two waveforms; the block does not save time yet.
The one-dimensional posteriors of GW241011 agree between the blocks.
A fill of 4 batches instead of 16 certified in the three runs that have ended, with the same ln Z. It saved 14 and 18% of the time on GW241011 and
nothing at SNR 60, at a lower efficiency (0.27 and 0.29 against 0.31 and 0.37), so the fill is unchanged.
With lalsimulation 6.2.0 and 6.2.1 (LALSuite 7.26.16) the engine refuses XPNR and XO4a at its start check (13% residual); with
7.0.1 they pass. XPHM passes with both.

**Time rule.** Use `--resident-time-quadrature peak-local` for loud signals. On the SNR 60 signal at 2048 Hz, whose peak
lies on a sample, Simpson's rule reads ln Z 0.9 higher than `peak-local` and `bandlimited`. Averaging over the azimuth
does not cause that: 32 turned waveforms with ordinary rows give 1769.68 with Simpson's rule and 1768.78 ± 0.015 with
`peak-local`, and two azimuth rows 1769.67 and 1768.76 ± 0.01.

## Transport

`inproc.py` is the one-host transport: a supervisor on one host that alternates a tick
with engine processes, one per lease, side by side when `--engines` exceeds 1. It stops
engines when its time budget ends and exits 3; the next start resumes. It holds a lock on
the run directory, and on start it kills engines that an earlier supervisor left running
on the same host.

A start that holds the lock records its engine count and `--engine-gpus` in
`ctl/engine_count.json`; a start refused for the lock leaves the record. A start without
`--engines` runs the recorded count, and without `--engine-gpus` it takes the recorded
GPUs when its count is the recorded one; it prints one line naming what it took. A new run,
or one whose record cannot be read, runs the given count or 1. `rift-run final` copies the
record into the stage at its first start. Rows depend on neither, so neither is in
`engine.json`.

| Engines on one A100, public GW150914, 936 rows | Rows per GPU-hour, relative | Rows identical to one engine's |
|---|---|---|
| 2 | 1.28 | all |
| 4 | 1.46 | all |

`--transport spool` makes each process one pilot of several on a run directory their hosts
share (`DESIGN_spool_transport.md`). `--transport ospool` makes the process a station on
the OSPool access point; its pilots are OSPool jobs that keep a replica of the run
directory and exchange files with the station through condor chirp (`ospool.py`, whose
module docstring is its design). Both run the controller's tick unchanged.

A failed row has weight zero and lowers ln Z, so a point is marked failed only on
evidence about that point.

| After an engine exits | The transport |
|---|---|
| killed by this supervisor | records nothing; the next lease covers the rows |
| every lease row has a line | does nothing; the engine reported its own failed points |
| died on a key, and the engine is known to work | gives that key a strike; two strikes make it FAILED |
| anything else with rows missing | marks nothing |

The engine is known to work when it wrote a row in the same launch. A key on which a
launch died without that goes to the end of the next lease, and a lease of only such
keys starts with a key that already has a row. One point that kills the engine is then
failed after two strikes and the run continues. A lost device earns the key in flight
one strike at most, so it fails no point. An engine that writes no in-flight file gets
no strikes. A lease left in flight by a supervisor lost with its node has no record; the
next start records it as lost, with no strike, and moves its key in flight to the end of
the next lease. A launch is one round of engines; three in a row with no lease finished and
no strike exit 6.

A frozen round with more than `max_failed_fraction` failed rows is not certified. Further draws fail at the
same rate, so the round is closed at once when the count exceeds the limit by three
standard deviations of a count at the limit. A learning version with more than `max_failed_fraction_learn` ends the run.

| Exit status | Meaning |
|---|---|
| 0 | certified |
| 3 | time budget spent; start again to resume |
| 4 | stopped without a certificate |
| 5 | an engine left the NoLoop path |
| 6 | the engine is not working: in three launches in a row no engine finished its lease or gave evidence against a point |

## Spool transport

See `DESIGN_spool_transport.md`.

## OSPool transport

`ospool.py` runs a ledger run from hosts that share no filesystem with it: pilots on OSPool
execute nodes and a station beside the run directory on the access point (its module
docstring). The station exits 3 after `--station-for` seconds. `station.cron` starts it
again; so does `station.sub`, a local-universe job that restarts on that status for
about seven days and ends on any other. One DAG try of that job can thus last a week, so
the DAG files that run it (`ospool/ledger_osg.dag`, and pseudo_pipe's `--use-osg` DAG) retry
the station node 3 times.

## Hyperpipe stage

`util_RIFT_pseudo_pipe.py --pipeline-builder Hyperpipe --ledger-run` builds a workflow
with no iterations and one `command-v1` terminal stage, `ledger_run`. The stage runs
`rift-run` on `ledger/` in the run directory. `create_eos_posterior_pipeline` accepts
`--n-iterations 0` for this, and only with a terminal stage.

When it first starts, `rift-run` reads three files of the build (`rundir.py`):

| File | Use | Refused |
|---|---|---|
| `args_ile.txt` | the engine's ILE line; `--manual-logarithm-offset` | a missing NoLoop flag, a sampler other than AV, `--auto-logarithm-offset`, calibration marginalization, and the options named in `engine.ILE_REFUSED` |
| last line of `args_cip_list.txt` | the prior box: `--mc-range`, `--eta-range`, `--chi-max` | any option not known to leave the prior alone; a coordinate set other than mc, delta_mc and polar spins; a downselect that cuts the box |
| `proposed-grid.dat` | the grid header for leases | columns other than masses and Cartesian spins |

The product is `ledger/certificate.json` (`RIFT.misc.terminal_stage_products`). Its
`certified` field says whether the stop rule held.

pseudo_pipe refuses `--ledger-run` with `--add-extrinsic`, `--use-osg`,
`--use-jax-ile`, without `--ile-sampler-method AV`, and outside the Hyperpipe builder.

`config.json` is fixed at the first start. A start refuses an `engine.json` that changed
since the last one, because rows do not name the command that made them.
`--accept-engine-change` records the change in the certificate, for a moved run.

## Defaults

`controller.DEFAULTS`; set at the first start with `rift-run --set key=value`.

| Key | Value | Source |
|---|---|---|
| `n_streams`, `learn_per_stream`, `frozen_per_stream` | 4, 375, 375 | gate G2 ran 1500 draws per version |
| `learn_min_per_stream` | 0 | disabled by default (constant `learn_per_stream`); when `> 0`, requires `>= 16`, `< learn_per_stream`, and `learn_min_per_stream * n_streams >= n_fit(a_dim)`, ramping early learning waves by powers of two |
| `target_n_eff`, `lnz_tol`, `k_max`, `chi2_max` | 1000, 0.05, 0.7, 11.3 | gate G7 |
| `max_learn_versions`, `max_frozen_per_stream` | 12, 2000 | gate G7 |
| `freeze_check`, `block_a_coords` | "psi", "mc" | the behaviour before the settings; "own" and "mu" are for low-mass binaries, where "mu" is recommended (below) |
| `tidal_block` | "prior" | the behaviour before the setting; "lambda_tilde" needs a tidal prior. Held-out rows of GW190425 predict an efficiency of 0.66 with it and 0.016 without (measured without: 0.018) |
| `eccentric_block` | "prior" | the behaviour before the setting; "adaptive" fits a bounded 1-D defensive eccentricity proposal and requires a varying eccentric prior |
| `min_bin_n_eff` | 10 | GWTC-3 catalog: 11 of 49 certificate-stage runs fall below it, among them the two low-mass runs (5.3, 6.6) whose a1 tail disagreed with the release; 1 of 39 final stages, a failed one |
| `extension_factor`, `extension_margin`, `min_extension` | 1.5, 1.1, 64 | null worlds, `m0_delivery/null_extension.py` |
| `n_max_samples` | 400000 | gate G3: the cost of n_eff 40; gate G2: enough near the peak |
| `max_failed_fraction`, `max_failed_fraction_learn` | 0.002, 0.2 | failed rows at random lower ln Z by -ln(1 - f) on average for a fraction f; rows that fail at high weight cost more |

### Low-mass binaries: use `block_a_coords=mu`

At low mass the posterior bends along the degeneracy of chirp mass, mass ratio and
effective spin. In `mu1`, `mu2`, the leading combinations of the inspiral phase
coefficients, that degeneracy is close to linear, so a Gaussian mixture fits it
(`mu_coords.py`). Set it at the first start; it cannot change later:

    rift-run ... --set block_a_coords=mu
    util_RIFT_pseudo_pipe.py ... --ledger-run --ledger-run-args '--set block_a_coords=mu'

The prior, the parameters reported and the posterior do not depend on the choice.

| Detector-frame chirp mass | Test | `mc` | `mu` |
|---|---|---|---|
| 1.2 | 128 s BNS, final stage to n_eff 10000, two likelihood setups | both stopped at the draw cap, efficiency 0.09 and 0.12, one draw holding 78% and 74% of the squared weight | three runs certified, efficiency 0.79 to 0.81, largest share 0.4% |
| 3.6 to 10.7 | five GWTC-3 events that failed with `mc` | none certified | four certified; GW200210 reached its draw cap |

The GWTC-3 runs also set `freeze_check=own` and `max_learn_versions=24`, so `mu` alone does
not explain their result. The BNS runs changed only `block_a_coords`, apart from one that
also took a new seed. These runs do not test `mu` above chirp mass 10.7. The default stays
`mc`.

## Not implemented

- Extrinsic samples from the ILE engine; pseudo_pipe refuses `--add-extrinsic` with
  `--ledger-run`. The resident CuPy backend gives them.
- Priors other than those in `space.py` (uniform-magnitude precessing, volumetric
  precessing, and aligned-spin uniform/zprior/volumetric, with optional tides and
  block-B uniform/log-uniform eccentricity, prior or adaptive, with optional uniform
  `meanPerAno`): zero-spin, joint block-A eccentricity, tapered spin priors, and extra
  waveform parameters.
- Samplers other than AV in the engine.
- A second precision class for points far below the peak with the ILE engine, where
  every point gets the same sample count. The CuPy backend's `--resident-target-sigma`,
  with its depth rule, stops rows far below the peak at a draw floor.

## Tried and rejected

- Surrogate fits to the rows (gate G8, 2026-12-18). Two forests, CIP's Matérn GP and a
  network ensemble were fitted to the learning rows of five GW150914 ledgers. None
  reached the efficiency pass line on any of 20 train and test pairs, and every pair read
  below the kill line. `RESULTS_g8_surrogate_replay_20261218.md`.
- Placement from a fit (gate G9a, 2026-12-19). Learning versions fitted to p exp(S) in place
  of p Lhat, with S a concave quadratic plus a GP of the residual, needed 2% and 26% more rows to a
  certificate than the default, in a synthetic world (a fit used as the likelihood) at two row-noise levels. Branch
  `rift_O4d_ledger_g9_p1`; `RESULTS_g9_placement_20261219.md`.

## Tests

`test/ledger/test_ledger_run.py` and `test_ledger_spool.py` (pilots, `verify`) have three
kinds of test, none with a real likelihood.

| Kind | Covers |
|---|---|
| Whole runs through `rift-run` with `fake_engine.py` (ln Z is 0, block-A posterior a given Gaussian) | the certified estimate and that it met the stop rule; kills, restarts and a second engine; the recorded plan as the record; exit statuses; a row without its key's point; `verify` after edits to the certificate, a table or a plan, on an older certificate and on a run without one; an engine file or configuration changed in mid-run; collapsed rows in the certificate; engine logs, compressed or not |
| The real engine and AV sampler with `stub_ile.py` in ILE's place, through `rift-run` or alone | keyed rows against an analytic integral; replay; a skipped point; a second sampler call; a point rejected after the sampler; a collapsed integral; one and two points that kill the engine; a memory error on one point and on every point; a device lost in mid-run; an error exit, a status-0 exit, a non-finite result and a caught exception inside a point, on the first point of a lease and a later one |
| Pieces against analytic or independent answers | each proposal's density; the prior; the estimate, its errors and stream estimates from weights worked by hand; each check of the stop rule; the tail index; the extension limit; the refusals in `rundir.py` and `pseudo_pipe` |

`test/hyperpipe/integration/run_pseudo_build_gate.py` also builds the stage. An independent reviewer mutated this code in four rounds; the record is in the paper
repository (`RESULTS_m0_delivery_20261119.md`). CI does not run the build gate.

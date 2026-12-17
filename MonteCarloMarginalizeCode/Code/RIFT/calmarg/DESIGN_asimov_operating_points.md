# Calibration operating points in Asimov

Asimov can already request a per-production calibration curve budget. A
campaign may set an explicit budget in its RIFT scheduler options. The
adaptive calibration setting should stay explicit until a validated event-level
rule can select it.

## Preview an explicit setting

Add these keys to the RIFT production that already enables calibration.
This example requests 300 prior pilot curves and 300 adaptive evaluation
curves. Choose the two counts separately when testing either budget.

```yaml
sampler:
  likelihood:
    calibration:
      sample: true
scheduler:
  pipeline:
    calibration-reweighting-adaptive: true
    calibration-reweighting-count: 300
    calibration-reweighting-initial-extra-args: >-
      --adaptive-calibration-pilot-curves 300
      --adaptive-calibration-seed 15043
```

The RIFT template enables terminal source-time sampling and calibration
sharding for this production. The existing scheduler option map supplies
the adaptive flag and the evaluation count to pseudo_pipe. The initial
extra arguments carry the pilot count and seed to the calibration workers.
Preview the command with an Asimov dry run. Then build a DAG in a fresh
run directory and inspect the calibration worker and merge submit files
without submitting them. The worker should receive both counts and the seed.
The merge uses the adaptive archive format. Use a worker executable or
container that includes the new exporter. When repeat-building with another seed, use a new
run directory.

Put each calibration option in one configuration source. pseudo_pipe can
replace command-line settings with matching keys from
`[rift-pseudo-pipe]` in a rendered or edited INI.

## Can a build-time SNR set the default?

Asimov 0.8.0 exposes the event coincidence file through
`Production.get_coincfile()`. The GW250114 event ledger does not provide a
network SNR field for RIFT's template. The genuine search coincidence can
carry detector trigger SNRs when present. RIFT's helper currently uses
the largest single-detector trigger SNR for amplitude hints. Its
`--force-hint-snr` forwarding has no calibration-budget effect. The native
bootstrap path can replace the search coincidence with a generated input
whose detector SNRs default to 20. Its provenance differs from a search
coincidence or a network SNR derived from the PE likelihood.

An SNR rule would need a named statistic with an identified detector set,
frequency range, and origin. Preserve explicit user settings and leave a
missing statistic unset. Test search-trigger and PE-response SNRs separately
before choosing either for a scheduler rule.

At fixed time, the curvature seen by calibration depends on how the
noise-weighted signal is distributed across detectors and frequency, and
on the amplitude and phase envelopes on that support. A simple example
is a detector with a single amplitude error, Gaussian prior width
`sigma`, and a noiseless signal of SNR `rho`. The fractional prior-draw
Kish ESS in the many-draw limit is
`sqrt(1 + 2*(rho*sigma)^2) / (1 + (rho*sigma)^2)`.
Even with the same SNR, different envelope widths give different curve
counts for the same accuracy. A high-SNR event can motivate a diagnostic
run. One GW250114 configuration cannot calibrate a trigger threshold or
a budget schedule for a catalog.

## Screen a candidate budget

Use independent evaluation seeds at fixed source rows and compare relative
log weights and weighted scientific marginals to a large prior reference.
Inspect inner calibration ESS and the largest curve contributions at
high-weight source rows, then check outer ESS over the source sample.
Use separate pilot and evaluation counts to tell which budget needs to
increase. To compare budgets, log wall time and the curve-likelihood count
per shard. For the adaptive worker the count is pilot rows times pilot curves,
plus all source rows times evaluation curves. Reserve some posterior rows from the fit. Retain the original
sampled times in both arms.

An initial budget can be screened on these source rows before committing
to it across the posterior. A future runtime selector would need fresh
final draws after any budget choice based on preliminary weights. Stopping
on a favorable fluctuation in the bank later used for output can bias the
reported likelihood ratio.

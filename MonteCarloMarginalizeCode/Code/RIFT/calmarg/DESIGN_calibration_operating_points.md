# Profile fixed-time calibration curve budgets

The calibration worker can profile a small pre-calibration posterior
panel with saved geocentric times. Run the profile against independently
seeded prior-only weights on the same rows. A panel that draws from the
pre-calibration posterior tests the weighted marginals. A separate panel
with high-weight rows tests sensitivity to rare source draws. Compare
these panels separately because the stress panel does not represent the
source posterior.

For each seed the worker uses one prior pilot bank and fits a proposal at
each pilot prefix. Each fit gets one independent, importance-corrected
evaluation bank. The smaller evaluation budgets use prefixes of that bank.
The prior-only control uses a separate bank at the same evaluation
budgets. Pilot row indices are held fixed when varying Monte Carlo seeds.
The profile caches the source waveforms and evaluates the response curves
using the native Bilby likelihood at each saved time. It measures
prefixes jointly for a paired comparison. A production run at a smaller
budget solves the same integral with a fresh draw stream whose realized
prefix may differ.

## Run on a saved panel

Use a scratch directory containing the input panel and the matching Bilby
data dump. Pass the native waveform options for the event. The example
assumes a RIFT ASCII panel and chooses four pilot rows. Repeat with
independent seeds and a different report filename each time.

```bash
calibration_reweighting.py \
    --posterior_sample_file source_panel.dat \
    --data_dump_file /path/to/calmarg_data_dump.pickle \
    --use_rift_samples True --waveform_approximant IMRPhenomXPHM \
    --fmin 13.33 --fref 20 --internal-waveform-fd-L-frame \
    --adaptive-calibration --adaptive-calibration-seed 15043 \
    --adaptive-calibration-profile-output profile-15043.json \
    --adaptive-calibration-profile-pilot-counts 100 300 600 1200 2000 \
    --adaptive-calibration-profile-evaluation-counts 100 200 300 600 1200
```

For the references, run the native worker in separate scratch directories
with the same saved rows, waveform arguments, dump and envelopes. Set
`--number_of_calibration_curves 10000` and
`--data-integration-window-half 0`. Use independently generated prior
banks, preserving row order in the weight files.

```bash
util_SummarizeCalibrationProfiles.py \
    --posterior source_panel.dat \
    --profile profile-15043.json profile-15044.json profile-15045.json \
    --reference prior-a/weights.dat prior-b/weights.dat \
    --field mc distance chi_eff time > calibration-budgets.json
```

The weighted marginal CDF comparison and source-posterior ESS use all
rows. The curve ESS, largest curve contribution and centered log-weight
metrics exclude the pilot rows. The summary compares the estimated log
ratios with the average of the independent reference weights in linear
space. It also reports the reference scatter. Use matched curve counts
and the pilot cost when comparing with the prior-only control. The grid
reports calibration curve–row evaluations, which do not include waveform
generation or describe wall time. Profile timing is for the largest
bank in each arm and includes shared setup where applicable.

Only the profile JSON is written as a diagnostic result. The regular
adaptive weights and posterior artifacts are written by a separate run
with the chosen pilot and evaluation budgets.

## GW250114 study

The fixed-time comparison uses the archived H1/L1 IMRPhenomXPHM panel with
the original 12 diagnostic rows and a separate uniform draw of 96
pre-calibration source rows. Both panels use their original saved
geocentric times. Each budget uses the same four source rows within its
panel for fitting. The prior reference consists of two independent 10,000
curve banks per panel, compared with the native fixed-time likelihood.
The archived data and profile output remain external to this repository.

The five seed pairs were 15043–15047. The 12-row panel used pilot rows
3, 5, 6, and 7 in zero-based indexing. The 96-row panel used rows 25, 48,
59, and 79. The random panel uses the sorted indices from
`random.Random(29174).sample(range(986757), 96)`. The prior references
use seeds 25011401 and 25011411. The study ran the exporter at
`cccdf806a` with Bilby 2.7.1 and LALSuite 7.26 on arm64. The compatibility
aliases for the archived pickle are described in the adaptive exporter
design record. The waveform options match the archived reweighter command.
The input dump SHA-256 starts with `330a0647e5905a2d`. The panel digests
start with `aaa850ec0668e6ed` and `e1b7ba1e61c6f7fa`.

| Panel | Pilot / evaluation curves | Held-out curve ESS min / median | Largest curve contribution | Max centered log error (nats) | Max seed SD (nats) | Outer ESS | Max weighted CDF error |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stress | Prior only / 200 | 25 / 57 | 14% | 0.23 | 0.12 | 10.4–10.8 | 0.037 |
| Stress | Prior only / 300 | 45 / 84 | 9% | 0.16 | 0.09 | 10.4–10.8 | 0.028 |
| Stress | Prior only / 600 | 103 / 169 | 5% | 0.10 | 0.06 | 10.6–10.7 | 0.014 |
| Stress | 300 / 300 | 12 / 39 | 26% | 0.27 | 0.13 | 10.3–10.6 | 0.052 |
| Stress | 600 / 300 | 26 / 52 | 15% | 0.20 | 0.14 | 10.3–10.8 | 0.042 |
| Random | Prior only / 200 | 9 / 72 | 31% | 0.39 | 0.22 | 81.5–85.2 | 0.021 |
| Random | Prior only / 300 | 15 / 107 | 24% | 0.30 | 0.18 | 82.4–84.6 | 0.016 |
| Random | Prior only / 600 | 39 / 206 | 13% | 0.18 | 0.10 | 83.0–85.2 | 0.008 |
| Random | 300 / 300 | 5 / 39 | 43% | 0.38 | 0.25 | 78.3–83.5 | 0.043 |
| Random | 600 / 300 | 16 / 58 | 23% | 0.28 | 0.19 | 81.3–84.5 | 0.016 |

CDF errors summarize chirp mass, luminosity distance, effective spin
and geocentric time. The two reference banks differ by at most 0.032
nats on the centered held-out stress weights and 0.040 nats on the
random rows. Reference outer ESS is 10.57–10.61 on the stress panel and
83.44–83.49 on the random panel.

Generating exactly 300 evaluation draws, instead of taking a prefix,
gave the same ordering across seeds 15043–15045. With a 300-curve
pilot, the maximum CDF error was 0.053 on stress rows and 0.024 on
random rows. The 300-curve prior-only maxima were 0.023 and 0.016.
These replays use the same seed labels as the primary sweep and test
sensitivity to the draw layout.

For this event and likelihood, start a prior-only budget study at 300
curves. The smaller 200-curve bank leaves larger relative-weight errors
and a larger stress-panel CDF discrepancy. A 600-curve prior budget
tightens both checks. The 300-curve pilot with 300 evaluation curves can
serve as an exploratory adaptive setting, with less stable relative
weights and greater draw concentration than a matched prior-only budget.
A 600-curve pilot improves the random-panel adaptive result, while the
stress panel still has larger marginal error than the matched prior
control. The tested adaptive setting also spends extra curves on the
pilot. The results support an event-specific prior-versus-adaptive
comparison before any Asimov default change. A single loud event cannot
establish an SNR threshold or validate a common budget across events.

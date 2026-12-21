# Measured fit feedback in O4d

This experimental option requires BasicIteration, a fresh shared run directory,
ordinary vacuum BBH draws and the same prior, waveform, likelihood settings and
marginalizations across rounds. All executing hosts need this version of RIFT.
The default workflow is unchanged. Start with a no-spin case.

## Enable on a fixed schedule

Pass the following through pseudo_pipe, or put the quoted contents after the
leading X and usual arguments in the respective test and puff argument files.
Keep the native test's `--iteration $(macroiteration)` and parameters. For a
no-spin run use mc and eta. A constant spin coordinate makes covariance singular.

    --manual-extra-test-args '--fit-feedback report --fit-shuffled-prefix --min-raw-fraction .3 --max-shift-mb 2 --fit-kl-threshold .02'
    --manual-extra-puff-args '--fit-puff-fraction .25 --fit-puff-mode corrected --fit-puff-min-ess-fraction .05 --random-seed 101'

Use the second option only with ordinary PUFF enabled through at least the
second grid. Leave it out to observe the same workflow without moving any
centres. The thresholds are examples. Use a fixed seed in the control too.

1. CIP freezes fitted log likelihoods for the delivered primary draws before
   joining workers. It reverses the CIP offset and scaling.
2. After the ordinary ILE wave for grid k, `fit_weights.sub` matches primary
   records to that grid and publishes `fit_weights-k/{parents.npz,report.json}`
   before the next fit. Supplemental points only train the fit. Multiple
   independent equal-budget copies contribute their arithmetic mean likelihood.
   Uncertainties use first-order independent error propagation.
3. At k+1, `fit_convergence-<k+1>.json` records the ordinary decision,
   weighted Gaussian KL between k and k−1, closure of k on the same points
   and predictive KL of the new fit against corrected k. The new grid
   does not yet have measurements. A singular matrix gives a null comparison.
4. In report mode the native stop decision controls the run. In veto mode
   both measured rounds must meet the ESS and noise-adjusted shift criteria
   and the corrected KL must be below threshold. The first measured round
   alone cannot qualify. Prediction and Gaussian closure are diagnostics.
   The native iteration threshold and always-succeed option still apply.
5. Optional PUFF centre selection uses normalized mass proportional to
   exp(measured − fitted) or, in residual mode, its positive excess over 1/N.
   The chosen fraction replaces centres within the original proposal budget.
   The remaining centres and the primary grid stay intact. Jitter and physical
   cuts operate on the mixed list. The delivered count can change after cuts.
   Low ESS or zero excess keeps the ordinary centres. Inspect puff.npz for
   the source parents and replaced slots. This differs from the additional
   [targeted batch](targeted-puff.md), which increases the budget.

## Reuse the measured rows

    from pathlib import Path
    from RIFT.misc.fit_check import load_weights
    ids, x, log_ratio, mass = load_weights(
        Path("fit_weights-1"), Path("overlap-grid-1.xml.gz"))

The loader checks file hashes. Each index refers to the original grid.
Only measured parents appear. Omitting `--fit-shuffled-prefix` requires full
evaluation. Enable it only when the scheduled prefix represents the posterior
by construction. A missing planned row, repeated identity or mismatched copy
count fails the job. Check retries before restarting. Do not use adaptive
counts, deduplicated grids or mixed settings.

For a native nested convergence run, each inner DAG has its own history.
When the outer loop fetches a subset, it takes the frozen predictions from
the last numerically indexed inner grid and matches by masses and spin
components at grid precision. This permits thinning and reordering. Use a
fresh directory so a later grid from an old run cannot be selected.
The comparison supports component masses and spins, mc, eta, q, mtotal,
chi_eff, xi, chi_p, chi1, chi2, chi1_perp and chi2_perp. The phi1 and phi2
angles enter through sine and cosine. Use only varying independent axes.

The same loader accepts a [terminal report](terminal-fit-check.md) with its
posterior file. Terminal calibration needs its own complete independent
measurements. Never apply an earlier round's weights to later samples.
Use the raw correction once after conditional selection. The existing resident
ledger already includes the proposal ratio in ln_weight. Never add it again.

## Validation

Run test/test_fit_feedback.py and test/test_terminal_fit_check.py from Code.
For an analytic workflow check, put Code on PYTHONPATH, set BLAS threads to one
and run `python /path/to/validation/no_spin_feedback.py 101 102 103` in an
empty directory. The driver substitutes a known likelihood for ILE, runs
native CIP and PUFF, and compares the next fit at fixed training count.
Detector data, stochastic ILE error and calibration require separate tests.

### First no-spin comparison

Use `python /path/to/validation/feedback_summary.py .` after the driver finishes.
The [27 comparisons](../validation/no-spin.csv) use seeds 101–103. Each seed
starts with 300 common points and two sets of 400 primary draws. Each arm adds
the first 300 surviving PUFF points, refits and evaluates 400 fresh draws.
The two experimental arms replace 25% of centres before cuts. The table gives
medians of raw correction ESS and the standard deviation of measured minus
fitted log likelihood in nats. Higher ESS and lower scatter are preferable.

| Analytic target (code) | Ordinary ESS / scatter | Corrected | Residual |
|---|---:|---:|---:|
| Gaussian (0) | 398.66 / .0553 | 398.07 / .0593 | 399.10 / .0489 |
| Broad shoulder (1) | 398.65 / .0579 | 398.70 / .0556 | 398.43 / .0622 |
| Narrow peak (2) | 397.27 / .0903 | 397.63 / .0755 | 398.00 / .0725 |

The narrow case was added after the smooth controls. Corrected placement
improved ESS on all three narrow seeds, residual on two. Even here median ESS
gains are below one draw. The smooth cases show no consistent winner.
These runs cannot establish faster stopping, recovery of missing modes or
improved detector-data accuracy. The independent stop test deliberately tilts
one measured distribution while holding ordinary samples fixed. The veto
blocks that false stop and permits the matched control.

### Before choosing an operating point

Run a no-spin detector injection with matched bootstrap, ILE settings and
seeds through the actual scheduler. Verify measured coverage, job retries,
inner returns and final independent fair draws. Compare disabled and report
with identical seeds first. Replay veto decisions against later rounds on a
fixed schedule to count false stops and extra work. Compare each placement
mode separately at equal measured ILE cost, counting survivors and copies.
Record wall time, ESS, residual scatter, posterior discrepancies against a
longer reference and the round of first sustained agreement. Freeze settings
before a held-out full event. Keep options experimental until those comparisons
show reproducible benefit with acceptable cost and posterior agreement.

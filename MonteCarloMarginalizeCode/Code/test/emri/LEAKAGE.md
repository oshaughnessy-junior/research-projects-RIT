# Experimental check for omitted harmonic contributions

Use `leakage.py` after the [adaptive replay](ADAPTIVE_PROTOCOL.md).
This test does not change defaults or the inference API.

The original calculation sums a mode only inside its own eleven-bin
strip. Finite windows spread each harmonic across other retained bins.
Evaluate the same twelve modes at **every bin of the original union**
to form a second sparse template. This changes neither the observations
nor their weights. It still uses the tfwaves midpoint approximation.

Let h be the ordinary whitened sparse template for one day and w the
second template. Screen on

    2.576 * abs(real(vdot(h, h-w))) / norm(h) >= 0.1

The derivative with respect to log distance is minus the template.
Linearizing around the injection gives an amplitude projection in units
of the local distance uncertainty. The factor is the 99th percentile
of the absolute standard normal. The score is a proxy, without data,
a posterior or dense strain. It neglects curvature, noise and errors
common to both templates. Use it only as a diagnostic. We developed it
after seeing the rapid failures and tested it on previously seen cases.

## Reproduce

In the directory with psd.npy and the sN inputs from adaptive.py, use
the same sparse and scoring interpreters. Repeat with n=90,1,2,5.

```sh
runner="$CODE/test/emri/leakage.py"
"$SPARSE" "$runner" "$n" prepare --orbit "$ORBIT"
for device in cpu gpu; do
    "$SCORE" "$runner" "$n" "$device"
    "$SCORE" "$runner" "$n" "$device" --drift
done
```

Preparation verifies the original arms, transfer and rounded tracks.
It generates independent padded dense time series for the flagged days
and final week, grouping adjacent days in blocks of at most eight.
The scorer verifies them against the reference before timing. It never
substitutes reference samples. The drift replay takes the union with
the original adaptive tail from adaptive.py.

Compare sparse, selective (screen plus final week), wide (all modes on
the union), wide_week (wide plus final week), and selective with drift.
A successful exit checks numerical consistency. Inspect failed days and
both pooled scores separately. Selective alone misses day 497 of source 1.
The wide calculation still fails late windows without a dense tail.
See Paper 5 PR #402 for the counters and timing scope. The prototype
times both sparse passes separately. A wide-only implementation can
omit the narrow pass. Cost scales with modes times union size.

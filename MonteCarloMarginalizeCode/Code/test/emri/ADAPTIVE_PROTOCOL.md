# Adaptive tail protocol, frozen before evaluating sources 2 and 5

Calibration uses only source 1 from the synthetic Paper 5 comparison.
For each adjacent pair of complete daily windows take the largest
absolute difference of **unrounded** midpoint carrier bins over the
retained positive-m harmonics. Starting at the earlier day of the first
pair with drift at least 8 bins, use dense TDI through the end. Always
include the final seven complete windows (or all windows if shorter).
This look-ahead uses the template trajectory alone. Eight bins is a
source-1 calibration choice, 80% of the ten-bin span between strip
endpoints. The first crossing on source 1 is 8.04957 bins after 490
sparse days. The earlier crossing window precedes all three sparse
failures. This calibration is not independent validation.

Use the rounded parameters in arXiv:2612.26755v1 Table I for sources
2 and 5. Fix the same twelve modes as source 1 to isolate response
error. These are synthetic controls, not the consortium mode catalogs.
Keep the existing reference domain of complete days [1,518), shortening
at trajectory termination as necessary for 9000 s guard coverage.
Use the union of midpoint bins plus or minus five, 2.5 s cadence, AET2,
diagonal Sangria PSD and zero noise. Require identical carrier rounding
between the two FEW versions. Compare sparse, fixed final seven days,
and adaptive against matched dense, with independently generated tail
strain. Keep the Nyquist and finite checks. Report any blocked case.

Apply the existing uniform 40001-point distance test on [0.6,1.4].
Require centered absolute error p99 < 0.1 nat and absolute mean shift
< 0.1 dense posterior SD, pooled and on every day. Report every failure
and the dense fraction even if the rule selects all days. Check device
parity using the #597 independent CPU replay. No retuning on holdouts.

## Independent rapid inspiral (local ID 90)

Keep the source 1 rule, modes, dense controls, grid and gates above.
Use a distinct synthetic Kerr trajectory with M=2000000 and mu=20
solar masses, spin 0.9, e0=0.2, distance 2 Gpc and angles in the order
given by KerrSource of (1.1, 2.2, 0.7, 1.6, 0.3, 2.8) radians. We
screened p0 from 4.0 to 4.8 in steps of 0.2 using trajectories alone.
We chose the first case, p0=4.0, before scoring. Its 59 complete days
include a sparse prefix and a predicted 26-day dense tail. Report
failures without tuning the trigger. Use all four preparations
including the independent seven-day control.

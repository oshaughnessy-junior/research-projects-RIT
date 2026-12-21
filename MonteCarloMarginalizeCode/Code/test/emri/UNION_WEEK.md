# Frozen all-mode final-week comparison

Use the four new synthetic prograde equatorial cases 101–104 in
union_week.py. No source ranking, substitutions or tuning on results.
Cover up to 120 complete days after day zero, shortening only for
the existing 9000 s padding at trajectory termination. Classify a
trajectory as rapid when adjacent midpoint drift reaches eight bins
in any one mode. This label does not change the calculation.

Keep the twelve modes, 2.5 s cadence, zero noise, AET2, diagonal
Sangria PSD and union of rounded midpoint bins plus or minus five.
Sum every retained mode at each unique bin of that union, with the
same tfwaves level-2 response, through the sparse prefix. Always use
independent dense TDI on exactly the last seven days. No drift,
screening or leakage threshold. Keep finite and Nyquist checks.

Compare with independently generated matched dense on the same support.
Require p99 absolute centered log likelihood error below 0.1 nat and
absolute distance mean shift below 0.1 dense posterior SD each day
and pooled, using the same uniform grid of 40001 distance ratios
from 0.6 through 1.4. Report every failed or blocked case. Replay
both models on CPU and GPU with the independent parity checks.
Treat raw likelihood offsets and timings separately from the gates.

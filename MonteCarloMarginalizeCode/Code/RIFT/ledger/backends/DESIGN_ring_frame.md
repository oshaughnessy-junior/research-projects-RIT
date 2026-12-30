# Sampling directions about total angular momentum

See the [ring bank](../DESIGN_ledger_run.md#ring-bank-experimental) for the coherent search.

Python lease clients can set `ring_frame="J"` in the backend metadata.
The default L chart uses orbital inclination. The J chart splits by the
sign of cos(thetaJN) at the positive event reference frequency. Three
LAL projections in the inclination and phase chart determine the J axis
for each mass and spin row. Rotate the search and fresh directions back
to waveform angles before evaluating harmonics or calling NoLoop.
The rotation preserves solid angle. Polarization remains in the original
convention. The row records the frame and the cosine of the tilt between
L and J. These hemispheres partition the integral and need not separate
the two sky regions or the two helicities.

For a fixed intrinsic point let n have Cartesian coordinates
(sin i cos phi, sin i sin phi, cos i) in the waveform angle chart.
LAL returns the polar angle between the line of sight and J. Evaluate
its cosine on each basis vector to recover the components of the J axis.
Use the inverse LAL transform with masses in solar masses. The forward
transform uses SI masses. A proper orthogonal matrix with J in its last
column maps directions from the proposal to the waveform chart.

The first two columns choose an azimuth origin. They can change abruptly
where J crosses the orbital plane. Rebuild each search independently.
Do not pool azimuths across that boundary. The sampled azimuth is a
coordinate on the sphere and has no claim to be LAL phiJL.

The regression compares both charts on a density proportional to
1 + 0.8 cos(i). Averaging over azimuth at fixed J cosine c replaces
cos(i) by c cos(beta). The positive hemisphere contributes
0.5 + 0.2 cos(beta) to the total integral. The negative hemisphere
contributes the remainder. This checks the sign convention and prior.

J rows also retain sixteen equal bins of cos(thetaJN) from −1 to 1
in `ring_bank.cos_theta_jn`. Each lnL includes the bin prior mass.
Sum the contributions in linear space to recover the row. Multiply
each contribution by sixteen for a bin-averaged conditional likelihood.
A null lnL means zero sampled weight. Check the count and effective
sample size before interpreting a quiet bin. These bins use only fresh
draws and have correlated errors.

## Detector frame

The sky rotation and the orbital rotation are independent. For each
intrinsic row, rank all baselines at least one meter long. For detector
i, let p_i be the peak summed squared Q in the two quadrupole modes
divided by the sum of their diagonal U norms. Rank pairs by

    length² p_i p_j / (p_i + p_j).

A zero denominator gives zero score. This heuristic favors long baselines
with signal at both ends. It approximates inverse delay variance when
the effective bandwidths agree. It does not measure timing uncertainty.
Break ties by length and then detector name. Store the two names in
`ring_bank.timing_pair`. The rotation is local to the row. With only one
site or co-located instruments, use Earth-fixed axes, an equal-area grid
and the strongest peak as time reference. The pair field is then empty.

For ordered sites A and B the network z axis points from A to B.
For a source direction n, t_A − t_B equals the baseline length times
the network polar cosine divided by c. At each candidate sky azimuth
and arrival time at A, the arrival at any other site D is

    t_D = t_A − (r_D − r_A) · n / c.

Subtract Q epochs before adding small offsets. Interpolate the complex
Q linearly for these additional sites during the pilot. Reject times
outside any series. A sector with no candidate starts refinement from
another valid sector. Fail the row if a hemisphere has no usable direction.
The coherent amplitude solve includes Q, U and V for all sites.
Only the pilot uses this approximation. Refinement and fresh draws call
the configured network NoLoop likelihood with physical sky angles.
The time grid and sample interval assumptions match standard precompute.

Use `RIFT_RING_TEST_GPU=1` with test_ring_bank.py to compare NumPy and
CuPy candidate centers and exercise tiled NoLoop on synthetic HLV and
HLVK correlations. These checks cover geometry and execution. They
cannot establish real-event sampling efficiency.

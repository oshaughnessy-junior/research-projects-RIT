# Sampling directions about total angular momentum

See the [ring bank](../DESIGN_ledger_run.md#ring-bank-experimental) for the two-detector search.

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

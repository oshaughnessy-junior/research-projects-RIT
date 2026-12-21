# Dense Kerr reference and fixed AET observations

This optional Python interface is separate from the restricted Schwarzschild
fixture. It changes no CLI, sampler, ILE dispatch or package dependency.

## Dense data

`emri_kerr.dense_days` generates a continuous prograde equatorial FEW
waveform from orbit time zero. Supply a `KerrSource`, explicit positive-m
(l,m,0,n) modes, a local equal-arm HDF5 orbit and a half-open interval of
absolute days. The adapter includes the symmetry partners. Both inclination
cosine and polar phase are fixed (1 and 0). It verifies model and orbit
hashes and requires pre-staged assets. The reference environment uses
Python 3.12, fastemriwaveforms 2.2.1.post1, fastlisaresponse 1.1.17 and
lisaanalysistools 1.2.8 on CPU.

Each yielded pair contains a day index and (3, 34560) A,E,T fractional
frequency samples. The cadence is 2.5 s. The first day supplies padding.
The upper limit is day 518 exclusive. Projection uses hp+i hc, 48-link
TDI-2, order 25 interpolation and 9000 s of guard data at both ends.
Orbit interpolation uses absolute epochs before resetting the local block
clock. Only the response is blocked. FEW still generates the full strain.
The retained carrier bound rejects Nyquist crossings. Sideband convergence
and physical validity of a proposed source need separate checks.

## Observation and likelihood

Define the observation once, before evaluating trials. Each window has a
sorted union of interior positive bins. Merge overlapping strips once.
Supply matching one-sided diagonal PSDs for the packed A,E,T bins.
For a rectangular window of duration T, the packed data are
`dt * rfft(y)[k] * sqrt(4 / (T * PSD[k]))`. Both data and templates must
use identical channels, epochs, support and whitening. Packed arrays do
not carry this metadata. The caller must retain the same observation.
The log likelihood omits a fixed normalization. No off-diagonal covariance,
window correlations or power outside the selected bins enter this test.

```python
from RIFT.LISA.emri_kerr import dense_days, N, DT
from RIFT.LISA.emri_observation import AETObservation

obs = AETObservation(dt=DT, samples=N, first_sample=start*N, bins=bins,
                     psd=packed_psd, device=device)
xp = obs.xp
windows = dense_days(source, modes, orbit, first_day=start, stop_day=start+len(bins))
template = xp.concatenate([
    obs.project(xp.asarray(aet), first_sample=day*N) for day, aet in windows
], axis=-1)
log_l = obs.log_likelihood(whitened_data, template)
```

Use `device="cpu"` or explicitly request `"gpu"` with CuPy and CUDA.
The latter runs FFTs, indexing, weighting and reductions on device.
FEW and link projection remain on CPU. Window transfer is explicit.
Use float64 time series and complex128 spectra. Leading batch dimensions
are allowed for projection and template evaluation. Input validation can
synchronize the device. This is a correctness interface without a throughput
claim. A physical CUDA parity test runs in `.travis/test-lisa-gpu.sh`.

## Paper 5 regression

The 2026-12-20 synthetic source 1 comparison uses rounded parameters from
arXiv:2612.26755v1 Table I and twelve modes read from Fig. 1. It holds
harmonics fixed. The earlier (4,3,0) truncation test is separate. Day zero
and the final partial day are excluded. All paths use the same union of
midpoint bins plus or minus five, with diagonal Sangria weights.
The seven-day hybrid switches at day 511.

Run `bash .travis/test-lisa.sh` for the lightweight tests. The CPU test
uses exact sufficient statistics from the two disjoint intervals and a
separate day 497 control. The uniform distance prior spans [0.6,1.4] times
the injected distance on 40001 points. Center the error using the dense
posterior, then take the weighted 99th percentile of its absolute value.
Compare the mean shift in dense posterior standard deviations. The strict
limits are 0.1 nat and 0.1 SD respectively.

For the full check, stage the original synthetic `reference.npz`,
`sparse.npy` and `hybrid.npy` in one directory. Their SHA-256 hashes
are in `test/emri/source1.py`. The model arrays and optional dependencies
are external to CI. Run from MonteCarloMarginalizeCode/Code with the
reference environment and the source tree on PYTHONPATH.

```sh
python test/emri/source1.py "$ARCHIVE" --orbit "$EQUAL_ARM_HDF5"
```

To replay a separately generated float64 array in day order with shape
(517,3,34560), substitute `--cached-days days.npy` for the orbit argument.
The archive supplies the frozen carrier centers. The test reconstructs
the support and PSD, checks the dense bins and final seven time streams,
and scores the archived sparse and hybrid predictions. It checks all
daily failures as well as pooled scores. It does not run tfwaves.
Both pooled distance tests pass. The sparse model fails days 497, 515
and 517. The hybrid still fails day 497. Matching these failures is a
regression requirement, not clearance for direct inference.

# XPNR signed-mode development probe

For the 8.0.2 dense BBH control only. This is a split implementation.
The C helper uses private LALSimulation 7.0.1 functions for SpinTaylor
evolution, calibrated alpha and beta knots, reference and matching
constants, symmetric seeds, unwrapped quadrupole phase and the intrinsic
alpha that enters the asymmetry. CuPy solves the natural cubic splines,
integrates minimal rotation with Boole's rule, maps each harmonic into
the angle domain, evaluates the asymmetric amplitude and phase and builds
both frequency signs of each inertial mode. The host gamma series is an
independent check on the device integral. No inertial mode enters setup.

See LALSuite tag lalsuite-v8.0.2 in lalsimulation/lib, specifically
LALSimIMRPhenomXPHM.c (XLALSimIMRPhenomXPHMOneMode),
LALSimIMRPhenomX_PNR_internals.c and
LALSimIMRPhenomX_AntisymmetricWaveform.c. Set the numerical starting
bounds before setting the default mode array. The output group is
(ell, max(1, abs(m))), independent of the index of each coprecessing seed.
The public HM angle helper instead activates a subset before evolution.
The 8.0.2 phase uses phiJ_Sf and the matching offset includes minus the
reference alpha and minus pi/2. Conjugating the symmetric signal alone
would lose the opposite sign of the asymmetric term.

## Manual reproduction

Use a disposable directory for the build. E must be the same exact prefix
for the headers, shared libraries and Python modules. Private types are
not ABI stable. Use only the pinned release, with no local ABI patches.
Use a vetted checkout of the matching tag for SRC. No private headers
or binaries are distributed here. One fresh process per point isolates
the internal C state. The binary stream uses native float64 order.

```sh
set -e
# Start in MonteCarloMarginalizeCode/Code with one CUDA device visible.
export GW_SURROGATE='' OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
export PYTHONPATH="$PWD:$PWD/test/waveforms"
build=$(mktemp -d)
cp test/waveforms/xpnr802/{setup.c,device.py,check.py,check_splines.py,headers.sha256} "$build/"
cd "$build"
mkdir include
while read -r digest name; do cp "$SRC/lalsimulation/lib/$name" include/; done < headers.sha256
export LD_LIBRARY_PATH="$E/lib:${LD_LIBRARY_PATH:-}"
(cd include; sha256sum -c ../headers.sha256 >/dev/null); gcc -std=gnu11 -O2 -Wall -Werror=implicit-function-declaration -Iinclude -I$E/include setup.c -L$E/lib -llalsimulation -llal -lgsl -lm -o setup802
"$E/bin/python" -u check_splines.py
"$E/bin/python" -u check.py --profile
```

This manual test does not alter ILE. It requires assertions and CuPy.
Check raw modes and the isolated ell=2 difference with asymmetry toggled
before the conditioned comparison. The patch in check.py replaces only
the experimental generator in the candidate. The CPU reference still
calls RIFT's normal LAL modes. The likelihood fixture and its unchanged
sinc gates are in ../check_resident_lframe.py. No arbitrary grids,
aligned limit, parameter survey, multibanding or inference validation.
The optional profile runs only after both checks. Each timing row gives
duration, repetition, case index, route and seconds for host preparation,
device work including upload, full return and total. Discard repetition
zero for warm statistics.

For the separate CUDA spin evolution and coprecessing seed experiment,
see [cuda802](cuda802/README.md). Run the default command above to retain
the original host-evolution control and its original tolerances.

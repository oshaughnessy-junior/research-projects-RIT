# SpinTaylorT4 and XPNR seed experiment

Opt-in dense BBH test only. Use the LALSuite 8.0.2 source release, installed
simulation 7.0.1 and matching private headers as in the parent README.
The test requires an ELF shared library with dynamically resolved SpinTaylor
calls. It builds one disposable executable. The installed library, the
Python reference process and production dispatch remain unchanged.

## Build and run

Start in MonteCarloMarginalizeCode/Code. Set SRC to a verified checkout of
lalsuite-v8.0.2, E to the exact installed prefix, CUDA_PATH to the toolkit
and CUDA_VISIBLE_DEVICES to one GPU. Tested on Linux with CUDA 12.9, GCC
14 and sm_120. The C and C++ translation units require the same ABI.

```bash
set -eu
export SRC E CUDA_PATH CUDA_VISIBLE_DEVICES
export GW_SURROGATE='' OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
export PYTHONPATH="$PWD:$PWD/test/waveforms"
export LD_LIBRARY_PATH="$CUDA_PATH/lib64:$E/lib:${LD_LIBRARY_PATH:-}"
probe=$PWD/test/waveforms/xpnr802/cuda802
work=$(mktemp -d)
cd "$work"
bash "$probe/build.sh"
"$E/bin/python" -u check.py --cuda-evolution --profile
```

This is a development build. Keep the generated sources in scratch.
`generate.py` requires exact SHA256 matches. It extracts the orbit-averaged
derivatives, stopping test, unit conversion and frequency expressions from
the GPL LALSimulation sources. The extracted expressions retain their source
licensing. Keep the corresponding upstream source with any derived build.
No alternate version, tides, equal masses, arbitrary grids or EMR polynomial
branch are supported. Use the five fixtures in check.py.

## What runs where

* The child executable defines its own XLALSimInspiralSpinTaylorPNEvolveOrbit.
  The host retains the SpinTaylorT4 coefficient setup, initial conditions,
  frequency crossing cut and conversion to LAL time series. An adaptive
  fourth/fifth order Fehlberg kernel evolves the fourteen state components
  forward or backward, with uniform Hermite output following
  XLALAdaptiveRungeKutta4Hermite. There is one active CUDA thread per
  sequential initial-value problem. The host requests those problems in
  series. Absolute and relative local tolerances are both 1e-12. A different
  step sequence can change the stopping point. No CPU retry is allowed.
* The host supplies PNR knot data and fits, including connection and
  ringdown coefficients. The CUDA seed kernel evaluates the dense (2,1),
  (2,2), (3,2), (3,3) and (4,4) complex modes including spheroidal mixing.
  Its unwrapped quadrupole phase feeds the asymmetric correction. Intrinsic
  alpha still comes from LAL. The parent CuPy stage is unchanged.
* During raw mode checks, the child also compares each seed with the
  library on the same evolved state (relative L2 below 1e-8). NoLoop and
  profile calls disable that extra reference computation. The helper refuses
  missing GPU evolution for any output group and requires fourteen seed calls.
  Each cuda_calls row gives orbit and seed counts.
* The dense native gates are 1e-3 relative error per signed channel and
  conditioned array, then 0.05/0.05/0.01 nat fixed/time/joint. The original
  split calculation retains its stricter shared-evolution gates. The
  likelihood comparison uses independent standard LAL modes and common
  draws. This test does not certify the default multibanded model.

## Timing scope

The optional profile starts only after both gates. In the timing rows
"split" now denotes the selected CUDA evolution route when the evolution
header says CUDA. The first component includes helper startup, CUDA
initialization, evolution, fits, seed kernels, internal transfers and IPC.
The second covers uploading the packet, reconstruction and synchronization.
The last transfer returns the full 21-mode array. The reference generates
LAL modes and sends them to the GPU and back. Compare total elapsed times
including all of those operations. This deliberately measures the cost of
the isolated implementation, including its serial launches and repeated
device transfers. It is neither batched across binaries nor a timing of
the likelihood.

## Persistent worker and trajectory batching

For the Linux/glibc development worker, follow the environment and fresh
build instructions above, replacing the last two commands with

```bash
BUILD_XPNR_WORKER=1 bash "$probe/build.sh"
"$E/bin/python" -u check_worker.py --profile
```

One child process serves framed requests from a single local client until
EOF. Use the Worker context manager in worker.py. Each request contains
one to five binaries and recomputes all outputs. The original executable
remains the serial control. No new production options are registered.

Each binary has nine output groups. The single host thread in worker.c
runs each group's LAL setup on a separate cooperative stack. At a
SpinTaylor integration call the group yields, keeping the pending pointers
live. Once all active groups have yielded or finished, one CUDA launch
solves the ready trajectories with independent step sizes and stop tests.
Each initial-value problem has its own block with one active thread.
After copying accepted rows back, the scheduler resumes the groups to
prepare the next dependent solves. It emits results in original order.
The worker reuses the context and the integration scratch allocation
(675 MiB for 45 full-capacity output buffers). This allocation excludes
the CUDA context, CuPy and host memory. The calibrated knot and fit work
remains on the CPU. Seed evaluation, IPC and CuPy reconstruction still
process individual groups or points. No concurrent host calls into LAL.

The test checks the helper packets against the serial executable, repeats
with permutations and shorter requests, compares signed modes and isolated
asymmetry to dense LAL, and makes new requests for the NoLoop checks.
The launch and repeat rows give duration, binaries, orbit solves, seed calls,
launches and maximum trajectory count per launch. The profile runs only
after both comparisons pass. Its timing rows give duration, repetition,
route, preparation, reconstruction or upload, full return and total seconds
for five binaries. Discard the first repetition. The four routes are

* lal generates modes with CPU LAL and copies to device and back.
* serial starts a fresh CUDA helper per binary and solves one orbit at a time.
* single uses the persistent worker for one binary per request, grouping
  independent trajectories within each binary.
* batch uses the same worker for all five binaries in one request.

The single versus batch comparison isolates the effect of grouping binaries
including IPC. Serial versus single combines process reuse with grouping
within each binary. Warm results exclude initial worker creation. This
fixture depends on private LAL interfaces and glibc context switching.
It has no general service protocol or long-run stability qualification.

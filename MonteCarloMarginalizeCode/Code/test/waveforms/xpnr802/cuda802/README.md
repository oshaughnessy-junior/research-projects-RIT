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
one to 32 binaries and recomputes all outputs. The original executable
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
(4320 MiB for 288 full-capacity output buffers). This allocation excludes
the CUDA context, CuPy and host memory. The calibrated knot and fit work
remains on the CPU. Seed evaluation and IPC still
process individual groups. The original check_worker.py rotates one
binary at a time. No concurrent host calls into LAL.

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

## Large requests and fused rotation

Use the same worker build. Run in the scratch directory with at least
several GiB free beyond the fixed trajectory workspace for both mode
arrays, temporaries and CUDA contexts. A single full 16 s output batch
holds 672 MiB at complex128.

```bash
"$E/bin/python" -u check_wide.py --profile
```

This probe uses 32 distinct binaries, the five anchors and 27 nearby
draws from NumPy seed 80232. The launcher sends one request per grid.
The worker reuses device seed scratch and still makes individual seed
calls. In wide.py one GPU block per group solves the natural cubic
systems and integrates gamma on the original knots. A running sum
implements the recurrent asymmetric amplitude smoother. The final
kernel interpolates angles and rotates both signs for each output
channel and frequency across the entire batch. The two-sided layout
matches device.twist. Use only trusted packets from the same grid.

The test compares all 32 binaries with dense LAL for signed full,
symmetric and isolated asymmetric modes, then uses the five anchor
slices per duration in the existing NoLoop checks. Timing uses fresh
requests with no symmetry control. Each row gives seconds per 32
binaries including preparation, reconstruction or upload, host return
and total. Discard repetition zero. LAL includes host stacking before
the upload. Both routes return all bins. Only compare with the earlier
selected-band MSA tests after accounting for different output sizes,
models and hardware load. Worker startup and likelihood are excluded.

### Optional worker breakdown

After parity and the uninstrumented timings, in the build directory
run the following with the same environment and single-thread CPU
libraries. The wrapper accepts ordinary requests only. Its stages
rows give duration, batch size, orbit resolution, seed calls and total
request wall seconds. Orbit resolution includes transfers and host
repacking. Seed calls include CPU fits, GPU evaluation and copies.
The residual includes LAL setup, knots, asymmetric inputs and pipe
writes. These are separate diagnostic groups, not GPU event timings.

```bash
cp "$probe/profile_worker.c" .
mkdir stages
cd stages
cp ../{profile_worker.c,worker.c,costs.h,request.h,setup.c,device.py,worker.py,wide.py,check*.py} .
gcc -std=gnu11 -DXPNR_CUDA -O2 -I../include -I"$E/include" -c profile_worker.c
gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit profile_worker.o ../seeds.o ../orbit.o ../worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o worker802
"$E/bin/python" -u - <<'PY' >stages.log 2>&1
from check_wide import points,Worker
with Worker() as w:
    for t in (8,16):
        for _ in range(4):
            packets=w.prepare(points(t))
            print("packet_bytes",t,sum(x.nbytes for x in packets))
            del packets
PY
tail -4 stages.log
```

## Exact spin reuse and overlap controls

With the same optional worker build, use

```bash
"$E/bin/python" -u check_share.py --profile
"$E/bin/python" -u check_overlap.py
```

The first command keeps two workers live for interleaved comparisons.
Allow 8640 MiB for their trajectory buffers alone, plus contexts, CuPy
arrays and host copies. The unshared executable remains the default.
Worker(shared=True) selects shared802. The cache stores the raw output
before LAL trims and reorders the time series. It matches the full
pointer-free 8.0.2 coefficient structure (including endpoint), signed
step and 14 initial doubles byte for byte. Each suspended call gets
its own array and termination code. Different binaries never share an
entry. Cache lifetime is one request, with at most 64 distinct problems
per binary. No frequency map, tuned angle or asymmetric term is shared
by this key.

The reuse diagnostic gives binary count, actual GPU trajectories, peak
new trajectories per launch and per-binary unique counts. The legacy
launch header still counts logical requests and scheduling rounds.
Packet and signed array checks compare uint64 views, followed by the
same dense and NoLoop gates as check_wide. Timing is per 32 full returns.

The overlap probe uses conditioned modes already on device. It retains
the full inverse transform and gathers the 512 time samples directly.
Only U and V omit bins with exactly zero weight. Both matrices can be
read by both detectors when the conditioned basis and weights coincide.
Unequal weights require separate contractions. Detector data always
enter Q separately. The test compares to compound_precompute_arrays
and routes the resulting banks to NoLoop. Times are seconds per detector
pair including host data and weight input, excluding waveform generation,
conditioning, likelihood and output transfer.

To compare exact solve inputs across 8 and 16 s on the same 32 binaries,
run the following in the build directory. The last grid_inputs field
counts one-to-one matches against the first grid for each binary, summed
over binaries. This diagnostic recomputes both grids.

```bash
gcc -std=gnu11 -DXPNR_CUDA -O2 -Iinclude -I"$E/include" -c audit_grids.c
gcc -Wl,--wrap=resolve,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit audit_grids.o seeds.o orbit.o worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o audit802
"$E/bin/python" -u - <<'PY' >grid.log 2>&1
import device, numpy as np, subprocess
from check_wide import points
params=np.stack([device.parameters(*p) for p in points(8)])
subprocess.run(["./audit802"],input=params.tobytes(),check=True,timeout=120)
PY
tail -4 grid.log
```

For a separate shared worker breakdown run in a fresh build directory
after the worker build. The host_cost row gives duration, wall seconds
inside the PNR interpolant constructor excluding scheduler suspension,
and stdout write seconds excluding the final flush. The key rows for
the first binary give index, start and end frequencies, signed step,
and earliest matching index if only the end frequency is ignored.
This last comparison is diagnostic only.

```bash
cp "$probe/profile_worker.c" .
mkdir -p stages; cd stages
cp ../{profile_worker.c,worker.c,costs.h,request.h,share.h,setup.c,device.py,worker.py,wide.py,check*.py} .
gcc -std=gnu11 -DSHARE_ORBITS -DXPNR_CUDA -O2 -I../include -I"$E/include" -c profile_worker.c
gcc -Wl,--wrap=IMRPhenomX_PNR_GeneratePNRAngleInterpolants,--wrap=fwrite,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit profile_worker.o ../seeds.o ../orbit.o ../worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o worker802
export TRACE_KEYS=1
"$E/bin/python" -u - <<'PY' >stages.log 2>&1
from check_wide import points,Worker
with Worker() as w:
    for t in (8,16):
        for _ in range(4):
            packets=w.prepare(points(t))
            print("packet_bytes",t,sum(x.nbytes for x in packets))
            del packets
PY
tail -4 stages.log
```

## Two spacings in one request

Run `"$E/bin/python" -u check_pairs.py` in the same build directory.
Worker(paired=True) selects paired802. This variant groups identical
physical inputs (all eleven doubles before deltaF). It still matches
the complete trajectory key before reusing any data. A batch can mix
8 and 16 s packets. Separate them by grid before calling wide.twist.
The test covers 32 physical points in two chunks. Timing uses the
first 16 points on both grids, once as separate requests and once in
one request. Each pair_time row gives repetition, paired flag, worker,
rotation, host return and total seconds. The reuse counts are charged
to the first instance of each physical point. Outputs and angle
interpolants remain grid-specific. This checks a prerequisite for
multibanding. It does not validate sparse frequency interpolation.

## Shared GPU angle tables and multibanding

Use the optional worker build above. In its scratch directory run

```bash
"$E/bin/python" -u check_angles.py --profile
"$E/bin/python" -u check_angle_defaults.py
```

This is a fixture-specific optimization. The compact worker uses
one host setup per ell with min_m=1. It assumes identical packets
within each ell. The gate expands the three packets back to nine and
checks every byte against the original worker for every input before
timing. Recheck this assumption for any new binary, mode set, LAL
release or grid. The timed path does not regenerate the other packets.

With Worker(compact=True) pass the three-group packets to
wide.twist with policy="shared" or policy="banded". Never mix packet
formats or frequency spacings. Identical x, alpha and beta arrays
share natural cubic coefficients and the GPU minimal-rotation integral.
The original mode metadata still supplies offsets and mapping bounds.
The GPU maps each of (2,1), (2,2), (3,2), (3,3), (4,4) once per
sample and reuses the Euler angles across both signs and all output m.

The banded policy thins only the mapped angles. It uses every bin
below 48 Hz, every second bin to 128 Hz and every fourth bin above,
with dense guards of 12 bins at map junctions and band boundaries.
It restores unwrapped angles by four-point cubic interpolation.
Seeds and asymmetric corrections remain dense. Q uses the original
4096 Hz grid. The gate fills unsampled slots with NaNs to expose
uninitialized reads. Edge errors use the norm of the error in the
five bins around each boundary on both signs divided by the full
channel norm. Angle sample counts exclude the guard verification pass
from timing.

The original policy is the nine-group worker with spin sharing.
The shared and banded policies use the same compact worker.
Each warm timing row covers 32 fresh binaries and gives preparation,
GPU work, full host return and total seconds. Rotate the three routes,
discard repetition zero, and report the next three. Timing excludes
likelihood, setup of persistent workers and compilation.

The primary gates use dense LALSuite 8.0.2. The separate defaults
diagnostic leaves both LAL thresholds unset and tests the five
anchors per grid against those modes and conditioned NoLoop references.
Its last two default_check fields report paired-plus-likelihood and
raw mode passes. A failed tolerance exits nonzero after all anchors.
LAL's internal multibanding and the GPU angle approximation are
different algorithms.

For the default-threshold failure at 40+20 solar masses over 16 s run
`"$E/bin/python" -u isolate_angle_defaults.py`. This follow-up keeps
the CPU default injection and draws fixed, changing only the template.
A threshold name in an isolate row means that threshold alone was set
to zero. The last three numbers are absolute fixed, time and joint log
differences. The diagnostic reports differences without changing the
acceptance limits in the primary tests.

## CUDA IPC seed transport through detector precompute

Use the same fresh build directory, LALSuite 8.0.2, and one visible
CUDA device for the parent and both children. Use only a trusted
local process pair with CUDA IPC support. This path is opt-in.

```bash
BUILD_XPNR_WORKER=1 BUILD_XPNR_IPC=1 bash "$probe/build.sh"
"$E/bin/python" -u check_ipc.py --profile
```

ipc802 owns one dedicated 88 MiB allocation. Each of 32 binary slots
has five 32768-element complex seed arrays and one real array for
the unwrapped 22 phase. The child exports a CUDA memory handle over
its private stdout pipe. Never record this handle. The child finishes
writes before replying. The parent waits for its own GPU work before
each new request and closes the mapping before releasing the worker.
Use one caller and one request at a time. Pass the latest packet list
unchanged with worker= to wide.twist. The device overwrites slots on
the next request. A failed IPC operation has no fallback.

Only the five seeds and phase bypass the host. Spin output, fits,
angle knots, intrinsic alpha and the tuned opening-angle calculation
still involve host work. Both routes use shared dense angles. They
batch spin evolution and rotation over 32 binaries. Conditioning and
two-detector Q/U/V use one binary at a time on the GPU. Equal detector
weights allow common U/V. Q retains both signs and the original FFT
length. The tests read arrays back for validation. The timed path
copies only the final detector banks and small status values back
from CuPy. Data and weights enter from the host for each binary.

The gates compare both symmetric and full output bit patterns against
angles802, call dense LAL for all signed modes, and evaluate five
anchors per grid against independent CPU Q/U/V and NoLoop. Profiling
uses the first anchor's injection per grid across all binaries and
checks equality of every returned bank after timing. Rows give duration,
repetition, route, preparation, rotation, conditioning with precompute,
return, total seconds per 32 binaries and returned bytes. Discard
repetition zero. Startup, validation and NoLoop are outside timing.
Do not compare directly with earlier mode-only throughput.

### Batch conditioning and detector banks

In fresh scratch use the same IPC prerequisites above and set GPU_ARCH
to the target (sm_86 for the RTX 3080).

    GPU_ARCH=sm_86 BUILD_XPNR_WORKER=1 BUILD_XPNR_IPC=1 bash "$probe/build.sh"
    "$E/bin/python" -u check_batch.py --profile

Rebuild the CUDA objects. The generated higher-mode inspiral amplitude
temporarily sets InspRescaleFactor to one. Sharing that structure across
frequencies caused large, variable mode errors on Ampere. Each thread
now works on its own copy. The IPC orbit object uses the same three
groups per binary as its caller.

This synthetic test keeps the dense modes on device, batches conditioning
and both correlations in groups of four, and shares overlaps for the two
detectors with identical weights. It computes the conjugate spectrum by
reversing signed bins and conjugating. Only U and V omit zero weights.
Host code supplies bounds and Wigner matrices. The sampled (2,2) beta at
20 Hz differs from the public LAL opening angle and is diagnostic only.
Reuse the exact LAL value only within this fixed configuration, keyed
by the binary parameters and grid. No mode or detector bank is cached.

Before profiling, check both grids against dense LAL, run NoLoop on
five anchors per grid, and compare all six returned arrays per binary
against serial conditioning at chunk sizes four, seven and eight. The timing
columns follow check_ipc.py. Serial uses the original per-binary path.
Miss transfers detector inputs once per group of 32 and fills a fresh
angle cache. Hit reuses those angles for identical inputs. Each route
includes worker requests and the full Q/U/V return. Ignore repetition
zero and compare total wall times within a run.

The T4 kernel reuses the derivative at the accepted endpoint, or the
unchanged start on rejection. This relies on the pinned autonomous RHS
and on prev_domega being used only by the stopping test. The CUDA seed
routine returns the quadrupole phase fit and time shift for the asymmetric
connection. Rebuild all objects together because this changes its C ABI.

The batched route queues the conditioning FFTs before evaluating the
exact CPU opening angles for each chunk. It keeps packed bin order
and compensates for the odd time roll on the longer grid. Run
`"$E/bin/python" check_roll.py` for the independent time-domain control.
It also preweights the two detector inputs once and reuses gathered
active bins. The worker rejects grid changes on live packets.

For diagnostics only, build in separate scratch with XPNR_COSTS=1
in addition to the two build switches above. Each stderr cost row
reports the point count and wall seconds for all share rounds, the
nested spin launch through blocking status return, CPU seed fits,
seed submission including any stalls, and total worker time through
seed synchronization before pipe output. These intervals overlap.
Use an uninstrumented build for throughput. To isolate preparation run

    "$E/bin/python" -u - <<'PY'
    from check_batch import Worker, points, clock
    for t in (8, 16):
        with Worker(resident=True) as w:
            for i in range(4):
                start = clock()
                packets = w.prepare(points(t))
                print("prepare", t, i, clock() - start)
    PY

For the 21-mode rotation and overlaps the test submits one matrix
product per binary on the GPU. The width-four FFTs and preprocessing
remain batched. Compare against serial within each duration because
machine load and GPU architecture can affect this choice.

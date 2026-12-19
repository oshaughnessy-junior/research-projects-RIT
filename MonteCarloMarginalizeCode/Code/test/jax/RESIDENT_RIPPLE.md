# Resident XPHM experiment

Run the standalone benchmark from MonteCarloMarginalizeCode/Code with that
directory on PYTHONPATH. It needs RIFT dependencies, RippleGW 0.4.1, JAX
with CUDA and x64, and nvidia-smi. Use a fresh process for each segment.
Ripple's internal harmonic and polarization functions are temporarily patched
during tracing, and the LAL mode reader is patched for the common band.
Do not use these hooks in concurrent traces or services.

```sh
export GW_SURROGATE='' JAX_PLATFORMS=cuda JAX_ENABLE_X64=1 XLA_PYTHON_CLIENT_PREALLOCATE=false
python -u test/jax/benchmark_resident_ripple.py --seconds 8 --batch 12
python -u test/jax/benchmark_resident_ripple.py --seconds 16 --batch 12
```

The script builds three synthetic, fractional-delay H1/L1 signals at network
SNR 20 using LALSimulation and a shared analytic PSD. It limits raw modes to
20 <= |f| < 800 Hz, starts the likelihood at 25 Hz, samples at 4096 Hz and
uses all 21 inertial modes through l=4. It removes the final Ripple view
rotation with exp(-2i zeta), maps J to L and rescales 400 to 1000 Mpc.
Physical psi is applied in the detector response. The fixed grid includes
the injected orientation and four polarization checks. A common scrambled
Sobol set of 512 draws and Simpson time quadrature test paired integrals.
This is a finite-grid check. It cannot establish convergence of the evidence.

The dense path transforms every frequency bin before the ordinary reduction.
For a common mode transform R, the alternative computes Q R†, R* U Rᵀ and
R V Rᵀ after reduction. Only U and V contractions are restricted to the
nonzero weight envelope. The full inverse FFT is retained for Q. This
requires a frequency-independent transform and common mode tapers.
See test_ripple_modes.py for a complex rectangular map, asymmetric weights
and a Q window crossing index zero.

The script checks fixed, time and joint values against NumPy NoLoop for
every pilot intrinsic and against independently generated LAL arrays for
three anchors. It aborts on a failed gate. Warm rows contain repeat,
stencil, route, then wall seconds per batch for host preparation, generation,
conditioning plus reduction, likelihood plus averaging, and total. Transfers
and synchronization are included. Fixture construction, drawing points and
compilation are outside warm timing. Divide batch size by median total seconds.
The PID sample maximum (MiB sampled every 100 ms, zero means unavailable)
and JAX allocator high water (bytes) cover both routes and validation together.
This experiment has no driver option and changes no production default.

## Diagnostic after a native reference failure

At 16 s the initial default LAL run stopped on the sinc fixed gate
(0.05216 nat vs 0.05). The optional diagnostic below retains those same
default injections and extrinsic draws. It changes only the reference
templates by setting both LAL XHM and XPHM multibanding thresholds to zero.

```sh
python -u test/jax/benchmark_resident_ripple.py --seconds 16 --batch 12 --dense-reference
```

This separate experiment prints both reference residuals and gates timing on
the non-multibanded reference and the CPU comparison. A diagnostic pass
cannot qualify the default run. The route label "dense" always describes
where RIFT applies its mode rotation, independently of this LAL option.

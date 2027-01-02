#!/usr/bin/env bash
# CPU gate for unit suites that were reachable from NO CI job until this script landed.
#
# WHY.  On 2026-09-03 an audit of every test_*.py under Code/ found 86 of 200 named by no
# workflow and no .travis script (see .travis/ci_roster.txt and .travis/test-ci-roster.py for
# the census that now keeps that number honest).  Most of those 86 should stay out -- they are
# hand-run studies, plotting demos, or scripts importing pre-package flat modules that have not
# existed since RIFT was packaged.  The files below are the ones that should NOT: they are
# ordinary pytest suites that guard things which regress SILENTLY -- an evidence accounting, a
# seeding path, a distance grid, a container manifest, a parameter port.  A wrong number there
# is still a plausible number.
#
# That used to read "numpy/scipy/lal/sklearn only, collect and PASS in seconds".  Neither half
# still describes this manifest.  test_integrator_studies.py runs study scripts as subprocesses
# for 95-125 s, and test_eos_portfolio_sampler.py / test_cip_portfolio_members.py are the first
# members to run util_ConstructEOSPosterior.py and
# util_ConstructIntrinsicPosterior_GenericCoordinates.py END TO END -- an audited import closure
# of one EOS driver subprocess is 74 non-stdlib top-level packages (igwn_ligolw, h5py, joblib,
# healpy, corner, numba, pandas ...).  What IS still true, and is the property that matters, is
# that no member SKIPS its way to green: blocking sklearn, igwn_ligolw or h5py makes those two
# files FAIL loudly (measured), matplotlib and astropy are soft, and the `import lal` probe
# below short-circuits the one dependency that would otherwise be ambiguous.
#
# The original manifest was run file by file on CIT (IGWN conda python 3.11, numpy 1.26.4,
# lal 7.7.0) before it was added; the measured collection counts are the floors below.  Later
# entries are verified by this gate itself, which reports per-file counts from one joint collection
# before the combined run, so an addition that collects nothing or fails is caught rather than
# trusted on a quoted number.
#
# SHAPE.  Modelled on .travis/test-slowrot.sh, and it keeps that script's defences, because
# the trap it documents is live in this very set: several files elsewhere in these directories
# collect ZERO items and pytest exits 5, "no tests ran", which reads as a pass.  Membership
# here is an explicit FILES manifest rather than the marker line used by
# .travis/test-q-window-stencil.sh: this set spans six unrelated subject areas with no shared
# filename pattern, so a marker's scope check would have nothing to scope over.  The two
# mechanisms answer different questions -- see the PR body.
set -uo pipefail
# NOTE: deliberately no -e, matching test-slowrot.sh.  Every command's rc is handled below.

cd "$(dirname "$0")/.." || { echo "test-core-units.sh: cannot cd to repo root" >&2; exit 1; }

# INVARIANT: test THIS CHECKOUT, never an installed build.  Must PREPEND -- appending lets a
# caller's PYTHONPATH win.
export PYTHONPATH="$PWD/MonteCarloMarginalizeCode/Code${PYTHONPATH:+:$PYTHONPATH}"

PYTHON_BIN="${RIFT_COREUNIT_PYTHON:-${PYTHON:-python}}"
if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  PYTHON_BIN="$(command -v python3)"
fi

# Guard every probe whose pass condition is empty output: a missing interpreter plus a
# redirected stderr is indistinguishable from a clean result.
"${PYTHON_BIN}" -c 'import pytest' || { echo "test-core-units.sh: pytest unavailable" >&2; exit 1; }
"${PYTHON_BIN}" -c 'import numpy, scipy; print("numpy", numpy.__version__)' \
  || { echo "test-core-units.sh: numpy/scipy unavailable" >&2; exit 1; }
"${PYTHON_BIN}" -c 'import lal; print("lal", lal.__version__)' \
  || { echo "test-core-units.sh: lal unavailable" >&2; exit 1; }

export OMP_NUM_THREADS="${OMP_NUM_THREADS:-1}"
export MKL_NUM_THREADS="${MKL_NUM_THREADS:-1}"
export MPLBACKEND="${MPLBACKEND:-Agg}"

C="MonteCarloMarginalizeCode/Code"

# THE MANIFEST: one line per file, "<path> <tests> <skips>", sorted by path (LC_ALL=C).
#
#   tests  floor on the tests the file collects:  python -m pytest --collect-only -q <file>
#   skips  ceiling on its skipped (or xfailed) tests on the CI runner, normally 0.  Say above the
#          line which tests skip and why: a pytest.skip can quietly absorb a lost gate.
#
# To add a file, insert one line at its sorted place.  To add tests to a file, raise its number.
# Do not append at the end: two PRs that insert at the same place conflict, and the order check
# below refuses an unsorted list.  There is no total to edit; the totals are summed from these lines.
#
# The counts are those of the CI runner (run 52155168229, rift_O4d 1dbc973d: 2456 collected, 36
# skipped).  A file may collect more, for example where a GPU adds cases.  pytest-subtests does
# not matter: only whole test cases are counted.  On CIT set RIFT_COREUNIT_PYTHON to the IGWN
# interpreter before quoting a count; the default python there has collected 0 from 33 files.
#
# test_pesummary_publishes_both.py is deliberately NOT here: its module-level importorskip collects
# ZERO without pesummary, which the per-file floor would read as a dead file.  It is rostered OPTDEP
# and covered by the hyperpipe gate sweep on CIT.
#
# The history of the global totals these lines replaced is in core_unit_count_history.txt.
CORE_UNITS=(
  "$C/RIFT/calmarg/test_cal_mc_error.py 6 0"
  "$C/RIFT/calmarg/test_seed_fallback.py 2 0"
  "$C/RIFT/likelihood/test_precompute_crossterm_batching.py 12 0"
  "$C/RIFT/likelihood/test_td_dispatch_epoch.py 1 0"
  # -- promoted out of the roster after roster-verify-check caught its reason being false ON
  # THE RUNNER: it was OPTDEP needs:glue,htcondor, and with htcondor absent there it still
  # collected 15 and passed 15.  Confirmed locally with BOTH blocked via a sys.meta_path
  # finder: 15/15.  Its `import htcondor` / `from glue import pipeline` are capability
  # probes inside the tests, not requirements.  CIT has both, which is exactly why CIT could
  # not see this and a runner could.
  "$C/test/backends/test_backends_lowlevel.py 30 0"
  # -- hyperpipe (paper4 area; the hydra leg is rostered OPTDEP, not here)
  # CONSTRAINT (pytest 9, measured 2026-09-07): every file from a conftest-bearing
  # directory must be listed CONTIGUOUSLY, which the sorted order guarantees.  Under pytest 9's
  # collection model a directory revisited non-contiguously in the arg list loses its conftest
  # for the second block -- on the runner (pytest 9.1.1) test_marg_contract.py's 21 tests all
  # errored "fixture 'hp_modules' not found" while its four siblings, listed before
  # the revisit, passed.  CIT's pytest 8.3.5 does not reproduce it; the runner is the
  # instrument.  Minimal repro: [tests/test_config.py, test/test_hyperpipeline_io.py,
  # tests/test_marg_contract.py] fails; any contiguous order passes.
  "$C/test/hyperpipe/tests/test_cit_execution_runner.py 3 0"
  "$C/test/hyperpipe/tests/test_config.py 6 0"
  "$C/test/hyperpipe/tests/test_coords.py 6 0"
  "$C/test/hyperpipe/tests/test_drivers.py 2 0"
  "$C/test/hyperpipe/tests/test_marg_contract.py 74 0"
  "$C/test/hyperpipe/tests/test_marg_list.py 3 0"
  "$C/test/hyperpipe/tests/test_marg_transfer_policy.py 8 0"
  "$C/test/hyperpipe/tests/test_osg_truncated_frames_helper.py 2 0"
  "$C/test/hyperpipe/tests/test_posterior_transport.py 32 0"
  "$C/test/hyperpipe/tests/test_terminal_contract.py 40 0"
  # pseudo_pipe --internal-ile-supplementary-waveform-transform-* (PR #518): real Hyperpipe
  # builds (empty cache, no network): flags, NoLoop, OSG staging, the lambda loop closed through
  # CIP/PUFF (DAG args), posterior-stage and treatment refusals.  ~35 s.
  "$C/test/hyperpipe/tests/test_waveform_transform_pseudo_build.py 26 0"
  "$C/test/hyperpipe/tests/test_worker_argument_staging.py 3 0"
  "$C/test/integrators/test_av_selfish_state.py 9 0"
  "$C/test/integrators/test_convergence_sample_order.py 5 0"
  "$C/test/integrators/test_extrinsic_phase_group_uniform.py 17 0"
  "$C/test/integrators/test_gmm_adaptive.py 6 0"
  "$C/test/integrators/test_gmm_sample_far_tail.py 12 0"
  "$C/test/integrators/test_gmm_sample_matches_score.py 17 0"
  "$C/test/integrators/test_gmm_sample_row_independence.py 10 0"
  "$C/test/integrators/test_gmm_score_deterministic.py 23 0"
  "$C/test/integrators/test_gmm_update_no_aliasing.py 2 0"
  "$C/test/integrators/test_integrate_log_neff_negative_lnZ.py 7 0"
  # Wraps the five integrator studies as subprocesses (29 s).  They collect nothing
  # themselves -- pytest exits 5 on each -- so this is how their gates reach CI at all.
  "$C/test/integrators/test_integrator_studies.py 5 0"
  "$C/test/integrators/test_ladder_climber.py 7 0"
  "$C/test/integrators/test_mcsamplerGPU_default_adapt.py 11 0"
  "$C/test/integrators/test_portfolio_gmm_member_trains.py 2 0"
  "$C/test/integrators/test_portfolio_restrict_and_warm.py 22 0"
  "$C/test/integrators/test_replica_pooling.py 15 0"
  "$C/test/integrators/test_rvs_weight_derivation.py 11 0"
  "$C/test/integrators/test_seed_climb_cli.py 9 0"
  "$C/test/integrators/test_seed_climb_composite.py 1 0"
  "$C/test/integrators/test_seeding_public_paths.py 11 0"
  # skips: 5 need a GPU.
  "$C/test/integrators/test_seeding_reproducibility.py 22 5"
  "$C/test/interpolators/test_av_stopping_metric.py 3 0"
  # skips: 1 needs a GPU.
  "$C/test/interpolators/test_cached_matern_gp.py 7 1"
  # -- EOSPosterior gp-matern: the cupy Matern fit.
  # skips: 2 need a GPU.
  "$C/test/interpolators/test_cupy_matern_fit.py 12 2"
  # -- EOSPosterior distance-slice fits: the dslice-amp model.
  # skips: 2 need a GPU; run them by hand on a GPU node.
  "$C/test/interpolators/test_dslice_amplitude_model.py 16 2"
  "$C/test/interpolators/test_dslice_rf_tails.py 10 0"
  "$C/test/interpolators/test_periodic_gp.py 6 0"
  # -- fused integrator peak-local time quadrature and shared Bernstein selective pruning.  CPU, no frames.
  "$C/test/ledger/test_fused_peak_local.py 6 0"
  # -- the fused integrator's kernel source built for the host.  CPU, no frames.
  # skips: 1 needs a GPU.
  "$C/test/ledger/test_fused_row.py 30 1"
  # -- per-version auto-ref, multi-reference medoid bank, and error gate for aligned/tidal heterodyne.  CPU, no frames.
  "$C/test/ledger/test_hetero_aligned_multiref.py 9 0"
  # -- multi-reference medoid bank for heterodyne-modes precompute (IMRPhenomXPHM).  CPU, no frames.
  "$C/test/ledger/test_hetero_modes_multiref.py 9 0"
  # -- the heterodyned row precompute for precessing IMRPhenomXPHM (hetero_modes_precompute.py), and
  # the per-version reference it uses.  CPU, no frames.  23 s on SPORC.
  "$C/test/ledger/test_hetero_modes_precompute.py 21 0"
  # -- heterodyned row precompute (RIFT/ledger/backends/hetero_precompute.py) against RIFT's own
  # worker on an 8 s synthetic signal held in memory.  CPU, no frames.  14 s on SPORC.
  "$C/test/ledger/test_hetero_precompute.py 22 0"
  # -- joint_azimuth: split filters and the row averaged over the in-plane spins' common azimuth, on real LAL
  # modes with the kernels built for the host.  CPU, no frames.  90 s on one core.
  "$C/test/ledger/test_joint_azimuth.py 16 0"
  # -- the lean row precompute against RIFT's own worker on real LAL modes.  CPU, no frames.
  "$C/test/ledger/test_lean_precompute.py 42 8"
  "$C/test/ledger/test_ledger_adaptive_proposals.py 17 0"
  # -- inplane_block adaptive-azimuth: a run over seven intrinsic numbers against a known evidence.  50 s on one core.
  "$C/test/ledger/test_ledger_azimuth_block.py 12 0"
  "$C/test/ledger/test_ledger_compare.py 6 0"
  "$C/test/ledger/test_ledger_eccentric.py 18 0"
  "$C/test/ledger/test_ledger_inplane.py 26 0"
  "$C/test/ledger/test_ledger_osg_extr_tides.py 10 0"
  "$C/test/ledger/test_ledger_ospool.py 11 0"
  # -- ledger runs (RIFT/ledger, bin/rift-run): the controller driven end to end with a
  # known-answer engine and a stand-in ILE on the real AV sampler; no likelihood.  Three files
  # (test_ledger_run, _spool, _ospool) so that --dist loadfile puts them on three workers: as one
  # file they took 486 s on a laptop and set this job's wall time.
  "$C/test/ledger/test_ledger_run.py 115 0"
  "$C/test/ledger/test_ledger_spin_priors.py 24 0"
  "$C/test/ledger/test_ledger_spool.py 46 0"
  "$C/test/ledger/test_ledger_tidal_block.py 24 0"
  # -- resident engine (RIFT/ledger/resident.py, RIFT/ledger/backends): the persistent worker with the
  # stand-in backend, and the sky proposal in NumPy.  No GPU, no jax, no cupy.
  "$C/test/ledger/test_resident_engine.py 21 0"
  "$C/test/ledger/test_ring_bank.py 23 0"
  # skips: 1 needs jax, 1 needs a GPU.
  "$C/test/ledger/test_sky_proposal_and_backends.py 31 2"
  # skips: 1 needs EOBRun_module.
  "$C/test/test_advanced_parameter_ports.py 21 1"
  "$C/test/test_alternate_iteration_format_guard.py 3 0"
  # -- DiscreteFactoredLogLikelihoodViaArrayVector network maxlnL & post-loop Simpson (#236). 5 tests.
  "$C/test/test_arrayvector_network_maxlnl.py 5 0"
  # -- coordinates: assign_param gives the same spin for any order within one spin system
  "$C/test/test_assign_param_spin_order.py 35 0"
  # Transfer matrix, container guards, and newline requirements must remain covered.
  "$C/test/test_auxiliary_grid_transfers.py 18 0"
  "$C/test/test_av_coverage_diagnostic.py 2 0"
  "$C/test/test_av_host_backend.py 6 0"
  "$C/test/test_av_kish_loop.py 2 0"
  "$C/test/test_av_retained_density.py 28 0"
  # -- opt-in conservative selective pruning in band-limited time marginalization and fused_row.
  "$C/test/test_bandlimited_selective_prune.py 19 0"
  "$C/test/test_calmarg_calibration.py 28 0"
  "$C/test/test_calmarg_rift_source.py 2 0"
  "$C/test/test_cip_evidence_consolidation.py 8 0"
  # -- named extra grid columns (lambda) through CIP and util_ParameterPuffball.py: lambda
  #    recovery, pin/ignore, refusals, byte identity of ignore vs drop and Hyperpipe vs legacy,
  #    quadpuff carry, puff range and row-coherent pass-through.  12 tests, ~14 driver
  #    subprocesses, ~30 s locally.
  "$C/test/test_cip_extra_grid_columns.py 19 0"
  "$C/test/test_cip_format_decision.py 6 0"
  "$C/test/test_cip_n_eff_last_reaches_workers.py 13 0"
  "$C/test/test_cip_pipeline.py 13 0"
  # -- CIP: the portfolio member list handed to mcsamplerPortfolio.  An unrecognized
  # --sampler-portfolio name following a recognized one used to re-append the SAME sampler
  # object, which crashed the run in sample_from_bins; and --sampler-portfolio-args was passed
  # under a misspelt keyword and silently dropped -- delivering it correctly makes a
  # malformed entry fatal, so the non-dict guard is part of that fix.  4 tests, ~22 s.
  "$C/test/test_cip_portfolio_members.py 4 0"
  # -- ILE consolidation precision.  Both DAG builders and BOTH cleaner passes,
  # in the legacy and hyperpipeline formats; 7 tests, 9 s, subprocesses only.
  "$C/test/test_cleanile_intrinsic_precision.py 7 0"
  # -- complex_hoff FD branch: two-sided packing matches DataFourier and writes every bin.
  "$C/test/test_complex_hoff_fd_packing.py 2 0"
  "$C/test/test_complex_overlap_interpolate_max.py 8 0"
  "$C/test/test_container_exe_paths.py 8 0"
  "$C/test/test_container_manifest.py 62 0"
  "$C/test/test_convergence_exit_codes.py 7 0"
  # -- coordinates: per-row fallbacks convert each row independently of the others
  "$C/test/test_convert_coordinates_row_independence.py 9 0"
  # -- coordinates: source_redshift gives detector-frame values, vectorized vs extract_param
  "$C/test/test_convert_coordinates_source_redshift.py 16 0"
  "$C/test/test_convert_waveform_coordinates_vectorized.py 6 0"
  # -- coordinate-plugin API adapter: rift vs inplace (PR #434 shape) classification, the
  # inplace wrapper, and the rotation demo through CEP and PUFF.  66 tests, about thirty subprocesses.
  "$C/test/test_coordinate_plugin_api_adapter.py 66 0"
  # -- representative CuPy/CUDA probe distinguishing absent cupy from NVRTC/cuBLAS failures (#229).
  "$C/test/test_cupy_probe_229.py 17 0"
  # -- DAG postprocessing must resolve its sibling helpers without relying on the
  # submit host's PATH, and must fail closed on helper or empty-output failures.
  # 13 tests, subprocesses only.
  "$C/test/test_dag_postprocess_fail_closed.py 13 0"
  "$C/test/test_dgrid_retained_set.py 61 0"
  "$C/test/test_distance_grid.py 4 0"
  "$C/test/test_distance_grid_degenerate_bins.py 16 0"
  "$C/test/test_distance_tail.py 17 0"
  "$C/test/test_dslice_bounds.py 2 0"
  # skips: 3 need a GPU.
  "$C/test/test_dslice_device_native.py 7 3"
  "$C/test/test_dslice_refine.py 10 0"
  "$C/test/test_dslice_walkout.py 15 0"
  "$C/test/test_dslice_warm.py 13 0"
  "$C/test/test_efpe_buffer_init.py 6 0"
  # -- CIP --eos-affine-parameter central: dM-per-branch prior over twin-star branches, with
  # fake EOS objects and CIP driver subprocesses (each timeout <= 600 s, below this job cap).
  "$C/test/test_eos_affine_central.py 58 0"
  "$C/test/test_eos_branch_surface_rejection.py 9 0"
  # -- reported evidence restores the lnL shift (explicit and automatic), known answer
  "$C/test/test_eos_evidence_lnL_shift.py 3 0"
  # -- EOSPosterior gp-matern: the driver end to end, ~100 s on CIT.
  # skips: 1 needs a GPU.
  "$C/test/test_eos_gp_matern.py 6 1"
  "$C/test/test_eos_multibranch_grid.py 7 0"
  # -- EOS: --sampler-method portfolio in util_ConstructEOSPosterior.py, which failed on EVERY
  # invocation -- sampler.setup() was never called, so portfolio_breakpoints stayed None and the
  # first draw() raised; without --internal-use-lnL it stopped even earlier, in integrate().
  # 12 tests, ELEVEN DRIVER SUBPROCESSES -- size it by that, not by seconds: wall time on a
  # shared head node is contention-dominated (the 11-test form measured 134 s on ldas-grid at
  # load 246; its 6-test predecessor measured 35 s at load 8-21).  Same basis as
  # test_cleanile_intrinsic_precision.py above.  A static "is setup() called" check would not
  # do -- see the module docstring for the guard placement that passes one and still skips.
  "$C/test/test_eos_portfolio_sampler.py 12 0"
  "$C/test/test_eos_posterior_header.py 22 0"
  # skips: the mcsamplerNFlow leg of test_integrators_read_tempering_exp_from_kwargs (torch/nflows are
  # optional).  Where cupy is importable (CIT, not the runner) one more test skips; the outcome check
  # below grants that one by name.
  "$C/test/test_eos_posterior_tempering_kwarg.py 14 1"
  # -- --rf-seed regrows the same forest (driver run three times, ~30 s on CIT)
  "$C/test/test_eos_rf_seed.py 2 0"
  "$C/test/test_external_grid_fetch.py 8 0"
  "$C/test/test_extrinsic_stage_shared.py 16 0"
  # -- hlmoft ChooseFDModes end taper is capped in duration: long buffers keep the merger,
  # buffers <= 100 s are bit-identical to the uncapped 1% rule.
  "$C/test/test_fd_end_taper_cap.py 3 0"
  # -- FD modes keep f=0 centred when the sample count is not a power of two (hlmoft and LISA):
  # ln L of a zero-noise LAL signal is rho^2/2 at 3 s as at 4 s.
  "$C/test/test_fd_mode_grid_crop.py 6 0"
  # -- hlmoft ChooseFDModes epoch follows the integer centering roll (issue #559).
  "$C/test/test_fd_roll_epoch.py 7 0"
  # -- the lnL fill for query rows the coordinate conversion cannot map.  fit_rf and fit_xg
  # fill nonfinite / |x|>1e37 rows with lnL_default_large_negative, and a sign error made that
  # fill +500 instead of -500, so any unmappable row the sampler gave prior weight to took the
  # whole posterior.  Nothing raises on that: the run completes and reports a plausible-looking
  # posterior over a region the converter failed on.  2 tests, one EOS driver subprocess (a
  # plugin that returns NaN above xx=0.9) and one CIP driver subprocess
  # (--downselect-enforce-kerr, which sends Kerr-violating rows to -inf).  Both subprocess
  # timeouts are 900 s, below this job's cap, per the note in ci.yml.
  "$C/test/test_fit_nonfinite_floor.py 2 0"
  "$C/test/test_grid_loader_parity.py 5 0"
  # Native SEOB mode conditioning: linear shared-grid filtering, canonical
  # trimming before mode selection, zero modes, and explicit reference state.
  # Does not require the optional pySEOBNR waveform backend.
  "$C/test/test_gwsignal_seob_conditioning.py 8 0"
  # -- helper_LDG_Events.py no-SNR quadratic/polynomial/early-stage lnL_start/lnL_end (#520). 5 tests.
  "$C/test/test_helper_quadratic_no_snr.py 10 0"
  # -- extra-parameter waveform-transform seam (--supplementary-waveform-transform-*): F=1 bitwise
  #    U/V/Q, constant-A scaling, pure-delay Q shift vs the evaluate_fvals sign, numpy time-domain
  #    reference, IMRPhenomX(P)HM banks vs a time-domain reference, loader, ILE refusals, and
  #    zero-data ILE runs (four REDLINE flags): identity, lens_amp vs scaled distance prior,
  #    non-finite lambda and plugin exceptions abort.
  "$C/test/test_hlm_transform.py 43 0"
  # Injected lensed signal (constant-amplitude and point-lens demos, H1+L1, zero noise) recovered
  #    through the seam by ILE (four REDLINE flags): argmax, analytic lnL(A) shape, rho^2/2.  ~30 s.
  "$C/test/test_hlm_transform_injection.py 2 0"
  "$C/test/test_hypercombine_formats.py 18 0"
  # -- coordinate plugin through the hyperpipe post and puff stages; puffball ranges; CEP
  # get_bounds.  ~13 tests, about ten driver subprocesses.
  "$C/test/test_hyperpipe_coordinate_passing.py 37 0"
  "$C/test/test_hyperpipeline_grid_metadata.py 16 0"
  "$C/test/test_hyperpipeline_io.py 23 0"
  # -- ILE --distance-marginalization startup prerequisite guard and nonzero exit (#231).
  "$C/test/test_ile_distmarg_signature_231.py 10 0"
  "$C/test/test_ile_early_exit_order.py 5 0"
  "$C/test/test_ile_scalar_edge_cases.py 3 0"
  # -- hlmoft_IMRPv2_dict ignores garbage in its uninitialized mode buffers (#488).
  "$C/test/test_imrpv2_mode_buffer_init.py 6 0"
  # The JAX ILE driver's sim_inspiral export: the file the BasicIteration
  # terminal extrinsic stage opens.  Only the .dat sidecar was ever written, so
  # the stage ran and collected nothing -- a loss no build-time check can see.
  "$C/test/test_jax_ile_extrinsic_xml_export.py 35 0"
  "$C/test/test_jax_template_finalization.py 2 0"
  # -- EOS: the LALSimulation version-compatibility layer.  numpy/lal only; the reviewed
  # multibranch API is exercised through injected fakes, so this runs on a released build.
  # Its companion test_lalsim_eos_reviewed_integration.py needs a private reviewed LALSuite
  # and is rostered EXPENSIVE.
  "$C/test/test_lalsim_eos_compat.py 49 0"
  # -- approximant fallback sentinels in lalsimutils are distinct (issue #488): a shared code
  # routes a model missing from LALSuite down another model's hlmoft branch.
  "$C/test/test_lalsimutils_fallback_codes.py 2 0"
  "$C/test/test_lisa_ini_contract.py 1 0"
  # -- util_ManualOverlapGrid.py --srate on LALSuite path (#376). 5 tests.
  "$C/test/test_manual_overlap_grid_srate.py 5 0"
  "$C/test/test_matern_gp.py 4 0"
  "$C/test/test_mc_error.py 4 0"
  "$C/test/test_mcsamplerGPU_cdf_inverse_scalar_probe.py 11 0"
  # -- opt-in early-time multirate precompute (PR #436): two-rate vs one-segment and full-rate
  #    references, numpy backend vs CPU reference, xp templates vs lalsimulation, schedule and
  #    job-level refusals (ILE exits nonzero).  The cupy legs are test_multirate_cupy.py (roster: GPU).
  "$C/test/test_multirate_dsw_onesegment.py 4 0"
  "$C/test/test_multirate_ile_refusal.py 12 0"
  "$C/test/test_multirate_precompute.py 6 0"
  "$C/test/test_multirate_two_rate.py 6 0"
  "$C/test/test_multirate_xpy.py 35 0"
  # -- EOS: NuclearMatter-Backend sequence branches (twin stars).  Synthetic h5py files only;
  # the default primary-branch accessors must stay bitwise identical to the v1 contract.
  "$C/test/test_nmb_sequence_branches.py 16 0"
  # The Bilby-convention noise evidence: its normalization is checked against the
  # 4/T sum |d|^2/S formula through the real ComplexIP, so a factor of two regresses
  # loudly instead of shifting every reported log evidence by a plausible amount.
  "$C/test/test_noise_evidence.py 6 0"
  "$C/test/test_noloop_accumulator_shapes.py 9 0"
  "$C/test/test_osg_cache_rewrite.py 16 0"
  # Fixed-phase Phenom mode conventions: generic spins first, aligned boundaries.
  "$C/test/test_phenom_lframe_conventions.py 54 0"
  "$C/test/test_posterior_compression.py 41 0"
  # -- pseudo_pipe: CIP --n-eff overrides (internal, internal-last, lower bound)
  "$C/test/test_pseudo_pipe_cip_neff_overrides.py 10 0"
  "$C/test/test_pseudo_pipe_explode_jobs_last.py 4 0"
  "$C/test/test_pseudo_pipe_option_precedence.py 3 0"
  # -- pseudo_pipe: per-class disk requests reach their own job class
  "$C/test/test_pseudo_pipe_request_disk.py 2 0"
  "$C/test/test_raw_distance_contract.py 44 0"
  "$C/test/test_response_order.py 8 0"
  # -- coordinates: vectorized in-plane spin / ring coordinates agree with extract_param
  "$C/test/test_ring_coordinates.py 7 0"
  # -- rotate_hlm_static: TimeSeries, FrequencySeries and ndarray inputs agree with a direct
  # Wigner-D sum (FrequencySeries/ndarray inputs used to raise AttributeError).
  "$C/test/test_rotate_hlm_static_types.py 9 0"
  # -- detector-network sky coordinates: direction and inverse round trip
  "$C/test/test_sky_rotations.py 2 0"
  "$C/test/test_srate_resample_time_marginalization.py 12 0"
  # -- statutils all--inf chunk NaN collapse (#416). 8 tests.
  "$C/test/test_statutils_all_neginf.py 8 0"
  # -- std_and_conj_hlmoff's SphHarmTimeSeries branch must key its output by (l,m), the way
  # every caller indexes it.  A dict keyed the other way is still a populated dict: the
  # mode sum silently loses modes rather than raising.
  "$C/test/test_std_and_conj_hlmoff_sphharm.py 2 0"
  "$C/test/test_td_calmarg_guard.py 12 0"
  "$C/test/test_td_driver_normalization.py 12 0"
  "$C/test/test_td_factory.py 17 0"
  "$C/test/test_td_glitch.py 15 0"
  "$C/test/test_td_glitch_uprime_t.py 11 0"
  # skips: the PCG backend test and the six solver="gs" tests need tdanalysis (>= 1.1 for gs), which
  # this job does not install; ci.yml's time-domain likelihood step runs them with it installed.
  "$C/test/test_td_inner_product.py 11 7"
  "$C/test/test_td_rank_augmentation.py 8 0"
  "$C/test/test_td_segment.py 15 0"
  # skips: the six td-gs startup checks import td_gs_precompute (tdanalysis >= 1.1); ci.yml's
  # time-domain likelihood step runs them.
  "$C/test/test_td_upstream_guards.py 60 6"
  # -- promoted out of the roster: it was OPTDEP on prose ("unverified on a runner") and
  # .travis/test-roster-verify.py caught it collecting and passing COMPLETELY with nothing
  # missing.  (test_rimsky_integration.py was promoted alongside it and REVERTED: it
  # importorskips asimov, which CIT has and this job does not, so it collected 15 here and
  # 0 on the runner.  The per-file collection floor below caught that -- see the roster.)
  "$C/test/test_teobresums_compat.py 15 0"
  "$C/test/test_tracer_placement_gp.py 22 0"
  "$C/test/test_vectorized_lal_tools_split.py 7 0"
  # -- EOSPosterior distance-slice fits: vectorized coordinates.
  # skips: 1 needs a GPU; run it by hand on a GPU node.
  "$C/test/test_waveform_coordinates_xpy.py 6 1"
  "$C/test/test_waveform_sample_rejection.py 19 0"
  "$C/test/test_worker_partition.py 37 0"
  # skips: two approximants this LALSuite cannot generate from these arguments, and the strict xfail,
  # which JUnit counts as skipped.
  "$C/test/waveforms/test_uv_symmetry.py 6 3"
)

# A line can be dropped together with its file, or lost in a merge, and a sum over the remaining
# lines cannot see that.  .travis/test-ci-roster.py fails on a test file no job names; these two
# floors also catch the loss of the file itself, less surely as tests are added.  They were exact
# at 1dbc973d.  Leave them alone when adding tests, or every PR conflicts here again.  Lower them
# only when removing tests on purpose, and say why.
BACKSTOP_TESTS=2456
BACKSTOP_PASSED=2420

# Every number must be an INTEGER, and this is checked rather than assumed.  `[ 347 -lt FOO ]` does
# not fail the build: bash prints "integer expression expected", returns 2, and the `if` is
# simply FALSE -- so a malformed floor silently disables the check it looks like it performs.
# A leading zero is refused because $(( )) would read it as octal.
is_count() { case "$1" in ''|*[!0-9]*|0?*) return 1 ;; esac; }
for _v in "${BACKSTOP_TESTS}" "${BACKSTOP_PASSED}"; do
  is_count "${_v}" || { echo "test-core-units.sh: backstop '${_v}' is not a non-negative integer." >&2; exit 1; }
done

FILES=(); MIN_TESTS=(); ALLOWED_SKIPS=()
EXPECTED_TESTS=0
MAX_SKIPPED=0
manifest_rc=0
for entry in "${CORE_UNITS[@]}"; do
  read -r f t s extra <<< "$entry"
  if ! is_count "$t" || ! is_count "$s" || [ -n "$extra" ] || [ "$s" -ge "$t" ]; then
    echo "test-core-units.sh: malformed manifest line '$entry'." >&2
    echo "  Need '<path> <tests> <skips>' with integers and skips < tests, e.g. \"\$C/test/test_x.py 5 0\"." >&2
    manifest_rc=1
    continue
  fi
  # A manifest entry that stops existing is a SILENT no-op: the gate keeps passing while
  # covering less.  Same defence as test-slowrot.sh's DESELECT-still-resolves check.
  if [ ! -f "$f" ]; then
    echo "test-core-units.sh: manifest names $f, which does not exist." >&2
    echo "  Fix the manifest or restore the file; left as is it covers nothing." >&2
    manifest_rc=1
  fi
  FILES+=("$f"); MIN_TESTS+=("$t"); ALLOWED_SKIPS+=("$s")
  EXPECTED_TESTS=$(( EXPECTED_TESTS + t ))
  MAX_SKIPPED=$(( MAX_SKIPPED + s ))
done
[ "$manifest_rc" -eq 0 ] || exit 1
if ! printf '%s\n' "${FILES[@]}" | LC_ALL=C sort -c -u; then
  echo "test-core-units.sh: the manifest is not sorted by path, or names a file twice (first bad line above)." >&2
  exit 1
fi
echo "== manifest: ${#FILES[@]} files, ${EXPECTED_TESTS} tests, at most ${MAX_SKIPPED} skipped =="

# PER-FILE collection floors.  A file that collects nothing is the exit-5 trap arriving
# through the front door: inside a multi-file run pytest's exit 5 never appears at all, so it
# has to be checked per file.
echo "== joint collection with per-file floors =="
collection_counts="$(mktemp -t core-unit-counts-XXXXXX.tsv)"
if ! "${PYTHON_BIN}" .travis/core_unit_collection.py "$collection_counts" "${FILES[@]}"; then
  rm -f "$collection_counts"
  echo "test-core-units.sh: joint collection failed." >&2
  exit 1
fi
exec 3< "$collection_counts"
rm -f "$collection_counts"
floor_rc=0
collected_total=0
above=()
for i in "${!FILES[@]}"; do
  f="${FILES[$i]}"
  file_floor="${MIN_TESTS[$i]}"
  if ! IFS= read -r collection_row <&3; then
    echo "test-core-units.sh: missing collection row for $f." >&2
    exit 1
  fi
  collected_file=${collection_row%%$'\t'*}
  n=${collection_row#*$'\t'}
  if [ "$collected_file" != "$f" ] || [ "$collection_row" = "$collected_file" ]; then
    echo "test-core-units.sh: missing or reordered collection row for $f." >&2
    exit 1
  fi
  case "$n" in
    ''|*[!0-9]*) echo "test-core-units.sh: invalid collection count for $f." >&2; exit 1 ;;
  esac
  printf '  %-72s %3d\n' "$f" "$n"
  collected_total=$(( collected_total + n ))
  if [ "$n" -lt "$file_floor" ]; then
    echo "test-core-units.sh: $f collects $n tests; requires at least $file_floor." >&2
    echo "  Restore the required test cases; reduced collection can hide a missing gate.  If the" >&2
    echo "  tests were removed on purpose, lower the file's count in the same commit." >&2
    floor_rc=1
  elif [ "$n" -gt "$file_floor" ]; then
    above+=("$f collects $n, manifest says $file_floor")
  fi
done
if IFS= read -r extra_row <&3 || [ -n "$extra_row" ]; then
  echo "test-core-units.sh: unexpected trailing collection row." >&2
  exit 1
fi
exec 3<&-
[ "$floor_rc" -eq 0 ] || exit 1
# Reuse collection already performed above; no additional pytest process.
if [ "$collected_total" -lt "$BACKSTOP_TESTS" ]; then
  echo "test-core-units.sh: per-file collection totals ${collected_total}; requires ${BACKSTOP_TESTS}." >&2
  echo "  Every listed file met its own floor, so a manifest line is missing." >&2
  exit 1
fi

# RIFT_COREUNIT_WORKERS > 1 runs the same cases under pytest-xdist, one file per worker
# (--dist loadfile keeps module fixtures and module-local scratch files on one process).
# CI sets 4, the hosted runner's vCPU count: serial, the run took 737-1023 s there for the
# same 1161 cases, too close to the 20-minute cap.  Default stays serial so a CIT head node,
# with its 500-thread cap, is not handed extra interpreters.  junit counts are unchanged.
XDIST_ARGS=()
WORKERS="${RIFT_COREUNIT_WORKERS:-1}"
case "${WORKERS}" in
  ''|*[!0-9]*|0) echo "test-core-units.sh: RIFT_COREUNIT_WORKERS='${WORKERS}' is not a positive integer." >&2; exit 1 ;;
esac
if [ "${WORKERS}" -gt 1 ]; then
  "${PYTHON_BIN}" -c 'import xdist' \
    || { echo "test-core-units.sh: RIFT_COREUNIT_WORKERS=${WORKERS} needs pytest-xdist" >&2; exit 1; }
  XDIST_ARGS=(-n "${WORKERS}" --dist loadfile)
fi

junit="$(mktemp -t core-units-junit-XXXXXX.xml)"
echo "== running (workers: ${WORKERS}) =="
# ${XDIST_ARGS[@]+...} because under `set -u` Bash 3.2 -- still /bin/bash on macOS -- treats
# "${XDIST_ARGS[@]}" as an unbound variable when the array is empty, i.e. in the serial default.
"${PYTHON_BIN}" -m pytest -q -p no:cacheprovider --rootdir="$PWD" --durations=10 ${XDIST_ARGS[@]+"${XDIST_ARGS[@]}"} --junit-xml="${junit}" "${FILES[@]}"
rc=$?
if [ "$rc" -ne 0 ]; then
  echo "test-core-units.sh: pytest exited ${rc}" >&2
  [ "$rc" -eq 5 ] && echo "  Exit 5 is 'no tests ran'.  That is a FAILURE here, not a pass." >&2
  rm -f "${junit}"
  exit 1
fi

# Outcomes, not just exit status: a collection floor cannot see a test that collects, runs and
# asserts nothing.  Checked per file, so a test that stops skipping in one file cannot pay for a
# new skip in another.
manifest_rows=()
for i in "${!FILES[@]}"; do
  manifest_rows+=("${FILES[$i]}"$'\t'"${MIN_TESTS[$i]}"$'\t'"${ALLOWED_SKIPS[$i]}")
done
read -r TOT FAIL ERR SKIP CUPY_SEED_SKIP BAD_FILES < <("${PYTHON_BIN}" - "${junit}" "${manifest_rows[@]}" <<'PY'
import sys, xml.etree.ElementTree as ET
r = ET.parse(sys.argv[1]).getroot()
s = r if r.tag == 'testsuite' else r.find('testsuite')
g = lambda k: int(s.get(k, 0))
# Grant only the named NumPy-seeding skip, based on the actual JUnit record.
SEED_MODULE = 'test_eos_posterior_tempering_kwarg'
seed_skips = [case.find('skipped') for case in s.findall('testcase')
              if case.get('classname', '').rsplit('.', 1)[-1] == SEED_MODULE
              and case.get('name') == 'test_the_argparse_spelling_is_inert_at_the_sampler']
known_seed_skip = sum(skip is not None and skip.get('type') == 'pytest.skip'
                      and skip.get('message') ==
                      'cupy importable: run is not bit-reproducible under numpy seeding'
                      for skip in seed_skips)
if known_seed_skip > 1:
    raise ValueError('duplicate CuPy-dependent seeding skip')
# Charge each test case to its manifest file.  Its classname is the file's dotted path from
# --rootdir, plus the class if there is one.
rows = [row.split('\t') for row in sys.argv[2:]]
module = {f[:-len('.py')].replace('/', '.'): f for f, _, _ in rows}
ran = {f: 0 for f, _, _ in rows}
passed, skipped = dict(ran), dict(ran)
bad = 0
def complain(text):
    global bad
    bad += 1
    print('test-core-units.sh: ' + text, file=sys.stderr)
for case in s.findall('testcase'):
    name = case.get('classname', '')
    while name and name not in module:
        name = name.rpartition('.')[0]
    if not name:
        complain('JUnit case %s::%s belongs to no manifest file.' % (case.get('classname'), case.get('name')))
        continue
    f = module[name]
    ran[f] += 1
    skips = len(case.findall('skipped'))
    skipped[f] += skips
    passed[f] += not skips and case.find('failure') is None and case.find('error') is None
for f, tests, skips in rows:
    allowed = int(skips) + (known_seed_skip if f.endswith('/' + SEED_MODULE + '.py') else 0)
    if ran[f] < int(tests):
        complain('%s reported %d test cases, expected at least %s.' % (f, ran[f], tests))
    if skipped[f] > allowed:
        complain('%s: %d SKIPPED, at most %d allowed.' % (f, skipped[f], allowed))
    if passed[f] < int(tests) - allowed:
        complain('%s: only %d PASSED, expected at least %d.' % (f, passed[f], int(tests) - allowed))
print(g('tests'), g('failures'), g('errors'), g('skipped'), known_seed_skip, bad)
PY
)
rm -f "${junit}"
# CuPy can be importable without a GPU; do not probe hardware to infer this skip.
if [ "${CUPY_SEED_SKIP}" -eq 1 ]; then
  MAX_SKIPPED=$(( MAX_SKIPPED + 1 ))
  BACKSTOP_PASSED=$(( BACKSTOP_PASSED - 1 ))
fi
PASSED=$(( TOT - FAIL - ERR - SKIP ))
echo "== outcomes: ${TOT} total, ${PASSED} passed, ${SKIP} skipped, ${FAIL} failed, ${ERR} errored =="

out_rc=0
# A string comparison, so that an accounting script that died (empty output) is a failure too.
if [ "${BAD_FILES}" != 0 ]; then
  echo "test-core-units.sh: per-file outcome check failed (${BAD_FILES:-no result})." >&2
  echo "  A pytest.skip can absorb a lost gate without failing anything.  If a new skip is" >&2
  echo "  legitimate, raise that file's skip count and say above its line which test and why." >&2
  out_rc=1
fi
if [ "${TOT}" -lt "${EXPECTED_TESTS}" ]; then
  echo "test-core-units.sh: reported ${TOT} JUnit outcomes, expected at least ${EXPECTED_TESTS}." >&2
  out_rc=1
fi
if [ "${PASSED}" -lt "${BACKSTOP_PASSED}" ]; then
  echo "test-core-units.sh: only ${PASSED} PASSED, expected at least ${BACKSTOP_PASSED}." >&2
  out_rc=1
fi
if [ "${SKIP}" -gt "${MAX_SKIPPED}" ]; then
  echo "test-core-units.sh: ${SKIP} SKIPPED, at most ${MAX_SKIPPED} expected." >&2
  out_rc=1
fi
[ "$out_rc" -eq 0 ] || exit 1

# A count left behind passes while covering less: say so while someone is looking.
if [ "${#above[@]}" -gt 0 ]; then
  echo "NOTE: these files collect more than the manifest says.  Unless a GPU adds the cases, raise the count:"
  printf '  %s\n' "${above[@]}"
fi

echo "core unit gate: PASS"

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

FILES=(
  "$C/test/test_posterior_compression.py"
  "$C/test/test_raw_distance_contract.py"
  # Experimental TD operators; only the public PCG backend test is optional.
  "$C/test/test_td_calmarg_guard.py"
  "$C/test/test_td_factory.py"
  "$C/test/test_td_driver_normalization.py"
  "$C/test/test_td_glitch.py"
  "$C/test/test_td_glitch_uprime_t.py"
  "$C/test/test_td_inner_product.py"
  "$C/test/test_td_rank_augmentation.py"
  "$C/test/test_td_segment.py"
  "$C/test/test_td_upstream_guards.py"
  # -- calibration marginalization (module-level suites the calmarg gate never picked up)
  "$C/RIFT/calmarg/test_cal_mc_error.py"
  "$C/RIFT/calmarg/test_seed_fallback.py"
  "$C/test/test_calmarg_calibration.py"
  "$C/test/test_calmarg_rift_source.py"
  # -- likelihood dispatch
  "$C/RIFT/likelihood/test_td_dispatch_epoch.py"
  "$C/RIFT/likelihood/test_precompute_crossterm_batching.py"
  "$C/test/test_jax_template_finalization.py"
  # The JAX ILE driver's sim_inspiral export: the file the BasicIteration
  # terminal extrinsic stage opens.  Only the .dat sidecar was ever written, so
  # the stage ran and collected nothing -- a loss no build-time check can see.
  "$C/test/test_jax_ile_extrinsic_xml_export.py"
  "$C/test/test_response_order.py"
  "$C/test/test_ile_scalar_edge_cases.py"
  "$C/test/test_mcsamplerGPU_cdf_inverse_scalar_probe.py"
  "$C/test/test_srate_resample_time_marginalization.py"
  "$C/test/test_vectorized_lal_tools_split.py"
  "$C/test/test_noloop_accumulator_shapes.py"
  # -- detector-network sky coordinates: direction and inverse round trip
  "$C/test/test_sky_rotations.py"
  # -- pseudo_pipe: per-class disk requests reach their own job class
  "$C/test/test_pseudo_pipe_request_disk.py"
  # -- pseudo_pipe: CIP --n-eff overrides (internal, internal-last, lower bound)
  "$C/test/test_pseudo_pipe_cip_neff_overrides.py"
  "$C/test/test_pseudo_pipe_explode_jobs_last.py"
  "$C/test/test_cip_n_eff_last_reaches_workers.py"
  "$C/test/test_auxiliary_grid_transfers.py"
  # The Bilby-convention noise evidence: its normalization is checked against the
  # 4/T sum |d|^2/S formula through the real ComplexIP, so a factor of two regresses
  # loudly instead of shifting every reported log evidence by a plausible amount.
  "$C/test/test_noise_evidence.py"
  # -- integrators: seeding, allocation, weight derivation
  "$C/test/integrators/test_ladder_climber.py"
  "$C/test/integrators/test_seed_climb_composite.py"
  "$C/test/integrators/test_seed_climb_cli.py"
  "$C/test/integrators/test_convergence_sample_order.py"
  "$C/test/integrators/test_extrinsic_phase_group_uniform.py"
  "$C/test/integrators/test_gmm_adaptive.py"
  "$C/test/integrators/test_gmm_sample_row_independence.py"
  "$C/test/integrators/test_gmm_update_no_aliasing.py"
  "$C/test/integrators/test_integrate_log_neff_negative_lnZ.py"
  "$C/test/integrators/test_gmm_sample_matches_score.py"
  "$C/test/integrators/test_gmm_score_deterministic.py"
  "$C/test/integrators/test_mcsamplerGPU_default_adapt.py"
  "$C/test/integrators/test_portfolio_gmm_member_trains.py"
  "$C/test/integrators/test_portfolio_restrict_and_warm.py"
  "$C/test/integrators/test_av_selfish_state.py"
  # Wraps the five integrator studies as subprocesses (29 s).  They collect nothing
  # themselves -- pytest exits 5 on each -- so this is how their gates reach CI at all.
  "$C/test/integrators/test_integrator_studies.py"
  "$C/test/integrators/test_replica_pooling.py"
  "$C/test/integrators/test_rvs_weight_derivation.py"
  # -- intrinsic interpolators and AV stopping (PR #382)
  "$C/test/interpolators/test_av_stopping_metric.py"
  "$C/test/interpolators/test_cached_matern_gp.py"
  "$C/test/test_av_host_backend.py"
  "$C/test/test_av_kish_loop.py"
  "$C/test/test_av_retained_density.py"
  "$C/test/test_av_coverage_diagnostic.py"
  "$C/test/test_matern_gp.py"
  "$C/test/interpolators/test_periodic_gp.py"
  "$C/test/integrators/test_seeding_public_paths.py"
  "$C/test/integrators/test_seeding_reproducibility.py"
  "$C/test/test_mc_error.py"
  # -- CIP / evidence / distance export
  "$C/test/test_cip_evidence_consolidation.py"
  "$C/test/test_cip_pipeline.py"
  "$C/test/test_eos_posterior_tempering_kwarg.py"
  "$C/test/test_distance_grid.py"
  "$C/test/test_distance_grid_degenerate_bins.py"
  "$C/test/test_dgrid_retained_set.py"
  "$C/test/test_distance_tail.py"
  "$C/test/test_dslice_device_native.py"
  "$C/test/test_dslice_walkout.py"
  "$C/test/test_dslice_warm.py"
  "$C/test/test_dslice_refine.py"
  "$C/test/test_dslice_bounds.py"
  # -- hyperpipe (paper4 area; the hydra leg is rostered OPTDEP, not here)
  "$C/test/hyperpipe/tests/test_config.py"
  "$C/test/hyperpipe/tests/test_coords.py"
  "$C/test/hyperpipe/tests/test_drivers.py"
  "$C/test/hyperpipe/tests/test_marg_list.py"
  # CONSTRAINT (pytest 9, measured 2026-09-07): every file from a conftest-bearing
  # directory must be listed CONTIGUOUSLY.  Under pytest 9's collection model a
  # directory revisited non-contiguously in the arg list loses its conftest for the
  # second block -- on the runner (pytest 9.1.1) test_marg_contract.py's 21 tests all
  # errored "fixture 'hp_modules' not found" while its four siblings, listed before
  # the revisit, passed.  CIT's pytest 8.3.5 does not reproduce it; the runner is the
  # instrument.  Minimal repro: [tests/test_config.py, test/test_hyperpipeline_io.py,
  # tests/test_marg_contract.py] fails; any contiguous order passes.
  "$C/test/hyperpipe/tests/test_cit_execution_runner.py"
  "$C/test/hyperpipe/tests/test_marg_contract.py"
  "$C/test/hyperpipe/tests/test_marg_transfer_policy.py"
  "$C/test/hyperpipe/tests/test_posterior_transport.py"
  "$C/test/hyperpipe/tests/test_osg_truncated_frames_helper.py"
  "$C/test/hyperpipe/tests/test_terminal_contract.py"
  "$C/test/hyperpipe/tests/test_worker_argument_staging.py"
  # pseudo_pipe --internal-ile-supplementary-waveform-transform-* (PR #518): real Hyperpipe
  # builds (empty cache, no network): flags, NoLoop, OSG staging, the lambda loop closed through
  # CIP/PUFF (DAG args), posterior-stage and treatment refusals.  ~35 s.
  "$C/test/hyperpipe/tests/test_waveform_transform_pseudo_build.py"
  "$C/test/test_hyperpipeline_io.py"
  # -- ledger runs (RIFT/ledger, bin/rift-run): the controller driven end to end with a
  # known-answer engine and a stand-in ILE on the real AV sampler; no likelihood.  Three files so
  # that --dist loadfile puts them on three workers: as one file they took 486 s on a laptop and
  # set this job's wall time.  They share test/ledger/conftest.py: keep them contiguous.
  "$C/test/ledger/test_ledger_run.py"
  "$C/test/ledger/test_ledger_spool.py"
  "$C/test/ledger/test_ledger_ospool.py"
  "$C/test/ledger/test_ledger_osg_extr_tides.py"
  "$C/test/ledger/test_ledger_tidal_block.py"
  "$C/test/ledger/test_ledger_eccentric.py"
  "$C/test/ledger/test_ledger_spin_priors.py"
  # -- resident engine (RIFT/ledger/resident.py, RIFT/ledger/backends): the persistent worker with the
  # stand-in backend, and the sky proposal in NumPy.  No GPU, no jax, no cupy.
  "$C/test/ledger/test_resident_engine.py"
  "$C/test/ledger/test_sky_proposal_and_backends.py"
  # -- heterodyned row precompute (RIFT/ledger/backends/hetero_precompute.py) against RIFT's own
  # worker on an 8 s synthetic signal held in memory.  CPU, no frames.  14 s on SPORC.
  "$C/test/ledger/test_hetero_precompute.py"
  # -- the lean row precompute against RIFT's own worker on real LAL modes, and the fused integrator's
  # kernel source built for the host.  CPU, no frames; one fused test needs a GPU and skips.
  "$C/test/ledger/test_lean_precompute.py"
  "$C/test/ledger/test_fused_row.py"
  # -- the same for precessing IMRPhenomXPHM (hetero_modes_precompute.py), and the per-version
  # reference it uses.  CPU, no frames.  23 s on SPORC.
  "$C/test/ledger/test_hetero_modes_precompute.py"
  # -- hyperpipe pseudo-pipe builder (PR 181).  Every file below was run individually under a
  # runner-like import environment on CIT (IGWN conda python with htcondor/asimov/pesummary
  # blocked via a sys.meta_path finder, glue present -- pip lalsuite's closure carries
  # lscsoft-glue) before being added, and the counts matched the unblocked CIT run file for
  # file.  test_pesummary_publishes_both.py is deliberately NOT here: its module-level
  # importorskip collects ZERO without pesummary, which the per-file floor below would read
  # as a dead file -- it is rostered OPTDEP and covered by the hyperpipe gate sweep on CIT.
  "$C/test/test_cip_format_decision.py"
  "$C/test/test_container_exe_paths.py"
  "$C/test/test_convergence_exit_codes.py"
  "$C/test/test_eos_posterior_header.py"
  "$C/test/test_external_grid_fetch.py"
  "$C/test/test_extrinsic_stage_shared.py"
  "$C/test/test_grid_loader_parity.py"
  "$C/test/test_hypercombine_formats.py"
  "$C/test/test_hyperpipeline_grid_metadata.py"
  "$C/test/test_ile_early_exit_order.py"
  "$C/test/test_osg_cache_rewrite.py"
  "$C/test/test_pseudo_pipe_option_precedence.py"
  "$C/test/test_worker_partition.py"
  "$C/test/test_alternate_iteration_format_guard.py"
  # -- coordinate plugin through the hyperpipe post and puff stages; puffball ranges; CEP
  # get_bounds.  ~13 tests, about ten driver subprocesses.
  "$C/test/test_hyperpipe_coordinate_passing.py"
  # -- coordinate-plugin API adapter: rift vs inplace (PR #434 shape) classification, the
  # inplace wrapper, and the rotation demo through CEP and PUFF.  66 tests, about thirty subprocesses.
  "$C/test/test_coordinate_plugin_api_adapter.py"
  # -- promoted out of the roster after roster-verify-check caught its reason being false ON
  # THE RUNNER: it was OPTDEP needs:glue,htcondor, and with htcondor absent there it still
  # collected 15 and passed 15.  Confirmed locally with BOTH blocked via a sys.meta_path
  # finder: 15/15.  Its `import htcondor` / `from glue import pipeline` are capability
  # probes inside the tests, not requirements.  CIT has both, which is exactly why CIT could
  # not see this and a runner could.
  "$C/test/backends/test_backends_lowlevel.py"
  # -- promoted out of the roster: it was OPTDEP on prose ("unverified on a runner") and
  # .travis/test-roster-verify.py caught it collecting and passing COMPLETELY with nothing
  # missing.  (test_rimsky_integration.py was promoted alongside it and REVERTED: it
  # importorskips asimov, which CIT has and this job does not, so it collected 15 here and
  # 0 on the runner.  The per-file collection floor below caught that -- see the roster.)
  "$C/test/test_teobresums_compat.py"
  # -- ILE consolidation precision.  Both DAG builders and BOTH cleaner passes,
  # in the legacy and hyperpipeline formats; 7 tests, 9 s, subprocesses only.
  "$C/test/test_cleanile_intrinsic_precision.py"
  # -- DAG postprocessing must resolve its sibling helpers without relying on the
  # submit host's PATH, and must fail closed on helper or empty-output failures.
  # 13 tests, subprocesses only.
  "$C/test/test_dag_postprocess_fail_closed.py"
  # -- EOS: --sampler-method portfolio in util_ConstructEOSPosterior.py, which failed on EVERY
  # invocation -- sampler.setup() was never called, so portfolio_breakpoints stayed None and the
  # first draw() raised; without --internal-use-lnL it stopped even earlier, in integrate().
  # 12 tests, ELEVEN DRIVER SUBPROCESSES -- size it by that, not by seconds: wall time on a
  # shared head node is contention-dominated (the 11-test form measured 134 s on ldas-grid at
  # load 246; its 6-test predecessor measured 35 s at load 8-21).  Same basis as
  # test_cleanile_intrinsic_precision.py above.  A static "is setup() called" check would not
  # do -- see the module docstring for the guard placement that passes one and still skips.
  "$C/test/test_eos_portfolio_sampler.py"
  # -- CIP: the portfolio member list handed to mcsamplerPortfolio.  An unrecognized
  # --sampler-portfolio name following a recognized one used to re-append the SAME sampler
  # object, which crashed the run in sample_from_bins; and --sampler-portfolio-args was passed
  # under a misspelt keyword and silently dropped -- delivering it correctly makes a
  # malformed entry fatal, so the non-dict guard is part of that fix.  4 tests, ~22 s.
  "$C/test/test_cip_portfolio_members.py"
  # -- CIP --eos-affine-parameter central: dM-per-branch prior over twin-star branches, with
  # fake EOS objects and CIP driver subprocesses (each timeout <= 600 s, below this job cap).
  "$C/test/test_eos_affine_central.py"
  "$C/test/test_eos_multibranch_grid.py"
  "$C/test/test_eos_branch_surface_rejection.py"
  # -- the lnL fill for query rows the coordinate conversion cannot map.  fit_rf and fit_xg
  # fill nonfinite / |x|>1e37 rows with lnL_default_large_negative, and a sign error made that
  # fill +500 instead of -500, so any unmappable row the sampler gave prior weight to took the
  # whole posterior.  Nothing raises on that: the run completes and reports a plausible-looking
  # posterior over a region the converter failed on.  2 tests, one EOS driver subprocess (a
  # plugin that returns NaN above xx=0.9) and one CIP driver subprocess
  # (--downselect-enforce-kerr, which sends Kerr-violating rows to -inf).  Both subprocess
  # timeouts are 900 s, below this job's cap, per the note in ci.yml.
  "$C/test/test_fit_nonfinite_floor.py"
  # -- EOS: the LALSimulation version-compatibility layer.  numpy/lal only; the reviewed
  # multibranch API is exercised through injected fakes, so this runs on a released build.
  # Its companion test_lalsim_eos_reviewed_integration.py needs a private reviewed LALSuite
  # and is rostered EXPENSIVE.
  "$C/test/test_lalsim_eos_compat.py"
  # -- EOS: NuclearMatter-Backend sequence branches (twin stars).  Synthetic h5py files only;
  # the default primary-branch accessors must stay bitwise identical to the v1 contract.
  "$C/test/test_nmb_sequence_branches.py"
  "$C/test/test_waveform_sample_rejection.py"
  # -- packaging / config contracts / waveform conventions
  "$C/test/test_advanced_parameter_ports.py"
  "$C/test/test_container_manifest.py"
  "$C/test/test_lisa_ini_contract.py"
  "$C/test/test_tracer_placement_gp.py"
  "$C/test/waveforms/test_uv_symmetry.py"
  # -- std_and_conj_hlmoff's SphHarmTimeSeries branch must key its output by (l,m), the way
  # every caller indexes it.  A dict keyed the other way is still a populated dict: the
  # mode sum silently loses modes rather than raising.
  "$C/test/test_std_and_conj_hlmoff_sphharm.py"
  # -- rotate_hlm_static: TimeSeries, FrequencySeries and ndarray inputs agree with a direct
  # Wigner-D sum (FrequencySeries/ndarray inputs used to raise AttributeError).
  "$C/test/test_rotate_hlm_static_types.py"
  # -- hlmoft ChooseFDModes end taper is capped in duration: long buffers keep the merger,
  # buffers <= 100 s are bit-identical to the uncapped 1% rule.
  "$C/test/test_fd_end_taper_cap.py"
  # -- hlmoft ChooseFDModes epoch follows the integer centering roll (issue #559).
  "$C/test/test_fd_roll_epoch.py"
  # -- FD modes keep f=0 centred when the sample count is not a power of two (hlmoft and LISA):
  # ln L of a zero-noise LAL signal is rho^2/2 at 3 s as at 4 s.
  "$C/test/test_fd_mode_grid_crop.py"
  # -- approximant fallback sentinels in lalsimutils are distinct (issue #488): a shared code
  # routes a model missing from LALSuite down another model's hlmoft branch.
  "$C/test/test_lalsimutils_fallback_codes.py"
  # Fixed-phase Phenom mode conventions: generic spins first, aligned boundaries.
  "$C/test/test_phenom_lframe_conventions.py"
  # -- complex_hoff FD branch: two-sided packing matches DataFourier and writes every bin.
  "$C/test/test_complex_hoff_fd_packing.py"
  # -- hlmoft_IMRPv2_dict ignores garbage in its uninitialized mode buffers (#488).
  "$C/test/test_imrpv2_mode_buffer_init.py"
  "$C/test/test_efpe_buffer_init.py"
  # Native SEOB mode conditioning: linear shared-grid filtering, canonical
  # trimming before mode selection, zero modes, and explicit reference state.
  # Does not require the optional pySEOBNR waveform backend.
  "$C/test/test_gwsignal_seob_conditioning.py"
  "$C/test/test_complex_overlap_interpolate_max.py"
  # -- coordinates: vectorized in-plane spin / ring coordinates agree with extract_param
  "$C/test/test_ring_coordinates.py"
  # -- coordinates: source_redshift gives detector-frame values, vectorized vs extract_param
  "$C/test/test_convert_coordinates_source_redshift.py"
  # -- coordinates: assign_param gives the same spin for any order within one spin system
  "$C/test/test_assign_param_spin_order.py"
  # -- EOSPosterior distance-slice fits: vectorized coordinates and the dslice-amp model
  #    (numpy legs; the cupy legs skip here and run by hand on a GPU node)
  "$C/test/test_convert_waveform_coordinates_vectorized.py"
  "$C/test/test_waveform_coordinates_xpy.py"
  "$C/test/interpolators/test_dslice_amplitude_model.py"
  "$C/test/interpolators/test_dslice_rf_tails.py"
  # -- EOSPosterior gp-matern driver, cupy Matern fit
  #    (numpy legs; cupy legs skip).  test_eos_gp_matern.py runs the driver end to end: ~100 s on CIT.
  "$C/test/interpolators/test_cupy_matern_fit.py"
  "$C/test/test_eos_gp_matern.py"
  # -- --rf-seed regrows the same forest (driver run three times, ~30 s on CIT)
  "$C/test/test_eos_rf_seed.py"
  # -- reported evidence restores the lnL shift (explicit and automatic), known answer
  "$C/test/test_eos_evidence_lnL_shift.py"
  # -- coordinates: per-row fallbacks convert each row independently of the others
  "$C/test/test_convert_coordinates_row_independence.py"
  # -- opt-in early-time multirate precompute (PR #436): two-rate vs one-segment and full-rate
  #    references, numpy backend vs CPU reference, xp templates vs lalsimulation, schedule and
  #    job-level refusals (ILE exits nonzero).  The cupy legs are test_multirate_cupy.py (roster: GPU).
  "$C/test/test_multirate_dsw_onesegment.py"
  "$C/test/test_multirate_two_rate.py"
  "$C/test/test_multirate_precompute.py"
  "$C/test/test_multirate_xpy.py"
  "$C/test/test_multirate_ile_refusal.py"
  # -- extra-parameter waveform-transform seam (--supplementary-waveform-transform-*): F=1 bitwise
  #    U/V/Q, constant-A scaling, pure-delay Q shift vs the evaluate_fvals sign, numpy time-domain
  #    reference, IMRPhenomX(P)HM banks vs a time-domain reference, loader, ILE refusals, and
  #    zero-data ILE runs (four REDLINE flags): identity, lens_amp vs scaled distance prior,
  #    non-finite lambda and plugin exceptions abort.
  "$C/test/test_hlm_transform.py"
  # Injected lensed signal (constant-amplitude and point-lens demos, H1+L1, zero noise) recovered
  #    through the seam by ILE (four REDLINE flags): argmax, analytic lnL(A) shape, rho^2/2.  ~30 s.
  "$C/test/test_hlm_transform_injection.py"
  # -- named extra grid columns (lambda) through CIP and util_ParameterPuffball.py: lambda
  #    recovery, pin/ignore, refusals, byte identity of ignore vs drop and Hyperpipe vs legacy,
  #    quadpuff carry, puff range and row-coherent pass-through.  12 tests, ~14 driver
  #    subprocesses, ~30 s locally.
  "$C/test/test_cip_extra_grid_columns.py"
  # -- helper_LDG_Events.py no-SNR quadratic/polynomial/early-stage lnL_start/lnL_end (#520). 5 tests.
  "$C/test/test_helper_quadratic_no_snr.py"
  # -- util_ManualOverlapGrid.py --srate on LALSuite path (#376). 5 tests.
  "$C/test/test_manual_overlap_grid_srate.py"
  # -- statutils all--inf chunk NaN collapse (#416). 8 tests.
  "$C/test/test_statutils_all_neginf.py"
  # -- DiscreteFactoredLogLikelihoodViaArrayVector network maxlnL & post-loop Simpson (#236). 5 tests.
  "$C/test/test_arrayvector_network_maxlnl.py"
  # -- ILE --distance-marginalization path guard, signature check, all-skipped exit 1 (#231). 10 tests.
  "$C/test/test_ile_distmarg_signature_231.py"
)

# A manifest entry that stops existing is a SILENT no-op: the gate keeps passing while
# covering less.  Same defence as test-slowrot.sh's DESELECT-still-resolves check.
missing=0
for f in "${FILES[@]}"; do
  [ -f "$f" ] || { echo "test-core-units.sh: manifest names $f, which does not exist." >&2; missing=1; }
done
[ "$missing" -eq 0 ] || { echo "  Fix the manifest or restore the file; left as is it covers nothing." >&2; exit 1; }

# Pinned TOTAL floor, so a renamed file or a dropped test_* entry point goes red rather than
# green-on-fewer-tests.  MEASURED 2026-09-03 on CIT with the IGWN conda python (3.11, numpy
# 1.26.4, scipy 1.14.1, lal 7.7.0), whole manifest in one run: 319 collected,
# 307 passed, 12 skipped (11 pytest.skip + 1 xfail).
#
# HISTORICAL COST: 363 s total on CIT for the 347-test manifest; pytest took ~145 s.
# The remaining cost included one collection interpreter per manifest entry, each importing
# RIFT (lal, numpy, numba). The current joint collector shares those imports while retaining
# per-file floors and the exit-5 defence. Its timing must be measured in CI; the existing
# 20-minute budget is unchanged.
#
# History. Both branches of a merge have moved these numbers twice; arithmetic alone cannot
# combine them. The gate measures per-file collection counts before the combined run, so the
# merged floor is RE-MEASURED, never added up:
#   278/266  original manifest
#   296/284  + test_replica_pooling.py, test_marg_list.py (rostered BROKEN until fixed)
#   299/287  + test_vectorized_lal_tools_split.py (from rift_O4d, then 3 -> 7 tests: its
#            original comparison pitted the combined wrapper against the composition of its own
#            two halves, which after the split IS the wrapper, so it could not fail.  Rewritten
#            against a FROZEN copy of the pre-split bodies, parametrized per detector -- #256)
#   307/295  + test_noloop_accumulator_shapes.py (from rift_O4d, then 8 -> 9 tests: the added
#            one asserts the synthetic inputs actually exercise the data term, after the first
#            version put the Q window entirely outside the buffer and left kappa_sq identically
#            zero -- an assertion that held for the wrong reason)
#   312/300  rift_O4d #258, a pure FLOOR correction: the growth above had already landed in the
#            files while the floors still said 299/287, so 312 collected was clearing a 307
#            floor -- the silent under-coverage this gate exists to prevent, appearing in the
#            gate's own bookkeeping.  Worth noting how the two branches differed here: #258
#            reconstructed 312 by arithmetic (299 + 4 + 9) and this branch measured 347 with
#            those same files already grown, because it never adds.  Merging changed this
#            manifest's numbers by ZERO.
#   +        + test_teobresums_compat.py (OPTDEP on prose until test-roster-verify.py caught it
#            passing completely with nothing missing; its companion test_rimsky_integration.py
#            was promoted alongside and REVERTED -- see the note by the manifest entry)
#   +        + test_integrator_studies.py, wrapping the five integrator studies that collect
#            nothing themselves (+43 s, with --as-test)
#   +        + test_backends_lowlevel.py (OPTDEP needs:glue,htcondor until roster-verify-check
#            found it passing 15/15 on a runner with htcondor absent)
#   358/346  + test_mcsamplerGPU_cdf_inverse_scalar_probe.py (11 tests: mcsamplerGPU.cdf_inverse
#            fed odeint's float probe to len(x) pdfs; the t_ref wiring in all three ILE drivers)
#   378/366  + test_response_order.py (8 tests: SNR tightening, Halton independence,
#            compound-axis semantics, reference resolution/tail charging, and bank preflight)
#   414/402  + test_lalsim_eos_compat.py (27 tests: the LALSimulation EOS version-compatibility
#            layer -- released one-argument family API vs the reviewed multibranch API through
#            injected fakes, branch selection and its mass bounds, and the CIP fixed-EOS support
#            mask).  MEASURED on CIT (ldas-grid) 2026-09-14, IGWN conda python 3.11 / numpy
#            1.26.4 / lal 7.7.0: per-file 414 over 41 files, 12 skipped, 0 failed.  That run's
#            junit reported 417/405 because pytest-subtests was present in it; per the rule
#            below the floors stay pinned to the PLUGIN-FREE per-file count, 414/402.
#   387/375  + test_cleanile_intrinsic_precision.py (7 tests: --clean-ile-intrinsic-digits
#            through the legacy join/unify, through the hyperpipeline cleaner pair, and
#            through the multi-approximant builder's three cleaner passes).  MEASURED on CIT
#            2026-09-14, IGWN conda python 3.11 / numpy 1.26.4 / lal 7.7.0: per-file 387 over
#            40 files, junit 390 / 12 skipped / 378 passed.  390 and 378 are the counts WITH
#            pytest-subtests, which that environment happens to have; the floors below stay
#            pinned to the plugin-free 387/375 for the reason given above.
#   420/408  + test_noise_evidence.py (6 tests: the Bilby fixed-PSD noise evidence -- network
#            sum and sign against stubs, plus the real lalsimutils.ComplexIP against the
#            4/T sum |d|^2/S formula written out by hand, which is the only check that can
#            see a factor of two).  MEASURED on CIT (citlogin6) 2026-09-14, IGWN conda
#            python 3.11 / lal 7.7.0: per-file 420 over 42 files, junit 423 / 12 skipped /
#            411 passed -- 423 and 411 are the pytest-subtests counts, floors stay plugin-free.
#   497/485  + test_distance_grid_degenerate_bins.py and test_dgrid_retained_set.py (the
#            .dgrid retained-set work: degenerate bins, the reserve every fair-drawing
#            integrator now keeps, and the export decision itself), and 4 tests added to
#            test_distance_grid.py's neighbours.  MEASURED on CIT (ldas-grid) 2026-09-14,
#            IGWN conda python 3.11 / numpy 1.26.4: junit 500 / 12 skipped / 488 passed,
#            of which 3 are subtests -- so the plugin-free floors are 497/485.  Set to the
#            plugin-free pair, per the rule below; a first attempt used the junit numbers
#            and would have pinned this gate to an environment that happens to carry
#            pytest-subtests.
#
#   438/426  + test_jax_ile_extrinsic_xml_export.py (18 tests: the JAX ILE driver's
#            sim_inspiral export -- the filename convert_extr opens, row count and column
#            round trip against the .dat sidecar, every --mode theta layout plus an explicit
#            refusal for one with no mapping, and the p/ps columns the resampler divides by).
#            MEASURED on CIT (ldas-grid, cupy import FAILS there so this is the numpy
#            backend) 2026-09-14, IGWN conda python 3.11 / numpy 1.26.4 / lal 7.7.0:
#            per-file 438 over 43 files, junit 441 / 12 skipped / 429 passed.  441 and 429
#            carry 3 subtest entries; the floors stay pinned to the plugin-free 438/426.
#
#   455/443  test_jax_ile_extrinsic_xml_export.py grew from 18 tests to 35, for the
#            adversarial review of that export: the prior columns both resamplers divide
#            by (the AV weighted-cloud pair and the fair-drawn cancellation), per-file
#            sample_n row numbering, the loud XML skip that keeps the .dat, and the 5-D
#            --phase-marginalization layout a surviving mutant exposed.  No file added.
#            MEASURED on CIT (ldas-grid; `import cupy` FAILS there, so this is the numpy
#            backend) 2026-09-15, IGWN conda python 3.11 / lal 7.7.1: per-file 455 over
#            43 files, junit 458 collected / 446 passed / 12 skipped / 0 failed.  458 and
#            446 carry 3 subtest entries; the floors stay pinned to the plugin-free
#            455/443.  The gate PASSED at the old 438/426 floor, which is the
#            under-coverage this roster exists to catch, not a reason to leave it.#
#   MERGED   rift_O4d (the .dgrid retained-set floors above) into the JAX-ILE
#            sim_inspiral export branch.  Each side raised this floor over a file set the
#            other had changed, so neither number nor their sum describes the merged tree.
#            RE-MEASURED on the merged tree, per the rule this roster already states.
#            MEASURED on CIT (ldas-grid; `import cupy` FAILS there, so this is the numpy
#            backend) 2026-09-15, IGWN conda python 3.11 / lal 7.7.1: per-file 543 over
#            46 files, junit 546 collected / 534 passed / 12 skipped / 0 failed.  546 and
#            534 carry 3 subtest entries, so the floors are the plugin-free 543/531.
#            Note 543 is 29 ABOVE 497+17, the two raises added together: the base added
#            test files beyond the two named above, so summing would have pinned this gate
#            29 tests below its real coverage while still passing.
#
#   557/544  test_eos_posterior_tempering_kwarg.py added (14 tests: the EOS driver must send
#            the sampler tempering_exp, not the argparse spelling adapt_weight_exponent).
#            MEASURED on CIT (ldas-grid; `import cupy` FAILS there, so this is the numpy
#            backend) 2026-09-15, IGWN conda python 3.11 / lal 7.7.0, with
#            RIFT_COREUNIT_PYTHON pointed at the IGWN interpreter: per-file 557 over 47
#            files, junit 560 collected / 547 passed / 13 skipped / 0 failed.  560 and 547
#            carry 3 subtest entries, so the floors are the plugin-free 557/544.
#            (A first run under the default `python` reported numpy 1.14.3 and 33 files
#            collecting 0 tests.  That measures the interpreter, not the tree; set
#            RIFT_COREUNIT_PYTHON before quoting a count from this gate.)
#
#   568/555  test_eos_portfolio_sampler.py added (11 tests: --sampler-method portfolio in
#            util_ConstructEOSPosterior.py failed on EVERY invocation because sampler.setup()
#            was never called).  Runs the driver as a subprocess, so it is one of the slower
#            members.  MEASURED on CIT (ldas-grid; `import cupy` FAILS there, so this is the
#            numpy backend) 2026-09-15, IGWN conda python 3.11 / lal 7.7.0, with
#            RIFT_COREUNIT_PYTHON pointed at the IGWN interpreter: per-file 568 over 48 files,
#            junit 571 collected / 558 passed / 13 skipped / 0 failed.  The 3 of slack between
#            these floors and the junit numbers is the pytest-subtests margin documented below,
#            not spare room.
#
#   573/560  test_cip_portfolio_members.py added (4 tests) and test_eos_portfolio_sampler.py
#            gained its fit-method case (11 -> 12).  Guards the portfolio member list
#            util_ConstructIntrinsicPosterior_GenericCoordinates.py hands to mcsamplerPortfolio:
#            an unrecognized --sampler-portfolio name used to re-append the SAME sampler object
#            and kill the run in sample_from_bins, and --sampler-portfolio-args rode in under a
#            misspelt keyword and was silently dropped.  Runs the CIP driver as a subprocess.
#            MEASURED on CIT (ldas-grid; `import cupy` FAILS there, so this is the numpy
#            backend) 2026-09-15, IGWN conda python 3.11 / lal 7.7.0, with
#            RIFT_COREUNIT_PYTHON pointed at the IGWN interpreter: per-file 573 over 49 files,
#            junit 576 collected / 563 passed / 13 skipped / 0 failed.  Again 3 of
#            pytest-subtests margin, not spare room.
#
#   600/587  test_complex_overlap_interpolate_max.py added (8 tests: ComplexOverlap.ip
#            interpolate_max vertex, incl. peaks at index 0 and N-1).  MEASURED on CIT
#            (ldas-grid; numpy backend) 2026-09-30, IGWN conda python 3.11 / lal 7.7.0, with
#            RIFT_COREUNIT_PYTHON pointed at the IGWN interpreter: per-file 600 over 52 files,
#            junit 603 collected / 590 passed / 13 skipped / 0 failed.
#
#   613/600  test_ring_coordinates.py added (7 tests: vectorized in-plane spin and ring
#            coordinates, phi12, chi_p_vec, object-array input, Kerr rule), merged with
#            test_complex_overlap_interpolate_max.py above.  MEASURED on CIT (ldas-grid; numpy
#            backend) 2026-09-30, IGWN conda python 3.11 / lal 7.7.0, with RIFT_COREUNIT_PYTHON
#            pointed at the IGWN interpreter: junit 616 collected / 603 passed / 13 skipped /
#            0 failed, of which 3 are subtests.
#
#   653/640  test_hyperpipe_coordinate_passing.py added (13 tests: coord module through the
#            hyperpipe post and puff stages, puffball name:[lo,hi] ranges and reflection, CEP
#            get_bounds), together with the PR #202 port's CIP changes.  MEASURED on CIT
#            (ldas-grid; `import cupy` FAILS there, numpy backend) 2026-10-03, IGWN conda python
#            3.11, RIFT_COREUNIT_PYTHON pointed at the IGWN interpreter: junit 656 collected /
#            643 passed / 13 skipped / 0 failed, of which 3 are subtests.
#   656/643  review of #383: +3 tests in test_hyperpipe_coordinate_passing.py (16 collected,
#            ldas-grid collect-only 2026-10-03), none skipped.
#   658/645  + test_fit_nonfinite_floor.py (2 tests, neither skipped: the EOS route through a
#            NaN-returning coordinate plugin, and the CIP route through
#            --downselect-enforce-kerr).  The file defines exactly two test_* functions, has no
#            parametrization and no skip or xfail marks, so the raise is +2/+2 over the row
#            above; the per-file collection counts below confirm it on the runner, and it
#            fails rather than reports if that is wrong.
#            MEASURED on CIT (ldas-grid; `import cupy` FAILS there) 2026-10-03, IGWN conda
#            python 3.11: junit 661 collected / 648 passed / 13 skipped / 0 failed, 3 subtests.
#   671/658  + test_dag_postprocess_fail_closed.py (13 tests, none skipped: the ILE and NR
#            postprocess wrappers run as subprocesses under a sanitized PATH with stub helpers).
#            MEASURED on CIT (citlogin6; `import cupy` FAILS there) 2026-10-04, IGWN conda
#            python 3.11: junit 676 collected / 663 passed / 13 skipped / 0 failed, 3 subtests.
#            The 2 above 671/658 come from base tests added after the 658/645 measurement.
#   869/856  MERGED rift_O4d (106 merges, through the 658/645 row above) into the hyperpipe
#            builder branch (PR 181), whose own manifest additions are the 556/544 row.
#            RE-MEASURED on the merged tree, never summed.  MEASURED on CIT (ldas-pcdev11, cupy
#            made unimportable on PYTHONPATH to match the runner; ldas-grid was at its thread
#            cap) 2026-10-04, IGWN conda python 3.11, RIFT_COREUNIT_PYTHON pointed at the IGWN
#            interpreter: junit 872 collected / 859 passed / 13 skipped / 0 failed, of which 3
#            are subtests.
#   872/859  + test_alternate_iteration_format_guard.py (3 tests, no skips: the XML-only
#            AlternateIteration builder and its pseudo_pipe routes refuse
#            RIFT_HYPERPIPELINE_FORMAT), ported from the S240705at run's source tree.
#   556/544  + the 18 hyperpipe pseudo-pipe builder suites (PR 181) at the rift_O4d merge,
#            re-measured whole-manifest on CIT (IGWN conda python 3.11) 2026-09-07.  The same
#            measurement caught test_advanced_parameter_ports.py failing 3 tests at the merge:
#            its AST extraction anchored the ILE writer block on an ImportFrom, and the
#            hyperpipe branch binds _hpio via a lazy loader instead -- extraction fragility,
#            not a writer defect; the anchor now accepts both bindings.  Also the previous
#            floors' second lesson repeated: the gate PASSED at 556/544 against floors still
#            saying 347/335, i.e. green while under-floored, which is why this line exists.
#
# RAISE these when files are added: a floor left at the old value passes while covering less,
# which is the failure this gate exists to catch.
# DO NOT RAISE THESE TO THE RUNNER'S NUMBERS.  The GitHub runner reports 350 collected / 338
# passed for this same manifest, CIT reports 347 / 335, and the underlying results are IDENTICAL:
# both say "335 passed, 11 skipped, 1 xfailed".  The gap is pytest-subtests, which is in the
# runner's dependency closure and not in CIT's IGWN environment; with it, the three `subTest`
# blocks in test/backends/test_backends_lowlevel.py are counted as separate cases in the junit
# XML this gate parses.  Per-FILE collection is 347 on both, file by file.
#
# So the floors are pinned to the PLUGIN-FREE count.  That is the robust choice in the only
# direction that matters: 350 >= 347 passes today, and if pytest-subtests ever leaves the
# runner's closure the count falls back to 347 and still passes.  Pinning 350 would turn an
# unrelated dependency change into a red gate.
# The detector-network sky mapping adds two passing tests and no skips.
# test_ring_coordinates.py adds two more, no skips.  RE-MEASURED with it on CIT (ldas-grid;
# `import cupy` FAILS there, numpy backend) 2026-09-30, IGWN conda python 3.11 / lal 7.7.0:
# per-file 600, junit 603 collected / 590 passed / 13 skipped / 0 failed, of which 3 are
# subtests.  So the plugin-free floors are 600/587; the old 592/579 sat 6 below the tree.
# Review of #377 added five more ring-coordinate tests, no skips (605/592 measured).
# test_complex_overlap_interpolate_max.py (#375) adds 8 passing tests and no skips.
# Merged with #375: 613/600 (see the table above).
# test_dag_postprocess_fail_closed.py adds 13 passing tests and no skips.
# PR #382 merged with rift_O4d 7062023d, measured ldas-pcdev11 2026-10-04 with
# CUDA_VISIBLE_DEVICES='': junit 698 collected / 683 passed, 3 of them subtests -> 695/680.
# (pcdev11 has one extra host skip, cupy-importable in test_eos_posterior_tempering_kwarg.)
# test_convert_coordinates_source_redshift.py adds 16 passing tests and no skips.
# PR #391 (EOSPosterior GPU port and dslice fits), merged with rift_O4d 7e2984a0: measured on CIT
# ldas-grid (IGWN python, cupy importable, no device) 2026-10-05, outcomes 751 collected / 732 passed /
# 19 skipped incl. 3 subtests -> 748/729; less test_dslice_quadratic_gp.py (2, removed) -> 746/727;
# final review added 4 tests to test_dslice_amplitude_model.py (all pass on CPU) -> 750/731.
# test_eos_evidence_lnL_shift.py adds 3 collected, 3 passed, no skips.
# test_assign_param_spin_order.py adds 35 passing tests and no skips -> 788/769.
# test_convert_coordinates_row_independence.py adds 9 passing tests and no skips -> 797/778.
# test_gmm_sample_row_independence.py adds 10 passing tests and no skips -> 807/788.
# test_integrate_log_neff_negative_lnZ.py adds 7 passing tests and no skips -> 814/795.
# test_gmm_sample_matches_score.py adds 17 passing tests and no skips (its device legs are
# collected only where a device is usable).  RE-MEASURED with it on rift_O4d dd1ea9511
# (ldas-pcdev2, IGWN python, cupy importable, CUDA_VISIBLE_DEVICES='') 2026-10-07: junit 843
# collected / 823 passed / 20 skipped incl. 3 subtests -> 840/820.  The 20th skip is the
# cupy-importable leg of test_eos_posterior_tempering_kwarg, absent on the CI runner.  The
# previous floors (814/795) sat 9 below the tree before this file was added.
# test_gmm_score_deterministic.py adds 19 passing tests and no skips.  RE-MEASURED on 9b0e4085a
# (ldas-pcdev2, IGWN python, cupy importable, CUDA_VISIBLE_DEVICES='') 2026-10-07: 862 collected /
# 842 passed / 20 skipped incl. 3 subtests -> 859/839; the 20 skips are the same as above.
# Its accuracy test then made it 20 (file alone: 20 passed) -> 860/840; three tail-mass tests
# made it 23 (file alone: 23 passed) -> 863/843.
# test_gmm_update_no_aliasing.py (#420) adds 2 passing tests and no skips.  RE-MEASURED on the
# merge of #420 with rift_O4d c7476627e (ldas-pcdev11, same setup) 2026-10-07: 876 collected /
# 856 passed / 20 skipped incl. 3 subtests -> 873/853 (base floors sat 8 below the tree).
# test_std_and_conj_hlmoff_sphharm.py adds 2 tests (one function, two-case parametrize, no
# skips) -> 875/855.  RE-MEASURED on the merge of #433 with rift_O4d c46a19bf (ldas-grid, IGWN
# python, cupy absent) 2026-10-08: 878 collected / 859 passed / 19 skipped incl. 3 subtests.
# test_fd_end_taper_cap.py adds 3 tests (two functions, one two-case parametrize, no skips)
# -> 878/858.
# test_dslice_rf_tails.py adds 10 tests and no skips -> 888/868.
# test_dslice_amplitude_model.py: +1 (_lognorm chunk memory bound), passes, no skips -> 889/869.
# Symmetric XPNR reference-frame regression adds 20 tests (18 generic-spin
# phase/reference-frequency cases, native-cutoff endpoint, explicit angle selection).
# test_phenom_lframe_conventions.py originally added 34 passing tests: generic-spin waveform
# and polarization controls, aligned boundaries, and SpinTaylor option transport.
# test_dslice_bounds.py adds 2 tests and no skips.
# test_gwsignal_seob_conditioning.py adds 8 passing tests with LALSuite 7.26.16:
# shared-grid operator tests plus native/no_condition conflict refusal.
# test_av_coverage_diagnostic.py adds 2 tests and no skips -> 955.
# PR #436: the five test_multirate_*.py files add 62 tests (4+6+6+35+11) and no skips.  RE-MEASURED
# on 3cf152745 (rift_O4d 48acbd2f8 merged in) 2026-10-20: CI runner 1038 collected / 1019 passed /
# 19 skipped; ldas-grid (IGWN python, cupy importable, CUDA_VISIBLE_DEVICES='') 1038 / 1018 / 20,
# the 20th skip being the cupy-importable tempering leg as above.  Less 3 subtests -> 1035/1015.
# The upstream 1035/1015 floors already include the rotation-type cases.
# TD adds 90 collected cases (89 required passes; PCG is optional).
# The startup TD/multirate refusal adds one case: measured collection is 1126.
# PR #448 core census: auxiliary transfers 18 + ladder 7 + composite 1 + seed CLI 9
# add 35 cases to 1126. The six multiapprox compatibility cases run in test-run,
# not this manifest. CI's 105 per-file counts sum 1161; JUnit 1164 includes 3 subtests.
# PR #446: test_dslice_walkout.py adds 15 tests and no skips -> 1176/1156.
# PR #476: test_dslice_warm.py adds 11 tests and no skips -> 1187/1167.
# The td-gs series adds six solver="gs" tests to test_td_inner_product.py -> 1193.
# Seven merge-handoff regressions are mandatory without tdanalysis -> 1200.
# Two TD pipeline-emitter cases add mandatory coverage -> 1202.
# test_complex_hoff_fd_packing.py adds 2 tests and no skips -> 1204.
# test_lalsimutils_fallback_codes.py adds 2 tests and no skips -> 1206.
# #489: poisoned real IMRPv2 allocations (6) and EFPE buffer checks (6) -> 1218.
# test_dslice_warm.py: collapsed-seed fallback and never-trusted tests add 2 -> 1220.
# test_dslice_refine.py adds 10 tests and no skips -> 1230.
# test_coordinate_plugin_api_adapter.py adds 55 tests and no skips -> 1336 (provisional: S1 refusal,
# census, file-basis box, round-trip preflight and tolerance, PUFF reflect refusal tests added
# after two reviews).
# Review 3: round-trip preflight cases (10) and the inapplicable-option warning test (1) add 11
# -> 1347 (provisional).
# test_raw_distance_contract.py adds 44 tests and no skips -> 1391.
# EOS rejection adds 13 EOS and 19 waveform regressions to the merged manifest.
# PR #181 catch-up merge (2026-11-01): PR 181 measured 872/859 against a 658/645 base, i.e.
# +214 collected / +214 passed and no new skips.  PROVISIONAL floors below are that delta
# added to the base floors; RE-MEASURE whole-manifest on CIT before merging (never summed).
# PR #181 merge with rift_O4d 93305ba0 (2026-11-08): base 1423 + 214 (provisional).
# test_hlm_transform.py adds 23 tests and no skips (23 passed locally, venv python 3.13 /
# lalsuite 8, no cupy) -> PROVISIONAL 1518/1492, same re-measure caveat.
# PR #518 review fixes add 8 more (31 passed locally, same env) -> PROVISIONAL 1526/1500.
# PR #518 pseudo_pipe passthrough: +11 (test_waveform_transform_pseudo_build.py, 11 passed
# locally) -> PROVISIONAL 1537/1511.
# test_hlm_transform_injection.py: +2 (2 passed locally) -> PROVISIONAL 1539/1513.
# CIP/PUFF named extra grid columns: test_cip_extra_grid_columns.py (12) and 3 more in
# test_hyperpipeline_io.py, no skips -> PROVISIONAL 1554/1528.
# Hyperpipe lambda loop closed in pseudo_pipe: +15 in test_waveform_transform_pseudo_build.py
# (26 passed locally, no skips) -> PROVISIONAL 1569/1543.
# PR #518 at rift_O4d 93305ba0 plus both review rounds (2026-11-08): MEASURED whole-manifest
# locally (venv python 3.13, lalsuite 8, no cupy/jax): 1775 JUnit outcomes / 1743 passed / 32 skipped.
# CIT whole-manifest remeasurement (2026-11-09), igwn-py311-20261013,
# PYTHONNOUSERSITE=1, two workers, no GPU: 1772 items, 1739 passed, 32 skipped,
# one xfailed; JUnit reports 33 skipped outcomes and no failures or errors.
# Three backend subtest passes inflate the prior JUnit totals. CIT also skips
# test_eos_posterior_tempering_kwarg::test_the_argparse_spelling_is_inert_at_the_sampler
# when CuPy imports: that leg is not reproducible under NumPy seeding.
# test_av_retained_density.py (PR #547): keyed row-unique invariant (1), seeded AV parity (5),
# direct-sum check of log_retained_density (1), analytic sampling_density check (1): +8 tests.
# PR #549: two out-of-box known-answer tests and an empty-chunk test: +3 tests. No skips ->
# PROVISIONAL 1783 (1772 CIT measurement plus +8 and +3, not re-measured).
# test_fd_roll_epoch.py (#559) adds 7 tests (one function, two three-case parametrizes, no
# skips; 7 passed locally, lalsuite 7.7.0) -> PROVISIONAL 1790.
# test_pseudo_pipe_cip_neff_overrides.py adds 10 tests (one seven-case parametrize plus three
# functions, no skips; 10 passed locally) -> PROVISIONAL 1800.
# test_pseudo_pipe_explode_jobs_last.py adds 4 tests (one three-case parametrize plus one
# function, no skips; 4 passed locally) -> PROVISIONAL 1804.
# test_cip_n_eff_last_reaches_workers.py adds 13 tests (a 2x5 builder parametrize, needs lal,
# plus a three-case parametrize; no skips; 13 passed locally) -> PROVISIONAL 1817.
# test/ledger/test_ledger_run.py (PR #555) adds 92 tests (no skips; 92 passed locally, venv
# python 3.13, no cupy/jax) -> PROVISIONAL 1909.
# test/ledger/test_ledger_spool.py (PR #556) adds 31 tests (no skips) and test_ledger_run.py has one fewer -> PROVISIONAL 1939.
# test/ledger (PR #562) adds 39 tests in the two resident-engine files, 2 of them GPU-only -> PROVISIONAL 1978.
# test/ledger (PR #567) adds 4 tests (no skips) -> PROVISIONAL 1982.
# test/ledger/test_ledger_ospool.py (OSPool transport) adds 9 tests (no skips) -> PROVISIONAL 1991.
# test/ledger (pilot CPU pinning): +2 tests; the pinning test needs taskset, which ubuntu has -> PROVISIONAL 1993.
# test/ledger/test_ledger_osg_extr_tides.py (PR #595) adds 10 tests (no skips) -> PROVISIONAL 2003.
# test/ledger speedups (lean, fused, batched draws): +17 +12 +5, and the sparse heterodyne has one fewer -> PROVISIONAL 2036.
# test/ledger speedups, second review: +3 (failed call's memory, unwritable claim, non-finite angle) -> PROVISIONAL 2039.
# test_fd_mode_grid_crop.py (PR #602) adds 6 tests (no skips; 6 passed on ap41, IGWN python 3.12) -> PROVISIONAL 2045.
# test/ledger/test_hetero_precompute.py (lease settings, refused approximants): +5 tests -> PROVISIONAL 2050.
# test/ledger/test_hetero_precompute.py (tidal rows, PR #601): +6 tests -> PROVISIONAL 2056.
# test/ledger/test_hetero_modes_precompute.py adds 15 tests (no skips) -> PROVISIONAL 2071.
# test/ledger heterodyne-modes review: +3 (a key's first line sets the reference, the bins bound, replay's lease by version) -> PROVISIONAL 2074.
# test/ledger (PR #596): engine count kept across a resume, station.sub restarts on 3: +2 tests (no skips) -> PROVISIONAL 2076.
# test/ledger (PR #596): a refused start keeps the engine-count record; a bad record falls back (2 cases): +3 tests (no skips) -> PROVISIONAL 2079.
# test/ledger/test_ledger_tidal_block.py adds 24 tests (no skips; 60 s on a laptop) -> PROVISIONAL 2103.
# test/ledger/test_hetero_precompute.py (tidal fallback, PR #607): +1 test -> PROVISIONAL 2104.
# test_helper_quadratic_no_snr.py (#520): +5 tests -> PROVISIONAL 2109.
# test_manual_overlap_grid_srate.py (#376): +5 tests -> PROVISIONAL 2114.
# test/ledger/test_ledger_eccentric.py adds 18 tests (no skips) -> PROVISIONAL 2132.
# test_statutils_all_neginf.py (#416): +8 tests -> PROVISIONAL 2140.
# test_arrayvector_network_maxlnl.py (#236): +5 tests -> PROVISIONAL 2145.
# test/ledger/test_ledger_spin_priors.py adds 24 tests (no skips) -> PROVISIONAL 2169.
# test_ile_distmarg_signature_231.py (#231): +10 tests -> PROVISIONAL 2179.
EXPECTED_TESTS=2179
# Outcomes, not just exit status: a collection floor cannot see a test that collects, runs and
# asserts nothing, and a pytest.skip can quietly absorb a lost gate.  The 13 skips are
# environment legs -- cupy in test_seeding_reproducibility, device legs in
# test_dslice_device_native, the nflows leg of
# test_eos_posterior_tempering_kwarg::test_integrators_read_tempering_exp_from_kwargs
# (mcsamplerNFlow is an optional dependency and is absent from the IGWN environment), and
# the xfail in test_uv_symmetry.  test_eos_portfolio_sampler.py adds 12 tests and
# test_cip_portfolio_members.py 4, none of them skips.
# test_fit_nonfinite_floor.py adds 2 tests and no skips: both routes run unconditionally, so a
# missing dependency there FAILS the driver subprocess rather than skipping the check.
# test_dag_postprocess_fail_closed.py adds 13 tests and no skips.
# test_convert_coordinates_source_redshift.py adds 16 tests and no skips.
# test_assign_param_spin_order.py adds 35 tests and no skips.
# test_convert_coordinates_row_independence.py adds 9 tests and no skips.
# test_gmm_sample_row_independence.py adds 10 tests and no skips.
# test_gmm_sample_matches_score.py adds 17 tests and no skips; re-measured 840/820 (above).
# test_gmm_score_deterministic.py adds 23 tests and no skips; 863/843 (above).
# test_gmm_update_no_aliasing.py adds 2 tests and no skips; re-measured 873/853 (above).
# test_std_and_conj_hlmoff_sphharm.py adds 2 tests and no skips; 875/855 (above).
# test_fd_end_taper_cap.py adds 3 tests and no skips; 878/858 (above).
# test_dslice_rf_tails.py adds 10 tests and no skips; 888/868 (above).
# test_dslice_bounds.py adds 2 tests; SEOB conditioning adds 8, all passing.
# test_av_coverage_diagnostic.py adds 2 tests, both passing -> 935.
# PR #436 multirate files: re-measured 1035/1015 (above; the lower, ldas-grid, passed count).
# TD adds 89 required passes and the startup refusal adds one -> 1105.
# CI: 1144 JUnit passes minus 3 extra subtests = 1141 ordinary passes; 20 skipped
# outcomes include one xfail. Preserve the full measured plugin-free pass floor.
# PR #446: test_dslice_walkout.py adds 15 passes; 1176/1156 (above).
# PR #476: test_dslice_warm.py adds 11 passes; 1187/1167 (above).
# Seven merge-handoff regressions run in every core environment.
# Two TD pipeline-emitter cases run in every core environment.
# test_complex_hoff_fd_packing.py adds 2 passes -> 1178.
# test_lalsimutils_fallback_codes.py adds 2 passes -> 1180.
# #489: six IMRPv2 and six EFPE buffer cases, all required -> 1192.
# test_dslice_warm.py: collapsed-seed fallback and never-trusted tests add 2 -> 1194.
# test_dslice_refine.py adds 10 passes -> 1204.
# test_coordinate_plugin_api_adapter.py adds 55 passes -> 1310 (provisional, as above).
# Review 3 adds 11 passes -> 1321 (provisional).
# test_raw_distance_contract.py adds 44 passes -> 1365.
# EOS and waveform rejection regressions add 32 required passes.
# PR #181 catch-up merge: +214 passes (provisional, see EXPECTED_TESTS).
# PR #181 merge with rift_O4d 93305ba0 (2026-11-08): base 1397 + 214 (provisional).
# PR #518 review fixes: +8 passes in test_hlm_transform.py (provisional, see EXPECTED_TESTS).
# PR #518 pseudo_pipe passthrough: +11 passes (provisional).
# test_hlm_transform_injection.py: +2 passes (provisional).
# CIP/PUFF named extra grid columns: +15 passes (provisional, see EXPECTED_TESTS).
# Hyperpipe lambda loop closed in pseudo_pipe: +15 passes (provisional).
# PR #518 at rift_O4d 93305ba0 plus both review rounds: measured locally, see EXPECTED_TESTS.
# test_av_retained_density.py: PR #547 +8 passes, PR #549 +3 passes -> PROVISIONAL 1750
# (see EXPECTED_TESTS).
# test_fd_roll_epoch.py (#559): +7 passes -> PROVISIONAL 1757.
# test_pseudo_pipe_cip_neff_overrides.py: +10 passes -> PROVISIONAL 1767.
# test_pseudo_pipe_explode_jobs_last.py: +4 passes -> PROVISIONAL 1771.
# test_cip_n_eff_last_reaches_workers.py: +13 passes -> PROVISIONAL 1784.
# test/ledger/test_ledger_run.py (PR #555): +92 passes -> PROVISIONAL 1876.
# test/ledger (PR #556): +30 passes -> PROVISIONAL 1906.
# test/ledger (PR #562): +37 passes; the 2 GPU-only tests skip within MAX_SKIPPED -> PROVISIONAL 1943.
# test/ledger (PR #567): +4 passes -> PROVISIONAL 1947.
# test/ledger/test_ledger_ospool.py: +9 passes -> PROVISIONAL 1956.
# test/ledger (pilot CPU pinning): +2 passes -> PROVISIONAL 1958.
# test/ledger/test_ledger_osg_extr_tides.py (PR #595): +10 passes -> PROVISIONAL 1968.
# test/ledger speedups: +32 passes; the GPU-only fused test skips within MAX_SKIPPED -> PROVISIONAL 2000.
# test/ledger speedups, second review: +3 passes -> PROVISIONAL 2003.
# test_fd_mode_grid_crop.py (PR #602): +6 passes -> PROVISIONAL 2009.
# test/ledger/test_hetero_precompute.py (lease settings, refused approximants): +5 passes -> PROVISIONAL 2014.
# test/ledger/test_hetero_precompute.py (tidal rows, PR #601): +6 passes -> PROVISIONAL 2020.
# test/ledger/test_hetero_modes_precompute.py: +15 passes -> PROVISIONAL 2035.
# test/ledger heterodyne-modes review: +3 passes -> PROVISIONAL 2038.
# test/ledger (PR #596): engine count across a resume, station.sub restart: +2 passes -> PROVISIONAL 2040.
# test/ledger (PR #596): refused start keeps the engine-count record; bad record falls back: +3 passes -> PROVISIONAL 2043.
# test/ledger/test_ledger_tidal_block.py: +24 passes -> PROVISIONAL 2067.
# test/ledger/test_hetero_precompute.py (tidal fallback, PR #607): +1 pass -> PROVISIONAL 2068.
# test_helper_quadratic_no_snr.py (#520): +5 passes -> PROVISIONAL 2073.
# test_manual_overlap_grid_srate.py (#376): +5 passes -> PROVISIONAL 2078.
# test/ledger/test_ledger_eccentric.py: +18 passes -> PROVISIONAL 2096.
# test_statutils_all_neginf.py (#416): +8 passes -> PROVISIONAL 2104.
# test_arrayvector_network_maxlnl.py (#236): +5 passes -> PROVISIONAL 2109.
# test/ledger/test_ledger_spin_priors.py: +24 passes -> PROVISIONAL 2133.
# test_ile_distmarg_signature_231.py (#231): +10 passes -> PROVISIONAL 2143.
EXPECTED_PASSED=2143
# PR #382: +1 skip, the CuPy leg of test_cached_matern_gp.py (no GPU on the CI runner).
# The six solver="gs" tests in test_td_inner_product.py need tdanalysis >= 1.1, which this
# job does not install, so they skip here; ci.yml's time-domain likelihood step runs them
# with tdanalysis installed.  They do not count toward EXPECTED_PASSED.
# The six td-gs startup checks in test_td_upstream_guards.py (non-native template generators,
# five cases, and the native-generator case) import td_gs_precompute, so they also skip here;
# ci.yml's time-domain likelihood step runs them with tdanalysis installed.
# test_eos_affine_central.py: +5.  Two nmbseq cases skip until the NMB sequence branch API
# (companion PR #536) is on this branch, and three strict xfails record pre-existing rift_O4d
# mass-mode export behaviour with --using-eos-branch --no-matter2.  This counter counts xfails
# as skips.
MAX_SKIPPED=37 # the optional tdanalysis PCG test, the six GS tests and the six td-gs startup checks when the extra is absent; test_eos_affine_central.py's two nmbseq skips and three strict xfails

# The floors must be INTEGERS, and this is checked rather than assumed.  `[ 347 -lt FOO ]` does
# not fail the build: bash prints "integer expression expected", returns 2, and the `if` is
# simply FALSE -- so a malformed floor silently disables the check it looks like it performs,
# and the gate goes green having compared nothing.  Observed: a placeholder left in during a
# merge resolution produced exactly that, and only the stderr line gave it away.  `set -u`
# catches a MISSING floor; nothing caught a malformed one until this did.
for _f in EXPECTED_TESTS EXPECTED_PASSED MAX_SKIPPED; do
  eval "_v=\${${_f}}"
  case "${_v}" in
    ''|*[!0-9]*)
      echo "test-core-units.sh: ${_f}='${_v}' is not a non-negative integer." >&2
      echo "  A non-numeric floor makes its comparison a silent no-op -- the gate would pass" >&2
      echo "  while checking nothing.  Set it to the MEASURED value." >&2
      exit 1
      ;;
  esac
done

# PER-FILE floor of 1; pin 17 GMM host cases and 18 auxiliary/container cases.
# A file that collects nothing is the exit-5 trap arriving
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
for f in "${FILES[@]}"; do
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
  file_floor=1
  if [ "$f" = "$C/test/test_lalsim_eos_compat.py" ]; then file_floor=49; fi
  if [ "$f" = "$C/test/test_nmb_sequence_branches.py" ]; then file_floor=16; fi
  if [ "$f" = "$C/test/test_waveform_sample_rejection.py" ]; then file_floor=19; fi
  if [ "$f" = "$C/test/test_posterior_compression.py" ]; then file_floor=41; fi
  if [ "$f" = "$C/test/test_raw_distance_contract.py" ]; then file_floor=44; fi
  # Transfer matrix, container guards, and newline requirements must remain covered.
  if [ "$f" = "$C/test/test_auxiliary_grid_transfers.py" ]; then file_floor=18; fi
  if [ "$f" = "$C/test/integrators/test_gmm_sample_matches_score.py" ]; then file_floor=17; fi
  if [ "$f" = "$C/test/test_eos_affine_central.py" ]; then file_floor=49; fi
  if [ "$n" -lt "$file_floor" ]; then
    echo "test-core-units.sh: $f collects $n tests; requires at least $file_floor." >&2
    echo "  Restore the required test cases; reduced collection can hide a missing gate." >&2
    floor_rc=1
  fi
done
if IFS= read -r extra_row <&3 || [ -n "$extra_row" ]; then
  echo "test-core-units.sh: unexpected trailing collection row." >&2
  exit 1
fi
exec 3<&-
[ "$floor_rc" -eq 0 ] || exit 1
# Reuse collection already performed above; no additional pytest process.
if [ "$collected_total" -lt "$EXPECTED_TESTS" ]; then
  echo "test-core-units.sh: per-file collection totals ${collected_total}; requires ${EXPECTED_TESTS}." >&2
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
"${PYTHON_BIN}" -m pytest -q -p no:cacheprovider --durations=10 ${XDIST_ARGS[@]+"${XDIST_ARGS[@]}"} --junit-xml="${junit}" "${FILES[@]}"
rc=$?
if [ "$rc" -ne 0 ]; then
  echo "test-core-units.sh: pytest exited ${rc}" >&2
  [ "$rc" -eq 5 ] && echo "  Exit 5 is 'no tests ran'.  That is a FAILURE here, not a pass." >&2
  rm -f "${junit}"
  exit 1
fi

read -r TOT FAIL ERR SKIP CUPY_SEED_SKIP < <("${PYTHON_BIN}" - "${junit}" <<'PY'
import sys, xml.etree.ElementTree as ET
r = ET.parse(sys.argv[1]).getroot()
s = r if r.tag == 'testsuite' else r.find('testsuite')
g = lambda k: int(s.get(k, 0))
# Grant only the named NumPy-seeding skip, based on the actual JUnit record.
seed_skips = [case.find('skipped') for case in s.findall('testcase')
              if case.get('classname', '').rsplit('.', 1)[-1] == 'test_eos_posterior_tempering_kwarg'
              and case.get('name') == 'test_the_argparse_spelling_is_inert_at_the_sampler']
known_seed_skip = sum(skip is not None and skip.get('type') == 'pytest.skip'
                      and skip.get('message') ==
                      'cupy importable: run is not bit-reproducible under numpy seeding'
                      for skip in seed_skips)
if known_seed_skip > 1:
    raise ValueError('duplicate CuPy-dependent seeding skip')
print(g('tests'), g('failures'), g('errors'), g('skipped'), known_seed_skip)
PY
)
rm -f "${junit}"
# CuPy can be importable without a GPU; do not probe hardware to infer this skip.
if [ "${CUPY_SEED_SKIP}" -eq 1 ]; then
  MAX_SKIPPED=$(( MAX_SKIPPED + 1 ))
fi
PASSED=$(( TOT - FAIL - ERR - SKIP ))
echo "== outcomes: ${TOT} total, ${PASSED} passed, ${SKIP} skipped, ${FAIL} failed, ${ERR} errored =="

out_rc=0
if [ "${TOT}" -lt "${EXPECTED_TESTS}" ]; then
  echo "test-core-units.sh: reported ${TOT} JUnit outcomes, expected at least ${EXPECTED_TESTS}." >&2
  echo "  A file was renamed, or a test_* entry point was dropped.  Restore it, or lower this" >&2
  echo "  floor DELIBERATELY in the same commit that removes the tests." >&2
  out_rc=1
fi
if [ "${PASSED}" -lt "${EXPECTED_PASSED}" ]; then
  echo "test-core-units.sh: only ${PASSED} PASSED, expected at least ${EXPECTED_PASSED}." >&2
  out_rc=1
fi
if [ "${SKIP}" -gt "${MAX_SKIPPED}" ]; then
  echo "test-core-units.sh: ${SKIP} SKIPPED, at most ${MAX_SKIPPED} expected." >&2
  echo "  A pytest.skip can absorb a lost gate without failing anything.  If the new skip is" >&2
  echo "  legitimate, raise MAX_SKIPPED here and say which test and why." >&2
  out_rc=1
fi
[ "$out_rc" -eq 0 ] || exit 1

echo "core unit gate: PASS"

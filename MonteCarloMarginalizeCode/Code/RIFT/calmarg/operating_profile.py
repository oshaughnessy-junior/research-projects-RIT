"""Measure fixed-time calibration importance estimates over a grid of curve budgets."""

from functools import partial
from time import perf_counter

import numpy as np
from scipy.special import logsumexp

from RIFT.calmarg import postprocess


def _curve_logs(bank, sources, indices, waveforms):
    """Evaluate native per-curve likelihoods and cache the source waveforms."""
    logs = []
    for index in indices:
        row = sources[index]
        if index not in waveforms:
            parameters = row.copy()
            parameters.update(postprocess.call_bilby(
                bank, bank.get_sky_frame_parameters, parameters))
            waveforms[index] = bank.waveform_generator.frequency_domain_strain(parameters)
        logs.append(postprocess.call_bilby(
            bank, partial(bank.get_calibration_log_likelihoods,
                          signal_polarizations=waveforms[index]), row.copy()))
    return np.stack(logs)


def _summarize_prefixes(log_terms, evaluation_counts, fixed_logs):
    budgets = []
    for budget in evaluation_counts:
        terms = log_terms[:, :budget]
        normalizer = logsumexp(terms, axis=1)
        if not np.all(np.isfinite(normalizer)):
            raise ValueError("A source row has no finite likelihood in the evaluation prefix")
        log_weights = normalizer - np.log(budget) - fixed_logs
        responsibilities = np.exp(terms - normalizer[:, None])
        budgets.append(dict(
            evaluation_curves=budget, log_weights=log_weights.tolist(),
            inner_ess=(1 / np.sum(responsibilities**2, axis=1)).tolist(),
            largest_curve_share=np.max(responsibilities, axis=1).tolist(),
        ))
    return budgets


def measure(samples, original, make_bank, prior, *, seed, first=0, pilot_points=4,
            pilot_counts, evaluation_counts):
    """Share pilot prefixes and evaluation prefixes within one replicate.

    Each pilot count fits its own proposal. An evaluation bank is independent of
    the pilot and uses that proposal's full mixture correction. Budgets on the
    same seed share random numbers to expose paired differences. The prior-only
    control uses its own independent bank.
    """
    if original.time_marginalization:
        raise ValueError("Profile rows must be evaluated at their saved geocentric time")
    if not 1 <= pilot_points < len(samples):
        raise ValueError("The profile requires both pilot and held-out source rows")
    pilot_counts = sorted(set(pilot_counts))
    evaluation_counts = sorted(set(evaluation_counts))
    if not pilot_counts or min(pilot_counts) < 2:
        raise ValueError("Pilot budgets must contain at least two curves")
    if not evaluation_counts or min(evaluation_counts) < 1:
        raise ValueError("Evaluation budgets must be positive")

    names, prior_mean, prior_sigma, fixed = prior
    pilot_seed, evaluation_seed, _, control_seed = np.random.SeedSequence([seed, first]).spawn(4)
    selection_rng = np.random.default_rng(first)
    training = np.sort(selection_rng.choice(len(samples), size=pilot_points, replace=False))
    pilot_rng = np.random.default_rng(pilot_seed)
    nodes = pilot_rng.normal(prior_mean, prior_sigma, size=(pilot_counts[-1], len(names)))
    waveforms = {}
    started = perf_counter()
    pilot_bank = make_bank(nodes, names, fixed)
    pilot_logs = _curve_logs(pilot_bank, samples, training, waveforms)
    del pilot_bank
    pilot_seconds = perf_counter() - started
    started = perf_counter()
    fixed_logs = np.array([
        postprocess.call_bilby(original, original.log_likelihood_ratio, row.copy())
        for row in samples
    ])
    fixed_seconds = perf_counter() - started

    started = perf_counter()
    control_rng = np.random.default_rng(control_seed)
    control_nodes = control_rng.normal(
        prior_mean, prior_sigma, size=(evaluation_counts[-1], len(names)))
    control_bank = make_bank(control_nodes, names, fixed)
    indices = range(len(samples))
    control_terms = _curve_logs(control_bank, samples, indices, waveforms)
    del control_bank
    control_seconds = perf_counter() - started
    control = _summarize_prefixes(control_terms, evaluation_counts, fixed_logs)

    evaluations = []
    for count in pilot_counts:
        started = perf_counter()
        mean, cov, beta = postprocess.fit_from_pilot(
            nodes[:count], pilot_logs[:, :count], prior_sigma)
        fit_seconds = perf_counter() - started
        started = perf_counter()
        evaluation_rng = np.random.default_rng(evaluation_seed)
        draws, log_ratio = postprocess.draw_mixture(
            evaluation_rng, evaluation_counts[-1], prior_mean, prior_sigma, mean, cov)
        evaluation_bank = make_bank(draws, names, fixed)
        log_terms = _curve_logs(evaluation_bank, samples, indices, waveforms) + log_ratio
        del evaluation_bank
        evaluations.append(dict(
            pilot_curves=count, beta=beta, fit_seconds=fit_seconds,
            proposal_mean=mean.tolist(), proposal_covariance=cov.tolist(),
            evaluation_seconds=perf_counter() - started,
            budgets=_summarize_prefixes(log_terms, evaluation_counts, fixed_logs),
        ))
    return dict(seed=seed, first=first, training_rows=(training + first).tolist(),
                calibration_names=names.tolist(), prior_fraction=postprocess.PRIOR_FRACTION,
                pilot_curves_measured=pilot_counts[-1], pilot_seconds=pilot_seconds,
                fixed_seconds=fixed_seconds, evaluation_curves_measured=evaluation_counts[-1],
                control_seconds=control_seconds, prior_only=control, evaluations=evaluations)

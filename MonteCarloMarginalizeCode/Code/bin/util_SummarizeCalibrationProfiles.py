#!/usr/bin/env python
"""Compare fixed-time calibration profiles with independently generated prior weights."""

import argparse
import json
from pathlib import Path

import numpy as np
from scipy.special import logsumexp

from RIFT.calmarg.postprocess import sha256_file


def _probabilities(log_weights):
    return np.exp(log_weights - logsumexp(log_weights, axis=-1, keepdims=True))


def _relative(log_weights):
    return log_weights - np.mean(log_weights, axis=-1, keepdims=True)


def _cdf_difference(probabilities, reference, values):
    order = np.argsort(values, kind="stable")
    cutpoints = np.r_[values[order][1:] != values[order][:-1], True]
    differences = np.cumsum(probabilities[:, order] - reference[None, order], axis=-1)
    return float(np.max(np.abs(differences[:, cutpoints])))


def _arms(report):
    prior = {(0, entry["evaluation_curves"]): entry for entry in report["prior_only"]}
    adaptive = {(fit["pilot_curves"], entry["evaluation_curves"]): entry
                for fit in report["evaluations"] for entry in fit["budgets"]}
    return prior | adaptive


def summarize(reports, reference_weights, fields):
    if len(reports) < 2 or len({report["seed"] for report in reports}) != len(reports):
        raise ValueError("Supply at least two independent profile seeds")
    first = reports[0]["first"]
    training = np.asarray(reports[0]["training_rows"]) - first
    if any(report["first"] != first or report["training_rows"] != reports[0]["training_rows"]
           for report in reports):
        raise ValueError("Profiles do not share a source-row slice and training set")
    nrows = len(reference_weights[0])
    heldout = np.setdiff1d(np.arange(nrows), training)
    if any(values.shape != (nrows,) or not np.all(np.isfinite(values)) for values in fields.values()):
        raise ValueError("Marginal columns must provide a finite value for each reference row")
    if not len(heldout):
        raise ValueError("No held-out source rows in the profile")
    if reference_weights.shape[0] < 2 or not np.all(np.isfinite(reference_weights) & (reference_weights > 0)):
        raise ValueError("Supply at least two finite positive prior reference banks")
    bank_logs = np.log(reference_weights)
    reference_logs = logsumexp(bank_logs, axis=0) - np.log(len(bank_logs))
    baseline = _probabilities(reference_logs)
    ref_relative = _relative(bank_logs[:, heldout])
    relative_reference_span = np.max(np.ptp(ref_relative, axis=0))
    ref_prob = _probabilities(bank_logs)
    arms = [_arms(report) for report in reports]
    if any(bank.keys() != arms[0].keys() for bank in arms):
        raise ValueError("Profiles do not share the same budget grid")

    results = []
    for pilot, curves in sorted(arms[0]):
        entries = [bank[pilot, curves] for bank in arms]
        logs = np.stack([entry["log_weights"] for entry in entries])
        if logs.shape != (len(reports), nrows) or not np.all(np.isfinite(logs)):
            raise ValueError("Profile and reference source rows do not align")
        center = _relative(logs[:, heldout])
        center_error = center - _relative(reference_logs[heldout])
        seed_scatter = np.std(center, axis=0, ddof=1)
        probabilities = _probabilities(logs)
        outer = 1 / np.sum(probabilities**2, axis=1)
        inner = np.stack([entry["inner_ess"] for entry in entries])[:, heldout]
        largest = np.stack([entry["largest_curve_share"] for entry in entries])[:, heldout]
        results.append(dict(
            pilot_curves=pilot, evaluation_curves=curves,
            curve_row_evaluations=pilot*len(training) + curves*nrows,
            inner_ess_min=float(inner.min()), inner_ess_median=float(np.median(inner)),
            largest_curve_share_max=float(largest.max()),
            centered_log_weight_rms=float(np.sqrt(np.mean(center_error**2))),
            centered_log_weight_max=float(np.max(np.abs(center_error))),
            centered_log_weight_seed_sd_max=float(seed_scatter.max()),
            outer_ess_min=float(outer.min()), outer_ess_max=float(outer.max()),
            marginal_cdf_max={name: _cdf_difference(probabilities, baseline, values)
                              for name, values in fields.items()},
        ))
    return dict(rows=nrows, training_rows=reports[0]["training_rows"], heldout_rows=len(heldout),
                seeds=[report["seed"] for report in reports],
                reference_outer_ess=[float(value) for value in 1 / np.sum(ref_prob**2, axis=-1)],
                max_centered_reference_span=float(relative_reference_span), budgets=results)


def _identity(report):
    config = report["identity"].copy()
    config["options"] = {key: value for key, value in config["options"].items()
                         if key not in ("adaptive_calibration_seed", "adaptive_calibration_profile_output")}
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, nargs="+", required=True)
    parser.add_argument("--reference", type=Path, nargs="+", required=True,
                        help="Independent positive linear weight files on the same source rows")
    parser.add_argument("--posterior", type=Path, required=True, help="RIFT ASCII input posterior")
    parser.add_argument("--field", nargs="+", default=["mc", "distance", "chi_eff", "time"])
    args = parser.parse_args()

    reports = [json.loads(path.read_text()) for path in args.profile]
    configs = [_identity(report) for report in reports]
    if any(config != configs[0] for config in configs):
        parser.error("Profiles do not share the same archived inputs and profile configuration")
    if configs[0]["posterior_sha256"] != sha256_file(args.posterior):
        parser.error("Posterior does not match the profiled input")
    reference_hashes = {str(path): sha256_file(path) for path in args.reference}
    if len(set(reference_hashes.values())) != len(args.reference):
        parser.error("Prior reference files must be distinct")
    weights = np.stack([np.loadtxt(path, ndmin=1) for path in args.reference])
    first = reports[0]["first"]
    rows = np.genfromtxt(args.posterior, names=True, ndmin=1)[first:first+weights.shape[1]]
    fields = {name: rows[name] for name in args.field}
    score = summarize(reports, weights, fields)
    score["reference_sha256"] = reference_hashes
    print(json.dumps(score, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()

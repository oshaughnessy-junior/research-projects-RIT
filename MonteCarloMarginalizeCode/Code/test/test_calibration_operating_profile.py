import numpy as np

from RIFT.calmarg import operating_profile, postprocess


class Waveforms:
    def frequency_domain_strain(self, parameters):
        return parameters["value"]


class Original:
    time_marginalization = False

    def log_likelihood_ratio(self, parameters):
        return -parameters["value"] ** 2


class Bank(Original):
    waveform_generator = Waveforms()

    def __init__(self, nodes):
        self.nodes = nodes

    def get_sky_frame_parameters(self, parameters):
        return {}

    def get_calibration_log_likelihoods(self, signal_polarizations=None, parameters=None):
        value = parameters["value"]
        if signal_polarizations is not None:
            assert signal_polarizations == value
        return -(self.nodes[:, 0] - value) ** 2


def test_profile_maximum_prefix_reproduces_production_draws():
    samples = [dict(value=value) for value in np.linspace(0.1, 0.8, 8)]
    prior = (np.array(["amplitude"]), np.zeros(1), np.ones(1), {})
    original = Original()

    def make_bank(nodes, names, fixed):
        return Bank(nodes)

    report = operating_profile.measure(
        samples, original, make_bank, prior,
        seed=187, pilot_points=3, pilot_counts=[15, 30], evaluation_counts=[10, 20])
    production = postprocess.evaluate_batch(
        samples, original, make_bank, prior, seed=187, first=0,
        pilot_points=3, pilot_curves=30, evaluation_curves=20, draw_calibration=False)
    row = report["evaluations"][-1]["budgets"][-1]
    assert report["training_rows"] == production["training_rows"].tolist()
    for key in ("log_weights", "inner_ess", "largest_curve_share"):
        np.testing.assert_allclose(row[key], production[key], atol=1e-14, rtol=0)
    assert len(report["prior_only"]) == 2
    assert not np.allclose(report["prior_only"][-1]["log_weights"], row["log_weights"])


def test_profile_worker_writes_only_the_diagnostic(tmp_path):
    import json

    from test_adaptive_calibration_postprocess import BIN, _input_files, _run

    samples, dump = _input_files(tmp_path)
    report = tmp_path / "probe.json"
    command = [BIN / "calibration_reweighting.py", "--posterior_sample_file", samples,
               "--data_dump_file", dump, "--use_rift_samples", "True", "--fmin", "20",
               "--adaptive-calibration", "--adaptive-calibration-pilot-points", "1",
               "--adaptive-calibration-profile-pilot-counts", "12",
               "--adaptive-calibration-profile-evaluation-counts", "12", "20",
               "--adaptive-calibration-profile-output", report]
    _run(command, tmp_path)
    measured = json.loads(report.read_text())
    assert len(measured["training_rows"]) == 1
    assert measured["identity"]["profile_sha256"]
    assert measured["prior_only"][1]["evaluation_curves"] == 20
    assert len(measured["evaluations"][0]["budgets"][1]["log_weights"]) == 3
    assert not (tmp_path / "weight_files").exists()
    assert not (tmp_path / "weights.dat").exists()
    assert not (tmp_path / "reweighted_posterior_samples.dat").exists()

"""Independent Bilby prior comparison; run by calmarg-check, which installs Bilby."""
import pytest
from test_calmarg_calibration import _envelope


@pytest.mark.parametrize("convention", ["data", "template"])
def test_envelope_prior_matches_bilby(tmp_path, convention):
    """Compare actual prior nodes with the independent Bilby implementation."""
    import numpy as np
    from bilby.gw.prior import CalibrationPriorDict
    from RIFT.calmarg.generate_realizations import node_prior
    path = tmp_path / "envelope.txt"
    _envelope(path, varying=True)
    ours = node_prior(path, 21, 120, 6, correction_type=convention)
    reference = CalibrationPriorDict.from_envelope_file(
        str(path), 21, 120, 6, "X1", correction_type=convention)
    mean = [reference[f"recalib_X1_amplitude_{i}"].mu + 1 for i in range(6)]
    mean += [reference[f"recalib_X1_phase_{i}"].mu for i in range(6)]
    sigma = [reference[f"recalib_X1_amplitude_{i}"].sigma for i in range(6)]
    sigma += [reference[f"recalib_X1_phase_{i}"].sigma for i in range(6)]
    np.testing.assert_allclose(ours["mean"], mean, atol=1e-14)
    np.testing.assert_allclose(ours["sigma"], sigma, atol=1e-14)



@pytest.mark.parametrize("setting", [None, {"H1":"template", "V1":"data"}])
def test_reweighting_forwards_instrument_metadata(tmp_path, setting):
    """Execute the production prior-construction site against Bilby."""
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    import bilby
    from RIFT.calmarg.calibration import correction_type_for_ifo
    path = Path(__file__).resolve().parents[1] / "bin/calibration_reweighting.py"
    tree = ast.parse(path.read_text())
    call = next(n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "ifo_calibration_priors" for t in n.targets))
    envelope = tmp_path / "envelope.txt"
    _envelope(envelope)
    for ifo in ["H1", "V1"]:
        detector = SimpleNamespace(name=ifo, minimum_frequency=20, maximum_frequency=120,
                                   calibration_model=SimpleNamespace(n_points=5))
        ns = dict(bilby=bilby, ifo=detector,
                  calibration_file_path=str(envelope), calibration_correction_type=setting,
                  correction_type_for_ifo=correction_type_for_ifo,
                  bilby_pipe=SimpleNamespace(utils=SimpleNamespace(convert_string_to_dict=lambda x:x)))
        exec(compile(ast.Module(body=[call], type_ignores=[]), str(path), "exec"), ns)
        assert len(ns["ifo_calibration_priors"]) == 3 * detector.calibration_model.n_points
        expected = 1/1.1 if correction_type_for_ifo(setting, ifo) == "data" else 1.1
        assert ns["ifo_calibration_priors"][f"recalib_{ifo}_amplitude_0"].mu + 1 == pytest.approx(expected)


def test_saved_spline_priors():
    from types import SimpleNamespace
    import bilby
    from RIFT.calmarg.calibration import dump_spline_priors

    ifo = SimpleNamespace(name="H1", minimum_frequency=20, maximum_frequency=512,
                          calibration_model=SimpleNamespace(n_points=5))
    expected = bilby.gw.prior.CalibrationPriorDict.constant_uncertainty_spline(
        0.2, 0.1, 20, 512, 5, "H1")
    settings = dict(spline_calibration_amplitude_uncertainty_dict='{"H1":0.2}',
                    spline_calibration_phase_uncertainty_dict={"H1": 0.1})
    data = SimpleNamespace(priors_dict=dict(expected, mass_1=1, recalib_L1_phase_0=2),
                           meta_data={"command_line_args": settings})
    selected = dump_spline_priors(data, ifo)
    assert selected.keys() == expected.keys()
    assert all(selected[k] is v for k, v in expected.items())
    for field, bad in [("frequency_1", expected["recalib_H1_frequency_0"]),
                       ("phase_2", expected["recalib_H1_amplitude_2"]),
                       ("amplitude_0", None)]:
        key = "recalib_H1_" + field
        data.priors_dict[key] = bad
        with pytest.raises(ValueError, match=key):
            dump_spline_priors(data, ifo)
        data.priors_dict[key] = expected[key]
    del settings["spline_calibration_phase_uncertainty_dict"]
    with pytest.raises(ValueError, match="phase"):
        dump_spline_priors(data, ifo)

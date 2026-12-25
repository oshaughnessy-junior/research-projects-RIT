"""Exercise the Asimov adapter without starting a Condor scheduler."""
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("asimov")
rift = pytest.importorskip("RIFT.asimov.rift")


@pytest.fixture
def staged(tmp_path):
    adapter = rift.Rift.__new__(rift.Rift)
    adapter.logger = Mock()
    adapter.production = SimpleNamespace(
        name="staged", rundir=str(tmp_path), event=SimpleNamespace(name="event"),
        meta={"scheduler": {"stage calibration": True, "osg": True,
                            "pipeline": {"calibration-reweighting-osg": True},
                            "environment variables": {"OMP_NUM_THREADS": 1}},
              "sampler": {"likelihood": {"calibration": {"sample": True}}},
              "interferometers": ["H1"]})
    frames = tmp_path / "frames_dir"
    frames.mkdir()
    frame = frames / "H1-STRAIN-12345-4.gwf"
    frame.write_bytes(b"data")
    (tmp_path / "local.cache").write_text(f"H1 STRAIN 12345 4 {frame.as_uri()}\n")
    (tmp_path / "cal_envelopes").mkdir()
    (tmp_path / "cal_envelopes/H1.txt").write_text("envelope")
    (tmp_path / "H1-psd.xml.gz").write_bytes(b"psd")
    ini = tmp_path / "bilby-calibration.ini"
    ini.write_text("data-dict = {H1:old}\n" +
                   "spline-calibration-envelope-dict={H1:" + str(tmp_path / "cal_envelopes/H1.txt") + "}\n")
    (tmp_path / "Bilby_pickle.sub").write_text(f'arguments = " {ini} --dump x "\n')
    (tmp_path / "Calib_reweight.sub").write_text(
        'arguments = " --use_local_cal_files --start_index $(macrostartidx) --end_index $(macroendidx) "\nuniverse = container\ncontainer_image = cpu.sif\n'
        "transfer_input_files = ./cal_envelopes,calmarg_data_dump.pickle,extrinsic_posterior_samples.dat\n"
        "transfer_output_files = weight_files\nshould_transfer_files = YES\n")
    (tmp_path / "CAL_REWEIGHT_COMBINE.sub").write_text('arguments = " weight_files/ "\n')
    return adapter


def test_exact_flat_bilby_dependency(staged, tmp_path):
    analysis = pytest.importorskip("asimov.analysis")
    if not hasattr(analysis, "Analysis") or not hasattr(analysis.Analysis, "_process_dependencies"):
        pytest.skip("Asimov 0.8 dependency resolver")
    event = staged.production.event
    required = ["rimsky-bilby-analysis_0", "rimsky-bayesline-analysis_0"]
    event.analyses = event.productions = []
    for name in required + ["rimsky-bilby-analysis_1", "staged"]:
        item = analysis.Analysis()
        item.name, item.event, item.category, item.meta = name, event, "analyses", {}
        event.analyses.append(item)
    item._needs = required
    item.meta = staged.production.meta
    # Asimov 0.5 reads meta["needs"], later resolvers read _needs.
    item.meta["needs"] = required
    staged.production = item
    ini = tmp_path / (required[0] + ".ini")
    ini.write_text("data-dict={H1:test}\n")
    event.repository = Mock()
    event.repository.find_prods.return_value = [str(ini)]
    staged._configure_staged_calibration()
    event.repository.find_prods.assert_called_once_with(required[0], "analyses")
    cal = item.meta["sampler"]["likelihood"]["calibration"]
    assert cal.pop("bilby ini file") == str(ini.resolve())
    item._needs.append("rimsky-bilby-analysis_1")
    with pytest.raises(rift.PipelineException):
        staged._configure_staged_calibration()


def test_rimsky_bilby_run_directory(staged, tmp_path):
    upstream = SimpleNamespace(name="rimsky-bilby-analysis_0", category="analyses",
                               pipeline=SimpleNamespace(name="rimsky-bilby"),
                               meta={"rundir": str(tmp_path)}, rundir=str(tmp_path))
    staged.production.dependencies = [upstream.name]
    staged.production.event.productions = [upstream]
    repo = staged.production.event.repository = Mock()
    cal = staged.production.meta["sampler"]["likelihood"]["calibration"]
    ini = tmp_path / "bilby_config.ini"
    with pytest.raises(rift.PipelineException, match="bilby_config.ini"):
        staged._configure_staged_calibration()
    ini.write_text("data-dict=None\n")
    staged._configure_staged_calibration()
    assert cal.pop("bilby ini file") == str(ini.resolve())
    repo.find_prods.assert_not_called()

    override = tmp_path / "explicit.ini"
    override.write_text("data-dict=None\n")
    upstream.meta["ini"] = str(override)
    staged._configure_staged_calibration()
    assert cal.pop("bilby ini file") == str(override.resolve())
    del upstream.meta["ini"]
    upstream.pipeline.name = "bilby"
    repo.find_prods.return_value = [str(override)]
    staged._configure_staged_calibration()
    assert cal["bilby ini file"] == str(override.resolve())


def test_real_submit_path_and_retry(staged, tmp_path, monkeypatch):
    monkeypatch.setenv("OMP_NUM_THREADS", "12")
    popen = Mock()
    popen.return_value.returncode = 0
    popen.return_value.communicate.return_value = (b"submitted to cluster 123", None)
    monkeypatch.setattr(rift.subprocess, "Popen", popen)
    staged._check_staged_calibration(bind=True)
    ini = tmp_path / "bilby-calibration.ini"
    assert str(tmp_path / "frames_dir/H1-STRAIN-12345-4.gwf") in ini.read_text()
    for _ in range(2):
        assert staged.submit_dag()[0] == "123"
        env = popen.call_args[1]["env"]
        assert env["OMP_NUM_THREADS"] == "1"
        assert os.environ["OMP_NUM_THREADS"] == "12"
    ini.write_text(ini.read_text().replace("H1-STRAIN-12345-4.gwf", "wrong"))
    with pytest.raises(rift.PipelineException):
        staged.submit_dag()
    assert popen.call_count == 2
    assert "wrong" in ini.read_text()


@pytest.mark.parametrize("filename", [
    "Calib_reweight.sub", "CAL_REWEIGHT_COMBINE.sub", "Bilby_pickle.sub", "local.cache",
    "cal_envelopes/H1.txt", "frames_dir/H1-STRAIN-12345-4.gwf", "H1-psd.xml.gz",
])
def test_no_submit_after_incomplete_staging(staged, tmp_path, monkeypatch, filename):
    staged._check_staged_calibration(bind=True)
    (tmp_path / filename).unlink()
    popen = Mock()
    monkeypatch.setattr(rift.subprocess, "Popen", popen)
    with pytest.raises(rift.PipelineException):
        staged.submit_dag()
    popen.assert_not_called()


@pytest.mark.parametrize("dump", [True, False])
def test_single_job_outputs(staged, tmp_path, dump):
    (tmp_path / "CAL_REWEIGHT_COMBINE.sub").unlink()
    submit = tmp_path / "Calib_reweight.sub"
    outputs = "weights.dat,reweighted_posterior_samples.dat"
    if dump:
        outputs += ",weights.extended_posterior"
    submit.write_text(submit.read_text().replace(
        "--start_index $(macrostartidx) --end_index $(macroendidx)",
        "--dump_cal_realization" if dump else "").replace("weight_files", outputs))
    staged._check_staged_calibration(bind=True)
    staged._check_staged_calibration()
    submit.write_text(submit.read_text().replace(outputs, "weight_files"))
    with pytest.raises(rift.PipelineException):
        staged._check_staged_calibration()


def test_reject_replaced_envelope_mapping_on_retry(staged, tmp_path, monkeypatch):
    staged._check_staged_calibration(bind=True)
    ini = tmp_path / "bilby-calibration.ini"
    ini.write_text(ini.read_text().replace("cal_envelopes/H1.txt", "cal_envelopes/L1.txt"))
    popen = Mock()
    monkeypatch.setattr(rift.subprocess, "Popen", popen)
    with pytest.raises(rift.PipelineException, match="staged calibration envelopes"):
        staged.submit_dag()
    popen.assert_not_called()


def test_reject_same_basename_external_envelope_transfer(staged, tmp_path):
    staged._check_staged_calibration(bind=True)
    submit = tmp_path / "Calib_reweight.sub"
    submit.write_text(submit.read_text().replace("./cal_envelopes", "../other/cal_envelopes"))
    with pytest.raises(rift.PipelineException, match="envelope transfer"):
        staged._check_staged_calibration()


@pytest.mark.parametrize("code,output", [
    (1, b"submit rejected"), (1, b"not submitted to cluster 123"), (0, b"submitted to cluster unknown"),
])
def test_submit_error_without_issue_object(staged, monkeypatch, code, output):
    staged._check_staged_calibration(bind=True)
    popen = Mock()
    popen.return_value.returncode = code
    popen.return_value.communicate.return_value = (output, None)
    monkeypatch.setattr(rift.subprocess, "Popen", popen)
    with pytest.raises(rift.PipelineException, match="DAG file could not be submitted"):
        staged.submit_dag()
    assert not hasattr(staged.production, "job_id")


def test_constant_uncertainties_require_both_widths(staged, tmp_path):
    ini = tmp_path / "bilby-calibration.ini"
    (tmp_path / "cal_envelopes/H1.txt").unlink()
    ini.write_text('data-dict=None\nspline-calibration-envelope-dict=None\n'
                   'spline-calibration-amplitude-uncertainty-dict={"H1":0.2}\n')
    with pytest.raises(rift.PipelineException):
        staged._check_staged_calibration(bind=True)
    ini.write_text(ini.read_text() + 'spline-calibration-phase-uncertainty-dict={"H1":0.1}\n')
    staged._check_staged_calibration(bind=True)
    staged._check_staged_calibration()
    ini.write_text(ini.read_text().replace("0.1", "-0.1"))
    with pytest.raises(rift.PipelineException):
        staged._check_staged_calibration()


def test_envelope_precedes_unused_widths(staged, tmp_path):
    ini = tmp_path / "bilby-calibration.ini"
    ini.write_text(ini.read_text() + "spline-calibration-amplitude-uncertainty-dict={H1:0.2}\n")
    staged._check_staged_calibration(bind=True)


def test_constants_only_retry_requires_transfer_directory(staged, tmp_path):
    pytest.importorskip("bilby_pipe")
    ini = tmp_path / "bilby-calibration.ini"
    (tmp_path / "cal_envelopes/H1.txt").unlink()
    ini.write_text("data-dict=None\nspline-calibration-envelope-dict=None\n"
                   "spline-calibration-amplitude-uncertainty-dict={H1:0.2}\n"
                   "spline-calibration-phase-uncertainty-dict={'H1':0.1}\n")
    staged._check_staged_calibration(bind=True)
    (tmp_path / "cal_envelopes").rmdir()
    with pytest.raises(rift.PipelineException, match="transfer"):
        staged._check_staged_calibration()

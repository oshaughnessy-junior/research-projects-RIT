"""Generate adaptive OSG submits and exercise the worker's local envelope lookup."""

import os
import re

import pytest

from hyperpipe.integration.run_pseudo_build_gate import _build, _make_seed_grids
from test_adaptive_calibration_postprocess import _input_files, _run
from test_q_time_pregrid_dag import BIN, _shim_path_dir


@pytest.fixture
def osg_inputs(tmp_path, monkeypatch):
    stub = _shim_path_dir(tmp_path) / "bilby_pipe_generation"
    stub.write_text("#!/bin/sh\nexit 1\n")
    stub.chmod(0o755)
    monkeypatch.setenv("PATH", f"{stub.parent}:{os.environ.get('PATH', '')}")
    xml, ascii_grid = _make_seed_grids(tmp_path)
    cache = tmp_path / "empty.cache"
    cache.touch()
    dump = tmp_path / "preexisting.pickle"
    dump.touch()

    # The ini names need not match Bilby's staged standard names.
    canonical = tmp_path / "canonical"
    canonical.mkdir()
    for ifo in ("H1", "L1"):
        (canonical / f"{ifo}.txt").write_text(f"{ifo} data\n")
        (tmp_path / f"{ifo}-original.dat").write_text(f"{ifo} data\n")
    ini = tmp_path / "event.ini"
    ini.write_text(
        "channel-dict = {H1:FAKE,L1:FAKE}\n"
        "data-dict = {H1:/dev/null,L1:/dev/null}\n"
        "waveform-approximant = IMRPhenomXPHM\n"
        f"spline-calibration-envelope-dict = {{H1:{tmp_path}/H1-original.dat,"
        f"L1:{tmp_path}/L1-original.dat}}\n"
    )
    return dict(grids={"BasicIteration": xml, "Hyperpipe": ascii_grid}, cache=cache,
                dump=dump, ini=ini, canonical=canonical)


def _osg_build(tmp_path, inputs, builder, source, label=None, adaptive=True, with_envelopes=True):
    extra = ["--ile-no-gpu", "--ile-sampler-method", "AV"]
    if adaptive:
        extra += ["--calibration-reweighting-adaptive"]
        if source == "pickle" and with_envelopes:
            extra += ["--calibration-reweighting-envelope-directory", str(inputs["canonical"])]
    return _build(
        builder, tmp_path, inputs["grids"][builder], inputs["cache"],
        inputs["dump"] if source == "pickle" else None,
        bilby_ini=inputs["ini"] if source == "ini" else None,
        osg_calibration=True, extra_args=extra, run_label=label,
    )


def _calibration_submits(run, builder):
    if builder == "BasicIteration":
        return "Calib_reweight.sub", "CAL_REWEIGHT_COMBINE.sub"
    return "TERMINAL_calibration_reweight.sub", "TERMINAL_calibration_merge.sub"


def _submit_field(submit, name):
    return re.search(rf"^{name}\s*=\s*(.*)$", submit, re.MULTILINE).group(1)


@pytest.mark.parametrize("builder", ["BasicIteration", "Hyperpipe"])
@pytest.mark.parametrize("source", ["ini", "pickle"])
def test_adaptive_osg_transfers_envelopes_and_keeps_fixed_time(tmp_path, osg_inputs, builder, source):
    run = _osg_build(tmp_path, osg_inputs, builder, source)
    worker, merge = _calibration_submits(run, builder)
    submit = (run / worker).read_text()
    worker_args = _submit_field(submit, "arguments")
    assert "--adaptive-calibration" in worker_args
    assert "--use_local_cal_files" in worker_args
    assert "--time_marginalization" not in worker_args
    assert "--start_index $(macrostartidx)" in worker_args
    assert "--end_index $(macroendidx)" in worker_args
    assert "--adaptive-expected-count 7" in worker_args

    transfers = _submit_field(submit, "transfer_input_files").split(",")
    assert any(p.strip().endswith("extrinsic_posterior_samples.dat") for p in transfers)
    pickle_basename = ("calmarg_data_dump.pickle" if source == "ini" else "preexisting.pickle")
    assert any(p.strip().endswith(pickle_basename) for p in transfers)
    assert any(p.strip().rstrip("/").endswith("cal_envelopes") for p in transfers)
    assert _submit_field(submit, "transfer_output_files") == "weight_files"
    for ifo in ("H1", "L1"):
        assert (run / "cal_envelopes" / f"{ifo}.txt").read_text() == f"{ifo} data\n"

    dag = next(path for path in run.glob("*.dag") if (f"/{worker}" in path.read_text()
                                                      or f" {worker}" in path.read_text()))
    dag_text = dag.read_text()
    calibration_nodes = re.findall(rf"^JOB\s+\S+\s+\S*{re.escape(worker)}$", dag_text, re.M)
    assert len(calibration_nodes) == 4
    merge_args = _submit_field((run / merge).read_text(), "arguments")
    assert "--adaptive-calibration --adaptive-expected-count 7" in merge_args


def test_legacy_osg_keeps_the_native_time_flag_and_adaptive_requires_envelopes(tmp_path, osg_inputs):
    builder = "Hyperpipe"
    with pytest.raises(RuntimeError, match="--calibration-reweighting-envelope-directory"):
        _osg_build(tmp_path, osg_inputs, builder, "pickle", "reject", with_envelopes=False)
    run = _osg_build(tmp_path, osg_inputs, builder, "pickle", "prior", adaptive=False)
    worker, merge = _calibration_submits(run, builder)
    worker_args = _submit_field((run / worker).read_text(), "arguments")
    assert re.search(r"--time_marginalization(?:=|\s+)True", worker_args)
    assert "--adaptive-calibration" not in worker_args
    assert "--adaptive-calibration" not in (run / merge).read_text()


def test_adaptive_and_legacy_use_their_respective_local_envelope_names(tmp_path):
    import json
    import pickle

    samples, dump = _input_files(tmp_path)
    data = pickle.loads(dump.read_bytes())
    metadata = data.meta_data["command_line_args"]
    metadata["spline_calibration_envelope_dict"] = json.dumps({"H1": "/offline/H1-original.dat"})
    dump.write_bytes(pickle.dumps(data))

    staged = tmp_path / "cal_envelopes"
    staged.mkdir()
    contents = (tmp_path / "H1.txt").read_bytes()
    canonical = staged / "H1.txt"
    canonical.write_bytes(contents)
    old_name = staged / "H1-original.dat"
    args = [BIN / "calibration_reweighting.py", "--posterior_sample_file", samples,
            "--data_dump_file", dump, "--use_local_cal_files", "--use_rift_samples", "True",
            "--fmin", "20", "--number_of_calibration_curves", "24"]
    _run(args + ["--adaptive-calibration", "--adaptive-calibration-pilot-curves", "24"], tmp_path)
    assert (tmp_path / "adaptive_calibration.npz").is_file()

    # The default worker continues to use the stored basename.
    canonical.unlink()
    old_name.write_bytes(contents)
    _run(args, tmp_path)
    assert (tmp_path / "reweighting_resume.dat").is_file()


def test_staged_asimov_basic_iteration(tmp_path, monkeypatch, osg_inputs):
    """Generate real EXTR and calibration submits with the Asimov staging switch."""
    monkeypatch.setenv("RIFT_ASIMOV_STAGE_BILBY", "1")
    original = osg_inputs["ini"].read_text()
    run = _osg_build(tmp_path, osg_inputs, "BasicIteration", "ini", adaptive=False)
    assert (run / "ILE_extr.sub").is_file()
    assert original == osg_inputs["ini"].read_text()
    private = run / "bilby-calibration.ini"
    assert str(private) in (run / "Bilby_pickle.sub").read_text()
    assert str(run / "cal_envelopes/H1.txt") in private.read_text()
    submit = (run / "Calib_reweight.sub").read_text()
    assert _submit_field(submit, "arguments").count("--use_local_cal_files") == 1
    assert "./cal_envelopes" in _submit_field(submit, "transfer_input_files")
    assert _submit_field(submit, "transfer_output_files") == "weight_files"
    assert "weight_files/" in (run / "CAL_REWEIGHT_COMBINE.sub").read_text()

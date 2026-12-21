"""Tests for tidal priors, OSG container-manifest submit, and BasicIteration/add-extrinsic ledger runs."""
import json
import os
import subprocess
import sys

import numpy as np
import pytest

from ledger_common import CODE, ILE_EXE, run_bounded
from RIFT import lalsimutils
from RIFT.ledger import controller, extrinsic, ospool, proposal, rundir, space
from RIFT.ledger.backends._cpu_precompute import _make_waveform_params


def test_tidal_box_grid_and_lambda_tilde_parity():
    box = space.Box([1.1, 1.4], [0.20, 0.25], 0.05, lambda1_range=[0.0, 5000.0], lambda2_range=[0.0, 5000.0])
    assert box.has_tides and box.b_uniforms == 6 and len(box.grid_columns) == 10
    reloaded = space.Box.from_json(box.to_json())
    assert reloaded.has_tides and reloaded.lambda1_range == (0.0, 5000.0) and reloaded.lambda2_range == (0.0, 5000.0)

    prop = proposal.PriorProposal(box, seed=42)
    pl = proposal.draw_plan(prop, box, n_streams=2, lo=0, hi=16)
    g = pl["grid"][pl["ok"]]
    assert g.shape[1] == 10
    assert np.all((g[:, 8] >= 0.0) & (g[:, 8] <= 5000.0))
    assert np.all((g[:, 9] >= 0.0) & (g[:, 9] <= 5000.0))

    a2, b2 = space.from_grid(g)
    np.testing.assert_allclose(space.to_grid(a2, b2), g, rtol=1e-12, atol=1e-12)

    s = space.summaries(g)
    ref_lt, ref_dlt = lalsimutils.tidal_lambda_tilde(g[:, 0], g[:, 1], g[:, 8], g[:, 9])
    np.testing.assert_allclose(s["lambda_tilde"], ref_lt, rtol=1e-12, atol=1e-12)
    np.testing.assert_allclose(s["delta_lambda_tilde"], ref_dlt, rtol=1e-12, atol=1e-12)


def test_rundir_parses_tidal_cip_options_and_defaults():
    base = [
        "--mc-range", "[1.15,1.25]", "--eta-range", "[0.20,0.25]", "--chi-max", "0.05",
        "--use-precessing", "--parameter", "mc", "--parameter", "delta_mc",
        "--parameter", "chi1", "--parameter", "chi2", "--parameter", "cos_theta1",
        "--parameter", "cos_theta2", "--parameter", "phi1", "--parameter", "phi2",
        "--parameter", "lambda1", "--parameter", "lambda2",
    ]
    # Default CIP tidal bounds: lambda_min=0.01, lambda_max=4000
    dflt = rundir.box_from_cip_tokens(base)
    assert dflt.has_tides and dflt.lambda1_range == (0.01, 4000.0) and dflt.lambda2_range == (0.01, 4000.0)

    box = rundir.box_from_cip_tokens(base + ["--lambda-max", "5000", "--lambda-small-max", "4000"])
    assert box.has_tides and box.lambda1_range == (0.01, 5000.0) and box.lambda2_range == (0.01, 4000.0)

    explicit = rundir.box_from_cip_tokens(base + ["--lambda-min", "0", "--lambda-max", "5000"])
    assert explicit.lambda1_range == (0.0, 5000.0) and explicit.lambda2_range == (0.0, 5000.0)

    nsbh = rundir.box_from_cip_tokens(base + ["--lambda1-range", "[0,0]", "--lambda2-range", "[0,5000]"])
    assert nsbh.has_tides and nsbh.lambda1_range == (0.0, 0.0) and nsbh.lambda2_range == (0.0, 5000.0)

    # BasicIteration synthesized header (path=None) matches box columns
    hdr = rundir.grid_header(None, box=box)
    assert hdr[-1].split()[1:] == ["lnL", "sigma_lnL"] + list(space.TIDAL_GRID_COLUMNS)


def test_make_waveform_params_sets_lambdas_for_10_col_row():
    cfg = dict(approx="IMRPhenomPv2_NRTidalv2", ampO=-1, phaseO=7, taper=0,
               fmin_template=20.0, reference_freq=100.0, event_time=1126259462.4)
    p8 = _make_waveform_params([1.4, 1.3, 0.0, 0.0, 0.01, 0.0, 0.0, -0.01], cfg, 1.0 / 4096.0, 1.0 / 32.0)
    assert p8.lambda1 == 0.0 and p8.lambda2 == 0.0
    p10 = _make_waveform_params([1.4, 1.3, 0.0, 0.0, 0.01, 0.0, 0.0, -0.01, 420.5, 610.25], cfg, 1.0 / 4096.0, 1.0 / 32.0)
    assert p10.lambda1 == pytest.approx(420.5) and p10.lambda2 == pytest.approx(610.25)


def test_tidal_extrinsic_posterior_table_appends_tidal_columns():
    g = np.array([[1.4, 1.3, 0.0, 0.0, 0.01, 0.0, 0.0, -0.01, 400.0, 600.0]])
    rec = [dict(ra=[0.5], dec=[0.2], tgeo=[0.0], phiorb=[0.1], incl=[0.4], psi=[0.3], dist=[40.0], lnL_draw=[100.0])]
    text, _, _ = extrinsic.posterior_table(g, rec, np.array([0.0]), n_out=1, rng=np.random.default_rng(1),
                                           event_time=1126259462.4, n_eff=10.0)
    lines = text.strip().splitlines()
    assert lines[0].endswith("lambda1 lambda2 lambda_tilde delta_lambda_tilde")
    vals = [float(x) for x in lines[1].split()]
    ref_lt, ref_dlt = lalsimutils.tidal_lambda_tilde(1.4, 1.3, 400.0, 600.0)
    assert vals[-4:] == pytest.approx([400.0, 600.0, float(ref_lt), float(ref_dlt)])


def test_tidal_end_to_end_fake_resident_run_certifies_and_verifies(tmp_path):
    run_dir = tmp_path / "tidal_run"
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    cmd = [
        sys.executable, os.path.join(CODE, "bin", "rift-run"),
        "--run-dir", str(run_dir),
        "--resident-backend", "fake",
        "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
        "--lambda1-range", "[0,5000]", "--lambda2-range", "[0,5000]",
        "--set", "learn_per_stream=40", "--set", "frozen_per_stream=60",
        "--set", "target_n_eff=80", "--set", "lnz_tol=0.2", "--set", "min_bin_n_eff=0",
    ]
    out = run_bounded(cmd, cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out.returncode == 0, out.stdout[-2000:]
    cert = json.load(open(run_dir / "certificate.json"))
    assert cert["certified"] and "lambda_tilde" in cert["estimate"]["params"]
    samples = np.loadtxt(run_dir / "posterior_samples.dat", comments="#", ndmin=2)
    assert samples.shape[1] == 12  # lnL, sigma_lnL, + 10 tidal grid columns
    ver = run_bounded([sys.executable, os.path.join(CODE, "bin", "rift-run"), "verify", "--run-dir", str(run_dir)],
                      cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert ver.returncode == 0, ver.stdout[-2000:]


def test_ospool_write_submit_supports_container_manifest_and_igwn_classads(tmp_path):
    run_dir = tmp_path / "osg_run"
    run_dir.mkdir()
    manifest = tmp_path / "family.yaml"
    manifest.write_text(
        "version: 1\n"
        "capability_attr: GPUs_Capability\n"
        "fallback: cpu\n"
        "containers:\n"
        "- label: cpu\n"
        "  image: osdf:///igwn/cit/staging/pe.testing/rift-cpu.sif\n"
        "- label: legacy\n"
        "  image: osdf:///igwn/cit/staging/pe.testing/rift-cuda118.sif\n"
        "  cuda_capability_min: 6.1\n"
        "  cuda_capability_max: 9\n"
        "- label: modern\n"
        "  image: osdf:///igwn/cit/staging/pe.testing/rift-cuda128.sif\n"
        "  cuda_capability_min: 9\n"
        "  cuda_capability_max: 12.1\n"
    )
    engine = dict(mode="resident", backend="fake", cwd=str(tmp_path), ile_args=[])
    (run_dir / "engine.json").write_text(json.dumps(engine))
    out = ospool.write_submit(
        str(run_dir), fleet=4, image=str(manifest), event_bundle="osdf:///ospool/ap41/data/test/event.tgz",
        accounting_group="cit.rift", accounting_group_user="richard.oshaughnessy",
        pools="IGWN", flock_local=False, avoid_hosts=["node508.cluster.ldas.cit"],
        online_cbc_iir_gpu=False, container_is_common=False,
    )
    sub = open(out["submit"]).read()
    assert "universe                = container" in sub
    assert "rift-cuda118.sif" in sub and "rift-cuda128.sif" in sub
    assert "MY.TransferInput" in sub and "osdf:///igwn/cit/staging/pe.testing/rift-cuda128.sif" in sub
    assert "GlobalMemoryMb >= 15000" in sub and "Capability >= 6.1" in sub
    assert "accounting_group        = cit.rift" in sub
    assert "+POOLS                  = \"IGWN\"" in sub
    assert "MY.flock_local          = False" in sub
    assert "+Online_CBC_IIR_GPU_x2200 = False" in sub
    assert "container_is_common     = False" in sub
    assert 'TARGET.Machine =!= "node508.cluster.ldas.cit"' in sub
    dag_text = open(out["dag"]).read()
    assert os.path.isfile(out["dag"]) and "JOB station" in dag_text and "ABORT-DAG-ON station 5 RETURN 5" in dag_text
    pilot_sh = open(out["wrapper"]).read()
    assert "CUDA_PATH" in pilot_sh and "cuda_nvrtc/lib" in pilot_sh and "LD_LIBRARY_PATH" in pilot_sh


def test_review_regressions_pilot_10col_nsbh_bundle_and_refusals(tmp_path):
    from RIFT.ledger.backends._sky_proposal import plan_pilot_rows, pilot_items_for_lease

    # CRITICAL #1: plan_pilot_rows must preserve all 10 tidal columns (not r[-8:])
    run_dir = tmp_path / "pilot10"
    box = space.Box([1.1, 1.4], [0.20, 0.25], 0.05, lambda1_range=[0.0, 5000.0], lambda2_range=[0.0, 5000.0])
    controller.init(str(run_dir), box, learn_per_stream=8, frozen_per_stream=8)
    r = controller.Run(str(run_dir))
    os.makedirs(r.p("plans"), exist_ok=True)
    pl = r.plan(1, proposal.PriorProposal(box, seed=7), 8)
    want = [tuple(float(x) for x in g) for g in pl["grid"][pl["ok"]][:4]]
    got = plan_pilot_rows(str(run_dir), 1, 4)
    assert got == want and all(len(row) == 10 for row in got)
    items = pilot_items_for_lease(want, len(want), got, 4, lambda i: f"lease-{i}", lambda row: "recomputed", lambda: False)
    assert [x[1] for x in items] == [f"lease-{i}" for i in range(4)]

    # HIGH #3: --input-tides accepted, NSBH keeps lambda1=(0,0), stray --lambda-max on BBH stays 8-col
    common = [
        "--mc-range", "[1.15,1.25]", "--eta-range", "[0.20,0.25]", "--chi-max", "0.05",
        "--use-precessing", "--parameter", "mc", "--parameter", "delta_mc",
        "--parameter", "chi1", "--parameter", "chi2", "--parameter", "cos_theta1",
        "--parameter", "cos_theta2", "--parameter", "phi1", "--parameter", "phi2",
    ]
    nsbh_box = rundir.box_from_cip_tokens(common + ["--input-tides", "--parameter", "lambda2", "--lambda-max", "5000"])
    assert nsbh_box.has_tides and nsbh_box.lambda1_range == (0.0, 0.0) and nsbh_box.lambda2_range == (0.01, 5000.0)
    bbh_box = rundir.box_from_cip_tokens(common + ["--lambda-max", "5000"])
    assert not bbh_box.has_tides

    # HIGH #5: defer_bundle_if_missing never swallows absolute path refusal, and make_bundle.sh executes cleanly
    abs_dir = tmp_path / "abs_run"
    abs_dir.mkdir()
    (abs_dir / "engine.json").write_text(json.dumps(dict(
        mode="resident", backend="fake", cwd=str(tmp_path), ile_args=["--cache-file", "/abs/local.cache"]
    )))
    with pytest.raises(SystemExit, match="absolute path"):
        ospool.write_submit(str(abs_dir), fleet=1, image="vanilla", defer_bundle_if_missing=True)

    def_dir = tmp_path / "def_run"
    def_dir.mkdir()
    (def_dir / "engine.json").write_text(json.dumps(dict(
        mode="resident", backend="fake", cwd=str(def_dir), ile_args=["--cache-file", "local.cache"]
    )))
    out = ospool.write_submit(str(def_dir), fleet=1, image="vanilla", defer_bundle_if_missing=True)
    assert out["bundle_pre"] and os.path.isfile(out["bundle_pre"])
    (def_dir / "local.cache").write_text("")
    res = run_bounded(["bash", out["bundle_pre"]], cwd=str(def_dir), env={"PATH": os.environ["PATH"]},
                      text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert res.returncode == 0 and os.path.isfile(out["event_bundle"]), res.stdout

    # HIGH #6: tidal priors refused with non-resident backend
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    nr = run_bounded([
        sys.executable, os.path.join(CODE, "bin", "rift-run"), "--run-dir", str(tmp_path / "nr_tides"),
        "--mc-range", "[1.1,1.4]", "--eta-range", "[0.2,0.25]", "--chi-max", "0.05",
        "--lambda1-range", "[0,5000]", "--lambda2-range", "[0,5000]",
    ], cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert nr.returncode != 0 and "tidal priors require a resident backend" in nr.stdout

    # MEDIUM #11: sky-proposal none with add-extrinsic and valueless flags fail with SystemExit
    with pytest.raises(SystemExit, match="sky-proposal none"):
        rundir.resolve_ledger_run_args("--resident-sky-proposal none", add_extrinsic=True)
    with pytest.raises(SystemExit, match="requires a value"):
        rundir.resolve_ledger_run_args("--resident-backend", add_extrinsic=True)


def test_pseudo_pipe_basic_iteration_ledger_with_extrinsic_and_osg(tmp_path):
    import lal
    from RIFT.misc import hyperpipeline_io

    grid = str(tmp_path / "grid.dat")
    P = lalsimutils.ChooseWaveformParams()
    P.m1, P.m2 = 35.0 * lal.MSUN_SI, 30.0 * lal.MSUN_SI
    P.s1z, P.s2z, P.fref = 0.1, -0.1, 20.0
    hyperpipeline_io.write_grid_from_P_list(
        grid, [P], hyperpipeline_io.DEFAULT_BASE_COLUMNS, lal_module=lal, lalsimutils_module=lalsimutils
    )
    (tmp_path / "empty.cache").write_text("")
    manifest = tmp_path / "family.yaml"
    manifest.write_text(
        "version: 1\ncapability_attr: GPUs_Capability\nfallback: cpu\ncontainers:\n"
        "- label: cpu\n  image: osdf:///igwn/rift-cpu.sif\n"
        "- label: modern\n  image: osdf:///igwn/rift-cuda128.sif\n  cuda_capability_min: 9\n  cuda_capability_max: 12.1\n"
    )
    env = dict(os.environ, PYTHONPATH=CODE,
               PATH=os.pathsep.join([os.path.join(CODE, "bin"), os.path.dirname(sys.executable), os.environ.get("PATH", "")]),
               RIFT_DAG_BACKEND="local", GW_SURROGATE="", SINGULARITY_RIFT_IMAGE=str(manifest),
               LIGO_ACCOUNTING="cit.rift", LIGO_USER_NAME="richard.oshaughnessy")
    base = [
        sys.executable, os.path.join(CODE, "bin", "util_RIFT_pseudo_pipe.py"), "--manual-initial-grid", grid,
        "--fake-data-cache", str(tmp_path / "empty.cache"), "--event-time", "1126259462.391",
        "--manual-ifo-list", "H1,L1", "--approx", "IMRPhenomXPHM", "--assume-precessing", "--fmin-template", "20",
        "--internal-force-iterations", "2", "--internal-n-evaluations-per-iteration", "4", "--n-output-samples", "7",
        "--n-output-samples-last", "7", "--ile-jobs-per-worker", "3", "--skip-reproducibility",
        "--ile-sampler-method", "AV", "--ledger-run",
    ]
    # 1. BasicIteration + --add-extrinsic + --use-osg
    run1 = tmp_path / "basic_osg_extr"
    out1 = run_bounded(base + ["--use-rundir", str(run1), "--pipeline-builder", "BasicIteration",
                               "--add-extrinsic", "--use-osg", "--ledger-run-pilots", "2"],
                       cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out1.returncode == 0, out1.stdout[-3000:]
    eng = json.load(open(run1 / "ledger" / "engine.json"))
    assert eng["backend"] == "cupy-noloop-2dsky" and eng["extrinsic_draws"] == 4
    cfg = json.load(open(run1 / "ledger" / "config.json"))
    assert cfg["extrinsic_required"] is True
    pilot_sub = open(run1 / "ledger" / "ospool" / "pilot.sub").read()
    assert "rift-cuda128.sif" in pilot_sub and "+POOLS                  = \"IGWN\"" in pilot_sub
    dag = open(run1 / "marginalize_intrinsic_parameters_BasicIterationWorkflow.dag").read()
    assert "JOB ledger_station" in dag and "JOB ledger_pilots" in dag
    assert "ABORT-DAG-ON ledger_station 4 RETURN 4" in dag and "ABORT-DAG-ON ledger_station 5 RETURN 5" in dag
    # station.sub restarts itself for about seven days per try, so a few DAG tries, not 100
    assert [x for x in dag.splitlines() if x.startswith("RETRY ledger_station ")] == ["RETRY ledger_station 3"]

    # 2. Hyperpipe + --add-extrinsic (non-OSG) injects resident extrinsic draws and extrinsic_required
    run2 = tmp_path / "hp_extr"
    out2 = run_bounded(base + ["--use-rundir", str(run2), "--pipeline-builder", "Hyperpipe", "--add-extrinsic"],
                       cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out2.returncode == 0, out2.stdout[-3000:]
    stages = json.load(open(run2 / "terminal_stage_specs.json"))["stages"]
    assert [s["name"] for s in stages] == ["ledger_run"]
    assert "--resident-backend cupy-noloop-2dsky" in stages[0]["args"]
    assert "--resident-extrinsic-draws 4" in stages[0]["args"]
    assert "--set extrinsic_required=true" in stages[0]["args"]

    # 3. --use-osg-public does not force +POOLS = "IGWN" even when LIGO_ACCOUNTING is set
    run3 = tmp_path / "public_osg"
    out3 = run_bounded(base + ["--use-rundir", str(run3), "--pipeline-builder", "BasicIteration", "--use-osg-public"],
                       cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out3.returncode == 0, out3.stdout[-3000:]
    pub_sub = open(run3 / "ledger" / "ospool" / "pilot.sub").read()
    assert '+POOLS                  = "IGWN"' not in pub_sub


def test_osg_resume_refuses_mismatched_config(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    ile = work / "args_ile.txt"
    ile.write_text("--time-marginalization --vectorized --gpu --force-xpy --sampler-method AV --cache-file local.cache\n")
    cip = work / "args_cip_list.txt"
    cip_base = (
        "1 --mc-range {mc} --eta-range [0.20,0.25] --chi-max 0.05 --use-precessing "
        "--parameter mc --parameter delta_mc --parameter chi1 --parameter chi2 "
        "--parameter cos_theta1 --parameter cos_theta2 --parameter phi1 --parameter phi2\n"
    )
    cip.write_text(cip_base.format(mc="[1.15,1.25]"))
    kw = dict(ile_args_file=str(ile), prior_args_file=str(cip), ile_exe=ILE_EXE,
              use_osg=True, add_extrinsic=True, raw_args="--resident-backend fake",
              singularity_image="vanilla")
    # Override add_extrinsic=False for fake backend in first check, then test real cupy backend
    kw["add_extrinsic"] = False
    rundir.write_basic_ledger_workflow(str(work), **kw)
    # Re-building with identical settings succeeds
    rundir.write_basic_ledger_workflow(str(work), **kw)
    # Changing chirp-mass range must fail closed
    cip.write_text(cip_base.format(mc="[1.15,1.35]"))
    with pytest.raises(SystemExit, match="incompatible.*box"):
        rundir.write_basic_ledger_workflow(str(work), **kw)
    # Restoring mc-range and changing extrinsic_required must fail closed
    cip.write_text(cip_base.format(mc="[1.15,1.25]"))
    with pytest.raises(SystemExit, match="incompatible.*extrinsic_required"):
        rundir.write_basic_ledger_workflow(str(work), **{**kw, "add_extrinsic": True, "raw_args": ""})


def test_extrinsic_required_blocks_certification_when_sidecars_missing_or_corrupt(tmp_path):
    run_dir = tmp_path / "extr_req"
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    cmd = [
        sys.executable, os.path.join(CODE, "bin", "rift-run"),
        "--run-dir", str(run_dir), "--resident-backend", "fake",
        "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
        "--set", "learn_per_stream=40", "--set", "frozen_per_stream=60",
        "--set", "target_n_eff=80", "--set", "lnz_tol=0.2", "--set", "min_bin_n_eff=0",
    ]
    out = run_bounded(cmd, cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert out.returncode == 0, out.stdout[-2000:]
    # With extrinsic_required=True and no sidecars, controller must refuse certification
    run = controller.Run(str(run_dir))
    run.cfg["extrinsic_required"] = True
    rows, stat = run.ledger()
    hist = controller.load_history(run, run.artifacts(), rows)
    cert, tables = controller.certificate(run, hist, rows, stat)
    assert cert["stop"] is True
    assert extrinsic.EXTRINSIC_TABLE not in tables
    assert cert["certified"] is False
    # Corrupt sidecar on the ACTUAL frozen version must fail closed
    frozen_v = len(hist)
    extr_path = run_dir / "ledger" / ("extr-v%02d-n0001.jsonl" % frozen_v)
    extr_path.write_text("{not valid json\n")
    with pytest.raises(SystemExit, match="bad line"):
        controller.certificate(run, hist, rows, stat)
    # End-to-end: fake backend with extrinsic_required=true must terminate FAILED (not loop re-leasing)
    fail_dir = tmp_path / "extr_req_e2e"
    fail_cmd = [
        sys.executable, os.path.join(CODE, "bin", "rift-run"),
        "--run-dir", str(fail_dir), "--resident-backend", "fake",
        "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
        "--set", "learn_per_stream=40", "--set", "frozen_per_stream=60",
        "--set", "target_n_eff=80", "--set", "lnz_tol=0.2", "--set", "min_bin_n_eff=0",
        "--set", "extrinsic_required=true",
    ]
    run_bounded(fail_cmd, cwd=str(tmp_path), env=env, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert json.load(open(fail_dir / "HEAD.json"))["state"] == "FAILED"
    assert json.load(open(fail_dir / "certificate.json"))["certified"] is False

    # Restart via inproc or spool must refuse mismatched prior or --set overrides
    for tr in ("inproc", "spool"):
        bad_mc = run_bounded([
            sys.executable, os.path.join(CODE, "bin", "rift-run"), "--transport", tr,
            "--run-dir", str(run_dir), "--mc-range", "[1.15,1.35]",
        ], cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert bad_mc.returncode != 0 and "mc_range" in bad_mc.stdout
        bad_extr = run_bounded([
            sys.executable, os.path.join(CODE, "bin", "rift-run"), "--transport", tr,
            "--run-dir", str(run_dir), "--set", "extrinsic_required=true",
        ], cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert bad_extr.returncode != 0 and "extrinsic_required" in bad_extr.stdout

    # Heterodyned precompute must refuse tidal rows and tidal boxes
    from RIFT.ledger.backends import hetero_precompute
    with pytest.raises(ValueError, match="tidal"):
        hetero_precompute._aligned([1.4, 1.3, 0.0, 0.0, 0.01, 0.0, 0.0, -0.01, 420.0, 610.0])
    bad_het = run_bounded([
        sys.executable, os.path.join(CODE, "bin", "rift-run"),
        "--run-dir", str(tmp_path / "het_tides"),
        "--resident-backend", "cupy-noloop-2dsky", "--resident-precompute", "heterodyne",
        "--mc-range", "[1.15,1.25]", "--eta-range", "[0.20,0.25]", "--chi-max", "0.05",
        "--lambda1-range", "[0.01,4000]", "--lambda2-range", "[0.01,4000]",
    ], cwd=str(tmp_path), env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert bad_het.returncode != 0 and "heterodyne" in bad_het.stdout and "tidal" in bad_het.stdout

    # resolve_ledger_run_args propagates --set extrinsic_required=true and refuses false even with duplicate --set
    _, extr_toks = rundir.resolve_ledger_run_args("", add_extrinsic=True, use_osg=False, pilots=1)
    assert "--set" in extr_toks and "extrinsic_required=true" in extr_toks
    with pytest.raises(SystemExit, match="extrinsic_required=false"):
        rundir.resolve_ledger_run_args("--set extrinsic_required=false --set learn_per_stream=40",
                                       add_extrinsic=True, use_osg=False, pilots=1)

"""Tests for eccentricity and meanPerAno priors in RIFT/ledger."""
import json
import math
import os
import subprocess
import sys

import numpy as np
import pytest
from scipy import integrate, stats

from RIFT.ledger import controller, estimator, extrinsic, proposal, rundir
from RIFT.ledger.backends import _cpu_precompute, hetero_modes_precompute, hetero_precompute, lean_precompute
from RIFT.ledger.space import Box, from_grid, summaries, to_grid
from RIFT.misc import hyperpipeline_io as hpio
from ledger_common import CODE, FINAL_CIP, HERE, ILE, RIFT_RUN

CIP = FINAL_CIP.split(None, 1)[1]
FAKE_ENGINE = os.path.join(HERE, "fake_engine.py")


def _command(run_dir, extra=None, env_extra=None):
    cmd = [sys.executable, "-B", RIFT_RUN, "--run-dir", str(run_dir),
           "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
           "--engine-command", "%s -B %s {lease} {keys} {shard}" % (sys.executable, FAKE_ENGINE),
           "--set", "seed=19", "--set", "learn_per_stream=100", "--set", "frozen_per_stream=180",
           "--set", "target_n_eff=200", "--set", "lnz_tol=0.15", "--set", "min_bin_n_eff=3"]
    if extra:
        cmd += list(extra)
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    if env_extra:
        env.update(env_extra)
    return cmd, env


def test_ecc_box_validation_and_to_json_backward_compat():
    base = Box([21.4, 42.0], [0.05, 0.25], 0.99)
    assert base.to_json() == {"mc_range": [21.4, 42.0], "eta_range": [0.05, 0.25], "chi_max": 0.99}
    assert not base.has_eccentricity and not base.has_mean_per_ano

    b_uni = Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.0, 0.4], ecc_prior="uniform")
    assert b_uni.to_json()["ecc_range"] == [0.0, 0.4]
    assert b_uni.to_json()["ecc_prior"] == "uniform"
    assert b_uni.to_json()["use_mean_per_ano"] is False
    assert Box.from_json(b_uni.to_json()).to_json() == b_uni.to_json()

    b_log = Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.01, 0.5], ecc_prior="log_uniform",
                use_mean_per_ano=True)
    assert Box.from_json(b_log.to_json()).to_json() == b_log.to_json()

    # Invalid configs must fail closed.
    for kw in (
        dict(ecc_range=[-0.1, 0.4]),
        dict(ecc_range=[0.0, 1.0]),
        dict(ecc_range=[0.5, 0.2]),
        dict(ecc_range=[0.0, 0.4], ecc_prior="log_uniform"),
        dict(ecc_range=[0.2, 0.2], ecc_prior="log_uniform"),
        dict(ecc_prior="log_uniform"),
        dict(use_mean_per_ano=True),
        dict(ecc_range=[0.0, 0.4], ecc_prior="powerlaw"),
    ):
        with pytest.raises(ValueError):
            Box([21.4, 42.0], [0.05, 0.25], 0.99, **kw)


@pytest.mark.parametrize("use_ecc,use_mpa,use_tides", [
    (False, False, False),
    (False, False, True),
    (True, False, False),
    (True, True, False),
    (True, False, True),
    (True, True, True),
])
def test_grid_columns_match_hyperpipeline_io_and_roundtrip(use_ecc, use_mpa, use_tides):
    box = Box(
        [21.4, 42.0], [0.05, 0.25], 0.99,
        ecc_range=[0.01, 0.4] if use_ecc else None,
        ecc_prior="log_uniform" if use_ecc else "uniform",
        use_mean_per_ano=use_mpa,
        lambda1_range=[0.0, 2000.0] if use_tides else None,
        lambda2_range=[0.0, 2000.0] if use_tides else None,
    )
    expected = tuple(hpio.build_column_list(use_eccentricity=use_ecc, use_meanPerAno=use_mpa, use_tides=use_tides))
    assert ("lnL", "sigma_lnL") + box.grid_columns == expected

    prop = proposal.PriorProposal(box, seed=11)
    pl = proposal.draw_plan(prop, box, n_streams=1, lo=0, hi=64)
    a, ok, grid = pl["a"], pl["ok"], pl["grid"]
    assert ok.all()
    assert grid.shape == (64, len(box.grid_columns))
    a_rt, b_rt = from_grid(grid)
    assert np.allclose(a_rt, a[:, :4], atol=1e-11, rtol=1e-11)
    assert np.allclose(to_grid(a_rt, b_rt), grid, atol=1e-11, rtol=1e-11)


@pytest.mark.parametrize("ecc_prior,ecc_range,use_mpa", [
    ("uniform", (0.0, 0.4), False),
    ("uniform", (0.05, 0.35), True),
    ("log_uniform", (0.01, 0.5), False),
    ("log_uniform", (0.01, 0.5), True),
])
def test_draw_B_eccentricity_and_meanPerAno_distributions(ecc_prior, ecc_range, use_mpa):
    box = Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=ecc_range, ecc_prior=ecc_prior,
              use_mean_per_ano=use_mpa)
    prop = proposal.PriorProposal(box, seed=23)
    pl = proposal.draw_plan(prop, box, n_streams=1, lo=0, hi=4000)
    ok, ln_pq, grid = pl["ok"], pl["ln_pq"], pl["grid"]
    assert ok.all()
    assert np.allclose(ln_pq, 0.0, atol=1e-12)
    ecc = grid[:, 8]
    lo, hi = ecc_range
    assert np.all((ecc >= lo) & (ecc <= hi))
    if ecc_prior == "uniform":
        cdf = lambda x: (x - lo) / (hi - lo)
    else:
        cdf = lambda x: np.log(x / lo) / np.log(hi / lo)
    ks = stats.kstest(ecc, cdf)
    assert ks.pvalue > 0.01
    if use_mpa:
        mpa = grid[:, 9]
        assert np.all((mpa >= 0.0) & (mpa < 2.0 * np.pi))
        assert stats.kstest(mpa, lambda x: x / (2.0 * np.pi)).pvalue > 0.01


def test_eccentric_with_tides_and_lambda_tilde_block():
    box = Box([1.15, 1.25], [0.22, 0.25], 0.1,
              ecc_range=[0.01, 0.3], ecc_prior="log_uniform", use_mean_per_ano=True,
              lambda1_range=[0.0, 2000.0], lambda2_range=[0.0, 2000.0],
              tidal_block="lambda_tilde")
    assert len(box.grid_columns) == 12
    assert box.a_dim == 5 and box.b_uniforms == 7
    prop = proposal.PriorProposal(box, seed=31)
    pl = proposal.draw_plan(prop, box, n_streams=1, lo=0, hi=2000)
    a, ok, ln_pq, grid = pl["a"], pl["ok"], pl["ln_pq"], pl["grid"]
    assert ok.all()
    assert np.allclose(ln_pq, 0.0, atol=1e-12)
    s = summaries(grid, grid_columns=box.grid_columns)
    assert {"eccentricity", "meanPerAno", "lambda_tilde", "delta_lambda_tilde"} <= set(s)
    assert np.allclose(s["lambda_tilde"], a[:, 4], atol=1e-6, rtol=1e-6)


def test_summaries_and_extrinsic_do_not_collide_between_10col_ecc_mpa_and_tides():
    # 10-column eccentric+meanPerAno grid (no tides) must never be mistaken for tidal columns.
    b_ecc = Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.05, 0.35], use_mean_per_ano=True)
    assert len(b_ecc.grid_columns) == 10
    prop = proposal.PriorProposal(b_ecc, seed=41)
    grid = proposal.draw_plan(prop, b_ecc, n_streams=1, lo=0, hi=20)["grid"]
    s = summaries(grid, grid_columns=b_ecc.grid_columns)
    assert "eccentricity" in s and "meanPerAno" in s
    assert "lambda_tilde" not in s and "delta_lambda_tilde" not in s

    recs = [dict(ra=[1.0, 2.0], dec=[0.1, -0.1], tgeo=[0.0, 0.0], phiorb=[0.5, 1.5],
                 incl=[0.7, 1.1], psi=[0.3, 0.9], dist=[400.0, 420.0],
                 lnL_draw=[10.0, 10.0], tref=1126259462.391) for _ in range(len(grid))]
    text, pick, _ = extrinsic.posterior_table(
        grid, recs, np.zeros(len(grid)), 12, np.random.default_rng(7),
        1126259462.391, 12.0, grid_columns=b_ecc.grid_columns)
    header_cols = text.splitlines()[0].lstrip("#").split()
    assert header_cols[-2:] == ["eccentricity", "meanPerAno"]
    assert "lambda1" not in header_cols and "lambda_tilde" not in header_cols
    data = np.loadtxt(text.splitlines()[1:], ndmin=2)
    assert np.allclose(data[:, -2], grid[pick, 8])
    assert np.allclose(data[:, -1], grid[pick, 9])

    # 12-column eccentric+meanPerAno+tides emits all four trailing groups accurately.
    b_both = Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.05, 0.35], use_mean_per_ano=True,
                 lambda1_range=[100.0, 500.0], lambda2_range=[100.0, 500.0])
    g12 = proposal.draw_plan(proposal.PriorProposal(b_both, seed=42), b_both, n_streams=1, lo=0, hi=20)["grid"]
    text12, pick12, _ = extrinsic.posterior_table(
        g12, recs, np.zeros(len(g12)), 12, np.random.default_rng(8),
        1126259462.391, 12.0, grid_columns=b_both.grid_columns)
    hdr12 = text12.splitlines()[0].lstrip("#").split()
    assert hdr12[-6:] == ["eccentricity", "meanPerAno", "lambda1", "lambda2", "lambda_tilde", "delta_lambda_tilde"]
    d12 = np.loadtxt(text12.splitlines()[1:], ndmin=2)
    assert np.allclose(d12[:, -6], g12[pick12, 8])
    assert np.allclose(d12[:, -5], g12[pick12, 9])
    assert np.allclose(d12[:, -4], g12[pick12, 10])
    assert np.allclose(d12[:, -3], g12[pick12, 11])


def test_rundir_parses_eccentric_cip_lines_and_refuses_bad_combos(tmp_path):
    base_tokens = CIP.split()
    # Uniform eccentricity with meanPerAno
    b1 = rundir.box_from_cip_tokens(
        base_tokens + ["--use-eccentricity", "--parameter", "eccentricity",
                       "--ecc-min", "0.0", "--ecc-max", "0.5",
                       "--use-meanPerAno", "--parameter", "meanPerAno"])
    assert b1.has_eccentricity and b1.ecc_prior == "uniform"
    assert b1.ecc_range == (0.0, 0.5) and b1.has_mean_per_ano

    # Log-uniform eccentricity via --parameter eccentricity or eccentricity_ln or eccentricity_squared
    for coord in ("eccentricity", "eccentricity_ln", "eccentricity_squared"):
        toks = [t for t in base_tokens if t != "--eccentricity-prior" and t != "uniform"]
        b_log = rundir.box_from_cip_tokens(
            toks + ["--use-eccentricity", "--parameter", coord,
                    "--ecc-min", "0.01", "--ecc-max", "0.6", "--eccentricity-prior", "log_uniform"])
        assert b_log.ecc_prior == "log_uniform" and b_log.ecc_range == (0.01, 0.6)

    # Grid header acceptance and mismatch refusal
    gh = tmp_path / "ecc_grid.dat"
    gh.write_text("# RIFT_HYPERPIPELINE_V1\n# lnL sigma_lnL " + " ".join(b1.grid_columns) + "\n")
    assert rundir.grid_header(str(gh), box=b1)[-1].endswith("eccentricity meanPerAno")
    assert rundir.grid_header(str(gh), box=None)[-1].endswith("eccentricity meanPerAno")
    with pytest.raises(SystemExit):
        rundir.grid_header(str(gh), box=Box([21.4, 42.0], [0.05, 0.25], 0.99))

    # Bad combinations must fail closed.
    bad_cases = [
        base_tokens + ["--use-eccentricity", "--parameter", "eccentricity_squared", "--ecc-max", "0.5"],
        base_tokens + ["--use-eccentricity", "--parameter", "eccentricity_ln", "--ecc-min", "0.01"],
        [t for t in base_tokens if t not in ("--eccentricity-prior", "uniform")]
        + ["--use-eccentricity", "--parameter", "eccentricity", "--ecc-min", "0.0", "--eccentricity-prior", "log_uniform"],
        [t for t in base_tokens if t not in ("--eccentricity-prior", "uniform")]
        + ["--eccentricity-prior", "log_uniform"],
        base_tokens + ["--use-eccentricity", "--parameter", "eccentricity", "--use-meanPerAno"],
        base_tokens + ["--use-eccentricity", "--parameter", "eccentricity",
                       "--use-meanPerAno", "--parameter", "meanPerAno", "--meanPerAno-max", "3.14"],
    ]
    for toks in bad_cases:
        with pytest.raises(SystemExit):
            rundir.box_from_cip_tokens(toks)


def test_cpu_precompute_make_waveform_params_and_fast_precompute_refusals():
    hdr = "# RIFT_HYPERPIPELINE_V1\n# lnL sigma_lnL m1 m2 a1x a1y a1z a2x a2y a2z eccentricity meanPerAno lambda1 lambda2\n"
    cols = _cpu_precompute.parse_lease_columns(hdr)
    assert cols == ("m1", "m2", "a1x", "a1y", "a1z", "a2x", "a2y", "a2z",
                    "eccentricity", "meanPerAno", "lambda1", "lambda2")

    cfg = dict(approx="IMRPhenomXPHM", ampO=0, phaseO=7, taper=0,
               fmin_template=20.0, reference_freq=20.0, event_time=1126259462.4,
               grid_columns=cols)
    row = (30.0, 25.0, 0.1, -0.1, 0.2, 0.0, 0.05, -0.1, 0.17, 2.3, 450.0, 620.0)
    P = _cpu_precompute._make_waveform_params(row, cfg, 1.0 / 4096.0, 0.25)
    assert math.isclose(P.eccentricity, 0.17)
    assert math.isclose(P.meanPerAno, 2.3)
    assert math.isclose(P.lambda1, 450.0)
    assert math.isclose(P.lambda2, 620.0)

    # 10-column eccentric+meanPerAno row must NOT populate lambda1/lambda2.
    cfg10 = dict(cfg, grid_columns=cols[:10])
    P10 = _cpu_precompute._make_waveform_params(row[:10], cfg10, 1.0 / 4096.0, 0.25)
    assert math.isclose(P10.eccentricity, 0.17)
    assert math.isclose(P10.meanPerAno, 2.3)
    assert P10.lambda1 == 0.0 and P10.lambda2 == 0.0

    # Unknown column or wrong row length fails closed.
    with pytest.raises(ValueError):
        _cpu_precompute._make_waveform_params(row[:9], dict(cfg, grid_columns=cols[:8] + ("a6c",)), 1.0 / 4096.0, 0.25)
    with pytest.raises(ValueError):
        _cpu_precompute._make_waveform_params(row[:9], cfg10, 1.0 / 4096.0, 0.25)

    # Fast precomputes refuse eccentric rows cleanly (fail-closed).
    old_cfg, old_data, old_psd, old_dt, old_df = (
        _cpu_precompute._W_CFG, _cpu_precompute._W_DATA, _cpu_precompute._W_PSD,
        _cpu_precompute._W_DT, _cpu_precompute._W_DF,
    )
    old_hcfg = hetero_precompute._CFG
    try:
        base_cfg = dict(approx="IMRPhenomXPHM", ampO=0, phaseO=7, taper=0, l_max=2,
                        fmin_template=20.0, reference_freq=20.0, event_time=1126259462.4,
                        fmax=1024.0, inv_spec_trunc_time=0.0, hetero_ref_row=[30, 25, 0, 0, 0, 0, 0, 0],
                        hetero_n_bins=64, extra_waveform_kwargs={})
        _cpu_precompute._W_CFG = base_cfg
        _cpu_precompute._W_DATA = {"H1": object()}
        _cpu_precompute._W_PSD = {"H1": object()}
        _cpu_precompute._W_DT = 1.0 / 4096.0
        _cpu_precompute._W_DF = 0.25
        hetero_precompute._CFG = dict(base_cfg, approx="IMRPhenomD")

        res_lean, _ = lean_precompute.worker((row[:10], {"grid_columns": cols[:10]}))
        assert "eccentric" in res_lean.get("_error", "").lower()
        res_het, _ = hetero_precompute.worker((row[:10], {"grid_columns": cols[:10]}))
        assert "eccentric" in res_het.get("_error", "").lower()
        res_hm, _ = hetero_modes_precompute.worker((row[:10], {"grid_columns": cols[:10]}))
        assert "eccentric" in res_hm.get("_error", "").lower()
    finally:
        _cpu_precompute._W_CFG, _cpu_precompute._W_DATA, _cpu_precompute._W_PSD = old_cfg, old_data, old_psd
        _cpu_precompute._W_DT, _cpu_precompute._W_DF = old_dt, old_df
        hetero_precompute._CFG = old_hcfg


def test_rift_run_cli_refusals_and_resume_check(tmp_path):
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    cip_file = tmp_path / "args_cip.txt"
    cip_file.write_text(FINAL_CIP + "\n")
    ile_file = tmp_path / "args_ile.txt"
    ile_file.write_text("0 " + ILE + "\n")

    # Cannot combine --ecc-range with --prior-args-file
    r1 = subprocess.run(
        [sys.executable, "-B", RIFT_RUN, "--run-dir", str(tmp_path / "r1"),
         "--prior-args-file", str(cip_file), "--ecc-range", "[0.0,0.4]",
         "--resident-backend", "fake"],
        env=env, capture_output=True, text=True)
    assert r1.returncode != 0 and "cannot be combined" in r1.stderr

    # Fast precomputes refused with eccentric box
    for pre in ("lean", "lean-gpu", "heterodyne", "heterodyne-modes"):
        r_pre = subprocess.run(
            [sys.executable, "-B", RIFT_RUN, "--run-dir", str(tmp_path / f"r_{pre}"),
             "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
             "--ecc-range", "[0.0,0.4]", "--resident-backend", "cupy-noloop-2dsky",
             "--resident-precompute", pre, "--ile-args-file", str(ile_file)],
            env=env, capture_output=True, text=True)
        assert r_pre.returncode != 0 and "does not support eccentric" in r_pre.stderr

    # Non-resident ILE engine refused for eccentric box
    r_ile = subprocess.run(
        [sys.executable, "-B", RIFT_RUN, "--run-dir", str(tmp_path / "r_ile"),
         "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
         "--ecc-range", "[0.0,0.4]", "--ile-args-file", str(ile_file)],
        env=env, capture_output=True, text=True)
    assert r_ile.returncode != 0 and "eccentric priors require a resident backend" in r_ile.stderr

    # Resume config mismatch check
    r_ok = tmp_path / "r_resume"
    box = Box([21.4, 42.0], [0.0454, 0.25], 0.99, ecc_range=[0.01, 0.4], ecc_prior="log_uniform",
              use_mean_per_ano=True)
    controller.init(str(r_ok), box)
    (r_ok / "engine.json").write_text(json.dumps({"command": "true", "cwd": str(tmp_path)}))
    r_bad = subprocess.run(
        [sys.executable, "-B", RIFT_RUN, "--run-dir", str(r_ok), "--ecc-prior", "uniform"],
        env=env, capture_output=True, text=True)
    assert r_bad.returncode != 0 and "ecc_prior" in r_bad.stderr


@pytest.mark.parametrize("ecc_prior,use_mpa", [
    ("uniform", False),
    ("log_uniform", True),
])
def test_end_to_end_certified_eccentric_run_and_verify(tmp_path, ecc_prior, use_mpa):
    lo, hi = (0.0, 0.35) if ecc_prior == "uniform" else (0.01, 0.35)
    centre, sd = 0.18, 0.08
    extra = ["--ecc-range", f"[{lo},{hi}]", "--ecc-prior", ecc_prior]
    if use_mpa:
        extra.append("--use-meanPerAno")
    env_extra = {"LEDGER_FAKE_ECC": f"{centre},{sd}"}
    if use_mpa:
        env_extra["LEDGER_FAKE_EXTRINSIC"] = "2"

    run_dir = tmp_path / f"run_{ecc_prior}"
    cmd, env = _command(run_dir, extra=extra, env_extra=env_extra)
    res = subprocess.run(cmd, env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr

    cert = json.loads((run_dir / "certificate.json").read_text())
    assert cert["certified"] is True
    assert "eccentricity" in cert["estimate"]["params"]
    assert "lambda_tilde" not in cert["estimate"]["params"]
    if use_mpa:
        assert "meanPerAno" in cert["estimate"]["params"]

    # Analytic reference for Z_ecc = \int p(e) exp(-0.5 ((e - centre)/sd)^2) de
    if ecc_prior == "uniform":
        prior = lambda e: 1.0 / (hi - lo)
    else:
        prior = lambda e: 1.0 / (e * math.log(hi / lo))
    z_ecc, _ = integrate.quad(lambda e: prior(e) * math.exp(-0.5 * ((e - centre) / sd) ** 2), lo, hi)
    mean_ecc, _ = integrate.quad(lambda e: e * prior(e) * math.exp(-0.5 * ((e - centre) / sd) ** 2), lo, hi)
    mean_ecc /= z_ecc
    lnz_true = math.log(z_ecc)

    est = cert["estimate"]
    assert abs(est["lnZ"] - lnz_true) < 3.5 * est["lnZ_err"] + 0.05
    e_stat = est["params"]["eccentricity"]
    assert abs(e_stat["mean"] - mean_ecc) < 3.5 * e_stat["se_mean"] + 0.01

    if use_mpa:
        extr_path = run_dir / "extrinsic_posterior_samples.dat"
        assert extr_path.exists()
        hdr = extr_path.read_text().splitlines()[0].lstrip("#").split()
        assert hdr[-2:] == ["eccentricity", "meanPerAno"]
        assert "lambda1" not in hdr

    # Verify must pass cleanly with exit 0.
    ver = subprocess.run([sys.executable, "-B", RIFT_RUN, "verify", "--run-dir", str(run_dir)],
                         env=env, capture_output=True, text=True)
    assert ver.returncode == 0, ver.stderr

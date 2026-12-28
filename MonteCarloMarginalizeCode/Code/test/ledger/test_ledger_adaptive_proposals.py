"""Tests for opt-in ledger proposal efficiency features:
  1. Adaptive block-B eccentricity proposal (`eccentric_block="adaptive"`, default `"prior"`)
  2. Early learning wave ramp (`learn_min_per_stream`, default `0` = disabled)
"""
import json
import math
import os
import shutil
import subprocess
import sys

import numpy as np
import pytest
from scipy import integrate, stats

import fake_engine
from ledger_common import CODE, HERE, RIFT_RUN, run_bounded, verify_as
from RIFT.ledger import adapt, controller, proposal, space

FAKE_ENGINE = os.path.join(HERE, "fake_engine.py")


def _cmd(run_dir, extra=None, env_extra=None, learn_per_stream=100, frozen_per_stream=180,
         target_n_eff=200, lnz_tol=0.15, min_bin_n_eff=3, seed=19):
    cmd = [
        sys.executable, "-B", RIFT_RUN, "--run-dir", str(run_dir),
        "--mc-range", "[21.4,42.0]", "--eta-range", "[0.0454,0.25]", "--chi-max", "0.99",
        "--engine-command", "%s -B %s {lease} {keys} {shard}" % (sys.executable, FAKE_ENGINE),
        "--set", "seed=%d" % seed,
        "--set", "learn_per_stream=%d" % learn_per_stream,
        "--set", "frozen_per_stream=%d" % frozen_per_stream,
        "--set", "target_n_eff=%g" % target_n_eff,
        "--set", "lnz_tol=%g" % lnz_tol,
        "--set", "min_bin_n_eff=%g" % min_bin_n_eff,
    ]
    if extra:
        cmd += list(extra)
    env = dict(os.environ, PYTHONPATH=CODE, OMP_NUM_THREADS="1")
    if env_extra:
        env.update(env_extra)
    return cmd, env


def _analytic_ecc_lnz_and_mean(ecc_prior, ecc_range, centre, sd):
    lo, hi = ecc_range
    if ecc_prior == "uniform":
        prior = lambda e: 1.0 / (hi - lo)
    else:
        prior = lambda e: 1.0 / (e * math.log(hi / lo))
    z, _ = integrate.quad(lambda e: prior(e) * math.exp(-0.5 * ((e - centre) / sd) ** 2), lo, hi,
                          epsabs=1e-13, epsrel=1e-13)
    mu, _ = integrate.quad(lambda e: e * prior(e) * math.exp(-0.5 * ((e - centre) / sd) ** 2), lo, hi,
                           epsabs=1e-13, epsrel=1e-13)
    return math.log(z), mu / z


@pytest.mark.parametrize("ecc_prior,ecc_range,weights,means,stds,t_loc,t_scale", [
    ("uniform", (0.0, 0.6), [1.0], [0.15], [0.02], 0.15, 0.03),
    ("uniform", (0.0, 0.6), [0.6, 0.4], [0.02, 0.35], [0.015, 0.04], 0.15, 0.12),
    ("uniform", (0.0, 0.6), [1.0], [0.0], [0.025], 0.01, 0.04),
    ("log_uniform", (0.005, 0.6), [1.0], [math.log(0.15)], [0.15], math.log(0.15), 0.25),
    ("log_uniform", (0.005, 0.6), [0.7, 0.3], [math.log(0.02), math.log(0.25)], [0.3, 0.2], math.log(0.08), 0.8),
])
def test_eccentric_proposal_quadrature_normalization_and_density_parity(
        ecc_prior, ecc_range, weights, means, stds, t_loc, t_scale):
    """EccentricProposal integrates to 1 to <1e-12, has exact ln_prior - ln_q, matches empirical
    draws by KS test, is index-addressable, and round-trips cleanly through JSON."""
    box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=ecc_range, ecc_prior=ecc_prior,
                    eccentric_block="adaptive")
    prop = proposal.EccentricProposal(ecc_range, ecc_prior, weights, means, stds, t_loc, t_scale,
                                      t_df=4.0, a=0.2, w_prior=0.1, seed=42)
    lo, hi = ecc_range

    # 1. Exact quadrature normalization over [e_min, e_max]
    pts = [e for e in (math.exp(m) if ecc_prior == "log_uniform" else m for m in means) if lo < e < hi]
    area, err = integrate.quad(lambda e: math.exp(prop.ln_q(e)), lo, hi, points=pts, epsabs=1e-13, epsrel=1e-13)
    assert abs(area - 1.0) < 1e-12, (area, err)

    # 2. Exact ln_prior - ln_q vs independent analytic formula to <1e-12 across [e_min, e_max]
    grid_e = np.geomspace(lo, hi, 200) if ecc_prior == "log_uniform" else np.linspace(lo, hi, 200)
    ln_p = box.ln_prior_ecc(grid_e)
    ln_q = prop.ln_q(grid_e)
    x = np.log(grid_e) if ecc_prior == "log_uniform" else grid_e
    ln_p_ref = (-np.log(grid_e) - np.log(np.log(hi / lo))) if ecc_prior == "log_uniform" else np.full_like(grid_e, -np.log(hi - lo))
    ln_q_ref = prop.ln_q_x(x) - (np.log(grid_e) if ecc_prior == "log_uniform" else 0.0)
    np.testing.assert_allclose(ln_p - ln_q, ln_p_ref - ln_q_ref, atol=1e-12, rtol=1e-12)
    # Bounded importance weight guarantee: p(e) / q(e) <= 1 / w_prior everywhere
    assert np.all(np.exp(ln_p - ln_q) <= 1.0 / prop.w_prior + 1e-12)
    # Out-of-support returns -inf
    assert np.isneginf(prop.ln_q(lo - 1e-3)) and np.isneginf(prop.ln_q(hi + 1e-3))

    # 3. Empirical draws match exact CDF (KS test) and respect [e_min, e_max]
    draws = np.array([prop.draw(0, i) for i in range(6000)])
    assert np.all((draws >= lo) & (draws <= hi))
    xs = np.linspace(prop.x_lo, prop.x_hi, 4001)
    pdf_x = np.exp(prop.ln_q_x(xs))
    cdf_x = np.concatenate([[0.0], np.cumsum(0.5 * np.diff(xs) * (pdf_x[1:] + pdf_x[:-1]))])
    cdf_x /= cdf_x[-1]
    draw_x = np.log(draws) if ecc_prior == "log_uniform" else draws
    assert stats.kstest(draw_x, lambda y: np.interp(y, xs, cdf_x)).pvalue > 1e-3

    # 4. Deterministic index-addressable draws and JSON round-trip
    prop2 = proposal.EccentricProposal.from_json(prop.to_json())
    for s, idx in ((0, 0), (1, 17), (3, 999)):
        assert prop.draw(s, idx) == prop2.draw(s, idx)
    assert prop.draw(1, 2) != prop.draw(2, 1)


@pytest.mark.parametrize("ecc_prior,use_mpa,tidal_block,spin_prior", [
    ("uniform", False, "prior", "precessing"),
    ("uniform", True, "prior", "aligned-uniform"),
    ("log_uniform", False, "prior", "aligned-zprior"),
    ("log_uniform", True, "prior", "precessing-volumetric"),
    ("uniform", True, "lambda_tilde", "precessing"),
    ("log_uniform", True, "lambda_tilde", "aligned-uniform"),
])
def test_draw_plan_weights_are_exact_across_prior_combinations(ecc_prior, use_mpa, tidal_block, spin_prior):
    """Calibration oracle: E_q[(p / q) * (g / p)] == 1 for a known normalized test density g
    on (mc, delta, s1z, s2z, eccentricity[, meanPerAno][, lambda1, lambda2])."""
    lo, hi = (0.0, 0.5) if ecc_prior == "uniform" else (0.01, 0.5)
    tides = dict(lambda1_range=(0.0, 3000.0), lambda2_range=(0.0, 4000.0)) if tidal_block == "lambda_tilde" else {}
    masses = dict(mc_range=[1.15, 1.35], eta_range=[0.18, 0.25], chi_max=0.4, spin_prior=spin_prior)
    box = space.Box(ecc_range=(lo, hi), ecc_prior=ecc_prior, use_mean_per_ano=use_mpa,
                    tidal_block=tidal_block, eccentric_block="adaptive", **masses, **tides)
    centre4 = np.array([1.25, 0.12, 0.08, -0.09])
    sd4 = np.array([0.015, 0.05, 0.04, 0.04])
    if tidal_block == "lambda_tilde":
        r1, r2 = tides["lambda1_range"], tides["lambda2_range"]
        lam = {i: stats.truncnorm(-1.25, 3.75, loc=r[0] + 0.25 * (r[1] - r[0]), scale=0.2 * (r[1] - r[0]))
               for i, r in enumerate((r1, r2))}
        rng = np.random.default_rng(72)
        g4 = centre4 + sd4 * rng.standard_normal((2000, 4))
        signed, g4[:, 1] = g4[:, 1].copy(), np.abs(g4[:, 1])
        l1, l2 = lam[0].rvs(2000, random_state=rng), lam[1].rvs(2000, random_state=rng)
        w1, w2 = space.tidal_weights(g4[:, 1])
        rows5 = np.column_stack([g4, w1 * l1 + w2 * l2])
        cls = proposal.FITTED["mc", "lambda_tilde"]
        y5 = cls.to_fit(rows5)
        y5[:, 1] = signed
        mu_a, cov_a, t_cov = y5.mean(axis=0), 1.5 * np.cov(y5.T), 3.0 * np.cov(y5.T)
    else:
        cls = proposal.FITTED["mc", "prior"]
        mu_a, cov_a, t_cov = centre4, np.diag(sd4 ** 2), np.diag(4 * sd4 ** 2)
    x_centre = math.log(0.15) if ecc_prior == "log_uniform" else 0.15
    x_sd = 0.25 if ecc_prior == "log_uniform" else 0.04
    ecc_prop = proposal.EccentricProposal((lo, hi), ecc_prior, [1.0], [x_centre], [x_sd],
                                          x_centre, 1.5 * x_sd, t_df=4.0, a=0.2, w_prior=0.1, seed=71)
    prop = cls.from_covariances([1.0], [mu_a], [cov_a], mu_a, t_cov, a=0.2, seed=70, ecc_prop=ecc_prop)
    n = 12000
    pl = proposal.draw_plan(prop, box, 1, 0, n)
    ok = pl["ok"]
    a, g = pl["a"][ok], pl["grid"][ok]
    e = g[:, box.ecc_grid_col]
    assert np.all((e >= lo) & (e <= hi))

    # Normalized target density g on (mc, delta, s1z, s2z) * g_e(e) [* g_lam(l1, l2)]
    ln_g = np.sum(stats.norm.logpdf(a[:, [0, 2, 3]], centre4[[0, 2, 3]], 0.7 * sd4[[0, 2, 3]]), axis=1) + np.logaddexp(
        stats.norm.logpdf(a[:, 1], centre4[1], 0.7 * sd4[1]), stats.norm.logpdf(-a[:, 1], centre4[1], 0.7 * sd4[1]))
    e_c, e_s = 0.18, 0.03
    z_e, _ = integrate.quad(lambda v: math.exp(-0.5 * ((v - e_c) / e_s) ** 2), lo, hi)
    ln_g = ln_g + (-0.5 * ((e - e_c) / e_s) ** 2 - math.log(z_e))
    base_box = space.Box(**masses)
    ln_p_base = base_box.ln_prior_A(a[:, :4]) + box.ln_prior_ecc(e)
    if tidal_block == "lambda_tilde":
        for i, r in enumerate((r1, r2)):
            ln_g = ln_g + lam[i].logpdf(g[:, -2 + i])
            ln_p_base = ln_p_base - math.log(r[1] - r[0])
    val = np.zeros(n)
    val[ok] = np.exp(pl["ln_pq"][ok] + ln_g - ln_p_base)
    err = val.std(ddof=1) / np.sqrt(n)
    assert err < 0.04, err
    assert abs(val.mean() - 1.0) < 4.0 * err

    if use_mpa:
        mpa = g[:, box.ecc_grid_col + 1]
        assert np.all((mpa >= 0.0) & (mpa < 2.0 * np.pi))
        assert stats.kstest(mpa, lambda y: y / (2.0 * np.pi)).pvalue > 1e-3


def test_learn_size_progression_and_config_refusals(tmp_path):
    """Validates learn_size ramp schedule, eccentric_block refusals, learn_min_per_stream
    refusals, proposal_from_json guards, and CLI error paths without creating run files."""
    cfg_ramp = dict(controller.DEFAULTS, learn_per_stream=375, learn_min_per_stream=64)
    assert [controller.learn_size(cfg_ramp, v) for v in range(1, 7)] == [64, 128, 256, 375, 375, 375]
    cfg_off = dict(controller.DEFAULTS, learn_per_stream=375, learn_min_per_stream=0)
    assert [controller.learn_size(cfg_off, v) for v in range(1, 6)] == [375, 375, 375, 375, 375]

    base_box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99)
    ecc_box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.0, 0.6], ecc_prior="uniform")
    fixed_ecc_box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.2, 0.2], ecc_prior="uniform")
    tidal_box = space.Box([1.1, 1.4], [0.2, 0.25], 0.05, lambda1_range=[0.0, 3000.0], lambda2_range=[0.0, 3000.0])

    # eccentric_block refusals
    for bad_box, bad_val in (
        (base_box, "adaptive"),
        (fixed_ecc_box, "adaptive"),
        (ecc_box, "bogus"),
    ):
        with pytest.raises(ValueError, match="eccentric_block"):
            controller.configure(bad_box, eccentric_block=bad_val)

    # learn_min_per_stream refusals
    for bad_box, kw in (
        (base_box, dict(learn_min_per_stream=-1)),
        (base_box, dict(learn_min_per_stream=8)),
        (base_box, dict(learn_min_per_stream=True)),
        (base_box, dict(learn_min_per_stream=375, learn_per_stream=375)),
        (base_box, dict(learn_min_per_stream=400, learn_per_stream=375)),
        (base_box, dict(learn_min_per_stream=16, n_streams=4)),       # 64 < n_fit(4) = 70
        (tidal_box, dict(tidal_block="lambda_tilde", learn_min_per_stream=20, n_streams=4)),  # 80 < n_fit(5) = 100
    ):
        with pytest.raises(ValueError):
            controller.configure(bad_box, **kw)

    # proposal_from_json mismatch refusals
    dummy_block = proposal.BlockProposal.from_covariances(
        [1.0], [[30.0, 0.2, 0.1, -0.1]], [np.eye(4) * 0.01], [30.0, 0.2, 0.1, -0.1], np.eye(4) * 0.04, seed=1)
    adapt_box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.0, 0.6], eccentric_block="adaptive")
    with pytest.raises(ValueError, match="ecc_proposal"):
        proposal.proposal_from_json(dummy_block.to_json(), adapt_box)
    dummy_block.ecc_prop = proposal.EccentricProposal((0.0, 0.6), "uniform", [1.0], [0.2], [0.05], 0.2, 0.08, seed=1)
    with pytest.raises(ValueError, match="eccentric_block"):
        proposal.proposal_from_json(dummy_block.to_json(), ecc_box)
    wrong_range_box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.0, 0.4], eccentric_block="adaptive")
    with pytest.raises(ValueError, match="does not match box"):
        proposal.proposal_from_json(dummy_block.to_json(), wrong_range_box)

    # CLI refusals must exit nonzero cleanly without creating config.json or engine.json
    cli_dir = tmp_path / "cli_bad"
    cmd, env = _cmd(cli_dir)
    for extra, needle in (
        (["--set", "eccentric_block=adaptive"], "eccentric_block"),
        (["--ecc-range", "[0.0,0.6]", "--set", "eccentric_block=bogus"], "eccentric_block"),
        (["--set", "learn_min_per_stream=8"], "learn_min_per_stream"),
        (["--set", "learn_min_per_stream=200"], "learn_min_per_stream"),
    ):
        out = run_bounded(cmd + extra, env=env, stderr=subprocess.PIPE, text=True)
        assert out.returncode != 0 and needle in out.stderr and "Traceback" not in out.stderr
        assert not (cli_dir / "config.json").exists() and not (cli_dir / "engine.json").exists()


def test_defaults_preserve_exact_legacy_behavior(tmp_path):
    """With default eccentric_block='prior' and learn_min_per_stream=0, plan draws and
    artifacts are identical to a legacy config.json that omits both keys."""
    box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99, ecc_range=[0.0, 0.5], use_mean_per_ano=True)
    plans = {}
    for name in ("default", "legacy"):
        path = str(tmp_path / name)
        controller.init(path, box, seed=17, learn_per_stream=12)
        if name == "legacy":
            cfg = json.load(open(os.path.join(path, "config.json")))
            assert cfg.pop("eccentric_block") == "prior"
            assert cfg.pop("learn_min_per_stream") == 0
            json.dump(cfg, open(os.path.join(path, "config.json"), "w"))
            os.remove(os.path.join(path, "config.sha256"))
        run = controller.Run(path)
        controller.tick(run)
        controller.tick(run)
        plans[name] = run.plan(1)
    assert np.array_equal(plans["default"]["a"], plans["legacy"]["a"])
    assert np.array_equal(plans["default"]["grid"], plans["legacy"]["grid"])
    assert np.array_equal(plans["default"]["ln_pq"], plans["legacy"]["ln_pq"])


@pytest.mark.parametrize("ecc_prior,use_mpa", [
    ("uniform", False),
    ("log_uniform", True),
])
def test_end_to_end_adaptive_eccentric_run_verify_replay_and_resume(tmp_path, ecc_prior, use_mpa):
    """End-to-end rift-run with narrow eccentric likelihood under eccentric_block='adaptive':
    recovers analytic ln Z and mean eccentricity with high frozen efficiency, passes verify
    byte-for-byte, passes replay, refuses mid-run eccentric_block change, and resumes identically."""
    lo, hi = (0.0, 0.6) if ecc_prior == "uniform" else (0.005, 0.6)
    centre, sd = 0.15, 0.02
    extra = [
        "--ecc-range", "[%g,%g]" % (lo, hi),
        "--ecc-prior", ecc_prior,
        "--set", "eccentric_block=adaptive",
    ]
    if use_mpa:
        extra.append("--use-meanPerAno")
    env_extra = {"LEDGER_FAKE_ECC": "%g,%g" % (centre, sd)}
    if use_mpa:
        env_extra["LEDGER_FAKE_EXTRINSIC"] = "2"

    run_dir = tmp_path / ("adapt_%s" % ecc_prior)
    cmd, env = _cmd(run_dir, extra=extra, env_extra=env_extra, learn_per_stream=100, frozen_per_stream=160,
                    target_n_eff=220, lnz_tol=0.12, min_bin_n_eff=4, seed=29)
    res = run_bounded(cmd, env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr

    cert = json.loads((run_dir / "certificate.json").read_text())
    assert cert["certified"] is True
    assert cert["config"]["eccentric_block"] == "adaptive"
    # Narrow e (sd=0.02 on [0, 0.6]) would have prior efficiency <0.05; adaptive keeps overall >0.22.
    assert cert["efficiency"] > 0.22, cert["efficiency"]

    lnz_true, mean_true = _analytic_ecc_lnz_and_mean(ecc_prior, (lo, hi), centre, sd)
    est = cert["estimate"]
    assert abs(est["lnZ"] - lnz_true) < 4.0 * est["lnZ_err"] + 0.03
    e_stat = est["params"]["eccentricity"]
    assert abs(e_stat["mean"] - mean_true) < 4.0 * e_stat["se_mean"] + 0.005

    # Every fitted artifact carries ecc_proposal, achieves >0.75 eccentricity efficiency, and verifies byte-for-byte.
    run_obj = controller.Run(str(run_dir))
    arts = run_obj.artifacts()
    assert len(arts) >= 3
    assert "ecc_proposal" not in arts[0]["proposal"]
    assert all("ecc_proposal" in a["proposal"] for a in arts[1:])
    frozen_prop = proposal.proposal_from_json(arts[-1]["proposal"], run_obj.box)
    e_draws = np.array([frozen_prop.ecc_prop.draw(0, i) for i in range(2000)])
    lnw_e = -0.5 * ((e_draws - centre) / sd) ** 2 + run_obj.box.ln_prior_ecc(e_draws) - frozen_prop.ecc_prop.ln_q(e_draws)
    assert adapt.kish(lnw_e) / len(e_draws) > 0.75
    vstatus, vout = verify_as(str(run_dir), "refit")
    assert vstatus == 0 and all(f["same_bytes"] for f in vout["fits"]), vout

    # Replay must agree identically on every replayed row.
    rep = run_bounded([sys.executable, "-B", RIFT_RUN, "replay", "--run-dir", str(run_dir), "--replay-keys", "16"],
                      env=env, capture_output=True, text=True)
    assert rep.returncode == 0, rep.stderr
    rep_res = json.loads((run_dir / "replay" / "result.json").read_text())
    assert rep_res["identical"] == rep_res["keys"] == 16

    # Mid-run resume check (on uniform): changing eccentric_block is refused, same args match byte-for-byte.
    if ecc_prior == "uniform":
        keep = {"v%02d" % k for k in range(1, len(arts))}
        cut = tmp_path / ("cut_%s" % ecc_prior)
        shutil.copytree(run_dir, cut)
        for d in ("", "artifacts", "plans", "leases", "ledger"):
            for f in os.listdir(os.path.join(str(cut), d)):
                if (not d and f.endswith((".dat", "HEAD.json", "certificate.json"))) or (
                        d and not any(tag in f for tag in keep)):
                    os.remove(os.path.join(str(cut), d, f))
        if (cut / "replay").exists():
            shutil.rmtree(cut / "replay")
        again = [x.replace(str(run_dir), str(cut)) for x in cmd]
        refused = run_bounded(again + ["--set", "eccentric_block=prior"], env=env, stderr=subprocess.PIPE, text=True)
        assert refused.returncode != 0 and "eccentric_block" in refused.stderr
        assert run_bounded(again, env=env, capture_output=True, text=True).returncode == 0
        for d in ("artifacts", "plans"):
            names = sorted(os.listdir(os.path.join(str(run_dir), d)))
            assert names == sorted(os.listdir(os.path.join(str(cut), d)))
            assert all(controller.sha256_file(os.path.join(str(run_dir), d, f))
                       == controller.sha256_file(os.path.join(str(cut), d, f)) for f in names)


def test_adaptive_eccentric_with_tidal_block_and_mu_coords(tmp_path):
    """Combined eccentric_block='adaptive' + tidal_block='lambda_tilde' + block_a_coords='mu'
    + freeze_check='own' certifies unbiased ln Z and passes verify."""
    run_dir = tmp_path / "ecc_tides_mu"
    cmd, env = _cmd(
        run_dir,
        extra=[
            "--ecc-range", "[0.0,0.5]", "--ecc-prior", "uniform", "--use-meanPerAno",
            "--lambda1-range", "[0.0,3000.0]", "--lambda2-range", "[0.0,4000.0]",
            "--set", "eccentric_block=adaptive",
            "--set", "tidal_block=lambda_tilde",
            "--set", "block_a_coords=mu",
            "--set", "freeze_check=own",
        ],
        env_extra={"LEDGER_FAKE_ECC": "0.18,0.03", "LEDGER_FAKE_LAMBDA_TILDE": "900.0,180.0"},
        learn_per_stream=120, frozen_per_stream=160, target_n_eff=200, lnz_tol=0.15, min_bin_n_eff=3, seed=37,
    )
    res = run_bounded(cmd, env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    cert = json.loads((run_dir / "certificate.json").read_text())
    assert cert["certified"] is True
    assert cert["config"]["eccentric_block"] == "adaptive"
    assert cert["config"]["tidal_block"] == "lambda_tilde"
    assert cert["efficiency"] > 0.25, cert["efficiency"]
    vstatus, vout = verify_as(str(run_dir), "refit")
    assert vstatus == 0 and all(f["same_bytes"] for f in vout["fits"]), vout


def test_learn_min_per_stream_ramp_end_to_end_and_verify(tmp_path):
    """learn_min_per_stream ramps early learning wave sizes geometrically (v0=64, v1=128, v2=256,
    v3=375), weights psi accurately by per-version counts, certifies unbiased ln Z, passes verify,
    and refuses changing learn_min_per_stream on resume."""
    run_dir = tmp_path / "ramp_run"
    cmd, env = _cmd(
        run_dir,
        extra=[
            "--ecc-range", "[0.0,0.6]", "--ecc-prior", "uniform",
            "--set", "eccentric_block=adaptive",
            "--set", "learn_min_per_stream=64",
        ],
        env_extra={"LEDGER_FAKE_ECC": "0.15,0.02"},
        learn_per_stream=375, frozen_per_stream=200, target_n_eff=250, lnz_tol=0.12, min_bin_n_eff=4, seed=41,
    )
    res = run_bounded(cmd, env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr

    run = controller.Run(str(run_dir))
    arts = run.artifacts()
    learn_versions = [a["version"] for a in arts if a["kind"] == "learn"]
    assert len(learn_versions) >= 2
    for v in learn_versions:
        _, covered = run.plan_files(v)
        expected = min(375, 64 * (1 << (v - 1)))
        assert covered == expected, (v, covered, expected)

    cert = json.loads((run_dir / "certificate.json").read_text())
    assert cert["certified"] is True
    lnz_true, mean_true = _analytic_ecc_lnz_and_mean("uniform", (0.0, 0.6), 0.15, 0.02)
    est = cert["estimate"]
    assert abs(est["lnZ"] - lnz_true) < 4.0 * est["lnZ_err"] + 0.03
    assert abs(est["params"]["eccentricity"]["mean"] - mean_true) < 4.0 * est["params"]["eccentricity"]["se_mean"] + 0.005

    vstatus, vout = verify_as(str(run_dir), "refit")
    assert vstatus == 0 and all(f["same_bytes"] for f in vout["fits"]), vout

    # Restarting with a different learn_min_per_stream must be refused.
    refused = run_bounded(cmd + ["--set", "learn_min_per_stream=0"], env=env, stderr=subprocess.PIPE, text=True)
    assert refused.returncode != 0 and "learn_min_per_stream" in refused.stderr

"""Ledger runs with aligned-spin and volumetric spin priors (RIFT/ledger/space.py).

Protects: prior density normalisation, exact prior draws, conditional block-B draws
(zero in-plane spins for aligned priors; uniform 3-D ball for precessing-volumetric),
importance-weight calibration under prior/mc/mu proposals (with and without tidal_block),
CIP argument parsing/refusals, and certified end-to-end rift-run + verify runs."""
import json
import os
import subprocess
import sys

import numpy as np
import pytest
from scipy import stats

import fake_engine
from ledger_common import RIFT_RUN, _command, run_bounded, verify_as
from RIFT.ledger import controller, estimator, proposal, rundir, space


@pytest.mark.parametrize("spin_prior", space.SPIN_PRIORS)
def test_spin_prior_density_integrates_to_one_and_matches_draws(spin_prior):
    """Oracle: numerical quadrature of p(sz) over [-chi_max, chi_max] equals 1, and KS tests
    confirm prior_A and draw_B match the analytic distributions (and 3-D uniform ball for
    precessing-volumetric; zero in-plane spins for aligned priors)."""
    chi_max = 0.8
    box = space.Box([20.0, 40.0], [0.12, 0.25], chi_max, spin_prior=spin_prior)
    rng = np.random.default_rng(101)
    n = 25000
    a = np.array([box.prior_A(rng.random(box.a_uniforms)) for _ in range(n)])
    u_b = rng.random((n, box.b_uniforms))
    b = box.draw_B(a, u_b)
    g = space.to_grid(a, b)

    # Marginal p(s1z) from ln_prior_A at fixed (mc, delta, s2z)
    pos = np.linspace(1e-6, chi_max - 1e-6, 10001)
    xs = np.concatenate([-pos[::-1], pos])
    mid = 0.5 * (xs[1:] + xs[:-1])
    keep = np.abs(mid) > 1e-9
    rows = np.column_stack([np.full(keep.sum(), 30.0), np.full(keep.sum(), 0.15), mid[keep], np.full(keep.sum(), 0.25)])
    ln_p = box.ln_prior_A(rows)
    # Remove constant factors (mc, delta, s2z) by normalising; also check exact analytic p(s1z)
    if spin_prior == "aligned-uniform":
        expected_p = np.full(keep.sum(), 1.0 / (2.0 * chi_max))
    elif spin_prior in ("precessing-volumetric", "aligned-volumetric"):
        expected_p = 0.75 / chi_max * (1.0 - (mid[keep] / chi_max) ** 2)
    else:
        expected_p = np.log(chi_max / np.abs(mid[keep])) / (2.0 * chi_max)
    dx = np.diff(xs)
    assert np.sum(expected_p * dx[keep]) == pytest.approx(1.0, abs=1e-4)
    # Exact log-density difference across s1z must equal log(expected_p) up to an additive constant
    diff = ln_p - np.log(expected_p)
    assert np.ptp(diff) < 1e-12

    # KS test of drawn s1z and s2z against analytic CDF
    p_full = np.zeros_like(mid)
    p_full[keep] = expected_p
    cdf = np.concatenate([[0.0], np.cumsum(p_full * dx)])
    cdf /= cdf[-1]
    assert stats.kstest(a[:, 2], lambda y: np.interp(y, xs, cdf)).pvalue > 1e-3
    assert stats.kstest(a[:, 3], lambda y: np.interp(y, xs, cdf)).pvalue > 1e-3

    # Support boundary check: |sz| >= chi_max is outside support; sz == 0 is valid iff not zprior
    edge = np.array([[30.0, 0.15, chi_max, 0.1], [30.0, 0.15, -chi_max - 0.01, 0.1]])
    assert np.all(np.isneginf(box.ln_prior_A(edge)))
    zero_sz = np.array([[30.0, 0.15, 0.0, 0.0]])
    if spin_prior in ("precessing", "aligned-zprior"):
        assert np.isneginf(box.ln_prior_A(zero_sz)[0])
    else:
        assert np.isfinite(box.ln_prior_A(zero_sz)[0])

    # Block B checks
    if box.is_aligned:
        assert np.all(g[:, [2, 3, 5, 6]] == 0.0)
        assert np.all(space.summaries(g)["chi_p"] == 0.0)
    elif spin_prior == "precessing-volumetric":
        # Uniform in 3-D ball => (|s|/chi_max)^3 ~ Uniform(0, 1) and cos_theta = sz/|s| ~ Uniform(-1, 1)
        r1 = np.linalg.norm(g[:, 2:5], axis=1)
        r2 = np.linalg.norm(g[:, 5:8], axis=1)
        assert np.all(r1 <= chi_max + 1e-12) and np.all(r2 <= chi_max + 1e-12)
        assert stats.kstest((r1 / chi_max) ** 3, "uniform").pvalue > 1e-3
        assert stats.kstest((r2 / chi_max) ** 3, "uniform").pvalue > 1e-3
        assert stats.kstest((g[:, 4] / r1 + 1.0) / 2.0, "uniform").pvalue > 1e-3


@pytest.mark.parametrize("spin_prior", [
    "precessing-volumetric", "aligned-uniform", "aligned-zprior", "aligned-volumetric"
])
@pytest.mark.parametrize("coords", ["prior", "mc", "mu"])
def test_plan_weights_calibrated_for_spin_priors(spin_prior, coords):
    """Oracle: for a normalised Gaussian target g on block A inside the box, E_q[(p/q) * g / p] = 1
    within 4 standard errors."""
    box = space.Box([21.4, 42.0], [0.10, 0.25], 0.9, spin_prior=spin_prior)
    centre = np.array([30.0, 0.15, 0.12, -0.10])
    sd = np.array([0.8, 0.04, 0.15, 0.15])
    rng = np.random.default_rng(202)
    if coords == "prior":
        prop, n = proposal.PriorProposal(box, 11), 30000
    else:
        cls = proposal.FITTED[coords, "prior"]
        samp = centre + sd * rng.standard_normal((3000, 4))
        signed, samp[:, 1] = samp[:, 1].copy(), np.abs(samp[:, 1])
        y = cls.to_fit(samp)
        y[:, 1] = signed
        prop, n = cls.from_covariances(
            [1.0], [y.mean(axis=0)], [1.5 * np.cov(y.T)], y.mean(axis=0), 3.0 * np.cov(y.T), a=0.2, seed=12
        ), 8000
    pl = proposal.draw_plan(prop, box, 1, 0, n)
    ok = pl["ok"]
    a = pl["a"][ok]
    ln_g = (np.sum(stats.norm.logpdf(a[:, [0, 2, 3]], centre[[0, 2, 3]], sd[[0, 2, 3]]), axis=1)
            + np.logaddexp(stats.norm.logpdf(a[:, 1], centre[1], sd[1]),
                           stats.norm.logpdf(-a[:, 1], centre[1], sd[1])))
    w = np.zeros(n)
    w[ok] = np.exp(pl["ln_pq"][ok] + ln_g - box.ln_prior_A(a))
    # Monte Carlo expectation of g over the box (slightly < 1 only by negligible tails outside box)
    mean, se = float(w.mean()), float(w.std(ddof=1) / np.sqrt(n))
    assert abs(mean - 1.0) < 4.0 * se, (spin_prior, coords, mean, se)


def test_aligned_spin_with_tidal_block_lambda_tilde():
    """Aligned spin combines cleanly with tidal_block='lambda_tilde' (zero in-plane spins + exact lambdas)."""
    box = space.Box([1.1, 1.4], [0.16, 0.25], 0.05,
                    lambda1_range=(0.0, 5000.0), lambda2_range=(0.0, 5000.0),
                    tidal_block="lambda_tilde", spin_prior="aligned-uniform")
    assert box.a_dim == 5
    assert box.b_uniforms == 1
    pl = proposal.draw_plan(proposal.PriorProposal(box, 3), box, 1, 0, 500)
    ok = pl["ok"]
    assert ok.all()
    g = pl["grid"][ok]
    assert np.all(g[:, [2, 3, 5, 6]] == 0.0)
    np.testing.assert_allclose(space.summaries(g)["lambda_tilde"], pl["a"][ok, 4], rtol=1e-9)
    # Round-trip JSON preserves spin_prior
    d = box.to_json()
    assert d["spin_prior"] == "aligned-uniform"
    box2 = space.Box.from_json(d, tidal_block="lambda_tilde")
    assert box2.spin_prior == "aligned-uniform" and box2.b_uniforms == 1


def test_precessing_to_json_is_backward_compatible():
    """Precessing Box.to_json() omits spin_prior so existing config.json hashes stay byte-identical."""
    box = space.Box([21.4, 42.0], [0.05, 0.25], 0.99)
    d = box.to_json()
    assert "spin_prior" not in d
    assert space.Box.from_json(d).spin_prior == "precessing"


def test_rundir_parses_aligned_and_volumetric_cip_lines_and_refuses_bad_combos():
    base = ["--mc-range", "[20,40]", "--eta-range", "[0.1,0.25]", "--chi-max", "0.9",
            "--parameter", "mc", "--parameter", "delta_mc"]
    aligned = base + ["--parameter-nofit", "s1z", "--parameter-nofit", "s2z"]
    assert rundir.box_from_cip_tokens(aligned).spin_prior == "aligned-uniform"
    assert rundir.box_from_cip_tokens(aligned + ["--aligned-prior", "uniform"]).spin_prior == "aligned-uniform"
    assert rundir.box_from_cip_tokens(aligned + ["--aligned-prior", "alignedspin-zprior"]).spin_prior == "aligned-zprior"
    aligned_chi1 = ["--mc-range", "[20,40]", "--eta-range", "[0.1,0.25]", "--chi-max", "1.0",
                    "--parameter", "mc", "--parameter", "delta_mc",
                    "--parameter-nofit", "s1z", "--parameter-nofit", "s2z"]
    assert rundir.box_from_cip_tokens(aligned_chi1 + ["--aligned-prior", "volumetric"]).spin_prior == "aligned-volumetric"
    with pytest.raises(SystemExit, match="fixes R=1.0"):
        rundir.box_from_cip_tokens(aligned + ["--aligned-prior", "volumetric"])
    # Aligned + tides
    b_at = rundir.box_from_cip_tokens(aligned + ["--input-tides", "--parameter-nofit", "lambda1", "--parameter-nofit", "lambda2"])
    assert b_at.spin_prior == "aligned-uniform" and b_at.has_tides

    # Precessing volumetric (Cartesian spins)
    cart = base + ["--use-precessing", "--parameter-nofit", "s1z", "--parameter-nofit", "s2z",
                   "--parameter", "s1x", "--parameter", "s1y", "--parameter", "s2x", "--parameter", "s2y"]
    assert rundir.box_from_cip_tokens(cart).spin_prior == "precessing-volumetric"
    with pytest.raises(SystemExit, match="--no-downselect"):
        rundir.box_from_cip_tokens(cart + ["--no-downselect"])

    # Refusals
    polar = base + ["--use-precessing", "--parameter-nofit", "chi1", "--parameter-nofit", "chi2",
                    "--parameter-nofit", "cos_theta1", "--parameter-nofit", "cos_theta2",
                    "--parameter-nofit", "phi1", "--parameter-nofit", "phi2"]
    with pytest.raises(SystemExit, match="cannot be combined with --use-precessing"):
        rundir.box_from_cip_tokens(polar + ["--aligned-prior", "uniform"])
    with pytest.raises(SystemExit, match="unsupported --aligned-prior"):
        rundir.box_from_cip_tokens(aligned + ["--aligned-prior", "bogus"])
    with pytest.raises(SystemExit, match="without --use-precessing"):
        rundir.box_from_cip_tokens(base)
    with pytest.raises(SystemExit, match="precessing final posterior line"):
        rundir.box_from_cip_tokens(aligned + ["--use-precessing"])


@pytest.mark.parametrize("spin_prior", ["aligned-uniform", "aligned-zprior", "aligned-volumetric", "precessing-volumetric"])
def test_end_to_end_certified_run_and_verify(tmp_path, spin_prior):
    """Full rift-run with fake_engine certifies lnZ=0 and passes verify for aligned & volumetric priors."""
    run_dir = str(tmp_path / ("run_" + spin_prior))
    cmd, env = _command(run_dir, extra=[
        "--spin-prior", spin_prior,
        "--set", "seed=42", "--set", "learn_per_stream=120", "--set", "frozen_per_stream=160",
        "--set", "target_n_eff=200", "--set", "lnz_tol=0.10", "--set", "min_bin_n_eff=5",
    ])
    env = dict(env, LEDGER_FAKE_SPIN_PRIOR=spin_prior)
    proc = run_bounded(cmd, env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr + proc.stdout
    cert = json.load(open(os.path.join(run_dir, "certificate.json")))
    assert cert["certified"] is True
    assert abs(cert["estimate"]["lnZ"]) < 4.0 * cert["estimate"]["lnZ_err"] + 0.05
    if spin_prior.startswith("aligned-"):
        assert "chi_p" not in cert["group_chi2"]
        assert "chi_p" not in cert["estimate"]["bin_n_eff"]
        assert cert["estimate"]["params"]["chi_p"]["mean"] == 0.0
    else:
        assert "chi_p" in cert["group_chi2"]
        assert "chi_p" in cert["estimate"]["bin_n_eff"]
    # Verify refits every version to identical bytes
    status, out = verify_as(run_dir, "refit")
    assert status == 0 and all(f["same_bytes"] for f in out["fits"]), out

    # Resume refuses mismatched --spin-prior
    other = "precessing" if spin_prior != "precessing" else "aligned-uniform"
    bad = subprocess.run(
        [sys.executable, "-B", RIFT_RUN, "--run-dir", run_dir, "--spin-prior", other],
        env=env, capture_output=True, text=True, timeout=30,
    )
    assert bad.returncode != 0
    assert "spin_prior" in (bad.stderr + bad.stdout)

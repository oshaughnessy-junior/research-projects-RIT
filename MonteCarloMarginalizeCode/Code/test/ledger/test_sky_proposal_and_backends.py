"""Tests for 2D network sky proposal, CPU spawn precompute pool, single-stack guards, and resident backends.

Runnable both via ``pytest`` and directly via ``python test_sky_proposal_and_backends.py``.
"""

from __future__ import annotations

import copy
import importlib.util
import glob as glob_mod
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
import types
from pathlib import Path

import numpy as np
from scipy.integrate import quad

try:
    import pytest
except ImportError:            # the direct runner at the end of this file, on a GPU host without pytest
    pytest = None


class _Skipped(Exception):
    """A skip where pytest is absent; the direct runner reports it as SKIP."""


def _skip(reason):
    if pytest is not None:
        pytest.skip(reason)
    raise _Skipped(reason)
from scipy.special import i0e, logsumexp


def _ensure_rift_backends_importable() -> None:
    """Allow pure-Python/NumPy RIFT.ledger.backends tests in envs lacking igwn_ligolw/lal."""
    code_root = str(Path(__file__).resolve().parents[2])
    if code_root not in sys.path:
        sys.path.insert(0, code_root)
    try:
        import RIFT.ledger.backends._sky_proposal  # noqa: F401
        return
    except ModuleNotFoundError as exc:
        if exc.name not in ("igwn_ligolw", "lal", "lalsimulation", "astropy", "gwpy"):
            raise
    rift_dir = os.path.join(code_root, "RIFT")
    ledger_dir = os.path.join(rift_dir, "ledger")
    sys.modules.pop("RIFT.ledger.backends", None)
    for mod_name, path in (
        ("RIFT", rift_dir),
        ("RIFT.ledger", ledger_dir),
    ):
        pkg = types.ModuleType(mod_name)
        pkg.__path__ = [path]
        pkg.__package__ = mod_name
        sys.modules[mod_name] = pkg


_ensure_rift_backends_importable()

from RIFT.ledger.backends import get_backend, list_backends
from RIFT.ledger.backends._cpu_precompute import (
    SpawnPrecomputePool,
    _reflected_bandlimited_upsample_numpy,
    _set_cpu_worker_env,
    parse_ile_event_config,
    parse_lease_header,
)
import RIFT.ledger.backends._sky_proposal as _sky_proposal_mod
from RIFT.ledger.backends._sky_proposal import (
    PILOT_DEFAULTS,
    Defensive2DNetworkSkyProposal,
    build_network_frame,
    equatorial_to_network,
    network_to_equatorial,
    pilot_settings,
    proposal_artifact,
    radec_to_ehat,
    reflect_cos,
    run_pilot,
)
from RIFT.ledger.backends.base import assert_single_gpu_stack
from RIFT.ledger.backends.cupy_noloop import (
    CupyNoLoop2DSkyBackend,
    _build_distmarg_cupy,
    _network_to_equatorial_cp,
    validate_cupy_event_config,
)
from RIFT.ledger.backends.jax_distmarg import (
    JaxDistMarg2DSkyBackend,
    apply_xla_autotune,
    canonical_jax_distance_prior,
    distance_grid_settings,
    validate_jax_event_config,
)

# Realistic H1 / L1 ECEF coordinates (meters).
_LOC_H1 = np.array([-2161414.92636, -3834695.17889, 4600350.22664], dtype=np.float64)
_LOC_L1 = np.array([-74276.0447238, -5496283.71971, 3224257.01744], dtype=np.float64)
_TEST_GMST = 1.7453292519943295


def _pool_test_init(cfg):
    _set_cpu_worker_env()
    global _POOL_TEST_PID, _POOL_TEST_ENV
    _POOL_TEST_PID = os.getpid()
    _POOL_TEST_ENV = {
        "CUDA_VISIBLE_DEVICES": os.environ.get("CUDA_VISIBLE_DEVICES"),
        "JAX_PLATFORMS": os.environ.get("JAX_PLATFORMS"),
        "OMP_NUM_THREADS": os.environ.get("OMP_NUM_THREADS"),
        "RIFT_PRECOMPUTE_BATCHED_CROSSTERMS": os.environ.get("RIFT_PRECOMPUTE_BATCHED_CROSSTERMS"),
    }


def _pool_test_worker(args):
    row, overrides = args
    time.sleep(0.01)
    q = np.ones((16, 2), dtype=np.complex128) * (float(row[0]) + 1.0j * float(row[1]))
    u = np.eye(2, dtype=np.complex128)
    v = np.eye(2, dtype=np.complex128)
    packed = {
        "H1": (q, u, v, float(row[0]), [(2, 2), (2, -2)]),
        "_meta_pid": _POOL_TEST_PID,
        "_meta_env": _POOL_TEST_ENV,
        "_meta_overrides": dict(overrides or {}),
    }
    return packed, 0.01


def _quad_2d_sky_integral(log_fn, n_ct: int = 96, n_phi: int = 256) -> float:
    """High-accuracy 2D Gauss-Legendre x midpoint quadrature on [-1, 1] x [0, 2pi)."""
    ct_nodes, ct_weights = np.polynomial.legendre.leggauss(n_ct)
    dphi = 2.0 * np.pi / n_phi
    phi_nodes = (np.arange(n_phi, dtype=np.float64) + 0.5) * dphi
    ct_grid, phi_grid = np.meshgrid(ct_nodes, phi_nodes, indexing="ij")
    log_vals = log_fn(ct_grid, phi_grid)
    row_int = np.sum(np.exp(log_vals) * dphi, axis=1)
    return float(np.sum(row_int * ct_weights))


def _angular_separation(ra1: np.ndarray, dec1: np.ndarray, ra2: np.ndarray, dec2: np.ndarray) -> np.ndarray:
    v1 = radec_to_ehat(ra1, dec1, 0.0)
    v2 = radec_to_ehat(ra2, dec2, 0.0)
    chord = np.linalg.norm(v1 - v2, axis=-1)
    return 2.0 * np.arcsin(np.clip(0.5 * chord, 0.0, 1.0))


def _hl_ring_target_logL(ct: np.ndarray, ph: np.ndarray) -> np.ndarray:
    """Synthetic bimodal 2-detector HL ring likelihood on (cos_theta_n, phi_n)."""
    dphi_a = np.angle(np.exp(1.0j * (ph - 1.15)))
    dphi_b = np.angle(np.exp(1.0j * (ph - 4.30)))
    l1 = 7.2 - 0.5 * ((ct - 0.36) / 0.055) ** 2 - 0.5 * (dphi_a / 0.42) ** 2
    l2 = 6.5 - 0.5 * ((ct - 0.36) / 0.055) ** 2 - 0.5 * (dphi_b / 0.50) ** 2
    return np.logaddexp(l1, l2)


def _narrow_ring_target_logL(ct: np.ndarray, ph: np.ndarray) -> np.ndarray:
    """Realistic narrow GW150914-width HL ring peak for G5 conditional-redraw mutation testing."""
    dphi = np.angle(np.exp(1.0j * (ph - 1.15)))
    return 10.0 - 0.5 * ((ct - 0.36) / 0.025) ** 2 - 0.5 * (dphi / 0.25) ** 2


def _estimate_with_conditional_redraw_bug(
    logL_fn,
    n_draws: int,
    seed: int,
    neff_thresh: float = 12.0,
) -> float:
    """Mutated estimator reproducing the G5 post-draw conditional redraw negative-bias trap."""
    rng = np.random.default_rng(seed)
    ct = rng.uniform(-1.0, 1.0, n_draws)
    ph = rng.uniform(0.0, 2.0 * np.pi, n_draws)
    lw = logL_fn(ct, ph)
    w = np.exp(lw - np.max(lw))
    neff = float(np.sum(w) ** 2 / max(float(np.sum(w * w)), 1e-300))
    # BUG (post-draw conditional switching): discard spiky peak-hit draws with low n_eff and redraw.
    if neff < neff_thresh:
        ct = rng.uniform(-1.0, 1.0, n_draws)
        ph = rng.uniform(0.0, 2.0 * np.pi, n_draws)
        lw = logL_fn(ct, ph)
    return math.exp(float(logsumexp(lw) - math.log(n_draws)))


def _build_synthetic_distmarg_lut(
    path: str,
    dmin: float = 10.0,
    dmax: float = 1500.0,
    phase_marginalization: bool = False,
) -> dict:
    dref = 1000.0
    xmin = dref / dmax
    xmax = dref / dmin
    x0min = 0.0 if phase_marginalization else -10.0 * xmax
    x0max = 10.0 * xmax
    bmax = 4000.0
    bref = 1.0 / ((xmax - xmin) * max(xmin + xmax - 2.0 * x0min, 2.0 * x0max - xmin - xmax))
    sqrt_bmax = math.sqrt(bmax)

    def x0_to_s(x0):
        return np.arcsinh(sqrt_bmax * (x0 - xmin)) - np.arcsinh(sqrt_bmax * (xmax - x0))

    smin, smax = float(x0_to_s(xmin)), float(x0_to_s(xmax))
    s0_lo, s0_hi = float(x0_to_s(x0min)), float(x0_to_s(x0max))
    s_array = np.linspace(s0_lo, s0_hi, 220)
    tmax = float(np.arcsinh(bmax / bref))
    t_array = np.linspace(0.0, tmax, 220)

    # Invert s_array -> x0_array cleanly via monotone bisection.
    x0_array = np.empty_like(s_array)
    for k, sval in enumerate(s_array):
        lo, hi = x0min, x0max
        for _ in range(70):
            mid = 0.5 * (lo + hi)
            if x0_to_s(mid) > sval:
                hi = mid
            else:
                lo = mid
        x0_array[k] = 0.5 * (lo + hi)
    x0_array[0], x0_array[-1] = x0min, x0max
    b_array = bref * np.sinh(t_array)

    # Vectorized composite Gauss-Legendre grid across [xmin, xmax] (exact & fast < 0.2s).
    xg, wg = np.polynomial.legendre.leggauss(48)
    edges = [xmin, min(xmax, xmin + 0.02), min(xmax, xmin + 0.3), min(xmax, xmin + 3.0), xmax]
    xs_list, ws_list = [], []
    for ea, eb in zip(edges[:-1], edges[1:]):
        if eb > ea:
            xs_list.append(0.5 * (eb - ea) * xg + 0.5 * (eb + ea))
            ws_list.append(0.5 * (eb - ea) * wg)
    xs = np.concatenate(xs_list)
    ws = np.concatenate(ws_list)
    pref_norm = 3.0 * (dref ** 3) / (dmax ** 3 - dmin ** 3)
    ln_prior = np.log(pref_norm * ws / (xs ** 4))

    lnI = np.zeros((len(s_array), len(t_array)), dtype=np.float64)
    b_nz = b_array[None, 1:]
    for i, x0 in enumerate(x0_array):
        x0c = min(max(x0, xmin), xmax)
        max_exp = 0.5 * b_nz * (x0 ** 2 - (x0c - x0) ** 2)
        exp_diff = 0.5 * b_nz * (x0 ** 2 - (xs[:, None] - x0) ** 2) - max_exp
        if phase_marginalization:
            a_nz = abs(x0) * b_nz
            integrand = ln_prior[:, None] + exp_diff + np.log(np.maximum(i0e(xs[:, None] * a_nz), 1e-300))
        else:
            integrand = ln_prior[:, None] + exp_diff
        lnI[i, 1:] = logsumexp(integrand, axis=0)

    np.savez(
        path,
        phase_marginalization=phase_marginalization,
        bmax=bmax,
        bref=bref,
        x0min=x0min,
        x0max=x0max,
        dmin=dmin,
        dmax=dmax,
        s_array=s_array,
        t_array=t_array,
        lnI_array=lnI,
    )
    return {"smin_inner": smin, "smax_inner": smax, "dmin": dmin, "dmax": dmax}


# ---------------------------------------------------------------------------
# Test 1: Network frame math & errors
# ---------------------------------------------------------------------------
def test_network_frame_orthogonality_roundtrip_and_collocated_error():
    """Protects: the network frame is a proper rotation with the H1->L1 baseline as z, the
    equatorial<->network maps invert each other, the CuPy helper matches them, and collocated
    detectors fail closed.  Oracle: R R^T = I, det R = 1, round trip below 1e-13 rad, CuPy
    helper (run on NumPy) within 1e-14 rad, ValueError under a 1 m baseline.  Which GPU stacks
    the test process holds is not this test's claim (test 6 owns import hygiene)."""
    R = build_network_frame(_LOC_H1, _LOC_L1)
    assert R.shape == (3, 3)
    assert np.allclose(R @ R.T, np.eye(3), atol=1e-13)
    assert abs(float(np.linalg.det(R)) - 1.0) < 1e-13
    ez_expected = (_LOC_L1 - _LOC_H1) / np.linalg.norm(_LOC_L1 - _LOC_H1)
    assert np.allclose(R[2, :], ez_expected, atol=1e-13)

    rng = np.random.default_rng(123)
    ra = rng.uniform(0.0, 2.0 * np.pi, 500)
    dec = np.arcsin(rng.uniform(-1.0, 1.0, 500))
    ra = np.concatenate([ra, [0.0, 2.0 * np.pi - 1e-12, 1.23, 3.7]])
    dec = np.concatenate([dec, [1.565, -1.565, 0.0, 1.5707]])

    theta_n, phi_n = equatorial_to_network(ra, dec, R, _TEST_GMST)
    ra_rt, dec_rt = network_to_equatorial(theta_n, phi_n, R, _TEST_GMST)
    ang_err = _angular_separation(ra, dec, ra_rt, dec_rt)
    assert float(np.max(ang_err)) < 1e-13

    # Verify cupy_noloop helper matches _sky_proposal network_to_equatorial to machine precision.
    ra_cp, dec_cp = _network_to_equatorial_cp(theta_n, phi_n, R, _TEST_GMST, np)
    assert float(np.max(_angular_separation(ra_rt, dec_rt, ra_cp, dec_cp))) < 1e-14

    # Reflection helper checks
    c_test = np.array([-3.2, -1.25, -1.0, 0.0, 1.0, 1.25, 2.9, 5.4])
    c_ref = reflect_cos(c_test)
    assert np.all((c_ref >= -1.0) & (c_ref <= 1.0))
    assert np.allclose(reflect_cos(np.array([-1.25, 1.25])), [-0.75, 0.75], atol=1e-14)

    # Collocated baseline < 1 m must fail closed.
    try:
        build_network_frame(_LOC_H1, _LOC_H1 + np.array([0.4, 0.4, 0.4]))
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError for collocated detectors (< 1 m)")


# ---------------------------------------------------------------------------
# Test 2: Exact 2D Gauss-Legendre quadrature normalization (interior, seam, pole, wide)
# ---------------------------------------------------------------------------
def test_sky_proposal_2d_gauss_legendre_quadrature_interior_seam_pole_wide():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(99)

    def _fit_from_gaussian(mu_ct, sd_ct, mu_ph, sd_ph, n=6000):
        ct = reflect_cos(rng.normal(mu_ct, sd_ct, n))
        ph = np.mod(rng.normal(mu_ph, sd_ph, n), 2.0 * np.pi)
        lw = np.zeros(n, dtype=np.float64)
        return Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, lw, seed=7)

    cases = [
        ("interior", _fit_from_gaussian(0.35, 0.06, 1.75, 0.25)),
        ("seam_straddle", _fit_from_gaussian(-0.20, 0.08, 0.02, 0.30)),
        ("north_pole", _fit_from_gaussian(0.99, 0.05, 2.20, 0.35)),
        ("south_pole", _fit_from_gaussian(-0.99, 0.05, 4.10, 0.35)),
    ]

    # Also construct a manual seam-straddling & wide-std proposal where max(std) > 0.35
    # to directly verify boundary reflection image expansion (> (-1,0,1)).
    wide = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST, n_components=2)
    wide.phi_shift = 0.0
    wide.ring_w = np.array([0.6, 0.4])
    wide.ring_mu = np.array([0.85, -0.70])
    wide.ring_sd = np.array([0.90, 0.75])
    wide.gmm_w = np.array([0.55, 0.45])
    wide.gmm_mu = np.array([[0.90, 0.05], [-0.85, 2.0 * np.pi - 0.1]])
    covs = np.array([
        [[0.85 ** 2, 0.2], [0.2, 0.95 ** 2]],
        [[0.70 ** 2, -0.15], [-0.15, 0.85 ** 2]],
    ])
    wide._set_gmm_covs(covs)
    wide.is_fitted = True

    m_r, _s_r, m_g, _s_g, j_g = wide.image_offsets()
    assert int(np.max(np.abs(m_r))) > 2
    assert int(np.max(np.abs(m_g))) > 1
    assert int(np.max(np.abs(j_g))) > 1
    cases.append(("wide_seam_pole", wide))

    for name, prop in cases:
        integral = _quad_2d_sky_integral(prop.log_q)
        err = abs(integral - 1.0)
        assert err < 1e-8, f"Case {name} failed normalization: integral={integral:.12f}, err={err:.3e}"
        # The plain sum that a pilot of the fused integrator uses is the same density.
        ct_p, ph_p, lw_p = prop.sample_network(3000, np.random.default_rng(5), direct=True)
        assert np.allclose(-math.log(4.0 * math.pi) - lw_p, prop.log_q(ct_p, ph_p), rtol=0, atol=1e-11), name

    # Mutation check: truncating image offsets to (-1, 0, 1) on the wide lobe breaks normalization.
    ct_n, ct_w = np.polynomial.legendre.leggauss(64)
    ph_n = (np.arange(128) + 0.5) * (2.0 * np.pi / 128.0)
    ctg, phg = np.meshgrid(ct_n, ph_n, indexing="ij")
    m_trunc = np.array([-1.0, 0.0, 1.0])
    s_trunc = np.array([-1.0, 1.0, -1.0])
    trunc_lp = wide._log_q_chunk(
        ctg.ravel(),
        phg.ravel(),
        (m_trunc, s_trunc, m_trunc, s_trunc, m_trunc),
    ).reshape(ctg.shape)
    trunc_int = float(np.sum(np.sum(np.exp(trunc_lp) * (2.0 * np.pi / 128.0), axis=1) * ct_w))
    assert abs(trunc_int - 1.0) > 1e-3, "Mutation check failed: truncated images should drop wide tail"


# ---------------------------------------------------------------------------
# Test 3: 100k MC E_q[p/q]=1, JSON roundtrip, and adapt_incl=False invariant
# ---------------------------------------------------------------------------
def test_sky_proposal_mc_normalization_json_roundtrip_and_no_adapt_incl():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng_pil = np.random.default_rng(2026)
    ct_pil = rng_pil.uniform(-1.0, 1.0, 20000)
    ph_pil = rng_pil.uniform(0.0, 2.0 * np.pi, 20000)
    lw_pil = _hl_ring_target_logL(ct_pil, ph_pil)

    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct_pil, ph_pil, lw_pil, seed=17)
    assert prop.adapt_incl is False
    try:
        prop.adapt_incl = True  # type: ignore[misc]
    except AttributeError:
        pass
    else:
        raise AssertionError("adapt_incl must remain immutable False")

    rng_mc = np.random.default_rng(888)
    ra, dec, lw_sky = prop.sample(100_000, rng_mc)
    assert ra.shape == (100_000,) and dec.shape == (100_000,) and lw_sky.shape == (100_000,)
    assert np.all(np.isfinite(lw_sky))
    mean_pq = float(np.mean(np.exp(lw_sky)))
    assert abs(mean_pq - 1.0) <= 0.015, f"E_q[p/q]={mean_pq:.6f} outside 1 +/- 0.015"

    # JSON roundtrip bit-exact replay
    raw_json = json.dumps(prop.to_dict())
    prop_rt = Defensive2DNetworkSkyProposal.from_dict(json.loads(raw_json))
    assert prop_rt.adapt_incl is False
    g_ct = np.linspace(-0.98, 0.98, 50)
    g_ph = np.linspace(0.0, 2.0 * np.pi, 50, endpoint=False)
    diff_lq = np.max(np.abs(prop_rt.log_q(g_ct, g_ph) - prop.log_q(g_ct, g_ph)))
    assert float(diff_lq) <= 1e-15

    s1 = prop.sample(2048, np.random.default_rng(4242))
    s2 = prop_rt.sample(2048, np.random.default_rng(4242))
    for a, b in zip(s1, s2):
        assert np.array_equal(a, b)


# ---------------------------------------------------------------------------
# Test 4: 200-seed selection-bias null test + conditional switching mutation test
# ---------------------------------------------------------------------------
def test_selection_bias_null_200_seeds_and_conditional_switch_mutation():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    # Exact target integral over uniform sky prior: Z_true = (1/4pi) * int int exp(logL) d(ct) d(phi).
    z_times_4pi = _quad_2d_sky_integral(_hl_ring_target_logL, n_ct=128, n_phi=256)
    z_true = z_times_4pi / (4.0 * math.pi)
    lnz_true = math.log(z_true)

    rng_pil = np.random.default_rng(13579)
    ct_pil = rng_pil.uniform(-1.0, 1.0, 24000)
    ph_pil = rng_pil.uniform(0.0, 2.0 * np.pi, 24000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(
        ct_pil, ph_pil, _hl_ring_target_logL(ct_pil, ph_pil), seed=31
    )

    n_seeds = 200
    n_draws = 8192
    z_hats = np.empty(n_seeds, dtype=np.float64)
    lnz_hats = np.empty(n_seeds, dtype=np.float64)
    for s in range(n_seeds):
        rng_s = np.random.default_rng(10_000 + s)
        ct_s, ph_s, lw_sky_s = prop.sample_network(n_draws, rng_s)
        lw_tot = _hl_ring_target_logL(ct_s, ph_s) + lw_sky_s
        lnz_s = float(logsumexp(lw_tot) - math.log(n_draws))
        lnz_hats[s] = lnz_s
        z_hats[s] = math.exp(lnz_s)

    rel_bias = float(np.mean(z_hats) / z_true - 1.0)
    ln_bias = float(np.mean(lnz_hats) - lnz_true)
    se_z = float(np.std(z_hats, ddof=1) / math.sqrt(n_seeds))
    z_score = abs(float(np.mean(z_hats)) - z_true) / max(se_z, 1e-300)

    assert abs(rel_bias) <= 0.01, f"Selection bias detected: E[Z]/Z_true - 1 = {rel_bias:+.5f}"
    assert abs(ln_bias) <= 0.02, f"Log-evidence bias detected: E[lnZ] - lnZ_true = {ln_bias:+.5f}"
    assert z_score < 3.5, f"Unbiased z-score too large: {z_score:.2f}"

    # Mutation test: deliberate post-draw conditional redraw switching MUST fail bias check!
    z_true_narrow = _quad_2d_sky_integral(_narrow_ring_target_logL, n_ct=160, n_phi=320) / (4.0 * math.pi)
    z_mut = np.array([
        _estimate_with_conditional_redraw_bug(
            _narrow_ring_target_logL, n_draws=256, seed=1000 + s, neff_thresh=12.0
        )
        for s in range(n_seeds)
    ])
    mut_rel_bias = abs(float(np.mean(z_mut)) / z_true_narrow - 1.0)
    assert mut_rel_bias > 0.03, (
        f"Mutation test should expose negative conditional-redraw bias, got {mut_rel_bias:.5f}"
    )


# ---------------------------------------------------------------------------
# Test 5: GW150914 CLI + RIFT_HYPERPIPELINE_META config parsing
# ---------------------------------------------------------------------------
def test_parse_ile_event_config_gw150914_and_hyperpipeline_meta():
    header = "# RIFT_HYPERPIPELINE_META approx=IMRPhenomXPHM ampO=-1 phaseO=7 taper=2 fmin=20.0"
    cli = [
        "--cache", "frames.cache",
        "-C", "H1=DCS-CALIB_STRAIN_C02",
        "--channel-name", "L1=DCS-CALIB_STRAIN_C02",
        "-p", "H1=H1-psd.xml.gz",
        "--psd-file", "L1=L1-psd.xml.gz",
        "--fmin-ifo", "H1=20",
        "--fmin-ifo", "L1=24",
        "--fmin-template", "20",
        "--reference-freq", "20",
        "--fmax", "1024",
        "--l-max", "2",
        "--srate", "4096",
        "--data-start-time", "1126259446",
        "--data-end-time", "1126259478",
        "--event-time", "1126259462.4",
        "--data-integration-window-half", "0.05",
        "--internal-data-storage-window-half", "0.1",
        "--window-shape", "0.05",
        "--psd-window-shape", "0.0",
        "--inv-spec-trunc-time", "8",
        "--d-min", "10",
        "--d-max", "2000",
        "--distance-marginalization",
        "--distance-marginalization-lookup-table", "dist_lut.npz",
        "--manual-logarithm-offset", "215.5",
        "--internal-waveform-fd-L-frame",
        "--internal-waveform-fd-no-condition",
        "--q-time-pregrid-factor", "4",
        "--adapt-weight-exponent", "0.074529",
        "--n-chunk", "20000",
    ]
    cfg = parse_ile_event_config(cli, lease_header=header)
    assert cfg["cache_file"] == "frames.cache"
    assert cfg["channel_map"] == {"H1": "DCS-CALIB_STRAIN_C02", "L1": "DCS-CALIB_STRAIN_C02"}
    assert cfg["psd_map"] == {"H1": "H1-psd.xml.gz", "L1": "L1-psd.xml.gz"}
    assert cfg["fmin_ifo"] == {"H1": 20.0, "L1": 24.0}
    assert cfg["fmin_template"] == 20.0
    assert cfg["reference_freq"] == 20.0
    assert cfg["fmax"] == 1024.0
    assert cfg["l_max"] == 2
    assert cfg["srate"] == 4096
    assert cfg["event_time"] == 1126259462.4
    assert cfg["manual_logarithm_offset"] == 215.5
    assert cfg["distance_marginalization"] is True
    assert cfg["distance_marginalization_lookup_table"] == "dist_lut.npz"
    assert cfg["fd_L_frame"] is True
    assert cfg["fd_no_condition"] is True
    assert cfg["extra_waveform_kwargs"]["fd_L_frame"] is True
    assert cfg["extra_waveform_kwargs"]["no_condition"] is True
    assert cfg["extra_waveform_kwargs"]["fd_alignment_postevent_time"] == 2
    assert cfg["q_time_pregrid_factor"] == 4
    assert cfg["time_interp"] == "cubic"
    assert abs(cfg["adapt_weight_exponent"] - 0.074529) < 1e-12
    assert cfg["n_chunk"] == 20000
    assert cfg["approx"] == "IMRPhenomXPHM"
    assert cfg["ampO"] == -1
    assert cfg["phaseO"] == 7
    assert cfg["taper"] == 2

    # Explicit --approx overrides TaylorT4 default even when meta provides approx.
    cfg_exp = parse_ile_event_config(["--approx", "SEOBNRv4PHM", "--event-time", "1.0"], lease_header=header)
    assert cfg_exp["approx"] == "SEOBNRv4PHM"
    assert cfg_exp["time_interp"] == "sinc"

    # Incompatible q-time-pregrid-factor + sinc fails closed.
    try:
        parse_ile_event_config(["--q-time-pregrid-factor", "4", "--interpolate-time", "sinc"])
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError for q_time_pregrid_factor=4 with sinc")

    assert parse_lease_header([header])["ampO"] == -1

    # Protects: an ILE option that changes ln L in ILE and that the backends do not apply is
    # refused, not dropped; options for ILE's sampler, output and GPU path pass.  Oracle: ILE's
    # own meaning of each option (integrate_likelihood_extrinsic_batchmode).
    replaced = ["--time-marginalization", "--vectorized", "--gpu", "--force-xpy", "--n-max", "64000000",
                "--n-eff", "400", "--sampler-method", "AV", "--save-P", "0.1", "--srate-resample-time-marginalization",
                "16384", "--no-adapt-after-first"]
    assert parse_ile_event_config(cli + replaced, lease_header=header)["n_chunk"] == 20000
    for extra in (["--freqresponse"], ["--use-gwsignal"], ["--rotation-slow"], ["--fmin-template-correct-for-lmax"],
                  ["--internal-ile-inner-product", "td"], ["--zero-noise"]):
        try:
            parse_ile_event_config(cli + replaced + extra, lease_header=header)
        except ValueError as exc:
            assert extra[0] in str(exc), exc
        else:
            raise AssertionError("expected ValueError for %s" % extra)


# ---------------------------------------------------------------------------
# Test 6: Single-GPU-stack exclusion, lazy imports, and fail-closed validation
# ---------------------------------------------------------------------------
_GPU_ROOTS = {"cupy": ("cupy", "cupyx", "cupy_backends"), "jax": ("jax", "jaxlib")}


class _GpuModulesSetAside:
    """Remove every cupy/jax module from sys.modules for the block and restore them after, so
    a host where something (zarr's pytest plugin, for one) already imported cupy behaves like
    one where nothing did."""

    def __enter__(self):
        roots = _GPU_ROOTS["cupy"] + _GPU_ROOTS["jax"]
        self.saved = {k: m for k, m in list(sys.modules.items()) if k.partition(".")[0] in roots}
        for k in self.saved:
            sys.modules.pop(k, None)
        return self

    def __exit__(self, *exc):
        roots = _GPU_ROOTS["cupy"] + _GPU_ROOTS["jax"]
        for k in [k for k in sys.modules if k.partition(".")[0] in roots]:
            sys.modules.pop(k, None)
        sys.modules.update(self.saved)
        return False


def _run_fresh(code: str) -> subprocess.CompletedProcess:
    """Run `code` in a fresh interpreter that can import RIFT.ledger.backends (stubbing RIFT if lal is absent)."""
    import inspect

    code_root = str(Path(__file__).resolve().parents[2])
    env_sub = dict(os.environ)
    env_sub["PYTHONPATH"] = os.pathsep.join([code_root] + ([env_sub["PYTHONPATH"]] if env_sub.get("PYTHONPATH") else []))
    prelude = (
        "import os, sys, types\n"
        "from pathlib import Path\n"
        "__file__ = %r\n" % str(Path(__file__).resolve())
        + inspect.getsource(_ensure_rift_backends_importable)
        + "_ensure_rift_backends_importable()\n"
    )
    return subprocess.run([sys.executable, "-B", "-c", prelude + code], env=env_sub,
                          capture_output=True, text=True, check=False, timeout=120)


def test_single_gpu_stack_guards_and_fail_closed_validation():
    """Protects: (a) importing a backend module never imports the other GPU stack, and the
    registry imports neither; (b) the stack guard makes the other stack unimportable without
    leaving a None entry in sys.modules, fails closed when that stack is already loaded, and
    keeps one stack per process; (d) the
    JAX backend accepts ILE's default --d-prior 'Euclidean' and fails closed at initialize,
    before any CPU pool or lease, on a prior it cannot reproduce; (e) calibration and
    phase-marginalization options fail closed in both backends; (f) the CuPy distance LUT
    matches 1-D quadrature.
    Oracle: (a) a fresh interpreter's sys.modules before and after each import, measured
    against what `import RIFT` loads on that host; (b) `import jax` raises ImportError, no
    jax/jaxlib key remains, and scipy's array-API probe (getattr(sys.modules["jax"], "Array")
    when the key exists) does not raise; (d) the canonical names lie in
    jax_ile.distance_prior's accepted set, read from that NumPy-only file; (f) scipy quad."""
    assert "jax-distmarg-2dsky" in list_backends()
    assert "cupy-noloop-2dsky" in list_backends()
    with _GpuModulesSetAside():          # get_backend fails closed if the other stack is loaded
        assert isinstance(get_backend("jax-distmarg-2dsky"), JaxDistMarg2DSkyBackend)
        assert isinstance(get_backend("cupy-noloop-2dsky"), CupyNoLoop2DSkyBackend)

    # (a) Import hygiene, in a fresh interpreter, relative to what `import RIFT` loads here.
    proc = _run_fresh(
        "import json, importlib\n"
        "roots = %r\n"
        "def gpu(stack):\n"
        "    return sorted(n for n, m in sys.modules.items() if m is not None and n.partition('.')[0] in roots[stack])\n"
        "import RIFT\n"
        "out = {}\n"
        "for mod, other in (('RIFT.ledger.backends', ('cupy', 'jax')),\n"
        "                   ('RIFT.ledger.backends._sky_proposal', ('cupy', 'jax')),\n"
        "                   ('RIFT.ledger.backends._cpu_precompute', ('cupy', 'jax')),\n"
        "                   ('RIFT.ledger.backends.jax_distmarg', ('cupy',)),\n"
        "                   ('RIFT.ledger.backends.cupy_noloop', ('jax',))):\n"
        "    before = {s: gpu(s) for s in other}\n"
        "    importlib.import_module(mod)\n"
        "    out[mod] = {s: sorted(set(gpu(s)) - set(before[s])) for s in other}\n"
        "print(json.dumps(out))\n" % (_GPU_ROOTS,)
    )
    assert proc.returncode == 0, f"Clean lazy import failed:\n{proc.stderr}"
    added = json.loads(proc.stdout.strip().splitlines()[-1])
    for mod, per_stack in added.items():
        for stack, names in per_stack.items():
            assert names == [], f"importing {mod} imported {stack}: {names}"

    # (b) The guard blocks by import hook, not by a None placeholder.
    proc = _run_fresh(
        "from RIFT.ledger.backends.base import assert_single_gpu_stack, block_gpu_stacks\n"
        "sys.modules['jax'] = None                     # a legacy placeholder is cleared\n"
        "block_gpu_stacks('cupy')\n"
        "block_gpu_stacks('cupy')                      # idempotent\n"
        "for name in ('jax', 'jax.numpy', 'jaxlib'):\n"
        "    try:\n"
        "        __import__(name)\n"
        "    except ImportError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('import %s should fail under the cupy stack' % name)\n"
        "bad = sorted(k for k in sys.modules if k.partition('.')[0] in ('jax', 'jaxlib'))\n"
        "assert bad == [], bad\n"
        "for root in ('jax', 'jaxlib'):               # scipy array_api_compat._issubclass_fast\n"
        "    if root in sys.modules:\n"
        "        getattr(sys.modules[root], 'Array')\n"
        "import numpy as np\n"
        "from scipy.special import logsumexp\n"
        "assert abs(logsumexp(np.array([0.0, -np.inf])) - 0.0) < 1e-15\n"
        "for call in (lambda: block_gpu_stacks('jax'), lambda: assert_single_gpu_stack('jax')):\n"
        "    try:\n"
        "        call()\n"
        "    except RuntimeError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('switching to the jax stack after blocking it must fail')\n"
        "print('BLOCK_OK')\n"
    )
    assert proc.returncode == 0 and "BLOCK_OK" in proc.stdout, proc.stdout + proc.stderr
    proc = _run_fresh(
        "from RIFT.ledger.backends.base import block_gpu_stacks\n"
        "n_finders = len(sys.meta_path)\n"
        "sys.modules['cupy'] = types.ModuleType('cupy')    # cupy already loaded\n"
        "try:\n"
        "    block_gpu_stacks('jax')\n"
        "except RuntimeError:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('block_gpu_stacks(jax) must fail closed when cupy is loaded')\n"
        "assert len(sys.meta_path) == n_finders\n"
        "block_gpu_stacks('none', fail_if_loaded=False)     # CPU workers: block, do not check\n"
        "try:\n"
        "    import jax\n"
        "except ImportError:\n"
        "    print('FAILCLOSED_OK')\n"
    )
    assert proc.returncode == 0 and "FAILCLOSED_OK" in proc.stdout, proc.stdout + proc.stderr

    # (d) Distance prior: ILE spellings map onto names jax_ile.core accepts.
    import importlib.util

    dp_path = Path(__file__).resolve().parents[2] / "RIFT" / "likelihood" / "jax_ile" / "distance_prior.py"
    spec = importlib.util.spec_from_file_location("_jax_ile_distance_prior_probe", str(dp_path))
    dp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dp)
    core_accepts = ("euclidean", "volumetric", "uniform") + tuple(dp.GRID_DISTANCE_PRIORS)
    for ile_name in ("Euclidean", "euclidean", "volumetric", "cosmo", "cosmo_sourceframe", "pseudo_cosmo"):
        canon = canonical_jax_distance_prior(ile_name)
        assert canon == dp.canonical_distance_prior(ile_name), ile_name
        assert canon in core_accepts, (ile_name, canon)
    assert canonical_jax_distance_prior(parse_ile_event_config(["--event-time", "1.0"])["d_prior"]) == "euclidean"
    for bad_prior in ("uniform", "bogus"):
        bad_args = ["--event-time", "1126259462.4", "--d-prior", bad_prior]
        try:
            validate_jax_event_config(parse_ile_event_config(bad_args))
        except ValueError as exc:
            assert "--d-prior" in str(exc)
        else:
            raise AssertionError(f"Expected fail-closed ValueError for --d-prior {bad_prior}")
        be = JaxDistMarg2DSkyBackend()
        try:
            be.initialize(bad_args, {})
        except ValueError:
            pass
        else:
            raise AssertionError(f"initialize should fail closed on --d-prior {bad_prior}")
        assert be._pool is None, "the CPU pool must not start before the prior is validated"

    # Verify assert_single_gpu_stack mutual exclusion with every real GPU module set aside.
    saved = {k: m for k, m in list(sys.modules.items())
             if k.partition(".")[0] in _GPU_ROOTS["cupy"] + _GPU_ROOTS["jax"]}
    try:
        for k in saved:
            sys.modules.pop(k, None)
        sys.modules["jax"] = types.ModuleType("jax")
        assert_single_gpu_stack("jax")
        sys.modules["cupy"] = types.ModuleType("cupy")
        for target in ("jax", "cupy"):
            try:
                assert_single_gpu_stack(target)
            except RuntimeError:
                pass
            else:
                raise AssertionError(f"assert_single_gpu_stack({target!r}) did not fail on mixed modules")
        sys.modules.pop("cupy")
        sys.modules.pop("jax")
        sys.modules["jax.numpy"] = types.ModuleType("jax.numpy")     # a submodule alone marks the stack
        try:
            assert_single_gpu_stack("cupy")
        except RuntimeError:
            pass
        else:
            raise AssertionError("assert_single_gpu_stack('cupy') did not fail with jax.numpy loaded")
        try:
            assert_single_gpu_stack("vulkan")
        except ValueError:
            pass
        else:
            raise AssertionError("assert_single_gpu_stack accepted an unknown stack name")
    finally:
        for k in [k for k in sys.modules if k.partition(".")[0] in _GPU_ROOTS["cupy"] + _GPU_ROOTS["jax"]]:
            sys.modules.pop(k, None)
        sys.modules.update(saved)

    # Fail-closed validation + synthetic LUT accuracy test
    with tempfile.TemporaryDirectory() as tmpdir:
        lut_noph = os.path.join(tmpdir, "lut_noph.npz")
        lut_ph = os.path.join(tmpdir, "lut_ph.npz")
        _build_synthetic_distmarg_lut(lut_noph, phase_marginalization=False)
        _build_synthetic_distmarg_lut(lut_ph, phase_marginalization=True)

        # JAX fail-closed checks: calibration + phase_marginalization (CLI or LUT)
        for bad_args in (
            ["--event-time", "1126259462.4", "--calibration-envelope-directory", tmpdir],
            ["--event-time", "1126259462.4", "--calibration-n-realizations", "100"],
            ["--event-time", "1126259462.4", "--phase-marginalization"],
            ["--event-time", "1126259462.4", "--distance-marginalization", "--distance-marginalization-lookup-table", lut_ph],
        ):
            cfg_bad = parse_ile_event_config(bad_args)
            try:
                validate_jax_event_config(cfg_bad)
            except ValueError:
                pass
            else:
                raise AssertionError(f"Expected fail-closed ValueError for {bad_args}")
            be = JaxDistMarg2DSkyBackend()
            try:
                be.initialize(bad_args, {})
            except ValueError:
                pass
            else:
                raise AssertionError(f"JaxDistMarg2DSkyBackend.initialize should fail closed on {bad_args}")

        # Valid JAX config passes validator cleanly.
        cfg_ok = parse_ile_event_config([
            "--event-time", "1126259462.4",
            "--distance-marginalization",
            "--distance-marginalization-lookup-table", lut_noph,
        ])
        validate_jax_event_config(cfg_ok)

        # CuPy fail-closed checks: calibration + missing LUT + mismatched phase flag
        for bad_args in (
            ["--event-time", "1126259462.4", "--calibration-envelope-directory", tmpdir],
            ["--event-time", "1126259462.4", "--distance-marginalization"],
            ["--event-time", "1126259462.4", "--distance-marginalization", "--distance-marginalization-lookup-table", lut_noph, "--phase-marginalization"],
        ):
            cfg_bad = parse_ile_event_config(bad_args)
            try:
                validate_cupy_event_config(cfg_bad)
            except ValueError:
                pass
            else:
                raise AssertionError(f"Expected CuPy fail-closed ValueError for {bad_args}")

        # CuPy real physics lookup test (no-phase-marg & phase-marg LUT vs 1D GL truth!)
        for path, use_pm in ((lut_noph, False), (lut_ph, True)):
            cfg_cp = parse_ile_event_config([
                "--event-time", "1126259462.4",
                "--d-min", "10", "--d-max", "1500",
                "--distance-marginalization",
                "--distance-marginalization-lookup-table", path,
            ])
            lut_loaded = validate_cupy_event_config(cfg_cp)
            assert lut_loaded["phase_marginalization"] is use_pm
            dm_fn = _build_distmarg_cupy(lut_loaded, cfg_cp, 1000.0, np)

            a_vals = np.array([12.0, 120.0, 620.0] if use_pm else [-18.0, 12.0, 180.0])
            b_vals = np.array([25.0, 160.0, 900.0])
            got = dm_fn(a_vals, b_vals)

            xmin, xmax = 1000.0 / 1500.0, 1000.0 / 10.0
            pref = 3.0 * (1000.0 ** 3) / (1500.0 ** 3 - 10.0 ** 3)
            for idx, (av, bv) in enumerate(zip(a_vals, b_vals)):
                x0 = av / bv
                x0c = min(max(x0, xmin), xmax)
                m_pk = 0.5 * bv * (x0 ** 2 - (x0c - x0) ** 2)
                def _integrand(x, _a=av, _b=bv, _x0=x0, _m=m_pk):
                    val = (pref / (x ** 4)) * math.exp(0.5 * _b * (_x0 ** 2 - (x - _x0) ** 2) - _m)
                    if use_pm:
                        val *= float(i0e(abs(_a) * x))
                    return val
                pts = sorted({p_i for p_i in (min(xmax, xmin + 0.02), min(xmax, x0c + 0.5), x0c) if xmin < p_i < xmax})
                qval, _ = quad(_integrand, xmin, xmax, points=pts, epsabs=1e-12, epsrel=1e-12, limit=400)
                exact = m_pk + math.log(qval)
                assert abs(float(got[idx]) - exact) < 2e-3, f"distmarg mismatch ({got[idx]} vs {exact})"

            # Mutation check on distmarg transform: breaking x0_to_s sign breaks table lookup cleanly.
            bad_got = dm_fn(-a_vals if not use_pm else a_vals * 0.25, b_vals)
            assert np.max(np.abs(bad_got - got)) > 0.5

            # Out-of-bounds / b <= 0 returns -inf cleanly without NaN.
            oo = dm_fn(np.array([0.0, 1e8]), np.array([0.0, 50.0]))
            assert oo[0] == -np.inf and oo[1] == -np.inf


# ---------------------------------------------------------------------------
# Test 7: SpawnPrecomputePool bounded prefetch, CPU isolation, upsample, clean close
# ---------------------------------------------------------------------------
def test_spawn_precompute_pool_bounded_prefetch_and_clean_close():
    # Reflected FFT upsampling parity check on bandlimited waveform segment
    t = np.linspace(0.0, 0.25, 65)
    sig = np.exp(-0.5 * ((t - 0.12) / 0.03) ** 2) * (np.cos(2.0 * np.pi * 60.0 * t) + 1.0j * np.sin(2.0 * np.pi * 60.0 * t))
    arr = np.stack([sig, np.conj(sig)], axis=0)
    for factor in (4, 8):
        up = _reflected_bandlimited_upsample_numpy(arr, factor=factor)
        assert up.shape == (2, (arr.shape[1] - 1) * factor + 1)
        assert float(np.max(np.abs(up[:, ::factor] - arr))) < 1e-12

    cfg = parse_ile_event_config(["--event-time", "1126259462.4", "--srate", "4096"])
    pool = SpawnPrecomputePool(
        cfg,
        n_workers=2,
        worker_init_fn=_pool_test_init,
        worker_fn=_pool_test_worker,
    )
    try:
        rows = [[float(10 + i), float(8 + i), 0.1, 0.0, 0.2, 0.0, 0.1, -0.1] for i in range(12)]
        pool.start_lease(rows, lease_overrides={"approx": "IMRPhenomXPHM", "ampO": -1})
        assert pool.inflight_count() <= 2 * pool.n_workers

        pids = set()
        for idx in range(6):
            pk, t_pre = pool.get_row(idx)
            assert pool.inflight_count() <= 2 * pool.n_workers
            assert t_pre > 0.0
            assert pk["H1"][0].shape == (16, 2)
            assert pk["_meta_env"]["CUDA_VISIBLE_DEVICES"] == ""
            assert pk["_meta_env"]["JAX_PLATFORMS"] == "cpu"
            assert pk["_meta_env"]["OMP_NUM_THREADS"] == "1"
            assert pk["_meta_env"]["RIFT_PRECOMPUTE_BATCHED_CROSSTERMS"] == "1"
            assert pk["_meta_overrides"]["ampO"] == -1
            pids.add(pk["_meta_pid"])
        assert len(pids) >= 1

        # Cancel lease mid-flight, then restart and verify clean recovery.
        pool.cancel_lease()
        assert pool.inflight_count() == 0

        pk_single, _ = pool.precompute_one(rows[-1], lease_overrides={"taper": 1})
        assert pk_single["_meta_overrides"]["taper"] == 1

        procs = list((getattr(pool._executor, "_processes", None) or {}).values())
        pool.close(timeout=5.0)
        for p in procs:
            assert not p.is_alive(), f"Zombie precompute worker pid={p.pid} still alive after close()"
    finally:
        pool.close(timeout=5.0)


def test_spawn_precompute_pool_default_size_counts_only_the_cores_it_may_use(monkeypatch):
    """Protects: with no worker count given, the precompute pool starts no more workers than
    the cores the process may run on, so a job pinned to its slot on a large shared node does
    not exceed its CPU request (OSPool holds such jobs).  Oracle: the affinity set given."""
    monkeypatch.delenv("RIFT_RESIDENT_PRECOMPUTE_WORKERS", raising=False)
    monkeypatch.setattr(os, "cpu_count", lambda: 64)
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {5}, raising=False)
    cfg = parse_ile_event_config(["--event-time", "1126259462.4", "--srate", "4096"])
    pool = SpawnPrecomputePool(cfg, worker_init_fn=_pool_test_init, worker_fn=_pool_test_worker)
    try:
        assert pool.n_workers == 1
    finally:
        pool.close(timeout=5.0)


# ---------------------------------------------------------------------------
# Test 8: Lease parsing & sky_proposal.json atomic artifact replay
# ---------------------------------------------------------------------------
_LEASE_HEADER = [
    "# RIFT_HYPERPIPELINE_META approx=NRSur7dq4 ampO=-1 phaseO=7 taper=0",
    "# extra comment",
]


def _controller_lease_file(path: str, grid: np.ndarray, header=_LEASE_HEADER) -> None:
    """Write `grid` exactly as the ledger controller writes a lease (controller.Run.lease_text)."""
    from RIFT.ledger import controller

    with open(path, "w", encoding="utf-8") as fh:
        fh.write(controller.Run.lease_text(types.SimpleNamespace(cfg={"grid_header": list(header)}), grid))


def _lease_grid(n: int = 3, seed: int = 11) -> np.ndarray:
    rng = np.random.default_rng(seed)
    m1 = rng.uniform(30.0, 40.0, n)
    return np.column_stack([m1, m1 - rng.uniform(1.0, 5.0, n), rng.uniform(-0.5, 0.5, (n, 6))])


def test_every_worker_fits_the_pilot_on_the_first_keys_of_the_plan():
    """Protects: the sky pilot's points do not depend on which lease a worker holds, so with
    several engines every worker fits the same proposal; one worker at a first start uses its
    own lease's leading rows, as before; under sky_refit "once" the pilot version is the run's
    first.  Oracle: the controller's own plan file (its first rows with ok = 1, read with
    numpy) and the two leases it writes for two engines; a plan whose first key has no point."""
    from RIFT.ledger import controller
    from RIFT.ledger.backends._sky_proposal import pilot_items_for_lease, pilot_version, plan_pilot_rows
    from RIFT.ledger.backends.base import lease_rows_from_meta
    from RIFT.ledger.space import Box

    with tempfile.TemporaryDirectory() as run_dir:
        controller.init(run_dir, Box([21.4, 42.0], [0.0454, 0.25], 0.99), seed=5, n_streams=4, learn_per_stream=16)
        run = controller.Run(run_dir)
        assert controller.tick(run, engines=2)["action"] == "again"
        act = controller.tick(run, engines=2)
        assert act["action"] == "run" and len(act["leases"]) == 2
        plan_file = sorted(glob_mod.glob(os.path.join(run_dir, "plans", "plan-v01-*.dat")))[0]
        plan = np.loadtxt(plan_file, comments="#", ndmin=2)
        want = [tuple(r[-8:]) for r in plan if int(r[2]) == 1][:8]
        assert len(want) == 8

        got = []
        for lease in act["leases"]:
            rows, _hdr = lease_rows_from_meta({"lease": lease["lease"]})
            taken, pre = [], []
            items = pilot_items_for_lease(
                rows, len(rows), plan_pilot_rows(run_dir, pilot_version(run_dir, "once", 1), 8), 8,
                lambda i: taken.append(i) or ("lease", i), lambda r: pre.append(r) or ("pre", r), lambda: False)
            got.append((items, taken, pre))
        for items, _taken, _pre in got:
            assert [r for r, _ in items] == want
        assert got[0][1] == list(range(8)) and got[0][2] == []          # the first lease holds them
        assert got[1][1] == [] and got[1][2] == want                     # the second computes them apart

        assert pilot_version(run_dir, "once", 3) == 1 and pilot_version(run_dir, "version", 3) == 3
        lines = open(plan_file, encoding="utf-8").read().splitlines()
        first = next(j for j, ln in enumerate(lines) if not ln.startswith("#"))
        cols = lines[first].split()
        lines[first] = " ".join(cols[:2] + ["0"] + cols[3:])
        with open(plan_file, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        assert plan_pilot_rows(run_dir, 1, 8) == [tuple(r[-8:]) for r in plan if int(r[2]) == 1][1:9]

    # No run directory: the lease's leading rows, as before.
    rows = [tuple(float(x) for x in g) for g in _lease_grid(5)]
    items = pilot_items_for_lease(rows, 5, [], 8, lambda i: i, lambda r: None, lambda: False)
    assert [r for r, _ in items] == rows and [p for _, p in items] == list(range(5))


def test_rows_name_their_sky_proposal_and_verify_checks_the_names():
    """Protects: a proposal loaded from a file carries the name rows give it, the sha256 of the
    file's bytes; `rift-run verify` (verify_sky_records) fails a row that names no file of the
    run and a version whose rows name two proposals, and counts rows that name none.
    Oracle: hashlib on the files' bytes; rows built by hand."""
    import hashlib

    from RIFT.ledger.backends._sky_proposal import load_proposal_file, verify_sky_records, write_json_if_absent

    with tempfile.TemporaryDirectory() as run_dir:
        os.makedirs(os.path.join(run_dir, "artifacts"))
        names = {}
        for v, seed in ((1, 3), (2, 4)):
            p_v, d_v, _ = _toy_pilot(1, seed)
            path = os.path.join(run_dir, "artifacts", "sky_proposal.v%02d.json" % v)
            write_json_if_absent(path, proposal_artifact(p_v, {"pilot_stages": 1}, d_v))
            names[v] = hashlib.sha256(open(path, "rb").read()).hexdigest()[:16]
            assert load_proposal_file(path, {"pilot_stages": 1}).source_sha16 == names[v]
        assert names[1] != names[2]

        rows = {(1, 0, i): {"sky": names[1]} for i in range(3)}
        rows.update({(2, 0, i): {"sky": names[2]} for i in range(3)})
        rows[(1, 1, 0)] = {}                                              # a row from before the field
        out = verify_sky_records(run_dir, rows, {})
        assert out["ok"] and out["rows_named"] == 6 and out["rows_unnamed"] == 1
        assert out["per_version"] == {"1": [names[1]], "2": [names[2]]}

        two = {**rows, (2, 1, 0): {"sky": names[1]}}
        out = verify_sky_records(run_dir, two, {})
        assert not out["ok"] and out["versions_with_two"] == [2] and out["unknown"] == []
        stray = {**rows, (3, 0, 0): {"sky": "0123456789abcdef"}}
        out = verify_sky_records(run_dir, stray, {})
        assert not out["ok"] and out["unknown"] == ["0123456789abcdef"] and out["versions_with_two"] == []


def test_lease_parsing_and_sky_proposal_artifact_persistence():
    """Protects: both GPU backends read a lease in the format the controller writes (two
    leading placeholder columns, then the 8 grid coordinates) under the one key "lease",
    with its header metadata; a frozen sky_proposal.json is written once and reloaded, and a
    worker whose run settings differ from the ones the artifact records (or that finds no
    record) fails closed instead of using it.
    Oracle: rows equal the grid handed to controller.Run.lease_text, bit for bit (it prints
    %.18e); header fields as written; the second artifact write does not overwrite the first;
    RuntimeError for another pilot_draws, another seed, and an artifact without settings."""
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(77)
    ct = rng.uniform(-1.0, 1.0, 6000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 6000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _hl_ring_target_logL(ct, ph), seed=5)

    with tempfile.TemporaryDirectory() as tmpdir:
        lease_file = os.path.join(tmpdir, "lease.dat")
        grid = _lease_grid(2)
        _controller_lease_file(lease_file, grid)

        for cls in (JaxDistMarg2DSkyBackend, CupyNoLoop2DSkyBackend):
            rows, hdr = cls._parse_lease_rows_and_header({"lease": lease_file})
            assert np.array_equal(np.array(rows), grid), (rows, grid)
            meta_h = parse_lease_header(hdr)
            assert meta_h["approx"] == "NRSur7dq4"
            assert meta_h["ampO"] == -1
            assert meta_h["phaseO"] == 7
            assert meta_h["taper"] == 0

            # Test atomic artifact write-once & reload on both backend classes.
            be = cls()
            be._run_dir = tmpdir
            be._sky_proposal_mode = "network-2d"
            art_path = be._artifact_proposal_path()
            assert art_path is not None and art_path.endswith(os.path.join("artifacts", "sky_proposal.json"))
            if os.path.exists(art_path):
                os.remove(art_path)
            from RIFT.ledger.backends._sky_proposal import write_json_if_absent
            write_json_if_absent(art_path, proposal_artifact(prop, be.fit_settings(), {"stages": []}))
            # A second call with altered data must NOT overwrite existing frozen proposal.
            bad_dict = dict(prop.to_dict(), phi_shift=999.0)
            write_json_if_absent(art_path, bad_dict)
            be._load_frozen_sky_proposal_if_present()
            assert be._sky_prop is not None and be._sky_prop.is_fitted
            assert abs(be._sky_prop.phi_shift - prop.phi_shift) < 1e-15
            assert json.load(open(art_path))["fit_settings"] == json.loads(json.dumps(be.fit_settings()))

            # A worker of a run with other settings, or an artifact without them: fail closed.
            for change in ({"_pilot": dict(be._pilot, pilot_draws=65536)}, {"_run_seed": 5}, None):
                be2 = cls()
                be2._run_dir, be2._sky_proposal_mode = tmpdir, "network-2d"
                if change is None:
                    with open(art_path, "w", encoding="utf-8") as fh:
                        json.dump(prop.to_dict(), fh)
                else:
                    for k, v in change.items():
                        setattr(be2, k, v)
                try:
                    be2._load_frozen_sky_proposal_if_present()
                except RuntimeError as exc:
                    assert "fail-closed" in str(exc)
                else:
                    raise AssertionError(f"{cls.__name__} used an artifact fitted with other settings ({change})")
                assert be2._sky_prop is None

        # sky_refit "version" (CuPy): each version has its own artifact, the key's version picks
        # the proposal, and an artifact fitted for another version fails closed.  Oracle: the
        # proposal written for each version.
        from RIFT.ledger.backends._sky_proposal import write_json_if_absent as _write_once
        be = CupyNoLoop2DSkyBackend()
        be._run_dir, be._sky_proposal_mode, be._sky_refit = tmpdir, "network-2d", "version"
        written = {}
        for v in (1, 2):
            p_v = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(
                ct, ph, _hl_ring_target_logL(ct, ph + 0.7 * v), seed=5 + v)
            be._sky_version = v
            path = be._artifact_proposal_path()
            assert path.endswith(os.path.join("artifacts", "sky_proposal.v%02d.json" % v))
            _write_once(path, proposal_artifact(p_v, be.fit_settings(), {"stages": []}))
            written[v] = json.dumps(p_v.to_dict(), sort_keys=True)
        assert written[1] != written[2]
        be._sky_version = None
        for v in (1, 2, 1):
            be._select_sky_version(v)
            assert json.dumps(be._sky_prop.to_dict(), sort_keys=True) == written[v], v
        shutil.copy(os.path.join(tmpdir, "artifacts", "sky_proposal.v01.json"),
                    os.path.join(tmpdir, "artifacts", "sky_proposal.v03.json"))
        try:
            be._select_sky_version(3)
        except RuntimeError as exc:
            assert "fail-closed" in str(exc)
        else:
            raise AssertionError("version 3 used the proposal fitted for version 1")


def _core_distance_builders():
    """jax_ile.core's distance-grid builders, executed from core.py's own source with NumPy in
    place of jax.numpy (they compute in NumPy and only wrap the result), so no jax is needed."""
    import ast
    import importlib.util

    jax_ile = Path(__file__).resolve().parents[2] / "RIFT" / "likelihood" / "jax_ile"
    spec = importlib.util.spec_from_file_location("_dp_probe", str(jax_ile / "distance_prior.py"))
    dp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dp)
    want_f = {"_distance_prior_density", "make_distance_grid", "loguniform_spacing_for_tolerance",
              "loguniform_grid_size", "make_distance_grid_loguniform"}
    want_c = {"DIST_MPC_REF", "DIST_GRID_TOL_DEFAULT"}
    tree = ast.parse((jax_ile / "core.py").read_text(encoding="utf-8"))
    body = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name in want_f)
            or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in want_c for t in n.targets))]
    ns = {"np": np, "jnp": np, "_distance_prior": dp}
    exec(compile(ast.Module(body=body, type_ignores=[]), str(jax_ile / "core.py"), "exec"), ns)
    assert want_f | want_c <= set(ns), sorted(want_f | want_c - set(ns))
    return ns


def _distance_sum_errors(x_grid, log_w, rho, d_peaks, d_min, d_max, dref):
    """Per-peak error, in nats, of the grid's distance sum against the integral.  The integrand
    of one sample is exp(rho^2 (x/x* - x^2/(2 x*^2))), x = dref/d, under p(d) ~ d^2 on [d_min, d_max]."""
    from scipy.special import logsumexp as _lse

    errs = []
    for d_pk in d_peaks:
        xs = dref / d_pk
        e_grid = rho ** 2 * (x_grid / xs - 0.5 * (x_grid / xs) ** 2)
        ln_sum = float(_lse(e_grid + log_w))
        sd = d_pk / rho
        d = np.unique(np.concatenate([np.geomspace(d_min, d_max, 200001),
                                      np.linspace(max(d_min, d_pk - 14 * sd), min(d_max, d_pk + 14 * sd), 200001)]))
        x = dref / d
        e = rho ** 2 * (x / xs - 0.5 * (x / xs) ** 2)
        ln_int = float(np.log(np.trapezoid(np.exp(e - e.max()) * d ** 2, d)) + e.max()
                       - np.log((d_max ** 3 - d_min ** 3) / 3.0))
        errs.append(ln_sum - ln_int)
    return np.array(errs)


def test_jax_distance_grid_meets_requested_tolerance_up_to_requested_snr():
    """Protects: the JAX backend's distance sum meets the tolerance that was asked for
    (dist_grid_tol, default the core's DIST_GRID_TOL_DEFAULT; a fractional error on the distance
    integral, as the core defines it, so |exp(err) - 1| <= tol), up to the matched SNR that was
    asked for (dist_rho_max), for interior peaks over this event's range [10, 10000] Mpc; and
    the oracle can fail: the 256-node uniform grid misses a 0.1 nat tolerance at SNR 80.
    Oracle: analytic integrand (a Gaussian in x = dref/d), integrated by a dense trapezoid;
    grids from jax_ile.core's own builders, selected by the backend's distance_grid_settings."""
    core = _core_distance_builders()
    d_min, d_max, dref = 10.0, 10000.0, float(core["DIST_MPC_REF"])
    d_peaks = np.geomspace(150.0, 3000.0, 9)
    default = distance_grid_settings({})
    assert default["dist_grid_tol"] == core["DIST_GRID_TOL_DEFAULT"]
    for tol, rho_max in ((None, None), (0.1, None), (1e-3, None), (None, 160.0)):
        s = distance_grid_settings({"dist_grid_tol": tol, "dist_rho_max": rho_max})
        x, lw = core["make_distance_grid_loguniform"](d_min, d_max, s["dist_rho_max"], d_prior="euclidean",
                                                      distMpcRef=dref, tol=s["dist_grid_tol"])
        for rho in (12.0, 40.0, s["dist_rho_max"]):
            err = _distance_sum_errors(np.asarray(x), np.asarray(lw), rho, d_peaks, d_min, d_max, dref)
            # tol is the core's FRACTIONAL error on the distance integral (core.loguniform_spacing_for_tolerance)
            assert np.max(np.abs(np.expm1(err))) <= s["dist_grid_tol"], (s, rho, err)
    s_uni = distance_grid_settings({"dist_grid": "uniform"})
    x_u, lw_u = core["make_distance_grid"](d_min, d_max, s_uni["dist_n_grid"], "euclidean", distMpcRef=dref)
    err_u = _distance_sum_errors(np.asarray(x_u), np.asarray(lw_u), 80.0, np.linspace(380.0, 500.0, 9), d_min, d_max, dref)
    assert np.max(np.abs(err_u)) > 0.1, err_u


class _RecordingBackend:
    """Stub resident backend: records what execute_lease hands it."""

    def __init__(self):
        self.lease_meta = None
        self.points = []

    def prepare_lease(self, lease_meta):
        self.lease_meta = dict(lease_meta)

    def integrate_point(self, point_row, key, key_seed, n_max_samples):
        self.points.append(list(point_row))
        return {"status": "OK", "lnL": 0.0, "sigma": 0.1, "effsamp": 10.0, "ntotal": int(n_max_samples)}

    def on_cancel(self):
        pass


class _StubPool:
    def start_lease(self, rows, lease_overrides=None):
        self.rows = list(rows)

    def cancel_lease(self):
        pass


def test_execute_lease_gives_backends_the_controllers_rows_and_2d_sky_fails_closed():
    """Protects: (9) through the real resident.execute_lease path, each GPU backend's lease
    reader recovers the rows the controller wrote, and every point integrate_point receives
    is one of those row keys (so pilot and prefetch lookups hit); (8) under sky_proposal
    network-2d, a lease with no fitted or loaded 2D proposal fails closed in prepare_lease and
    in integrate_point instead of drawing an isotropic sky.
    Oracle: (9) the grid handed to controller.Run.lease_text; (8) RuntimeError, and no row."""
    from RIFT.ledger import resident

    with tempfile.TemporaryDirectory() as tmpdir:
        grid = _lease_grid(5, seed=3)
        lease_file = os.path.join(tmpdir, "lease-v01-n0000.dat")
        _controller_lease_file(lease_file, grid)
        keys_file = os.path.join(tmpdir, "lease-v01-n0000.json")
        with open(keys_file, "w", encoding="utf-8") as fh:
            json.dump({"version": 1, "seed": 7, "n_max_samples": 64, "keys": [[0, i] for i in range(len(grid))]}, fh)
        shard = os.path.join(tmpdir, "shard.jsonl")

        stub = _RecordingBackend()
        rows_written, preempted = resident.execute_lease(stub, lease_file, keys_file, shard)
        assert rows_written == len(grid) and not preempted
        assert np.array_equal(np.array(stub.points), grid)
        for cls in (JaxDistMarg2DSkyBackend, CupyNoLoop2DSkyBackend):
            rows, _hdr = cls._parse_lease_rows_and_header(stub.lease_meta)
            assert np.array_equal(np.array(rows), grid), f"{cls.__name__} read {rows}"
            assert {tuple(p[:8]) for p in stub.points} <= set(rows)

        # (8) network-2d requested, no proposal fittable (no network frame) or on disk.
        for cls in (JaxDistMarg2DSkyBackend, CupyNoLoop2DSkyBackend):
            be = cls()
            be._event_cfg = {"manual_logarithm_offset": 0.0}
            be._pool = _StubPool()
            be._cp = object()                      # CuPy backend checks it is initialized
            be._sky_proposal_mode = "network-2d"
            be._run_dir = tmpdir
            try:
                be.prepare_lease(dict(stub.lease_meta))
            except RuntimeError as exc:
                assert "fail-closed" in str(exc)
            else:
                raise AssertionError(f"{cls.__name__}.prepare_lease must fail closed without a 2D proposal")
            try:
                be.integrate_point(list(grid[0]), (1, 0, 0), 1, 64)
            except RuntimeError as exc:
                assert "fail-closed" in str(exc)
            else:
                raise AssertionError(f"{cls.__name__}.integrate_point must not integrate with an isotropic sky")


_JAX_DRAW_PROBE = r"""
import json, math, sys
import numpy as np
try:
    import jax
except ImportError:
    print(json.dumps({"skip": "jax is not installed"}))
    sys.exit(0)
jax.config.update("jax_enable_x64", True)
import jax.numpy as jnp
import RIFT.likelihood.jax_ile.coordinates as jcoords
from RIFT.ledger.backends._sky_proposal import Defensive2DNetworkSkyProposal, equatorial_to_network
from RIFT.ledger.backends.jax_distmarg import JaxDistMarg2DSkyBackend, draw_2d_sky_chunk
d = json.loads(sys.argv[1])
prop = Defensive2DNetworkSkyProposal.from_dict(d["prop"])
be = JaxDistMarg2DSkyBackend()
be._jnp, be._sky_prop = jnp, prop
be._R_net_jnp = jnp.asarray(prop.R, dtype=jnp.float64)
params = be._sky_gpu_tuple()
fn = jax.jit(lambda k, p: draw_2d_sky_chunk(jax, jnp, jcoords, k, d["n"], p, be._R_net_jnp, prop.gmst))
ra, dec, psi, incl, phi, lw = [np.asarray(x) for x in fn(jax.random.PRNGKey(d["seed"]), params)]
theta_n, phi_n = equatorial_to_network(ra, dec, prop.R, prop.gmst)
lw_np = -math.log(4.0 * math.pi) - prop.log_q(np.cos(theta_n), phi_n)
w = np.exp(lw)
print(json.dumps({"mean_pq": float(np.mean(w)), "se_pq": float(np.std(w) / math.sqrt(len(w))),
                  "max_abs_dlw": float(np.max(np.abs(lw - lw_np))), "finite": bool(np.all(np.isfinite(lw)))}))
"""


def test_jax_sky_draw_is_traceable_and_matches_numpy_density():
    """Protects: the JAX backend's 2D-sky integrator can be traced.  Its sky parameters are a
    jax.jit argument, so a Python float among them becomes a tracer, and the former in-kernel
    `math.log(max(w, 1e-300)) if w > 0.0` raised TracerBoolConversionError on the first
    integrated row.  Oracle: every leaf of _sky_gpu_tuple is an array, and its log mixture
    weights equal math.log of the weights.  The traced draw itself is checked under jax by
    test_jax_sky_draw_traced_matches_numpy_density."""
    prop = _ring_proposal()
    R = prop.R

    # (a) No jax needed: NumPy stands in for jax.numpy.
    be = JaxDistMarg2DSkyBackend()
    be._jnp, be._sky_prop, be._R_net_jnp = np, prop, np.asarray(R)
    params = be._sky_gpu_tuple()
    bad = [i for i, leaf in enumerate(params) if not isinstance(leaf, np.ndarray)]
    assert not bad, f"_sky_gpu_tuple leaves {bad} are not arrays: {[type(params[i]).__name__ for i in bad]}"
    assert [float(x) for x in params[3:6]] == [math.log(prop.w_prior), math.log(prop.w_ring), math.log(prop.w_gmm)]



def _ring_proposal():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(2026)
    ct = rng.uniform(-1.0, 1.0, 20000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 20000)
    return Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _hl_ring_target_logL(ct, ph), seed=17)


def test_jax_sky_draw_traced_matches_numpy_density():
    """Protects: the JAX backend's jit-compiled sky draw samples the density whose log it
    returns.  Oracle: in a fresh interpreter (JAX_PLATFORMS=cpu) draw_2d_sky_chunk compiles,
    E_q[p/q] = 1 within 4 standard errors over 100000 draws, and every log weight equals the
    NumPy proposal's -log(4 pi) - log_q at the same sky point (via equatorial_to_network) to
    1e-7.  Skips where jax is not installed."""
    if importlib.util.find_spec("jax") is None:
        _skip("jax is not installed")
    prop = _ring_proposal()
    code_root = str(Path(__file__).resolve().parents[2])
    env = dict(os.environ, JAX_PLATFORMS="cpu", JAX_ENABLE_X64="1",
               PYTHONPATH=os.pathsep.join([code_root] + ([os.environ["PYTHONPATH"]] if os.environ.get("PYTHONPATH") else [])))
    arg = json.dumps({"prop": prop.to_dict(), "n": 100000, "seed": 5})
    out = subprocess.run([sys.executable, "-c", _JAX_DRAW_PROBE, arg], env=env, capture_output=True, text=True, timeout=300)
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-4000:]
    res = json.loads(out.stdout.strip().splitlines()[-1])
    if "skip" in res:
        _skip(res["skip"])
    assert res["finite"]
    assert abs(res["mean_pq"] - 1.0) <= 4.0 * res["se_pq"], res
    assert res["max_abs_dlw"] <= 1e-7, res


class _NumpyAsCupyRng:
    """numpy.random.Generator with the dtype argument cupy's Generator takes."""

    def __init__(self, seed):
        self._g = np.random.default_rng(seed)

    def random(self, n, dtype=np.float64):
        return self._g.random(n, dtype=dtype)

    def uniform(self, lo, hi, n, dtype=np.float64):
        return self._g.uniform(lo, hi, n)

    def standard_normal(self, n, dtype=np.float64):
        return self._g.standard_normal(n, dtype=dtype)


def _cupy_sky_draw_stats(xp, rng, prop, n):
    """For draws of the CuPy backend's sky sampler run with array module xp: E_q[p/q], the
    largest z-score of E_q[f p/q] against E_p[f] over f = 1, sin phi_n, cos phi_n, cos theta_n,
    [phi_n < pi] (isotropic p: 1, 0, 0, 0, 1/2), and the largest difference from the NumPy
    density."""
    be = CupyNoLoop2DSkyBackend()
    be._cp, be._sky_prop, be._sky_cp_cache = xp, prop, None
    be._R_net_cp, be._gmst = xp.asarray(prop.R, dtype=xp.float64), prop.gmst
    ra, dec, _phi, _incl, _psi, lw = be._draw_2d_sky_tile_cp(n, rng)
    ra, dec, lw = (np.asarray(x.get() if hasattr(x, "get") else x) for x in (ra, dec, lw))
    theta_n, phi_n = equatorial_to_network(ra, dec, prop.R, prop.gmst)
    lw_np = -math.log(4.0 * math.pi) - prop.log_q(np.cos(theta_n), phi_n)
    w = np.exp(lw)
    z = []
    for f, target in ((1.0, 1.0), (np.sin(phi_n), 0.0), (np.cos(phi_n), 0.0), (np.cos(theta_n), 0.0),
                      ((phi_n < np.pi).astype(float), 0.5)):
        x = w * f
        z.append((float(np.mean(x)) - target) / (float(np.std(x)) / math.sqrt(len(x))))
    return {"mean_pq": float(np.mean(w)), "max_abs_z": float(np.max(np.abs(z))), "z": z,
            "max_abs_dlw": float(np.max(np.abs(lw - lw_np))), "finite": bool(np.all(np.isfinite(lw)))}


_CUPY_DRAW_PROBE = r"""
import json, sys
sys.path.insert(0, sys.argv[2])
import test_sky_proposal_and_backends as T          # imports no GPU stack
from RIFT.ledger.backends._sky_proposal import Defensive2DNetworkSkyProposal
try:
    import cupy as cp
    cp.cuda.runtime.getDeviceCount()
except Exception as exc:
    print(json.dumps({"skip": "no cupy GPU: %s" % type(exc).__name__}))
    sys.exit(0)
d = json.loads(sys.argv[1])
prop = Defensive2DNetworkSkyProposal.from_dict(d["prop"])
print(json.dumps(T._cupy_sky_draw_stats(cp, cp.random.default_rng(d["seed"]), prop, d["n"])))
"""


def test_cupy_sky_draw_matches_numpy_density():
    """Protects: the CuPy backend's 2D-sky sampler draws from the density whose log it returns,
    which every importance-sampled row divides by.  Oracle: for the isotropic prior p,
    E_q[f p/q] = E_p[f] within 4 standard errors over 200000 draws, for five functions f of the
    network-frame sky point; and every log weight equals the NumPy proposal's
    -log(4 pi) - log_q at the same sky point (via equatorial_to_network) to 1e-9.
    NumPy stands in for CuPy, so no GPU is needed; test_cupy_sky_draw_on_gpu_matches_numpy_density
    runs the same check on a GPU."""
    prop = _blob_ring_proposal()

    res = _cupy_sky_draw_stats(np, _NumpyAsCupyRng(7), prop, 200000)
    assert res["finite"]
    assert res["max_abs_z"] <= 4.0, res
    assert res["max_abs_dlw"] <= 1e-9, res


def _blob_ring_proposal():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(2027)
    ct = rng.uniform(-1.0, 1.0, 50000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 50000)
    # The toy blob and ring, turned so the blob is at phi = pi/2: a proposal with no symmetry in
    # phi, so a sampler that draws phi wrong for one component moves E_q[p/q].
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _toy_sphere_logL(ct, ph - 0.5 * np.pi), seed=19)
    assert prop.w_gmm > 0.0 and prop.w_ring > 0.0
    return prop


def test_cupy_sky_draw_on_gpu_matches_numpy_density():
    """Protects: on a GPU, the CuPy backend's sky sampler draws from the density whose log it
    returns.  Oracle: as test_cupy_sky_draw_matches_numpy_density, run by cupy in a fresh
    interpreter.  Skips where cupy or a GPU is missing."""
    if importlib.util.find_spec("cupy") is None:
        _skip("cupy is not installed")
    prop = _blob_ring_proposal()
    code_root = str(Path(__file__).resolve().parents[2])
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(
        [code_root] + ([os.environ["PYTHONPATH"]] if os.environ.get("PYTHONPATH") else [])))
    arg = json.dumps({"prop": prop.to_dict(), "n": 200000, "seed": 7})
    out = subprocess.run([sys.executable, "-c", _CUPY_DRAW_PROBE, arg, str(Path(__file__).resolve().parent)],
                         env=env, capture_output=True, text=True, timeout=300)
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-4000:]
    res = json.loads(out.stdout.strip().splitlines()[-1])
    if "skip" in res:
        _skip(res["skip"])
    assert res["finite"]
    assert res["max_abs_z"] <= 4.0, res
    assert res["max_abs_dlw"] <= 1e-9, res


class _NumpyAsCupy(types.SimpleNamespace):
    """NumPy with the names the CuPy backend's row loop takes from cupy."""

    def __init__(self):
        super().__init__(**{k: getattr(np, k) for k in dir(np) if not k.startswith("__")})
        self.random = types.SimpleNamespace(default_rng=_NumpyAsCupyRng)
        self.cuda = types.SimpleNamespace(Stream=types.SimpleNamespace(null=types.SimpleNamespace(synchronize=lambda: None)))


def _toy_row_backend(prop, shift, tile, target=None, min_draws=0):
    """The CuPy backend's 2D-sky row loop on NumPy, with the toy sphere likelihood turned by
    ``shift`` in phi_n standing in for the GPU kernel (evidence 1 over the isotropic prior)."""
    be = CupyNoLoop2DSkyBackend()
    be._cp, be._sky_prop, be._sky_cp_cache = _NumpyAsCupy(), prop, None
    be._R_net_cp, be._gmst = np.asarray(prop.R, dtype=np.float64), prop.gmst
    be._sky_proposal_mode, be._b_tile = "network-2d", tile
    be._target_sigma, be._target_min_draws = target, min_draws
    be._upload_packed_once = lambda _pk: None

    def eval_tile(_uploaded, ra, dec, *_rest):
        theta_n, phi_n = equatorial_to_network(ra, dec, prop.R, prop.gmst)
        return _toy_sphere_logL(np.cos(theta_n), phi_n - shift)

    be._eval_uploaded_tile = eval_tile
    return be


def test_target_sigma_row_is_the_fixed_row_cut_at_its_first_tile_within_target():
    """Protects: with a target sigma a row is the fixed-draw row cut at the first tile end, at or
    after target_min_draws, where sigma <= target and n_eff >= 10, and nothing else changes.
    Where the proposal fits, stopped rows read as the full-draw rows; where it misses the toy's
    narrow peak, stopped rows read no lower than fixed rows of target_min_draws draws (they read
    lower than full-draw rows: a row that has not drawn near the peak looks precise).
    Oracle: metamorphic (the same row stream at n_max = the draws made, bit for bit); paired
    differences of the same seeds, within 4 paired standard errors (one-sided for the floor)."""
    from RIFT.ledger.backends import cupy_noloop as cn

    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(2027)
    ct = rng.uniform(-1.0, 1.0, 50000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 50000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _toy_sphere_logL(ct, ph - 0.5 * np.pi), seed=19)
    tile, n_max, floor, target = _TS_TILE, _TS_NMAX, _TS_FLOOR, 0.1

    # Sigma and n_eff at every tile end of the full row, from one pass: a target no row meets
    # makes the loop evaluate the stop rule at each tile end.
    seen = []
    real_rule = cn.target_sigma_met

    def spy(sw, sw2, n, tgt):
        out = real_rule(sw, sw2, n, tgt)
        seen.append((n, out[1], out[2]))
        return out

    # shift pi/2: the proposal fits the likelihood.  shift 2.0: it misses the narrow peak, as far
    # off-peak rows' proposal does.
    for shift, n_rows in ((0.5 * np.pi, 16), (2.0, _TS_ROWS)):
        fixed = _toy_row_backend(prop, shift, tile)
        probe = _toy_row_backend(prop, shift, tile, target=-1.0, min_draws=0)
        tgt = _toy_row_backend(prop, shift, tile, target=target, min_draws=floor)
        diffs, below_floor, stopped = [], [], 0
        for seed in range(n_rows):
            row = tgt._integrate_2d_sky_tiled(None, seed, n_max)
            n = row[4]
            assert floor <= n <= n_max and n % tile == 0
            seen.clear()
            cn.target_sigma_met = spy
            try:
                full = probe._integrate_2d_sky_tiled(None, seed, n_max)
            finally:
                cn.target_sigma_met = real_rule
            ends = {m: (sg, ne) for m, sg, ne in seen if m < n_max}
            assert sorted(ends) == list(range(tile, n_max, tile)) and full[4] == n_max
            ref = full if n == n_max else fixed._integrate_2d_sky_tiled(None, seed, n)
            assert ref[4] == n and (row[0], row[1], row[2]) == (ref[0], ref[1], ref[2]), (shift, seed, row, ref)
            if n < n_max:
                stopped += 1
                assert row[1] <= target and row[2] >= cn.TARGET_MIN_NEFF and ends[n] == (row[1], row[2])
            for m in range(floor, n, tile):           # no earlier tile end met the target
                assert ends[m][0] > target or ends[m][1] < cn.TARGET_MIN_NEFF, (shift, seed, m, ends[m])
            diffs.append(row[0] - full[0])
            below_floor.append(row[0] - fixed._integrate_2d_sky_tiled(None, seed, floor)[0])
        assert stopped > 0, shift
        d, f = np.asarray(diffs), np.asarray(below_floor)
        se_d, se_f = (float(np.std(x)) / math.sqrt(len(x)) for x in (d, f))
        assert float(np.mean(f)) >= -4.0 * se_f - 1e-12, (shift, float(np.mean(f)), se_f, stopped)
        if shift == 0.5 * np.pi:
            assert abs(float(np.mean(d))) <= 4.0 * se_d + 1e-12, (shift, float(np.mean(d)), se_d, stopped)


_TS_TILE, _TS_NMAX, _TS_FLOOR, _TS_ROWS = 512, 8192, 2048, 150


def _write_shard(path, rows, torn=False):
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
        if torn:
            fh.write('{"v": 1, "s": 9, "i": 9, "status": "OK", "lnL": 99')


def test_target_depth_stops_rows_far_below_earlier_versions_at_the_floor():
    """Protects: with a target sigma and a depth D, a row whose ln L reads more than D below the
    largest ln L of the earlier versions' OK rows stops at the draw floor, and is then the fixed
    row of the floor's draws, bit for bit; a row of the first version, or one within D, is the
    row without the depth rule; the reference is in the row's ln L units (after the ILE offset)
    and recorded in the row; verify_target_refs fails a wrong reference.  Under
    target_unreferenced "floor" a first-version row is the fixed row of the first tile end at
    or past the floor, bit for bit, while rows with a reference keep the depth rule; verify
    fails a first-version row off the floor and a row that does not record its reference.
    Oracle: rows built by hand in the run's shards (a FAILED row and a torn line excluded);
    the same backend with the depth rule off; the fixed row at the floor."""
    from RIFT.ledger.backends._sky_proposal import floor_ntotal, target_reference, verify_target_refs

    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(2027)
    ct = rng.uniform(-1.0, 1.0, 50000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 50000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _toy_sphere_logL(ct, ph - 0.5 * np.pi), seed=19)
    tile, n_max, floor, offset = 512, 8192, 2048, 5.0

    with tempfile.TemporaryDirectory() as run_dir:
        os.makedirs(os.path.join(run_dir, "ledger"))
        _write_shard(os.path.join(run_dir, "ledger", "shard-v01-n0000.jsonl"),
                     [dict(v=1, s=0, i=0, status="OK", lnL=16.0), dict(v=1, s=0, i=1, status="OK", lnL=3.0),
                      dict(v=1, s=0, i=2, status="FAILED", lnL=30.0)], torn=True)
        _write_shard(os.path.join(run_dir, "ledger", "shard-v02-n0001.jsonl"),
                     [dict(v=2, s=0, i=0, status="OK", lnL=40.0)])
        assert target_reference(run_dir, 1) is None
        assert target_reference(run_dir, 2) == 16.0 and target_reference(run_dir, 3) == 40.0

        def backend(depth, min_draws=floor, unref_floor=False):
            be = _toy_row_backend(prop, 2.0, tile, target=0.1, min_draws=min_draws)
            be._target_depth, be._run_dir, be._target_unref_floor = depth, run_dir, unref_floor
            be._pool, be._event_cfg = object(), {"manual_logarithm_offset": offset}
            be._fetch_packed = lambda _row: ({}, 0.0)
            be._select_sky_version = lambda _v: None
            be._require_2d_sky = lambda _where: None
            return be

        deep, off = backend(20.0), backend(None)
        fixed = _toy_row_backend(prop, 2.0, tile)
        n_deep = 0
        for seed in range(12):
            # Version 2: reference 16.  The toy's rows read about -5.5 here, 21.5 below it.
            row = deep.integrate_point([0.0] * 8, (2, 0, seed), seed, n_max)
            ref = fixed._integrate_2d_sky_tiled(None, seed, floor)
            assert row["target_ref"] == 16.0
            if 16.0 - (ref[0] - offset) > 20.0:
                n_deep += 1
                assert row["ntotal"] == floor and row["lnL"] == ref[0] - offset and row["sigma"] == ref[1], (seed, row)
            # Version 1 has no reference: the row is the row without the depth rule.
            r1, r0 = deep.integrate_point([0.0] * 8, (1, 0, seed), seed, n_max), off.integrate_point([0.0] * 8, (1, 0, seed), seed, n_max)
            assert r1["target_ref"] is None and (r1["lnL"], r1["ntotal"]) == (r0["lnL"], r0["ntotal"])
            # Version 3: reference 40, but a depth of 50 keeps every row.
            wide = backend(50.0)
            r3, r0 = wide.integrate_point([0.0] * 8, (3, 0, seed), seed, n_max), off.integrate_point([0.0] * 8, (3, 0, seed), seed, n_max)
            assert r3["target_ref"] == 40.0 and (r3["lnL"], r3["ntotal"]) == (r0["lnL"], r0["ntotal"])
        assert n_deep >= 10, n_deep

        # target_unreferenced "floor", with a floor inside a tile: first-version rows end at the
        # tile end past it; rows with a reference are those of the plain depth rule.
        mid = floor - 200
        assert floor_ntotal(mid, tile) == floor and floor_ntotal(floor, tile) == floor
        unref, plain = backend(20.0, mid, True), backend(20.0, mid)
        for seed in range(6):
            r1, ref = unref.integrate_point([0.0] * 8, (1, 0, seed), seed, n_max), fixed._integrate_2d_sky_tiled(None, seed, floor)
            assert r1["target_ref"] is None and r1["ntotal"] == floor, (seed, r1)
            assert (r1["lnL"], r1["sigma"]) == (ref[0] - offset, ref[1]), seed
            r2, r0 = unref.integrate_point([0.0] * 8, (2, 0, seed), seed, n_max), plain.integrate_point([0.0] * 8, (2, 0, seed), seed, n_max)
            assert r2["target_ref"] == 16.0 and (r2["lnL"], r2["ntotal"]) == (r0["lnL"], r0["ntotal"])
            # A reference within the depth keeps the plain target (one tight enough to pass the floor).
            wide, nodepth = backend(50.0, mid, True), backend(None, mid)
            wide._target_sigma = nodepth._target_sigma = 0.01
            r3, r0 = wide.integrate_point([0.0] * 8, (3, 0, seed), seed, n_max), nodepth.integrate_point([0.0] * 8, (3, 0, seed), seed, n_max)
            assert r3["target_ref"] == 40.0 and (r3["lnL"], r3["ntotal"]) == (r0["lnL"], r0["ntotal"]) and r0["ntotal"] > floor
        # The cap still wins over the floor.
        assert unref.integrate_point([0.0] * 8, (1, 0, 0), 0, 1024)["ntotal"] == 1024

        rows = {(1, 0, 0): dict(status="OK", lnL=16.0), (1, 0, 1): dict(status="FAILED", lnL=None),
                (2, 0, 0): dict(status="OK", lnL=20.0, target_ref=16.0),
                (3, 0, 0): dict(status="OK", lnL=1.0, target_ref=20.0)}
        good = verify_target_refs(rows)
        assert good["ok"] and good["rows_named"] == 2
        bad = verify_target_refs({**rows, (3, 0, 0): dict(status="OK", lnL=1.0, target_ref=16.0)})
        assert not bad["ok"] and bad["versions_wrong"] == {"3": {"recorded": 16.0, "want": 20.0}}
        span = (mid, floor)
        frows = {**rows, (1, 0, 0): dict(status="OK", lnL=16.0, ntotal=floor),
                 (1, 0, 2): dict(status="OK", lnL=2.0, ntotal=mid + 1)}
        good = verify_target_refs(frows, span)
        assert good["ok"] and good["rows_unreferenced"] == 2 and good["versions_off_floor"] == {}, good
        off = verify_target_refs({**frows, (1, 0, 2): dict(status="OK", lnL=2.0, ntotal=n_max)}, span)
        assert not off["ok"] and off["versions_off_floor"] == {"1": n_max}
        assert verify_target_refs({**frows, (1, 0, 2): dict(status="OK", lnL=2.0, ntotal=mid - 1)}, span)["ok"] is False
        unnamed = verify_target_refs({**frows, (3, 0, 0): dict(status="OK", lnL=1.0)}, span)
        assert not unnamed["ok"] and unnamed["versions_wrong"] == {"3": {"recorded": None, "want": 20.0}}
        # Without the floor setting, a row that names no reference is not checked (tsig2's records).
        assert verify_target_refs({**frows, (3, 0, 0): dict(status="OK", lnL=1.0)})["ok"]


# ---------------------------------------------------------------------------
# Pilot stages, run settings, and the experimental JAX backend
# ---------------------------------------------------------------------------
# Toy integrand on the sphere: L = 4 pi (A vMF(mu, kappa) + B ring(cos_theta)), both densities
# normalized on the sphere, so the evidence over the isotropic prior is A + B = 1 exactly.
_TOY_KAPPA, _TOY_MU, _TOY_C0, _TOY_SC, _TOY_A, _TOY_B = 5000.0, np.array([0.6, 0.0, -0.8]), 0.45, 0.005, 0.6, 0.4


def _toy_sphere_logL(ct, ph):
    st = np.sqrt(np.clip(1.0 - ct * ct, 0.0, None))
    dot = _TOY_MU[0] * st * np.cos(ph) + _TOY_MU[1] * st * np.sin(ph) + _TOY_MU[2] * ct
    l_vmf = (math.log(_TOY_KAPPA / (2.0 * math.pi)) - math.log1p(-math.exp(-2.0 * _TOY_KAPPA))
             + _TOY_KAPPA * (dot - 1.0))
    l_ring = (-0.5 * ((ct - _TOY_C0) / _TOY_SC) ** 2 - math.log(_TOY_SC * math.sqrt(2.0 * math.pi))
              - math.log(2.0 * math.pi))
    return np.logaddexp(math.log(_TOY_A) + l_vmf, math.log(_TOY_B) + l_ring) + math.log(4.0 * math.pi)


def _toy_pilot(stages, seed, draws=4096):
    """run_pilot on two identical toy points, the toy likelihood standing in for the GPU."""
    items = [((0.0,), None), ((1.0,), None)]
    st = dict(PILOT_DEFAULTS, pilot_draws=draws, pilot_stages=stages)
    return run_pilot(items, lambda _pk, d: _toy_sphere_logL(d["ct"], d["ph"]), st, seed, np.eye(3), 0.0,
                     keep_draws=True)


def _z_of_mean(x, target):
    return (float(np.mean(x)) - target) / (float(np.std(x)) / math.sqrt(len(x)))


def test_stage2_pilot_weights_target_the_prior_times_likelihood():
    """Protects: the stage-2 weights are p/q times the integrand, so a stage-2 fit targets the
    same density as a stage-1 fit; the stage-2 proposal is a normalized density; and on a
    starved pilot (the GW150914 case: per-point pilot Kish n_eff of a few) stage 2 gives rows a
    higher Kish efficiency than stage 1.
    Oracle: analytic.  The toy integrand's evidence under the isotropic prior is exactly 1, so
    the mean stage-2 weight exp(log_w) (draws from q1) is 1 within 4 standard errors at every
    seed; E_q2[p/q] = 1 within 4 standard errors; over 24 seeds the paired gain in Kish
    efficiency of 20000-draw rows, eff(q2) - eff(q1), exceeds 4 standard errors of its mean
    (measured on this toy: mean 0.127, sd 0.091 over 24 seeds, so z ~ 6.9; per seed eff(q2) is
    0.31-0.35 and eff(q1) 0.01-0.34).  A mutant whose pilot_log_weights drops log(p/q) must
    fail the weight check (it gives mean weight ~4e2).  The pilot's stage 1 equals a 1-stage
    pilot with the same seed."""
    effs = []
    for seed in range(24):
        q2, diag2, kept = _toy_pilot(2, seed)
        q1, diag1, _ = _toy_pilot(1, seed)
        assert ({k: v for k, v in diag2["stages"][0].items() if k != "t_s"}
                == {k: v for k, v in diag1["stages"][0].items() if k != "t_s"})
        w2 = np.exp(np.concatenate([k["log_w"] for k in kept[1]]))
        z_w = _z_of_mean(w2, 1.0)
        assert abs(z_w) < 4.0, f"seed {seed}: stage-2 weights mean {np.mean(w2):.4f}, z {z_w:+.2f}"
        row_eff = []
        for q in (q1, q2):
            ct, ph, lpq = q.sample_network(20000, np.random.default_rng(1000 + seed))
            lw = _toy_sphere_logL(ct, ph) + lpq
            w = np.exp(lw - lw.max())
            row_eff.append(float(w.sum() ** 2 / (len(w) * np.sum(w * w))))
            if q is q2:
                z_pq = _z_of_mean(np.exp(lpq), 1.0)
                assert abs(z_pq) < 4.0, f"seed {seed}: E_q2[p/q] z {z_pq:+.2f}"
        effs.append(row_eff)
    d = np.array([e2 - e1 for e1, e2 in effs])
    z_gain = float(np.mean(d) / (np.std(d, ddof=1) / math.sqrt(len(d))))
    assert z_gain > 4.0, f"stage-2 Kish gain {np.mean(d):.3f} +- {np.std(d, ddof=1) / math.sqrt(len(d)):.3f} (z {z_gain:.2f})"

    # Mutant: the stage-2 weight without p/q (the integrand alone) must fail the same check.
    orig = _sky_proposal_mod.pilot_log_weights
    try:
        _sky_proposal_mod.pilot_log_weights = lambda lnL, log_pq: np.asarray(lnL, dtype=np.float64)
        _q, _d, kept_mut = _toy_pilot(2, 0)
    finally:
        _sky_proposal_mod.pilot_log_weights = orig
    w_mut = np.exp(np.concatenate([k["log_w"] for k in kept_mut[1]]))
    assert abs(_z_of_mean(w_mut, 1.0)) > 4.0, "the weight check cannot see a missing p/q factor"


def test_the_pilot_shows_a_sign_of_work_after_every_evaluation():
    """Protects: a slow pilot is not killed as a hung engine.  The supervisor kills an engine whose
    shard, in-flight file and log all stand still for `engine_idle` seconds; the pilot runs before
    the lease's first row, so its log must grow with each point's precompute and each likelihood
    evaluation, and the claim that other engines watch must be fed as often.
    Oracle: the count of points and evaluations; the supervisor's own reading, inproc.engine_signs, taken at the start of every
    evaluation, with stdout on the lease log as resident.py sets it.  Regression:
    run osp1, 2026-12-20, six leases killed after 3600 s inside the pilot."""
    from RIFT.ledger.inproc import engine_signs

    from RIFT.ledger.backends._sky_proposal import pilot_items_for_lease

    signs, fed = [], []
    with tempfile.TemporaryDirectory() as d:
        log, shard = os.path.join(d, "lease.log"), os.path.join(d, "shard.jsonl")
        keep = sys.stdout
        with open(log, "w") as fh:
            sys.stdout = fh
            try:
                rows = [(float(i),) for i in range(3)]
                look = lambda _row: signs.append(engine_signs(shard, log))
                for lease, plan in ((rows, rows), ([(9.0,)], rows), (rows, [])):         # the three sources of points
                    items = pilot_items_for_lease(lease, len(lease), plan, 8, look, look, lambda: False, lambda: fed.append(1))
                assert len(fed) == 9
                run_pilot(items, lambda _pk, dr: signs.append(engine_signs(shard, log)) or _toy_sphere_logL(dr["ct"], dr["ph"]),
                          dict(PILOT_DEFAULTS, pilot_draws=4096, pilot_stages=2), 3, np.eye(3), 0.0, progress=lambda: fed.append(2))
                signs.append(engine_signs(shard, log))
            finally:
                sys.stdout = keep
    assert len(signs) == 16 and len(set(signs)) == 16 and fed == [1] * 9 + [2] * 6, (signs, fed)


def test_pilot_points_drawn_ahead_are_each_points_own_draws():
    """Protects: the threads that make the pilot's draws ahead of its likelihood calls change no
    draw: evaluation j of a stage gets point j's draws, from that point's seed and, in stage 2, from
    the stage-1 fit, so the proposal does not depend on the number of cores.
    Oracle: draw_pilot_point called in turn for each stage and point, with the stage-1 fit of a
    one-stage pilot of the same seed."""
    from RIFT.ledger.backends._sky_proposal import draw_pilot_point, pilot_draw_seed

    items, got = [((float(i),), i) for i in range(6)], []
    st = dict(PILOT_DEFAULTS, pilot_draws=2048)
    fit = lambda stages, seen: run_pilot(
        items, lambda i, d: seen.append((i, d)) or _toy_sphere_logL(d["ct"], d["ph"]), dict(st, pilot_stages=stages),
        11, np.eye(3), 0.0)[0]
    fit(2, got)
    first = fit(1, [])
    assert [i for i, _ in got] == list(range(6)) * 2
    for j, (i, d) in enumerate(got):
        want = draw_pilot_point(first if j >= 6 else None, 2048, pilot_draw_seed(11, 1 + j // 6, i, items[i][0]))
        assert all(np.array_equal(d[n], want[n]) for n in want), j


def test_engines_of_a_host_fit_the_pilot_once_and_a_dead_or_stuck_owner_holds_nobody():
    """Protects: two engines that need the same sky proposal at once make one pilot, and the second
    uses the first's file; an engine never waits on an owner that is gone, that stands still, or
    that is on another host, so a claim left by a killed engine costs no more than its own pilot; it
    does wait on a slow owner that works.  A cancelled engine leaves no claim, an engine whose claim
    was taken over does not touch the new one, and an engine that claims just after the file was
    finished uses the file.
    Oracle: the number of pilots run by two threads that act as the two engines, each with its own
    backend on one run directory; and, for the ways an owner can fail, a claim file written by hand:
    a reaped child's pid, this live process under a clock that jumps, and another host's name."""
    import threading

    from RIFT.ledger.backends import cupy_noloop as cn
    from RIFT.ledger.backends._sky_proposal import PilotClaim

    prop, diag, _ = _toy_pilot(1, 5)
    with tempfile.TemporaryDirectory() as run_dir:
        lease = os.path.join(run_dir, "lease.dat")
        _controller_lease_file(lease, _lease_grid(3))
        pilots, names = [], {}
        gate = threading.Barrier(2)

        def engine(k, on_start=lambda be: None, refit="once"):
            be = CupyNoLoop2DSkyBackend()
            be._sky_refit = refit
            be._pool = types.SimpleNamespace(start_lease=lambda *a, **kw: on_start(be), cancel_lease=lambda: None)
            be._event_cfg, be._run_dir, be._R_net_cp = {}, run_dir, np.eye(3)

            def fit(_items, progress):
                pilots.append(k)
                time.sleep(0.5)
                progress()
                be._sky_prop = prop
                cn.write_json_if_absent(be._artifact_proposal_path(), proposal_artifact(prop, be.fit_settings(), diag))
                be._load_frozen_sky_proposal_if_present()

            be._pilot_items, be._fit_sky_proposal_from_pilot = (lambda *a: []), fit
            if k in (0, 1):
                gate.wait()
            be.prepare_lease({"lease": lease, "version": 1})
            names[k] = getattr(be._sky_prop, "source_sha16", None)
            return be

        threads = [threading.Thread(target=engine, args=(k,)) for k in (0, 1)]
        [t.start() for t in threads]
        [t.join(30) for t in threads]
        assert len(pilots) == 1 and len(set(names.values())) == 1 and set(names) == {0, 1}, (pilots, names)
        claims = lambda: glob_mod.glob(os.path.join(run_dir, "artifacts", ".*claim"))
        assert not claims()

        # The file finished between this engine's look and its claim: no second pilot.
        art = os.path.join(run_dir, "artifacts", "sky_proposal.json")
        take = PilotClaim.take
        text = open(art).read()
        os.remove(art)

        def take_late(self):
            with open(self.artifact, "w") as fh:
                fh.write(text)
            return take(self)

        try:
            PilotClaim.take = take_late
            engine(2)
            by_version = CupyNoLoop2DSkyBackend()
            by_version._sky_refit, by_version._sky_version = "version", 1
            text = json.dumps(proposal_artifact(prop, by_version.fit_settings(), diag))
            kept = engine(4, refit="version")
        finally:
            PilotClaim.take = take
        assert len(pilots) == 1 and names[2] == names[0] and not claims()
        # Cancelled before the pilot (resident.py's reader thread): no pilot and no claim left.
        os.remove(art)
        engine(3, on_start=lambda be: be.notify_cancel())
        assert len(pilots) == 1 and names[3] is None and not claims()

        # A proposal another engine made is kept for its version: the next lease needs no file.
        os.remove(kept._artifact_proposal_path())
        kept.prepare_lease({"lease": lease, "version": 1})
        assert len(pilots) == 1 and names[4] and kept._sky_prop.source_sha16 == names[4] and not claims()

        # A slow owner, 400 s of the waiter's clock an evaluation, is waited for until its file is there.
        slow, waiter = (PilotClaim(os.path.join(run_dir, "artifacts", "sky_proposal.v06.json")) for _ in range(2))
        assert slow.take() and not waiter.take()
        polls, waiter.POLL = [], 0.0

        def one_evaluation():
            polls.append(1)
            slow.progress()
            if len(polls) == 6:
                open(slow.artifact, "w").close()
            return False

        assert waiter.wait(one_evaluation, clock=lambda: 400.0 * len(polls)) is True and len(polls) == 6
        # Its claim taken over meanwhile, the first owner neither feeds nor removes the new one.
        with open(slow.path, "w") as fh:
            fh.write("elsewhere 1\n")
        slow.progress()
        slow.release()
        assert os.path.exists(slow.path) and open(slow.path).read() == "elsewhere 1\n"
        os.remove(slow.path)

        # A claim seen before its owner wrote its name, or half of it, is one that works.
        for text in ("", "some-ho"):
            half, polls = PilotClaim(os.path.join(run_dir, "artifacts", "sky_proposal.v08.json")), []
            with open(half.path, "w") as fh:
                fh.write(text)
            half.POLL = 0.0

            def owner_finishes():
                polls.append(1)
                if len(polls) == 4:
                    open(half.artifact, "w").close()
                return False

            assert half.wait(owner_finishes, clock=lambda: 0.0) is True and len(polls) == 4 and not half.mine, text
            os.remove(half.artifact)
            os.remove(half.path)

        gone = subprocess.Popen([sys.executable, "-c", ""])
        gone.wait()
        import socket
        for host, pid, step, mine in ((socket.gethostname(), gone.pid, 0.0, True),
                                      (socket.gethostname(), os.getpid(), 400.0, True), ("elsewhere", os.getpid(), 0.0, False)):
            claim = PilotClaim(os.path.join(run_dir, "artifacts", "sky_proposal.v07.json"))
            with open(claim.path, "w") as fh:
                fh.write("%s %d\n" % (host, pid))
            ticks = iter(range(10))
            claim.POLL = 0.0
            assert claim.wait(lambda: False, clock=lambda: step * next(ticks)) is False and claim.mine is mine, (host, pid)
            os.remove(claim.path)


def test_a_claim_that_cannot_be_written_neither_stops_the_pilot_nor_holds_the_others(monkeypatch):
    """Protects: the claim is a courtesy.  On a full or stale file system the engine that would make it
    fits all the same, a claim file it could not fill is removed, and a pilot under way survives a sign of
    work it cannot write, whose claim it still removes at its end.
    Oracle: OSError (quota, stale handle) raised where Python writes the file; the files left."""
    import builtins
    import errno

    from RIFT.ledger.backends._sky_proposal import PilotClaim

    real_open, real_fdopen = builtins.open, os.fdopen

    class Full:
        """A file whose buffered text fails when it is flushed, as over quota."""

        def __init__(self, fh):
            self.fh = fh

        def __enter__(self):
            return self

        def write(self, _text):
            pass

        def __exit__(self, *_):
            self.fh.close()
            raise OSError(errno.EDQUOT, "Disk quota exceeded")

    def stale(*_a, **_k):
        raise OSError(errno.ESTALE, "Stale file handle")

    with tempfile.TemporaryDirectory() as d:
        claim, other = (PilotClaim(os.path.join(d, "artifacts", "sky_proposal.json")) for _ in range(2))
        with monkeypatch.context() as m:
            m.setattr(os, "fdopen", lambda *a, **k: Full(real_fdopen(*a, **k)))
            assert claim.take() is True and not claim.mine and not os.path.exists(claim.path)
        with monkeypatch.context() as m:
            m.setattr(os, "open", stale)
            assert claim.take() is True and not claim.mine and not os.path.exists(claim.path)

        assert claim.take() is True and claim.mine
        before = real_open(claim.path).read()
        for fails in (lambda f, mode="r", *a, **k: Full(real_open(f, mode)) if "a" in mode else real_open(f, mode, *a, **k), stale):
            with monkeypatch.context() as m:
                m.setattr(builtins, "open", fails)
                claim.progress()
        assert real_open(claim.path).read() == before and other.take() is False
        claim.progress()
        assert len(real_open(claim.path).read()) == len(before) + 1
        claim.release()
        assert not os.path.exists(claim.path)


def test_pilot_settings_defaults_validation_and_recorded_diagnostics():
    """Protects: the pilot settings a run records are validated and their defaults are the
    measured ones; a record holding a setting name the earlier tree read fails closed instead of
    being ignored; the artifact records the pilot diagnostics per stage.
    Oracle: the GW150914 measurements (262144 draws per point, two stages); ValueError on bad
    values; the diagnostics' fields against the toy pilot's draws (resample size min(25000,
    finite draws))."""
    assert pilot_settings({}) == {"pilot_draws": 262144, "pilot_points": 8, "pilot_stages": 2,
                                  "pilot_resample": 25000, "sky_components": 8}
    for bad in ({"pilot_stages": 3}, {"pilot_draws": 512}, {"pilot_draws": 1.5e4 + 0.5}, {"sky_components": 0},
                {"pilot_samples": 65536}, {"pilot_count": 4}, {"pilot_points": True}):
        try:
            pilot_settings(bad)
        except ValueError as exc:
            assert "fail-closed" in str(exc)
        else:
            raise AssertionError(f"pilot_settings accepted {bad}")
    prop, diag, _ = _toy_pilot(2, 3)
    assert diag["draws_per_point"] == 4096 and diag["points"] == 2 and [s["stage"] for s in diag["stages"]] == [1, 2]
    for s in diag["stages"]:
        assert len(s["kish_neff_per_point"]) == 2 and s["resample_size"] == min(25000, s["n_finite"])
        assert 1 <= s["distinct_resampled_draws"] <= s["resample_size"]
        assert len(s["component_distinct_draws"]) == PILOT_DEFAULTS["sky_components"]
        assert s["components_on_one_draw"] == sum(c <= 1 for c in s["component_distinct_draws"])
    art = json.loads(json.dumps(proposal_artifact(prop, {"pilot_stages": 2}, diag)))
    assert art["pilot"]["stages"][1]["kish_neff_per_point"] == diag["stages"][1]["kish_neff_per_point"]


def test_jax_backend_refuses_biased_cubic_and_records_xla_autotune():
    """Protects: the biased cubic setting cannot start: --interpolate-time cubic at pregrid
    factor 1 (0.35 nat low in this backend) is refused before any CPU pool or GPU work, naming
    the alternatives; cubic at pregrid factor 4 and sinc still start.  The XLA autotune level is
    the run's: added to XLA_FLAGS when absent, kept when it matches, fail closed when the
    environment sets another level than the run records.
    Oracle: the refusal (ValueError naming sinc and --q-time-pregrid-factor 4, no pool); the
    XLA_FLAGS strings."""
    for args in (["--event-time", "1126259462.4", "--interpolate-time", "cubic"],
                 ["--event-time", "1126259462.4", "--interpolate-time", "cubic", "--q-time-pregrid-factor", "1"]):
        try:
            validate_jax_event_config(parse_ile_event_config(args))
        except ValueError as exc:
            assert "sinc" in str(exc) and "--q-time-pregrid-factor 4" in str(exc), str(exc)
        else:
            raise AssertionError(f"cubic at pregrid factor 1 was accepted: {args}")
        be = JaxDistMarg2DSkyBackend()
        try:
            be.initialize(args, {})
        except ValueError:
            pass
        else:
            raise AssertionError("initialize must refuse cubic at pregrid factor 1")
        assert be._pool is None, "refused before the CPU pool starts"
    for ok in (["--event-time", "1.0", "--interpolate-time", "cubic", "--q-time-pregrid-factor", "4"],
               ["--event-time", "1.0", "--interpolate-time", "sinc"], ["--event-time", "1.0"]):
        validate_jax_event_config(parse_ile_event_config(ok))

    env = {}
    rec = apply_xla_autotune({}, environ=env)
    assert env["XLA_FLAGS"] == "--xla_gpu_autotune_level=0" and rec["xla_gpu_autotune_level"] == 0
    env = {"XLA_FLAGS": "--xla_dump_to=/tmp/x"}
    assert apply_xla_autotune({"xla_gpu_autotune_level": 2}, environ=env)["xla_gpu_autotune_level"] == 2
    assert env["XLA_FLAGS"] == "--xla_dump_to=/tmp/x --xla_gpu_autotune_level=2"
    env = {"XLA_FLAGS": "--xla_gpu_autotune_level=4"}
    assert apply_xla_autotune({}, environ=env) == {"xla_gpu_autotune_level": 4, "source": "XLA_FLAGS",
                                                   "XLA_FLAGS": "--xla_gpu_autotune_level=4"}
    try:
        apply_xla_autotune({"xla_gpu_autotune_level": 0}, environ=env)
    except RuntimeError as exc:
        assert "fail-closed" in str(exc)
    else:
        raise AssertionError("an XLA_FLAGS level other than the run's must fail closed")
    assert JaxDistMarg2DSkyBackend.experimental is True


# ---------------------------------------------------------------------------
# Extrinsic draws of frozen-round rows (RIFT/ledger/extrinsic.py)
# ---------------------------------------------------------------------------
def _weighted_mean_and_se(w, g):
    """Self-normalized mean of per-row values g under row weights w, and its delta-method SE."""
    est = float(np.sum(w * g) / np.sum(w))
    return est, float(math.sqrt(np.sum(w * w * (g - est) ** 2)) / np.sum(w))


def test_extrinsic_draws_weighted_by_their_rows_are_the_posterior_and_change_no_row():
    """Protects: the K sky and orientation draws a CuPy row keeps (a weighted reservoir over its
    tiles, extrinsic.reservoir_step) are draws from that row's own importance weights, so that the
    pairs (row, draw), each row weighted by its estimate Lhat, are the extrinsic posterior; the
    draws come from a stream of their own and leave the row bit for bit as it is without them; and
    each kept draw's columns belong to one draw.
    Oracle: analytic.  The toy sphere likelihood (evidence 1) is 0.6 of a von Mises-Fisher peak of
    concentration 5000 at cos theta_n = -0.8, phi_n = shift and 0.4 of a ring at cos theta_n = 0.45,
    so E[1(cos theta_n > -0.2)] = 0.4, E[cos theta_n] = 0.6 (-0.8)(1 - 1/5000) + 0.4 (0.45),
    E[cos(phi_n - shift) 1(cos theta_n < -0.2)] = 0.6 (1 - O(1e-4)), E[sin phi_n 1(ring)] = 0, and
    the orientation posterior is the prior.  Each within 4 standard errors of the Lhat-weighted
    mean over 1200 rows.  The shift puts the peak off the fitted proposal, where an unweighted
    reservoir reads 0.46 for the first and a draw taken from the proposal reads 0.35.
    Also, exactly: over 20000 reservoirs of 3 slots on 4 tiles of 8 fixed weights spanning 1e-3
    to 50, each slot's draw frequency matches w_i / sum w (chi-squared, p > 1e-4)."""
    from scipy.stats import chisquare
    from RIFT.ledger.backends import cupy_noloop as cn
    from RIFT.ledger.extrinsic import reservoir_step

    wts = np.random.default_rng(3).uniform(0.0, 1.0, (4, 8)) * np.array([[50.0], [1.0], [1e-3], [5.0]])
    counts = np.zeros(32)
    rr = np.random.default_rng(11)
    for _ in range(20000):
        slot, s_old = np.full(3, -1), 0.0
        for t in range(4):
            take, idx = reservoir_step(rr, 3, s_old, wts[t])
            if idx is not None:
                slot[take] = 8 * t + idx
            s_old += float(np.sum(wts[t]))
        np.add.at(counts, slot, 1.0)
    expect = wts.ravel() / wts.sum() * counts.sum()
    big = expect > 5.0
    assert chisquare(np.append(counts[big], counts[~big].sum()),
                     np.append(expect[big], expect[~big].sum())).pvalue > 1e-4

    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(2027)
    ct = rng.uniform(-1.0, 1.0, 50000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 50000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _toy_sphere_logL(ct, ph - 0.5 * np.pi), seed=19)
    shift, k, n_rows, n_max = 2.0, 2, 1200, 4096
    plain = _toy_row_backend(prop, shift, 512)
    be = _toy_row_backend(prop, shift, 512)
    be._extr_k = k
    lnz, g = [], {n: [] for n in ("ring", "ct", "peak", "sin_ring", "cos_incl", "psi", "phi")}
    for seed in range(n_rows):
        be._extr_slots = None
        be._extr_rng = np.random.default_rng([seed, cn._EXTR_STREAM])
        row = be._integrate_2d_sky_tiled(None, seed, n_max)
        if seed < 40:
            ref = plain._integrate_2d_sky_tiled(None, seed, n_max)        # [3] is wall time
            assert row[:3] + row[4:] == ref[:3] + ref[4:], (seed, row, ref)
        sl = be._extr_slots
        th, pn = equatorial_to_network(sl["ra"], sl["dec"], prop.R, prop.gmst)
        c = np.cos(th)
        assert np.allclose(sl["lnL_marg"], _toy_sphere_logL(c, pn - shift), rtol=0, atol=1e-9)
        lnz.append(row[0])
        ring = c > -0.2
        for name, val in (("ring", ring), ("ct", c), ("peak", np.cos(pn - shift) * ~ring), ("sin_ring", np.sin(pn) * ring),
                          ("cos_incl", np.cos(sl["incl"])), ("psi", sl["psi"]), ("phi", sl["phiorb"])):
            g[name].append(float(np.mean(val)))
    lnz = np.asarray(lnz)
    w = np.exp(lnz - lnz.max())
    truth = dict(ring=0.4, ct=0.6 * -0.8 * (1.0 - 1.0 / _TOY_KAPPA) + 0.4 * _TOY_C0, peak=0.6, sin_ring=0.0,
                 cos_incl=0.0, psi=0.5 * np.pi, phi=np.pi)
    for name, want in truth.items():
        est, se = _weighted_mean_and_se(w, np.asarray(g[name]))
        assert abs(est - want) <= 4.0 * se + (2e-4 if name == "peak" else 0.0), (name, est, want, se)


def _extr_backend(lut_path, d_min, d_max, k, seed):
    """A CuPy backend on NumPy for _extrinsic_draws: distance table, prior and k kept sky draws."""
    from RIFT.ledger.backends import cupy_noloop as cn
    from RIFT.ledger.extrinsic import distance_log_density

    cfg = {"distance_marginalization": True, "distance_marginalization_lookup_table": lut_path,
           "d_min": d_min, "d_max": d_max}
    be = CupyNoLoop2DSkyBackend()
    be._cp, be._event_cfg = _NumpyAsCupy(), cfg
    be._fl = types.SimpleNamespace(distMpcRef=1000.0)
    be._distmarg_fn = _build_distmarg_cupy(validate_cupy_event_config(cfg), cfg, 1000.0, np)
    be._ln_dprior = distance_log_density("Euclidean", d_min, d_max)
    be._extr_k = k
    be._extr_rng = np.random.default_rng([seed, cn._EXTR_STREAM])
    be._extr_slots = {n: np.full(k, 0.5) for n in be._EXTR_NAMES}
    return be


def test_extrinsic_time_and_distance_draws_follow_their_conditional_posterior():
    """Protects: the time and distance of a kept draw, which the row integrates out, are drawn from
    their conditional posterior: t from the distance-marginalized ln L(t) on the row's time grid,
    and D from prior(D) exp(kappa(t) x - rho x^2 / 2), x = d_ref / D, at that t; and the distance
    density integrates to the lookup table's value (the guard against a table of another prior).
    Oracle: quadrature.  (a) draw_distance against the CDF of the same density on a linear grid of
    2e6 cells, Kolmogorov-Smirnov p > 1e-3 for 3000 draws at five (kappa, rho), and its ln integral
    within 1e-4 nat of the grid's; within 0.012 nat of the synthetic lookup table where the table
    resolves the peak.  (b) _extrinsic_draws with kappa(t) a 4 ms Gaussian bump: KS p > 1e-3 for
    2000 draws of t against p(t) ∝ exp(lnI(kappa(t), rho)) and of D against the mixture over t of
    p(D | t), both on fine grids, with lnL_draw = kappa(t) x - rho x^2 / 2 at the drawn (t, D).
    (c) the same with kappa(t) a 250 Hz carrier under a 4 ms envelope on a 1/1024 s grid, SNR 40:
    the time peak (about 30 microseconds) lies between knots 1 ms apart, as in production.  The
    spline time draw this replaced fails (c): its draws sit near the knots."""
    from scipy.stats import kstest
    from RIFT.ledger.extrinsic import distance_log_density, draw_distance

    d_min, d_max, dref = 10.0, 1500.0, 1000.0
    lnp = distance_log_density("Euclidean", d_min, d_max)
    dg = np.linspace(d_min, d_max, 2_000_001)
    xg = dref / dg

    def grid_cdf(kap, rho):
        lp = lnp(dg) + kap * xg - 0.5 * rho * xg * xg
        f = np.exp(lp - lp.max())
        c = np.concatenate([[0.0], np.cumsum(0.5 * (f[1:] + f[:-1]) * np.diff(dg))])
        return c / c[-1], lp.max() + math.log(c[-1])

    tmpdir = tempfile.mkdtemp(prefix="extr_")
    try:
        lut_path = os.path.join(tmpdir, "lut.npz")
        _build_synthetic_distmarg_lut(lut_path, dmin=d_min, dmax=d_max)
        be = _extr_backend(lut_path, d_min, d_max, 1, 0)
        for x0, snr, table_ok in ((2.0, 20.0, True), (5.0, 40.0, False), (1.0, 3.0, True), (-1.0, 5.0, True),
                                  (30.0, 60.0, False)):
            rho = snr * snr / max(x0 * x0, 1.0)
            kap = rho * x0
            d, lni = draw_distance(np.full(3000, kap), np.full(3000, rho), d_min, d_max, dref, lnp,
                                   np.random.default_rng(int(snr)))
            cdf, lni_ref = grid_cdf(kap, rho)
            assert kstest(d, lambda v: np.interp(v, dg, cdf)).pvalue > 1e-3, (x0, snr)
            assert abs(lni[0] - lni_ref) < 1e-4, (x0, snr, lni[0], lni_ref)
            if table_ok:      # the synthetic table's quadrature misses peaks far inside x = 3
                assert abs(lni[0] - float(be._distmarg_np(np.array([kap]), np.array([rho]))[0])) < 0.012, (x0, snr)

        n, t0, s_t, kap0, rho = 2000, 0.0123, 4.0e-3, 2.0 * 16.0, 16.0
        tv = np.arange(-0.1, 0.1 + 0.5 / 2048, 1.0 / 2048)
        kappa_t = kap0 * np.exp(-0.5 * ((tv - t0) / s_t) ** 2)
        be = _extr_backend(lut_path, d_min, d_max, n, 7)
        be._lnLt_terms = lambda _up, sl: (tv, np.tile(kappa_t, (len(sl["ra"]), 1)), np.full(len(sl["ra"]), rho))
        out = be._extrinsic_draws(None)
        t_d, d_d = np.asarray(out["tgeo"]), np.asarray(out["dist"])
        tf = np.linspace(tv[0], tv[-1], 200001)
        kf = kap0 * np.exp(-0.5 * ((tf - t0) / s_t) ** 2)
        lt = np.asarray(be._distmarg_np(kf, np.full(len(tf), rho)))
        pt = np.exp(lt - lt.max())
        ct = np.concatenate([[0.0], np.cumsum(0.5 * (pt[1:] + pt[:-1]) * np.diff(tf))])
        assert kstest(t_d, lambda v: np.interp(v, tf, ct / ct[-1])).pvalue > 1e-3
        tc = np.linspace(t0 - 8 * s_t, t0 + 8 * s_t, 401)          # D marginal: mixture over t
        wt = np.interp(tc, tf, pt)
        mix = sum(wj * grid_cdf(kap0 * math.exp(-0.5 * ((tj - t0) / s_t) ** 2), rho)[0] for tj, wj in zip(tc, wt))
        assert kstest(d_d, lambda v: np.interp(v, dg, mix / mix[-1])).pvalue > 1e-3
        kd = kap0 * np.exp(-0.5 * ((t_d - t0) / s_t) ** 2)
        assert np.allclose(out["lnL_draw"], kd * dref / d_d - 0.5 * rho * (dref / d_d) ** 2, atol=1e-6)
        assert out["dist_check"] < 0.012, out["dist_check"]

        # (c) a production-like peak, far narrower than the grid spacing
        tv = np.arange(-0.1, 0.1 + 0.5 / 1024, 1.0 / 1024)
        n, t0, s_t, f_c, rho = 2000, tv[0] + 115.45 / 1024, 4.0e-3, 250.0, 1600.0     # peak 0.45 of a cell past a knot
        kfun = lambda t: rho * np.exp(-0.5 * ((t - t0) / s_t) ** 2) * np.cos(2 * np.pi * f_c * (t - t0))
        be = _extr_backend(lut_path, d_min, d_max, n, 11)
        be._lnLt_terms = lambda _up, sl: (tv, np.tile(kfun(tv), (len(sl["ra"]), 1)), np.full(len(sl["ra"]), rho))
        out = be._extrinsic_draws(None)
        t_d, d_d = np.asarray(out["tgeo"]), np.asarray(out["dist"])
        tf = np.linspace(t0 - 0.004, t0 + 0.004, 400001)
        lt = np.asarray(be._distmarg_np(kfun(tf), np.full(len(tf), rho)))
        pt = np.exp(lt - lt.max())
        ct = np.concatenate([[0.0], np.cumsum(0.5 * (pt[1:] + pt[:-1]) * np.diff(tf))])
        assert kstest(t_d, lambda v: np.interp(v, tf, ct / ct[-1])).pvalue > 1e-3
        assert abs(np.median(np.mod((t_d - tv[0]) * 1024, 1.0)) - 0.45) < 0.02     # between the knots, not on them
        kd = kfun(t_d)
        assert np.allclose(out["lnL_draw"], kd * dref / d_d - 0.5 * rho * (dref / d_d) ** 2, atol=1e-4)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def _mixed_draw_terms(k, tv, seed=4):
    """(kappa(t), rho) of k draws that need different grids: SNR parameter rho from 1 to 4000,
    carriers to 900 Hz of the 1024 Hz Nyquist limit, envelopes of 1 to 10 ms and time peaks anywhere in the window.  The first 16 have SNR 60 and
    a carrier of period 2.375 samples under a wide envelope: where one peak lies midway between nodes a
    quarter sample apart, and so reads 190 nats low on them, its equal neighbours lie on nodes."""
    rng = np.random.default_rng(seed)
    rho = 10.0 ** rng.uniform(0.0, 3.6, k)
    t0, s_t = rng.uniform(-0.09, 0.09, (k, 1)), 10.0 ** rng.uniform(-3.0, -2.0, (k, 1))
    x0, f_c = rng.uniform(-0.5, 6.0, k), rng.uniform(0.0, 900.0, (k, 1))
    rho[:16], x0[:16], f_c[:16], s_t[:16] = 3600.0, 1.0, 2048.0 / 2.375, 0.1
    t0[:16, 0] = (np.arange(16) / 16.0 + 3.0) / 2048
    return (rho * x0)[:, None] * np.exp(-0.5 * ((tv - t0) / s_t) ** 2) * np.cos(2.0 * np.pi * f_c * (tv - t0)), rho


def test_time_draws_share_table_calls_and_keep_the_bits_they_have_alone():
    """Protects: extrinsic.draw_time asks for the distance table once for all open draws of a round, not
    once or more for each (every call waits for the GPU), and that sharing gives no draw another's grid,
    self term or uniforms.
    Oracle: reference.  Each draw made alone from its own pair of uniforms: equal to the last bit, for 48
    draws of _mixed_draw_terms, whose grids differ in length, also with a bound on the nodes per call that
    splits them.  Unsplit, all 48 take as many calls as the one that needs the most alone."""
    from RIFT.ledger import extrinsic

    tv, k = np.arange(-0.1, 0.1 + 0.5 / 2048, 1.0 / 2048), 48
    kappa, rho = _mixed_draw_terms(k, tv)
    tmpdir, bound = tempfile.mkdtemp(prefix="extrt_"), extrinsic.TIME_NODES_PER_CALL
    try:
        lut_path = os.path.join(tmpdir, "lut.npz")
        _build_synthetic_distmarg_lut(lut_path, dmin=10.0, dmax=1500.0)
        be, sizes = _extr_backend(lut_path, 10.0, 1500.0, k, 0), []
        table = lambda ka, rh: sizes.append(np.size(ka)) or be._distmarg_np(ka, rh)
        u = np.random.default_rng(3).random((k, 2))
        alone, calls = [], []
        for j in range(k):
            sizes.clear()
            alone.append(extrinsic.draw_time(tv, kappa[j:j + 1], rho[j:j + 1], table,
                                             types.SimpleNamespace(random=lambda _shape: u[j:j + 1])))
            calls.append(len(sizes))
        for nodes in (2 ** 40, bound, 20000):
            extrinsic.TIME_NODES_PER_CALL = nodes
            sizes.clear()
            rng = np.random.default_rng(3)
            t, at = extrinsic.draw_time(tv, kappa, rho, table, rng)
            assert np.array_equal(t, [a[0][0] for a in alone]) and np.array_equal(at, [a[1][0] for a in alone]), nodes
            assert len(sizes) == max(calls) if nodes == 2 ** 40 else len(sizes) > max(calls), (nodes, sizes, calls)
    finally:
        extrinsic.TIME_NODES_PER_CALL = bound
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_batched_extrinsic_draws_are_the_one_at_a_time_draws():
    """Protects: extrinsic_method "batched" changes how a kept draw's time and distance are computed,
    not what they are, and a row's draws do not depend on the rows drawn beside it.  From the same
    uniforms the times agree with the default's to round-off (in a cell where the density is nearly
    flat its inverse CDF is ill-conditioned, and 0.002 of a sample is allowed), a distance within 0.02 of the width of
    its conditional density (its grid is coarser), and the density's ln integral within 1e-4 nat;
    alone or beside 11 others a row reads the same, to the last bit of a time.  No draw evaluates more than
    2 f cells one by one at f nodes per sample: at low SNR every cell of the window is in reach, and that took
    0.2 s a row in GW200202, against 0.004 s in GW200105.
    Oracle: reference.  The default code, itself checked against quadrature in the test above, on 12
    rows of 8 draws (_mixed_draw_terms) that mix upsampling factors from 1 to over 64 (asserted)."""
    from RIFT.ledger import extrinsic_batch
    from RIFT.ledger.extrinsic import draw_distance

    d_min, d_max, k, n_rows = 10.0, 1500.0, 8, 12
    tv = np.arange(-0.1, 0.1 + 0.5 / 2048, 1.0 / 2048)
    kappa, rho = _mixed_draw_terms(k * n_rows, tv)
    seen, exact = set(), 0
    groups, cells, by_cell = extrinsic_batch._groups, extrinsic_batch._Series.cells, []
    tmpdir = tempfile.mkdtemp(prefix="extrb_")
    try:
        extrinsic_batch._groups = lambda sizes: seen.update(int(v) for v in sizes) or groups(sizes)
        extrinsic_batch._Series.cells = lambda self, row, *a: by_cell.append(np.bincount(row).max() / a[-1]) or cells(self, row, *a)
        lut_path = os.path.join(tmpdir, "lut.npz")
        _build_synthetic_distmarg_lut(lut_path, dmin=d_min, dmax=d_max)
        be = _extr_backend(lut_path, d_min, d_max, k, 0)
        be._extr_lut, be._tvals_cp = validate_cupy_event_config(be._event_cfg), tv
        slots = [{n: np.full(k, r + 0.5) for n in be._EXTR_NAMES} for r in range(n_rows)]
        gens = lambda: [np.random.default_rng([r, 5]) for r in range(n_rows)]
        rngs = gens()
        got = be._extrinsic_draws_rows(slots, rngs, kappa, rho)
        for r, rng in enumerate(gens()):
            s = slice(r * k, (r + 1) * k)
            be._extr_slots, be._extr_rng, be._extr_batched = slots[r], rng, False
            be._lnLt_terms = lambda _up, _sl: (tv, kappa[s], rho[s])
            ref = be._extrinsic_draws(None)
            assert rng.random() == rngs[r].random()                    # both used the same uniforms
            be._extr_rng, be._extr_batched = gens()[r], True
            alone = be._extrinsic_draws(None)
            assert set(got[r]) == set(ref) and got[r]["ra"] == ref["ra"] == [r + 0.5] * k
            for name in set(alone) - {"t_s"}:                          # a time may differ in its last bit
                assert np.allclose(alone[name], got[r][name], rtol=1e-12, atol=1e-16), name
            moved = np.abs(np.array(got[r]["tgeo"]) - ref["tgeo"])
            assert np.all(moved < 2e-3 / 2048)
            exact += int(np.sum(moved < 1e-13))
            kt = np.array([np.interp(t, tv, kap) for t, kap in zip(ref["tgeo"], kappa[s])])
            width = 1.0 / np.maximum(np.abs(kt) / np.sqrt(rho[s]), 1.0)
            assert np.all(np.abs(np.log(np.array(got[r]["dist"]) / np.array(ref["dist"]))) < 0.02 * width)
            _d, lni = draw_distance(kt, rho[s], d_min, d_max, 1000.0, be._ln_dprior, np.random.default_rng(0))
            _d, lni_b = extrinsic_batch.draw_distance(kt, rho[s], d_min, d_max, 1000.0, be._ln_dprior, np.full((k, 2), 0.5))
            assert np.allclose(lni_b, lni, rtol=0, atol=1e-4)
    finally:
        extrinsic_batch._groups, extrinsic_batch._Series.cells = groups, cells
        shutil.rmtree(tmpdir, ignore_errors=True)
    assert len(seen & {1, 2, 4, 8, 16, 32, 64, 128, 256}) >= 5, seen
    assert exact >= 0.95 * k * n_rows, exact
    assert 0 < max(by_cell) <= 2, max(by_cell)


def test_a_row_keeps_the_time_series_of_its_own_kept_draws():
    """Protects: with extrinsic_method "batched" the kappa(t) and rho that a row keeps beside its
    kept draws, taken from the tiles of the row's integral, are those draws' own, and the row and its
    kept draws are bit for bit those of a row that keeps none.
    Oracle: analytic.  The toy kernel's terms are functions of the sky point, kappa(t) = ra + t dec
    and rho = 1 + dec^2, so each kept slot's series follows from its own ra and dec; 8 tiles a row,
    40 rows, so slots are overwritten by later tiles."""
    from RIFT.ledger.backends import cupy_noloop as cn

    prop, _diag, _ = _toy_pilot(1, 3)
    tv, k = np.linspace(-0.1, 0.1, 7), 4
    rows = {}
    for batched in (False, True):
        be = _toy_row_backend(prop, 0.3, 256)
        toy = be._eval_uploaded_tile

        def eval_tile(_up, ra, dec, *rest):
            kap = ra[:, None] + tv * dec[:, None]
            be._distmarg_fn(kap, np.broadcast_to((1.0 + dec * dec)[:, None], kap.shape))
            return toy(_up, ra, dec, *rest)

        be._eval_uploaded_tile, be._distmarg_fn, be._extr_k = eval_tile, lambda kap, rho: kap, k
        table = be._distmarg_fn
        for seed in range(40):
            be._extr_slots, be._extr_rng = None, np.random.default_rng([seed, cn._EXTR_STREAM])
            if batched:
                with be._tile_terms_kept():
                    row = be._integrate_2d_sky_tiled(None, seed, 2048)
                assert be._distmarg_fn is table and be._tile_terms is None
                sl = be._extr_slots
                assert np.array_equal(sl["kappa"], sl["ra"][:, None] + tv * sl["dec"][:, None])
                assert np.array_equal(sl["rho"], 1.0 + sl["dec"] ** 2)
            else:
                row = be._integrate_2d_sky_tiled(None, seed, 2048)
            rows[batched, seed] = (row[:3] + row[4:], {n: list(be._extr_slots[n]) for n in be._EXTR_NAMES})
    for seed in range(40):
        assert rows[True, seed] == rows[False, seed]


# ---------------------------------------------------------------------------
# Direct runner (for environments like RIFT_devel_v2 without pytest)
# ---------------------------------------------------------------------------
def _run_all() -> int:
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    passed = 0
    failed = 0
    for fn in tests:
        t0 = time.monotonic()
        try:
            fn()
            dt = time.monotonic() - t0
            print(f"PASS {fn.__name__} ({dt:.2f}s)", flush=True)
            passed += 1
        except BaseException as exc:
            dt = time.monotonic() - t0
            if isinstance(exc, _Skipped) or type(exc).__name__ == "Skipped":
                print(f"SKIP {fn.__name__} ({dt:.2f}s): {exc}", flush=True)
                continue
            if not isinstance(exc, Exception):
                raise
            print(f"FAIL {fn.__name__} ({dt:.2f}s): {type(exc).__name__}: {exc}", flush=True)
            import traceback
            traceback.print_exc()
            failed += 1
    print(f"Summary: {passed} passed, {failed} failed (total {len(tests)})", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(_run_all())

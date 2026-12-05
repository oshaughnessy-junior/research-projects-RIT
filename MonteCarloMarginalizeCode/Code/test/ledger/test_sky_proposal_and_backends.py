"""Tests for 2D network sky proposal, CPU spawn precompute pool, single-stack guards, and resident backends.

Runnable both via ``pytest`` and directly via ``python test_sky_proposal_and_backends.py``.
"""

from __future__ import annotations

import copy
import json
import math
import os
import subprocess
import sys
import tempfile
import time
import types
from pathlib import Path

import numpy as np
from scipy.integrate import quad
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
from RIFT.ledger.backends._sky_proposal import (
    Defensive2DNetworkSkyProposal,
    build_network_frame,
    equatorial_to_network,
    network_to_equatorial,
    radec_to_ehat,
    reflect_cos,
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
    assert "jax" not in sys.modules
    assert "cupy" not in sys.modules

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


# ---------------------------------------------------------------------------
# Test 6: Single-GPU-stack exclusion, lazy imports, and fail-closed validation
# ---------------------------------------------------------------------------
def test_single_gpu_stack_guards_and_fail_closed_validation():
    assert "jax" not in sys.modules
    assert "cupy" not in sys.modules
    assert "jax-distmarg-2dsky" in list_backends()
    assert "cupy-noloop-2dsky" in list_backends()
    assert isinstance(get_backend("jax-distmarg-2dsky"), JaxDistMarg2DSkyBackend)
    assert isinstance(get_backend("cupy-noloop-2dsky"), CupyNoLoop2DSkyBackend)
    assert "jax" not in sys.modules
    assert "cupy" not in sys.modules

    # Subprocess clean-import verification (does not pollute parent process or import GPU libs).
    code_root = str(Path(__file__).resolve().parents[2])
    test_dir = str(Path(__file__).resolve().parent)
    env_sub = dict(os.environ)
    env_sub["PYTHONPATH"] = f"{code_root}:{test_dir}"
    sub_code = (
        "import sys; "
        "from test_sky_proposal_and_backends import _ensure_rift_backends_importable; "
        "_ensure_rift_backends_importable(); "
        "import RIFT.ledger.backends._sky_proposal; "
        "import RIFT.ledger.backends._cpu_precompute; "
        "import RIFT.ledger.backends.jax_distmarg; "
        "import RIFT.ledger.backends.cupy_noloop; "
        "assert 'jax' not in sys.modules and 'cupy' not in sys.modules"
    )
    proc = subprocess.run([sys.executable, "-c", sub_code], env=env_sub, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"Clean lazy import failed:\n{proc.stderr}"

    # Verify assert_single_gpu_stack mutual exclusion cleanly using restored sys.modules.
    saved = {k: sys.modules.get(k) for k in ("jax", "cupy")}
    try:
        sys.modules.pop("jax", None)
        sys.modules.pop("cupy", None)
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
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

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


# ---------------------------------------------------------------------------
# Test 8: Lease parsing & sky_proposal.json atomic artifact replay
# ---------------------------------------------------------------------------
def test_lease_parsing_and_sky_proposal_artifact_persistence():
    R = build_network_frame(_LOC_H1, _LOC_L1)
    rng = np.random.default_rng(77)
    ct = rng.uniform(-1.0, 1.0, 6000)
    ph = rng.uniform(0.0, 2.0 * np.pi, 6000)
    prop = Defensive2DNetworkSkyProposal(R=R, gmst=_TEST_GMST).fit(ct, ph, _hl_ring_target_logL(ct, ph), seed=5)

    with tempfile.TemporaryDirectory() as tmpdir:
        lease_file = os.path.join(tmpdir, "lease.dat")
        with open(lease_file, "w", encoding="utf-8") as fh:
            fh.write("# RIFT_HYPERPIPELINE_META approx=NRSur7dq4 ampO=-1 phaseO=7 taper=0\n")
            fh.write("# extra comment\n")
            fh.write("35.0 30.0 0.1 0.2 -0.1 0.0 0.1 0.2\n")
            fh.write("36.0 29.0 -0.1 0.0 0.3 0.1 -0.2 0.0\n")

        for cls in (JaxDistMarg2DSkyBackend, CupyNoLoop2DSkyBackend):
            rows, hdr = cls._parse_lease_rows_and_header({"lease_path": lease_file})
            assert len(rows) == 2
            assert rows[0][0] == 35.0 and rows[1][1] == 29.0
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
            from RIFT.ledger.backends.jax_distmarg import _atomic_write_json_if_absent
            _atomic_write_json_if_absent(art_path, prop.to_dict())
            # A second call with altered data must NOT overwrite existing frozen proposal.
            bad_dict = dict(prop.to_dict(), phi_shift=999.0)
            _atomic_write_json_if_absent(art_path, bad_dict)
            be._load_frozen_sky_proposal_if_present()
            assert be._sky_prop is not None and be._sky_prop.is_fitted
            assert abs(be._sky_prop.phi_shift - prop.phi_shift) < 1e-15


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
        except Exception as exc:
            dt = time.monotonic() - t0
            print(f"FAIL {fn.__name__} ({dt:.2f}s): {type(exc).__name__}: {exc}", flush=True)
            import traceback
            traceback.print_exc()
            failed += 1
    print(f"Summary: {passed} passed, {failed} failed (total {len(tests)})", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(_run_all())

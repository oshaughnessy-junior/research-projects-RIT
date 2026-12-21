"""Heterodyned row precompute for precessing IMRPhenomXPHM against RIFT's own, through the resident
worker contract.  RIFT's worker is the reference.  CPU only, synthetic data in memory."""
from __future__ import annotations

import types

import numpy as np
import pytest

lal = pytest.importorskip("lal")
pytest.importorskip("lalsimulation")

import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_modes_precompute as modes
import RIFT.ledger.backends.lean_precompute as lean
import RIFT.likelihood.factored_likelihood as fl
from RIFT.ledger.backends.cupy_noloop import _precompute_pool_setup, cupy_settings
from test_hetero_precompute import CFG as HETERO_CFG, EVENT_TIME, FMAX, SEGLEN, SRATE, _event

REF_ROW = (14.0, 12.0, 0.1, 0.05, 0.05, -0.1, 0.0, -0.03)
CFG = dict(HETERO_CFG, approx="IMRPhenomXPHM", l_max=4, hetero_ref_row=list(REF_ROW), hetero_n_bins=256,
           extra_waveform_kwargs={"fd_alignment_postevent_time": 2, "fd_L_frame": True})
# Chirp mass within a posterior width of the reference, spins far from it; then a row 35% off in mass.
ROWS = {"precessing": (15.5, 10.85, 0.5, -0.3, 0.1, 0.2, 0.6, -0.2),
        "no-msa-angles": (15.642, 10.802, -0.037, 0.071, -0.044, -0.184, -0.112, -0.032),    # LAL uses NNLO ones here
        "aligned": (14.1, 11.92, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02),
        "unresolved": (19.0, 16.0, 0.5, -0.3, 0.1, 0.2, 0.6, -0.2)}
TOL_LNL = 0.05      # nat, the line set for the method; peak ln L here is a few hundred


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def stock(event, monkeypatch):
    data, psd = event
    for name, val in (("_W_CFG", dict(CFG)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(lean, "_EVENTS", {})
    return cpre._worker_precompute_row


def _lnl(packed):
    """Time-marginalized ln L at 32 extrinsic points about the synthetic signal's, by RIFT's NoLoop."""
    assert "_error" not in packed, packed
    rng = np.random.default_rng(3)
    n = 32
    P = types.SimpleNamespace(
        phi=1.1 + rng.normal(0, 0.05, n), theta=0.3 + rng.normal(0, 0.05, n), incl=0.6 + rng.normal(0, 0.3, n),
        psi=rng.uniform(0, np.pi, n), phiref=rng.uniform(0, 2 * np.pi, n), dist=np.full(n, 400e6 * lal.PC_SI),
        radec=True, tref=EVENT_TIME, deltaT=1.0 / SRATE)
    t = np.arange(-int(0.05 * SRATE), int(0.05 * SRATE) + 1) / SRATE
    arrays = [{d: np.ascontiguousarray(p[i].T) if i == 0 else np.asarray(p[i]) for d, p in packed.items()} for i in (4, 0, 1, 2, 3)]
    return fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(t, P, *arrays, Lmax=4, xpy=np, array_output=True)


@pytest.mark.parametrize("name", sorted(ROWS))
def test_ln_l_of_a_row(stock, name):
    """Protects: ln L of a row from the heterodyned precompute.  Oracle: reference (RIFT's row precompute)."""
    a, b = stock((ROWS[name], {}))[0], modes.worker((ROWS[name], {}))[0]
    La, Lb = _lnl(a), _lnl(b)
    print("%s: max |d ln L| %.4f nat, ln L up to %.1f" % (name, np.max(np.abs(La - Lb)), La.max()))
    assert np.max(np.abs(La - Lb)) < TOL_LNL
    for det in a:
        assert abs(a[det][3] - b[det][3]) < 1e-9 and list(a[det][4]) == list(b[det][4])     # epoch, mode order
    ev, = modes._EVENTS.values()
    P = cpre._make_waveform_params(ROWS[name], CFG, 1.0 / SRATE, 1.0 / SEGLEN)
    # the last row is here to exercise the lean route, and the others must not take it
    limits = modes.MAX_NODE_ERROR, modes.MAX_TAPER_ERROR
    assert any(e > x for e, x in zip(ev.coefficients(P)[2], limits)) == (name == "unresolved")


def test_setting_selects_the_worker_and_refuses_other_configurations(stock):
    settings = cupy_settings({"precompute": "heterodyne-modes", "hetero_ref_row": REF_ROW})
    assert settings["hetero_n_bins"] == 256 and settings["hetero_ref_row"] == list(REF_ROW)
    assert _precompute_pool_setup(settings, CFG)[1] == {"worker_fn": modes.worker, "worker_init_fn": modes.worker_init}
    with pytest.raises(ValueError):
        cupy_settings({"precompute": "heterodyne-modes"})                   # no reference
    for over in (dict(approx="IMRPhenomXPNR"), dict(inv_spec_trunc_time=8.0), dict(l_max=5),
                 dict(extra_waveform_kwargs={"extra_waveform_args": {"PhenomXPrecVersion": 102}})):
        with pytest.raises(ValueError):
            _precompute_pool_setup(settings, dict(CFG, **over))
    assert "no tides" in modes.worker((ROWS["precessing"] + (400.0, 0.0), {}))[0]["_error"]

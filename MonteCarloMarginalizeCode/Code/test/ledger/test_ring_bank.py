"""Invariants of the opt-in resident bank. No GPU required."""

import json
from types import SimpleNamespace
import numpy as np
import pytest

from RIFT.ledger import resident
from RIFT.ledger.backends import engine_settings
from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend, validate_ring_bank
from RIFT.ledger.backends import _ring_bank as bank


@pytest.mark.parametrize(
    "setting",
    [
        dict(integrator="fused"),
        dict(target_sigma=0.1),
        dict(extrinsic_draws=10),
        dict(sky_refit="version"),
        dict(sky_proposal_file="other"),
        dict(pilot_points=9),
        dict(precompute="lean"),
    ],
)
def test_incompatible_settings(setting):
    with pytest.raises(ValueError, match="ring-bank"):
        validate_ring_bank(setting)


def test_engine_identity(tmp_path):
    name = "cupy-noloop-2dsky"
    settings = engine_settings(name)
    validate_ring_bank(settings)
    (tmp_path / "engine.json").write_text(json.dumps(dict(settings, sky_proposal="ring-bank")))
    _, meta = resident._load_meta_and_args(str(tmp_path), [], name, "ring-bank")
    assert meta["sky_proposal"] == "ring-bank"
    with pytest.raises(ValueError, match="ring-bank"):
        resident._load_meta_and_args(str(tmp_path), [], name, "network-2d")


def test_profile_physical_and_singular():
    # For one mode, real F=1 and V=0, the optimum is 2Q/U.
    f = np.ones(32)
    y = np.ones((2, 1), complex)
    q = np.array([[2 + 1j]])
    u = np.eye(1)
    term = (f, y, q, u, np.zeros_like(u))
    args = (np.ones((1, 32)), np.zeros((1, 32)), np.array([0.5]), np.array([0.1]), np)
    x, amp, z = bank.reduce_bank([term, term], *args)
    np.testing.assert_allclose(amp, 2 * abs(q.item()))
    np.testing.assert_allclose(z, 2 * abs(q.item()) ** 2)
    np.testing.assert_allclose(x[..., 4], (-0.5 * np.angle(q.item())) % np.pi)
    with pytest.raises(ValueError, match="singular"):
        bank.reduce_bank([(f, y, q, u, u)] * 2, *args)


class Row(CupyNoLoop2DSkyBackend):
    def __init__(self):
        super().__init__()
        self._sky_proposal_mode = "ring-bank"
        self._pool = object()
        self._cp = SimpleNamespace(
            asarray=np.asarray,
            asnumpy=np.asarray,
            cuda=SimpleNamespace(Stream=SimpleNamespace(null=SimpleNamespace(synchronize=lambda: None))),
        )
        self._event_cfg = dict(manual_logarithm_offset=71.0)
        self._R_net, self._gmst = np.eye(3), 0.0
        self._b_tile = 257
        self.uploads, self.count = [], 0

    def _fetch_packed(self, point):
        return dict(value=point[0]), 0.0

    def _upload_packed_once(self, pk):
        self.uploads.append(pk["value"])
        return pk["value"]

    def _eval_uploaded_tile(self, uploaded, ra, dec, phi, inc, psi, return_lnLt=False):
        assert len(ra) <= self._b_tile
        self.count += len(ra)
        z = 71.0 + uploaded + np.log1p(0.8 * np.cos(inc))
        return np.stack([z - 1, z], axis=-1) if return_lnLt else z


@pytest.mark.parametrize("chart", ["L", "J"])
def test_distinct_rows_one_upload_each_and_prior_mass(monkeypatch, chart):
    def initial(backend, packed, seed, frame):
        assert (frame is None) == (chart == "L")
        x = np.zeros((2, 16, 5))
        x[..., 1] = np.arange(16) * 2 * np.pi / 16
        x[..., 2] = 0.5
        return x, False, backend._R_net, ["H1","L1"]

    monkeypatch.setattr(bank, "bank", initial)
    b = Row()
    b._event_cfg["reference_freq"] = 20.
    b._meta["ring_frame"] = chart
    n = 80000
    for i in range(2):
        before = b.count
        point = [50+i, 12., .8, -.3, -.2, .3, .2, -.1]
        row = b.integrate_point(point, (1, 0, i), 31 + i, n)
        assert row["status"] == "OK"
        info = row["ring_bank"]
        assert row["ntotal"] == n and info["pilot_full"] > 0 and info["pilot_native"] > 0
        assert b.count - before == n + info["pilot_full"] + info["pilot_native"]
        sides = info["branches"]
        assert info.get("frame", "L") == chart
        if chart == "J":
            bins = info["cos_theta_jn"]
            assert sum(b["count"] for b in bins) == n
            for group, label in [(bins[:8], "negative"), (bins[8:], "positive")]:
                assert np.logaddexp.reduce([b["lnL"] for b in group]) == pytest.approx(sides[label]["lnL"])
        else:
            assert "cos_theta_jn" not in info
        shift = .2 * info.get("cos_beta", 1.)
        for name, mass in [("positive", .5+shift), ("negative", .5-shift)]:
            assert np.exp(sides[name]["lnL"] - point[0]) == pytest.approx(mass, abs=0.025)
            assert sides[name]["count"] == n // 2
        assert np.logaddexp(*(s["lnL"] for s in sides.values())) == pytest.approx(row["lnL"])
        assert row["sigma"] ** 2 == pytest.approx(1 / row["effsamp"] - 1 / n)
        json.dumps(row, allow_nan=False)
    assert b.uploads == [50, 51]
    assert b.integrate_point(point, (1, 0, 0), 31, 13)["status"] == "FAILED"


def test_restart_proposal(tmp_path, monkeypatch):
    import runpy
    import sys
    from pathlib import Path

    cli = runpy.run_path(str(Path(__file__).resolve().parents[2] / "bin" / "rift-run"))
    for requested in [None, "ring-bank", "network-2d", "none"]:
        extra = ["--resident-sky-proposal", requested] if requested else []
        monkeypatch.setattr(sys, "argv", ["rift-run", "run", "--run-dir", str(tmp_path), *extra])
        opts = cli["parse"]()
        for stored in ["ring-bank", "network-2d", "none"]:
            engine = dict(mode="resident", sky_proposal=stored)
            if requested and requested != stored and "ring-bank" in (requested, stored):
                with pytest.raises(SystemExit, match="ring-bank"):
                    cli["check_resident_settings"](opts, engine)
            else:
                cli["check_resident_settings"](opts, engine)


def test_coincident_against_all_pairs():
    rng = np.random.default_rng(500)
    for epoch in [-1.1, -0.201, 0, 0.3, 1.1]:
        for size in [1, 5, 13, 21]:
            a, b = rng.random(size), rng.random(16)
            dt, travel = 0.05, 0.15
            choices = [
                (a[i] + b[j], (i, j))
                for i in range(len(a))
                for j in range(len(b))
                if abs(epoch + (i - j) * dt) <= travel
            ]
            if choices:
                assert bank.coincident(a, b, epoch, dt, travel) == max(choices)[1]
            else:
                with pytest.raises(ValueError, match="no physical delays"):
                    bank.coincident(a, b, epoch, dt, travel)


def test_inconsistent_ifo_peaks_recenter():
    backend = SimpleNamespace(
        _detectors=["H1", "V1"], _q_delta_t=0.001, _gmst=0.5, _R_net=np.eye(3), _cp=np
    )
    pk = {}
    for d, i in zip(backend._detectors, [5, 95]):
        q = np.zeros((100, 2), complex)
        q[i] = 3.0
        q[6] = 2.0
        pk[d] = q, np.eye(2), np.zeros((2, 2)), 0.0, [(2, -2), (2, 2)]
    x, recovered, _, _ = bank.bank(backend, pk, 42)
    assert recovered and x.shape == (2, 16, 5)
    assert np.all(abs(x[..., 0]) <= 1)


def test_j_chart_against_lal():
    lal = pytest.importorskip("lalsimulation")
    rng = np.random.default_rng(231)
    for m1, m2, spins in [(50., 18., [.6, -.4, .2, .1, .3, -.5]),
                          (90., 5., [.04, .1, -.96, .1, .3, .1]),
                          (32., 21., [0., 0., .4, 0., 0., -.2])]:
        frame = bank.j_frame([m1, m2, *spins], 20.)
        np.testing.assert_allclose(frame.T @ frame, np.eye(3), atol=1.e-13)
        assert np.linalg.det(frame) == pytest.approx(1.)
        c = rng.uniform(-1., 1., 300)
        inc, phase = bank.waveform_angles(c, rng.uniform(0., 2*np.pi, len(c)), frame)
        ref = [lal.SimInspiralTransformPrecessingWvf2PE(i, *spins, m1, m2, 20., p)[0]
               for i, p in zip(inc, phase)]
        np.testing.assert_allclose(np.cos(ref), c, atol=1.e-12)
    with pytest.raises(ValueError):
        bank.j_frame([1.] * 8, 0.)


def test_empty_cosine_bins_and_endpoints():
    bins = bank.cosine_bins(np.array([-1., 0., .01, 1.]), np.array([0., -np.inf, -np.inf, -900.]), 4)
    assert bins[0]["lnL"] == pytest.approx(-np.log(4.))
    assert bins[8] == dict(count=2, lnL=None, ess=0.)
    assert bins[1]["count"] == 0
    assert bins[-1]["lnL"] == pytest.approx(-900.-np.log(4.))
    json.dumps(bins, allow_nan=False)


def test_network_delays_against_lal():
    import lal
    import lalsimulation as ls

    gps = lal.LIGOTimeGPS(1126259462.391)
    gmst = lal.GreenwichMeanSiderealTime(gps)
    a, b, d = [ls.DetectorPrefixToLALDetector(ifo).location for ifo in ("L1", "V1", "K1")]
    rotation = bank.build_network_frame(a, b)
    mu = np.repeat([-.7, .2, .8], 32)
    ra, dec = bank.network_to_equatorial(np.arccos(mu), np.arange(96)*.7, rotation, gmst)

    def delays(site):
        return np.array([lal.TimeDelayFromEarthCenter(site, r, t, gps) for r,t in zip(ra,dec)])

    np.testing.assert_allclose(delays(a)-delays(b), mu*np.linalg.norm(b-a)/lal.C_SI, atol=1.e-12)
    dt = 1/2048
    idx = np.array([98, 100, 101])
    q = np.arange(200)[:,None]*np.array([1+2j, -2j])
    data, ok = bank.delayed_q(q, idx, .00037, dt, d-a, ra, dec, gmst)
    expected = idx[:,None]+(.00037+(delays(d)-delays(a)).reshape(3,32))/dt
    assert ok.all()
    np.testing.assert_allclose(data, expected[...,None]*q[1], atol=1.e-9)


def test_network_profile_uses_each_azimuth_and_masks_missing_times():
    y, u = np.ones((2,1)), np.eye(1)
    term = (np.ones(32), y, np.ones((1,1)), u, 0*u)
    q = np.ones((1,32,1))
    q[:,1::2] = 4
    extra = (term[0], y, q, u, 0*u)
    az = np.arange(32)[None,:]
    args = ([term,term,extra], np.zeros((1,32)), az, np.array([.3]), np.array([.1]), np)
    x, amp, value = bank.reduce_bank(*args)
    np.testing.assert_allclose(x[0,:,1], np.arange(1,32,2))
    np.testing.assert_allclose(amp,4.)
    np.testing.assert_allclose(value,12.)
    x, _, value = bank.reduce_bank(*args, valid=(az==0))
    assert (x[...,1]==0).all()
    np.testing.assert_allclose(value,3.)
    with pytest.raises(ValueError, match="support"):
        bank.reduce_bank(*args, valid=(az<0))


@pytest.mark.parametrize("names", [("H1",), ("H1","H2"), ("H1","L1","V1"), ("K1","V1","H1","L1")])
def test_network_pair_is_local_and_order_invariant(names):
    be = SimpleNamespace(_detectors=names, _q_delta_t=.001, _gmst=.2, _cp=np)
    pk = {}
    for d in names:
        q = np.zeros((160,2), complex)
        q[80] = 10 if d in ("H1","L1") else .1
        pk[d] = q, np.eye(2), np.zeros((2,2)), 0., [(2,-2),(2,2)]
    x, _, rotation, pair = bank.bank(be, pk, 53)
    assert pair == (["H1","L1"] if "L1" in names else [])
    np.testing.assert_allclose(rotation @ rotation.T,np.eye(3),atol=1.e-14)
    be._detectors = tuple(reversed(names))
    y, _, _, other = bank.bank(be, pk, 53)
    assert pair == other
    np.testing.assert_array_equal(x,y)
    if "V1" in names:
        pk["V1"][0][80] = 200
        assert "V1" in bank.bank(be,pk,53)[3]


def test_noloop_network_smoke():
    """Run with RIFT_RING_TEST_GPU=1 for a CuPy comparison including the full NoLoop calls."""
    import os
    import lal
    import test_fused_row as fixture
    from RIFT.ledger.backends.cupy_noloop import _build_distmarg_cupy

    xp = np
    if os.environ.get("RIFT_RING_TEST_GPU"):
        import cupy as xp

    world = fixture.world.__wrapped__()
    cfg = next(world)
    try:
        be = fixture._tiled(cfg, "cubic", half=.015, manual_logarithm_offset=0.)
        be._gmst = lal.GreenwichMeanSiderealTime(be._tref)
        be._b_tile = 512
        be._phase_marginalization = False
        be._cp = xp
        be._tvals_cp = xp.asarray(be._tvals_cp)
        be._distmarg_fn = _build_distmarg_cupy(cfg[1],be._event_cfg,float(fixture.fl.distMpcRef),xp)
        packed = fixture._packed(303)
        packed["K1"] = fixture._packed(601)["V1"]
        for names, chart in [(("H1","L1","V1"),None),
                             (("H1","K1","L1","V1"),bank.j_frame([40,20,.53,.3,.1,.1,-.2,.2],20.))]:
            be._detectors = names
            pk = {d: packed[d] for d in names}
            be._cp = np
            cpu = bank.bank(be,pk,47,chart)
            be._cp = xp
            device = bank.bank(be,pk,47,chart)
            assert cpu[3] == device[3]
            np.testing.assert_allclose(cpu[0],device[0],atol=1.e-9)
            ln, eff, _, diag = bank.integrate(be,pk,47,4096,chart)
            assert diag["timing_pair"] == device[3]
            assert np.isfinite(ln) and 0 < eff <= 4096
            assert np.logaddexp(*(b["lnL"] for b in diag["branches"].values())) == pytest.approx(ln)
            if chart is not None:
                assert sum(b["count"] for b in diag["cos_theta_jn"]) == 4096
    finally:
        world.close()

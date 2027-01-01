"""Heterodyned row precompute against RIFT's own, through the resident worker contract.

A short synthetic aligned-spin signal in two detectors is held in memory in the stock worker's
globals.  RIFT's worker (``_cpu_precompute._worker_precompute_row``) is the reference: it is the
code the heterodyne replaces, not a copy of it.  CPU only, no frames, no GPU.
"""
from __future__ import annotations

import numpy as np
import pytest

lal = pytest.importorskip("lal")
lalsim = pytest.importorskip("lalsimulation")

import RIFT.lalsimutils as lsu
import RIFT.ledger.backends._cpu_precompute as cpre
import RIFT.ledger.backends.hetero_precompute as hetero
from RIFT.ledger.backends.cupy_noloop import _precompute_pool_setup, cupy_settings

EVENT_TIME = 1400000000.0
# Each detector has its own noise curve, so a row that mixes detectors up differs from RIFT's.
PSD_TILT = {"H1": lambda x: 1.0, "L1": lambda x: 1.3 * x ** 0.5, "V1": lambda x: 9.0 * x ** -0.5}
SEGLEN, SRATE, FMIN, FMAX = 8.0, 2048.0, 30.0, 900.0
REF_ROW = (14.0, 12.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
# In-plane components are present on purpose: the heterodyned worker drops them.
NEAR_ROW = (14.01, 11.995, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02)

# Measured 2026-12-19 on SPORC (rift_O4d 5d7638f plus this change, job 22236555): 3.3e-14 at the
# reference and 1.2e-6 at NEAR_ROW.  The near line is about 15 times the measurement; the
# reference line allows for other FFT and BLAS builds.
TOL_REFERENCE = 1e-10
TOL_NEAR = 2e-5
# Measured 2026-12-21 on SPORC (job 22240437): 9e-7 without tides, 1.7e-5 to 2.3e-5 with.
TOL_TIDAL = 2e-4

CFG = dict(
    approx="IMRPhenomD", ampO=-1, phaseO=-1, taper="TAPER_START", fmin_template=FMIN, reference_freq=FMIN,
    event_time=EVENT_TIME, inv_spec_trunc_time=0.0, internal_data_storage_window_half=0.1, l_max=2,
    data_start_time=EVENT_TIME - SEGLEN + 2.0, data_end_time=EVENT_TIME + 2.0,
    hetero_ref_row=list(REF_ROW), hetero_n_bins=1000,
    # the value parse_ile_event_config sets on every run
    extra_waveform_kwargs={"fd_alignment_postevent_time": 2},
)


def _event(REF_ROW=REF_ROW, FMIN=FMIN, SRATE=SRATE, approx="IMRPhenomD"):
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = REF_ROW[0] * lal.MSUN_SI, REF_ROW[1] * lal.MSUN_SI
    P.s1z, P.s2z = REF_ROW[4], REF_ROW[7]
    P.fmin, P.fref = FMIN, FMIN
    P.deltaT, P.deltaF = 1.0 / SRATE, 1.0 / SEGLEN
    P.approx = lalsim.GetApproximantFromString(approx)
    P.lambda1, P.lambda2 = (tuple(REF_ROW[8:]) or (0.0, 0.0))
    P.tref = EVENT_TIME
    P.theta, P.phi = 0.3, 1.1
    P.incl, P.psi, P.phiref = 0.6, 0.4, 0.2
    P.dist = 400.0 * 1e6 * lsu.lsu_PC
    N = int(SEGLEN * SRATE)
    fv = np.arange(N // 2 + 1) * P.deltaF
    grid = np.unique(np.concatenate([np.geomspace(5.0, fv[-1], 2000), [fv[-1]]]))
    vals = np.array([lalsim.SimNoisePSDaLIGOZeroDetHighPower(x) for x in grid])
    data, psd = {}, {}
    for det in ("H1", "L1", "V1"):
        Pd = P.manual_copy()
        Pd.detector = det
        Pd.radec = True
        data[det] = lsu.non_herm_hoff(Pd)
        assert data[det].data.length == N
        s = lal.CreateREAL8FrequencySeries("psd", lal.LIGOTimeGPS(0), 0.0, P.deltaF, lal.DimensionlessUnit, N // 2 + 1)
        s.data.data[:] = np.exp(np.interp(np.log(np.maximum(fv, 5.0)), np.log(grid), np.log(vals)))
        s.data.data[:] *= PSD_TILT[det](np.maximum(fv, 5.0) / 100.0)
        psd[det] = s
    return data, psd


@pytest.fixture(scope="module")
def event():
    return _event()


@pytest.fixture
def workers(event, monkeypatch):
    data, psd = event
    for name, val in (("_W_CFG", dict(CFG)), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(hetero, "_CFG", dict(CFG))
    monkeypatch.setattr(hetero, "_EVS", {})
    return cpre._worker_precompute_row, hetero.worker


def _aligned(row):
    return (row[0], row[1], 0.0, 0.0, row[4], 0.0, 0.0, row[7])


def _worst_relative_error(stock, het):
    assert "_error" not in stock, stock
    assert "_error" not in het, het
    assert sorted(stock) == sorted(het)
    worst = 0.0
    for det in stock:
        q_s, u_s, v_s, ep_s, lm_s = stock[det]
        q_h, u_h, v_h, ep_h, lm_h = het[det]
        assert sorted(lm_s) == sorted(lm_h)
        assert q_s.shape == q_h.shape and u_s.shape == u_h.shape and v_s.shape == v_h.shape
        assert abs(ep_s - ep_h) < 1e-9
        order = [lm_h.index(m) for m in lm_s]
        ix = np.ix_(order, order)
        for a, b in ((q_s, q_h[:, order]), (u_s, u_h[ix]), (v_s, v_h[ix])):
            worst = max(worst, float(np.max(np.abs(a - b)) / np.max(np.abs(a))))
    return worst


def test_heterodyned_worker_reproduces_stock_worker_at_reference(workers):
    stock, het = workers
    err = _worst_relative_error(stock((REF_ROW, {}))[0], het((REF_ROW, {}))[0])
    print("reference relative error %.3e" % err)
    assert err < TOL_REFERENCE


def test_heterodyned_worker_tracks_stock_worker_near_reference(workers):
    stock, het = workers
    in_plane = (NEAR_ROW[0], NEAR_ROW[1], 0.3, -0.2, NEAR_ROW[4], 0.1, 0.4, NEAR_ROW[7])
    packed = het((in_plane, {}))[0]
    err = _worst_relative_error(stock((_aligned(NEAR_ROW), {}))[0], packed)
    print("near-reference relative error %.3e" % err)
    assert err < TOL_NEAR
    # the stock result must differ from the reference by far more than the line, or the test is blind
    moved = _worst_relative_error(stock((_aligned(NEAR_ROW), {}))[0], stock((REF_ROW, {}))[0])
    print("stock near against stock reference %.3e" % moved)
    assert moved > 0.1


TIDAL_FMIN, TIDAL_SRATE = 80.0, 4096.0
TIDAL_ROW = (1.62, 1.40, 0.0, 0.0, 0.02, 0.0, 0.0, -0.01, 300.0, 600.0)


@pytest.fixture(scope="module")
def tidal_event():
    return _event(TIDAL_ROW, TIDAL_FMIN, TIDAL_SRATE, "IMRPhenomD_NRTidalv2")


@pytest.fixture
def tidal_workers(tidal_event, monkeypatch):
    cfg = dict(CFG, approx="IMRPhenomD_NRTidalv2", fmin_template=TIDAL_FMIN, reference_freq=TIDAL_FMIN,
               hetero_ref_row=[1.621, 1.399, 0.0, 0.0, 0.01, 0.0, 0.0, 0.0], hetero_n_bins=5000)
    data, psd = tidal_event
    for name, val in (("_W_CFG", cfg), ("_W_DATA", data), ("_W_PSD", psd), ("_W_DT", 1.0 / TIDAL_SRATE),
                      ("_W_DF", 1.0 / SEGLEN), ("_W_FMAX", 2000.0)):
        monkeypatch.setattr(cpre, name, val)
    monkeypatch.setattr(hetero, "_CFG", dict(cfg))
    monkeypatch.setattr(hetero, "_EVS", {})
    return cpre._worker_precompute_row, hetero.worker


# The merger taper lies above the band at zero deformability and inside it at 4000.
@pytest.mark.parametrize("tides", [(), (0.0, 0.0), (300.0, 600.0), (0.0, 1500.0), (4000.0, 4000.0)])
def test_tidal_rows_track_stock_worker(tidal_workers, monkeypatch, tides):
    """Protects: Q, U, V of tidal rows.  Oracle: reference (RIFT's own precompute)."""
    stock, het = tidal_workers
    row = TIDAL_ROW[:8] + tides
    truth = stock((row, {}))[0]
    # a fallback to RIFT's own precompute would pass the comparison without testing the ratio
    monkeypatch.setattr(cpre, "_worker_precompute_row", None)
    err = _worst_relative_error(truth, het((row, {}))[0])
    print("tidal relative error %s %.3e" % (tides, err))
    assert err < TOL_TIDAL
    if any(tides):
        assert _worst_relative_error(truth, stock((TIDAL_ROW[:8], {}))[0]) > 100 * TOL_TIDAL


def test_xas_tidal_rows_keep_the_fast_route(tidal_workers):
    """Protects: the leakage limit does not reject every row of the XAS tidal models.  Oracle: metamorphic.

    Their node-frequency waveform arrives a fraction of a sample away from RIFT's full-grid one, which
    is a delay and not leakage."""
    over = dict(approx="IMRPhenomXAS_NRTidalv3", hetero_n_refs=1)
    assert tidal_workers[1]((TIDAL_ROW[:8], over))[0]["_route"] == "heterodyne"


def test_tidal_rows_need_a_tidal_approximant(tidal_workers):
    _, het = tidal_workers
    assert "tidal rows for" in het((TIDAL_ROW, {"approx": "IMRPhenomD"}))[0]["_error"]
    assert "_error" not in het((TIDAL_ROW[:8] + (0.0, 0.0), {"approx": "IMRPhenomD"}))[0]
    # lambda2 alone, under a model the heterodyne covers without tides
    assert "tidal rows for" in het((TIDAL_ROW[:8] + (0.0, 1500.0), {"approx": "IMRPhenomXAS_NRTidalv2"}))[0]["_error"]


def test_tidal_row_the_reference_cannot_represent(tidal_workers, monkeypatch):
    # The zero-deformability reference ends near 5 kHz, above this band; force the fallback.
    stock, het = tidal_workers

    def refuse(*args, **kwargs):
        raise hetero.ReferenceSupportError("forced")
    monkeypatch.setattr(hetero.HeteroEvent, "ratios_from_sequence", refuse)
    assert _worst_relative_error(stock((TIDAL_ROW, {}))[0], het((TIDAL_ROW, {}))[0]) == 0.0


def test_node_sums_match_a_direct_sum_for_an_arbitrary_ratio(workers, event):
    # The reference test has ratio 1 at every node.  Here the ratio is random, so each node's
    # weights count, and the sum over the full grid is done directly at a few times.
    ev = hetero._event_for(CFG)
    b, rng = ev.bins, np.random.default_rng(5)
    r = {m: rng.normal(size=b.n_nodes) + 1j * rng.normal(size=b.n_nodes) for m in ev.modes}
    rho = ev.evaluate(r, r)[0]
    h0 = ev.modes_fd(ev.P_ref)[0]
    k = b.k - ev.N // 2
    j = np.array([0, 1, 7, ev.N_window // 2, ev.N_window - 1])
    for det in ev.detectors:
        ip = lsu.ComplexIP(ev.fmin, ev.fMax, ev.fNyq, ev.deltaF, event[1][det], False, False, 0.0)
        for m in ev.modes:
            lo = b.lo_node[b.bin_of_k]
            rk = (1 - b.u) * r[m][lo] + b.u * r[m][lo + 1]
            I = 2 * ev.deltaF * np.conj(h0[m].data.data[b.k] * rk) * event[0][det].data.data[b.k] * ip.weights2side[b.k]
            direct = np.array([np.sum(I * np.exp(2j * np.pi * ((k * n) % ev.N) / ev.N)) for n in ev.N_shift[det] + j])
            err = np.max(np.abs(rho[det][m].data.data[j] - direct)) / np.max(np.abs(direct))
            print("node sums against direct sum %s %s %.3e" % (det, m, err))
            assert err < TOL_REFERENCE


@pytest.mark.parametrize("power", [-3, 2])      # weight near fmin, where most leaks, and in the wide bins
def test_leak_error_matches_a_direct_sum(workers, event, power):
    """Protects: the leakage estimate of a ratio.  Oracle: reference (a sum over the full grid, whole-sample delay)."""
    ev = hetero._event_for(CFG)
    half, nodes = ev.N // 2, ev.bins.nodes[ev.bins.n_nodes // 2:] - ev.N // 2
    rho = (nodes / nodes[0]) ** float(power) * np.exp(1j * np.random.default_rng(6).normal(size=len(nodes)))
    k = np.arange(nodes[0], nodes[-1] + 1)
    r = np.interp(k, nodes, rho.real) + 1j * np.interp(k, nodes, rho.imag)
    h0 = ev.modes_fd(ev.P_ref)[0][(2, -2)].data.data[half + k]
    w = [lsu.ComplexIP(ev.fmin, ev.fMax, ev.fNyq, ev.deltaF, event[1][det], False, False, 0.0).weights2side[half + k]
         for det in ev.detectors]
    seq = hetero.lal_sequence_22(ev.P_ref, k * ev.deltaF)
    fits = []
    for n in range(ev.N):
        c = np.vdot(seq, h0 * np.exp(2j * np.pi * ((k * n) % ev.N) / ev.N) * sum(w))
        fits.append((abs(c), n, c / np.sum(np.abs(seq) ** 2 * sum(w))))
    _, n, c = max(fits, key=lambda x: x[0])
    clean = c * seq * np.exp(-2j * np.pi * ((k * n) % ev.N) / ev.N)
    want = [np.sqrt(np.sum(np.abs(r * (h0 - clean)) ** 2 * x) / np.sum(np.abs(r * clean) ** 2 * x)) for x in w]
    print("leakage by detector", want, "estimate", ev.leak_error(rho))
    if power < 0:
        assert max(want) > 1.02 * sorted(want)[-2]      # or the choice of detector is not tested
    assert abs(ev.leak_error(rho) / max(want) - 1) < 1e-3


def test_band_reaching_nyquist(workers, monkeypatch):
    # fMax defaults to Nyquist when --fmax is omitted; the two-sided grid has no +Nyquist sample
    stock, het = workers
    monkeypatch.setattr(cpre, "_W_FMAX", SRATE / 2)
    err = _worst_relative_error(stock((REF_ROW, {}))[0], het((REF_ROW, {}))[0])
    print("Nyquist band reference relative error %.3e" % err)
    assert err < TOL_REFERENCE
    b = hetero._Bins(16384, 1.0 / SEGLEN, hetero.phase_bin_edges(FMIN, SRATE / 2, 100))
    assert b.nodes.min() >= 0 and b.nodes.max() == 16384 - 1 and b.k.max() == 16384 - 1


_REAL_SEQUENCE = hetero.lal_sequence_22


def _cut_generator(P, freqs):
    """lalsimulation's sequence, set to zero above a cutoff that falls with total mass.

    lalsimulation returns nonzero IMRPhenomD values at every node here (SPORC job 22237220), so
    a model with a hard upper cutoff is made by hand.
    """
    cut = 700.0 * (REF_ROW[0] + REF_ROW[1]) * lal.MSUN_SI / (P.m1 + P.m2)
    return np.where(np.asarray(freqs) < cut, _REAL_SEQUENCE(P, freqs), 0.0)


def test_reference_that_ends_below_fmax(workers, monkeypatch):
    stock, het = workers
    ev = hetero._event_for(CFG)

    def params(row):
        return cpre._make_waveform_params(row, CFG, 1.0 / SRATE, 1.0 / SEGLEN)
    heavier = (14.5, 12.5, 0.0, 0.0, 0.06, 0.0, 0.0, -0.02)      # ends below the reference
    lighter = (13.5, 11.5, 0.0, 0.0, 0.06, 0.0, 0.0, -0.02)      # ends above it
    r, rc = ev.ratios_from_sequence(params(REF_ROW), generator=_cut_generator)
    dead = ev._seq0 == 0
    assert 0 < np.count_nonzero(dead) < len(dead)
    for m in r:
        assert np.max(np.abs(r[m] - 1)) < 1e-12 and np.max(np.abs(rc[m] - 1)) < 1e-12     # finite, no 0/0
    r, _ = ev.ratios_from_sequence(params(heavier), generator=_cut_generator)
    pos = r[(2, -2)][ev.bins.n_nodes // 2:]
    assert np.all(np.isfinite(pos)) and np.all(pos[dead] == pos[~dead][-1])
    with pytest.raises(hetero.ReferenceSupportError):
        ev.ratios_from_sequence(params(lighter), generator=_cut_generator)
    # through the worker, a row the reference cannot represent takes RIFT's own precompute
    monkeypatch.setattr(hetero, "lal_sequence_22", _cut_generator)
    in_plane = (lighter[0], lighter[1], 0.3, -0.2, lighter[4], 0.1, 0.4, lighter[7])
    assert _worst_relative_error(stock((lighter, {}))[0], het((in_plane, {}))[0]) == 0.0


HEAVY_SIGNAL = (90.0, 60.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.03)
HEAVY_REF, NEAR_REF = [156.0, 104.0] + [0.0] * 6, [99.0, 66.0] + [0.0] * 6
LIGHT_ROW = (90.0, 60.0, 0.0, 0.0, 0.07, 0.0, 0.0, -0.02)


@pytest.fixture(scope="module")
def heavy_event():
    with pytest.MonkeyPatch.context() as m:
        m.setitem(globals(), "SEGLEN", 4.0)
        return _event(HEAVY_SIGNAL, 20.0)


@pytest.mark.parametrize("row, modes, route, member", [
    (LIGHT_ROW, dict(hetero_ref_row=HEAVY_REF), None, None),
    (LIGHT_ROW, dict(hetero_ref_row=HEAVY_REF, hetero_n_refs=1), "stock", None),
    (LIGHT_ROW, dict(hetero_ref_row="version", hetero_ref_rows=[HEAVY_REF]), "stock", None),
    (LIGHT_ROW, dict(hetero_ref_row="version", hetero_ref_rows=[HEAVY_REF, NEAR_REF], hetero_n_refs=2,
                     hetero_ref_scales=[1e9, 1.0, 1.0, 1.0]), "heterodyne", 1),     # a tie: the heavy one is tried first
    ((120.0, 80.0, 0.0, 0.0, 0.05, 0.0, 0.0, -0.1),
     dict(hetero_ref_row="version", hetero_ref_rows=[HEAVY_REF]), "heterodyne", 0),
    # either side of the limit: leakage 0.0037 and 0.0081
    (LIGHT_ROW, dict(hetero_ref_row="version", hetero_ref_rows=[[133.2, 88.8] + [0.0] * 6]), "heterodyne", 0),
    (LIGHT_ROW, dict(hetero_ref_row="version", hetero_ref_rows=[[135.0, 90.0] + [0.0] * 6]), "stock", None),
])
def test_reference_heavier_than_the_row(heavy_event, monkeypatch, row, modes, route, member):
    """Protects: Q, U, V of IMRPhenomD rows lighter than the reference.  Oracle: reference (RIFT's own precompute).

    RIFT's reference of 260 solar masses ends at 156 Hz but for what the time tapers moved.  The ratio of
    a row of 150 multiplied that into ln L errors of 400 to 1700 nat.  A row of 200 is accurate, and keeps
    the fast route although it too has power above 156 Hz.
    """
    cfg = dict(CFG, fmin_template=20.0, reference_freq=20.0, data_start_time=EVENT_TIME - 2.0, hetero_n_bins=5000, **modes)
    for name, val in (("_W_CFG", cfg), ("_W_DATA", heavy_event[0]), ("_W_PSD", heavy_event[1]), ("_W_DT", 1.0 / SRATE),
                      ("_W_DF", 0.25), ("_W_FMAX", FMAX)):
        monkeypatch.setattr(cpre, name, val)
    for name, val in (("_CFG", dict(cfg)), ("_EVS", {}), ("_BANKS", {})):
        monkeypatch.setattr(hetero, name, val)
    packed = hetero.worker((row, {}))[0]
    assert (packed.pop("_route", None), packed.pop("_hetero_ref_idx", None)) == (route, member)
    stock = cpre._worker_precompute_row((row, {}))[0]
    if route != "heterodyne":
        assert _worst_relative_error(stock, packed) == 0.0
        return
    # U and V do not depend on the arrival time, which the two routes round differently
    for det in stock:
        for a, b in zip(stock[det][1:3], packed[det][1:3]):
            assert np.max(np.abs(np.abs(a) - np.abs(b))) < 2e-4 * np.max(np.abs(a))


@pytest.mark.parametrize("over", [{"reference_freq": 100.0}, {"fmin_template": 45.0}, {"q_time_pregrid_factor": 4}])
def test_row_follows_the_lease_settings(workers, over):
    # the first row builds summary data for the run's settings; the second must not reuse them
    stock, het = workers
    assert "_error" not in het((NEAR_ROW, {}))[0]
    err = _worst_relative_error(stock((_aligned(NEAR_ROW), over))[0], het((NEAR_ROW, over))[0])
    print("near-reference relative error with %s %.3e" % (over, err))
    assert err < TOL_NEAR


@pytest.mark.parametrize("approx", ["TaylorF2", "IMRPhenomXHM", "IMRPhenomPv2"])
def test_unchecked_approximants_are_refused(workers, approx):
    with pytest.raises(ValueError, match="supports the approximants"):
        _precompute_pool_setup(cupy_settings({"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW)}),
                               dict(CFG, approx=approx))
    assert "supports the approximants" in workers[1]((REF_ROW, {"approx": approx}))[0]["_error"]


def test_heterodyned_worker_refuses_extra_waveform_arguments(workers):
    _, het = workers
    extra = dict(CFG["extra_waveform_kwargs"], extra_waveform_args={"PhenomXHMReleaseVersion": 122019})
    packed, _ = het((REF_ROW, {"extra_waveform_kwargs": extra}))
    assert "extra LAL waveform arguments" in packed["_error"]


def test_parser_default_configuration_is_accepted(workers):
    # what a rift-run start passes for an ILE line with no waveform options
    _, het = workers
    cfg = cpre.parse_ile_event_config("--cache-file c.cache --channel-name H1=FAKE --psd-file H1=p.xml.gz "
                                      "--event-time 1400000000 --inv-spec-trunc-time 0")
    assert cfg["extra_waveform_kwargs"], "the parser no longer sets a default: revisit the refusal"
    packed, _ = het((REF_ROW, {"extra_waveform_kwargs": cfg["extra_waveform_kwargs"]}))
    assert "_error" not in packed, packed


def test_heterodyned_worker_refuses_inverse_spectrum_truncation(workers):
    _, het = workers
    packed, _ = het((REF_ROW, {"inv_spec_trunc_time": 8.0}))
    assert "inverse-spectrum truncation" in packed["_error"]


def test_precompute_setting_selects_the_worker_and_carries_its_settings():
    base = {"l_max": 2, "approx": "IMRPhenomD"}
    assert _precompute_pool_setup(cupy_settings({}), base) == (base, {})
    st = cupy_settings({"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW)})
    assert st["hetero_n_bins"] == 5000 and st["hetero_ref_row"] == list(REF_ROW)
    cfg, kw = _precompute_pool_setup(st, base)
    assert kw == {"worker_fn": hetero.worker, "worker_init_fn": hetero.worker_init}
    assert cfg == {"l_max": 2, "approx": "IMRPhenomD", "hetero_ref_row": list(REF_ROW), "hetero_n_bins": 5000}
    assert base == {"l_max": 2, "approx": "IMRPhenomD"}
    for bad in ({"precompute": "relbin", "hetero_ref_row": list(REF_ROW)}, {"precompute": "heterodyne"},
                {"hetero_ref_row": list(REF_ROW)}, {"hetero_n_bins": 5000},
                {"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW[:7])},
                {"precompute": "heterodyne", "hetero_ref_row": [0.0] + list(REF_ROW[1:])},
                {"precompute": "heterodyne", "hetero_ref_row": list(REF_ROW), "hetero_n_bins": 8}):
        with pytest.raises(ValueError):
            cupy_settings(bad)

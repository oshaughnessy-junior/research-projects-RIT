"""Tests of integrator "fused" (RIFT/ledger/backends/fused_row.py).  The kernels are compiled for
the host from the CUDA source, so they run without a GPU; test_same_checks_on_the_gpu repeats them with
cupy."""
import ctypes
import importlib.util
import json
import itertools
import math
import os
import shutil
import subprocess
import sys
import tempfile
import weakref
from pathlib import Path

import numpy as np
import pytest

lal = pytest.importorskip("lal")

import test_sky_proposal_and_backends as T
import RIFT.likelihood.factored_likelihood as fl
from RIFT.ledger import resident
from RIFT.ledger.backends import _sky_proposal, cupy_noloop, fused_row
from RIFT.ledger.engine import derive_key_seed
from RIFT.ledger.extrinsic import sidecar_path

DETS, TREF, SRATE = ("H1", "L1", "V1"), 1126259462.391, 1024.0
MODES = [(l, m) for l in (2, 3, 4) for m in range(-l, l + 1)]


class HostKernels:
    """The CUDA source built by the host's C compiler, one thread per draw."""
    xp = np

    def __init__(self):
        cc = shutil.which("cc") or shutil.which("gcc") or shutil.which("clang")
        if cc is None:
            pytest.skip("no C compiler")
        src = (Path(fused_row.__file__).resolve().parents[2] / fused_row.KERNEL_FILE).read_text()
        self._dir = tempfile.TemporaryDirectory()
        c, so = os.path.join(self._dir.name, "k.c"), os.path.join(self._dir.name, "k.so")
        Path(c).write_text(src)
        subprocess.run([cc, "-O2", "-shared", "-fPIC", "-DLEDGER_HOST", c, "-o", so, "-lm"], check=True)
        self._lib = ctypes.CDLL(so)

    def _call(self, fn, args):
        fn.restype = None
        fn(*[ctypes.c_int(int(a)) if isinstance(a, np.int32) else ctypes.c_void_p(a.ctypes.data) for a in args])

    def setup(self, _n, *args):
        self._call(self._lib.draw_setup, args)

    def angles(self, _n, *args, shared_floats):
        self._call(self._lib.draw_angles, args)

    def mix(self, *args, ndet, nlm):
        self._call(self._lib.draw_mix, args)

    def lnL(self, *args, shared_doubles):
        self._call(self._lib.draw_lnL, args)

    def distance(self, *args):
        self._call(self._lib.distance_grid, args)

    def host(self, a):
        return a

    def stack(self, arrs):
        return np.stack(arrs)

    def free_memory(self):
        pass


def _kernels():
    if os.environ.get("RIFT_FUSED_ROW_TEST_GPU"):
        import cupy
        return fused_row.CudaKernels(cupy)
    return HostKernels()


def test_same_checks_on_the_gpu():
    """Protects: every claim of this file for the CUDA build.  Oracle: the other tests of this file, run
    by cupy in a fresh interpreter.  Skips where cupy or a GPU is missing."""
    if os.environ.get("RIFT_FUSED_ROW_TEST_GPU") or importlib.util.find_spec("cupy") is None:
        pytest.skip("already on the GPU, or no cupy")
    env = dict(os.environ, RIFT_FUSED_ROW_TEST_GPU="1")
    if subprocess.run([sys.executable, "-c", "import cupy; cupy.arange(3).sum().get()"], env=env, capture_output=True).returncode:
        pytest.skip("no GPU")
    out = subprocess.run([sys.executable, "-m", "pytest", "-q", "-x", __file__], env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stdout[-4000:]


def _packed(seed, n_time=400):
    """A synthetic intrinsic point: Q a sum of band-limited bursts in 21 modes, U Hermitian positive,
    V symmetric, in the layout of the precompute workers."""
    rng = np.random.default_rng(seed)
    out, n = {}, len(MODES)
    t = np.arange(n_time) / SRATE
    for k, d in enumerate(DETS):
        amp = (rng.normal(size=n) + 1j * rng.normal(size=n)) * np.where(np.abs([m for _, m in MODES]) == 2, 6.0, 1.0)
        f = rng.uniform(40.0, 200.0, n)
        env = np.exp(-0.5 * ((t - t[-1] / 2 - 0.004 * k) / 0.01) ** 2)
        q = env[:, None] * amp * np.exp(2j * np.pi * f * t[:, None])
        h = rng.normal(size=(n, n)) + 1j * rng.normal(size=(n, n))
        s = rng.normal(size=(n, n)) + 1j * rng.normal(size=(n, n))
        out[d] = (np.ascontiguousarray(q), h @ h.conj().T / n + 2.0 * np.eye(n), 0.05 * (s + s.T),
                  TREF - 0.5 * n_time / SRATE, list(MODES))
    return out


@pytest.fixture(scope="module")
def world():
    d = tempfile.mkdtemp(prefix="fused_")
    cfg = {"distance_marginalization": True, "distance_marginalization_lookup_table": os.path.join(d, "lut.npz"),
           "d_min": 10.0, "d_max": 1500.0, "l_max": 4}
    T._build_synthetic_distmarg_lut(cfg["distance_marginalization_lookup_table"], dmin=10.0, dmax=1500.0)
    lut = cupy_noloop.validate_cupy_event_config(cfg)
    yield cfg, lut
    shutil.rmtree(d, ignore_errors=True)


def _fused(world, interp="sinc", pregrid=1, half=0.05, rows_per_call=1, prop=None, bandlimited=False, angle=None,
           dets=DETS, srate=SRATE):
    cfg, lut = dict(world[0], time_interp=interp), world[1]
    tv = fl.marginalization_time_grid(half, 1.0 / srate, xpy=np)
    w = fl._simps_weights(fl.time_quadrature_rule("simpson", np), len(tv), 1.0 / srate, np)
    fr = fused_row.FusedRows(_kernels(), dets, {d: fl._detector_geometry(d, np) for d in dets}, cfg, lut, TREF,
                             lal.GreenwichMeanSiderealTime(TREF), tv, 1.0 / srate, 1.0 / srate / pregrid, w, fl.distMpcRef,
                             fl.SINC_HALFWIDTH_DEFAULT, rows_per_call=rows_per_call, bandlimited=bandlimited,
                             angle_proposal=angle)
    prop = prop or _prop()
    fr.set_sky(prop, prop.R, prop.gmst)
    return fr


def _given(fr, pk, ang):
    return np.asarray(fr.k.host(fr.eval_given(pk, *fr.xp.asarray(ang).T)))


def _prop():
    p = T._blob_ring_proposal()
    p.gmst = float(lal.GreenwichMeanSiderealTime(TREF))
    return p


def _tiled(world, interp, pregrid=1, half=0.05, **cfg):
    """The backend with what initialize sets for its tiled path, on NumPy."""
    cfg, lut = dict(world[0], time_interp=interp, **cfg), world[1]
    be = cupy_noloop.CupyNoLoop2DSkyBackend()
    be._cp, be._fl, be._detectors, be._tref, be._deltaT, be._event_cfg = T._NumpyAsCupy(), fl, DETS, TREF, 1.0 / SRATE, cfg
    be._cp.asnumpy = np.asarray
    be._q_delta_t = 1.0 / SRATE / pregrid if pregrid > 1 else None
    be._ref_dist_si = float(fl.distMpcRef) * 1e6 * float(lal.PC_SI)
    be._tvals_cp = fl.marginalization_time_grid(half, 1.0 / SRATE, xpy=np)
    be._distmarg_fn = cupy_noloop._build_distmarg_cupy(lut, cfg, float(fl.distMpcRef), np)
    return be


def _tiled_lnL(be, pk, ang, **extra):
    """ln L of the draws from the backend's tiled path: the NumPy branch of the NoLoop likelihood."""
    be._cp, xp = np, be._cp
    try:
        return np.asarray(be._eval_uploaded_tile(be._upload_packed_once(pk), *ang.T, **extra))
    finally:
        be._cp = xp


def _noloop(world, pk, ang, interp, pregrid=1, half=0.05, **extra):
    return _tiled_lnL(_tiled(world, interp, pregrid, half), pk, ang, **extra)


def _weaker(pk, a):
    """The point with its signal, and so its SNR, scaled by ``a``."""
    return {d: (a * v[0], *v[1:]) for d, v in pk.items()}


def _angles(n, seed):
    rng = np.random.default_rng(seed)
    return np.stack([rng.uniform(0, 2 * np.pi, n), np.arcsin(rng.uniform(-1, 1, n)), rng.uniform(0, 2 * np.pi, n),
                     np.arccos(rng.uniform(-1, 1, n)), rng.uniform(0, np.pi, n)], axis=1)


@pytest.mark.parametrize("interp,pregrid,half", [("sinc", 1, 0.05), ("cubic", 1, 0.05), ("cubic", 2, 0.05),
                                                 ("nearest", 1, 0.05), ("sinc", 1, 0.32)])
def test_fused_lnL_is_the_noloop_likelihood(world, interp, pregrid, half):
    """Protects: the fused kernel's ln L of a draw is that of the NoLoop likelihood with the backend's
    distance table.  Oracle: reference (DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop on NumPy) at 300
    isotropic draws and three detectors, to 1e-9 nat.  half = 0.32 is a window longer than one segment of
    the kernel and longer than the Q buffer, so the zero extension is covered."""
    pk, ang = _packed(3), _angles(300, 5)
    if pregrid > 1:
        pk = {d: (np.ascontiguousarray(fl.build_reflected_q_pregrid(v[0].T, factor=pregrid, xpy=np)[0].T), *v[1:]) for d, v in pk.items()}
    want = np.asarray(_noloop(world, pk, ang, interp, pregrid, half))
    got = _given(_fused(world, interp=interp, pregrid=pregrid, half=half), pk, ang)
    fin = np.isfinite(want)
    assert fin.sum() > 250 and np.ptp(want[fin]) > 5.0
    assert np.array_equal(fin, np.isfinite(got)) and np.max(np.abs(got[fin] - want[fin])) < 1e-9


def test_for_backend_carries_the_run_s_settings(world, monkeypatch):
    """Protects: the fused integrator built from a backend uses that backend's settings (Q pregrid, time
    rule, the event's own distance range inside the table's, depth rule) and refuses those it does not
    implement (a phase-marginalized table, unknown time rule).  Oracle: reference (the same backend's
    tiled path at the same draws, to 1e-9 nat, where changing the setting moves ln L by far more); for the
    depth rule, a row far below its reference makes the floor's draws and one at its reference makes all."""
    kernels = _kernels()                            # made first: on a GPU this is the class replaced below
    monkeypatch.setattr(fused_row, "CudaKernels", lambda _cp: kernels)
    raw, ang = _packed(3), _angles(200, 6)
    fine = {d: (np.ascontiguousarray(fl.build_reflected_q_pregrid(v[0].T, factor=2, xpy=np)[0].T), *v[1:]) for d, v in raw.items()}
    seen = {}
    for name, pk, interp, pregrid, rule, cfg in (
            ("plain", raw, "cubic", 1, None, {}), ("pregrid", fine, "cubic", 2, None, {}), ("trapezoid", raw, "cubic", 1, "trapezoid", {}),
            ("bandlimited", raw, "cubic", 1, "bandlimited", {}), ("peak-local", raw, "cubic", 1, "peak-local", {}),
            ("distance", raw, "cubic", 1, "simpson", dict(d_min=200.0, d_max=700.0))):
        be = _tiled(world, interp, pregrid, **cfg)
        be._time_quadrature = rule
        want = _tiled_lnL(be, pk, ang)
        got = _given(fused_row.for_backend(be, world[1], 1), pk, ang)
        fin = np.isfinite(want)
        assert fin.sum() > 150 and np.array_equal(fin, np.isfinite(got)) and np.max(np.abs(got[fin] - want[fin])) < 1e-9, name
        seen[name] = np.where(fin, want, 0.0)
    assert all(np.max(np.abs(seen[k] - seen["plain"])) > 1e-4 for k in ("trapezoid", "distance"))

    for attr, val in (("_phase_marginalization", True), ("_time_quadrature", "gauss")):
        be = _tiled(world, "cubic")
        setattr(be, attr, val)
        with pytest.raises(ValueError, match="fail-closed"):
            fused_row.for_backend(be, world[1], 1)

    be = _tiled(world, "sinc")
    prop = be._sky_prop = _prop()
    be._R_net, be._gmst, be._b_tile = prop.R, prop.gmst, 512
    be._fused, be._fetch_packed = fused_row.for_backend(be, world[1], 1), lambda _row: (_weaker(raw, 0.3), 0.0)
    be._target_sigma, be._target_min_draws, be._target_depth = 1e-6, 1024, 20.0
    for ref, n in ((None, 4096), (0.0, 4096), (1000.0, 1024)):
        be._row_ref_raw = ref
        assert fused_row.integrate_row(be, (1, 0, 0), (0.0,), 5, 4096, cupy_noloop.target_sigma_met)[4] == n, ref


def _rows(fr, packs, seeds, n, tile=2048):
    return [fr.finish(st, n, tile) for st in fr.begin(packs, seeds, n)]


@pytest.mark.parametrize("angle", [None, "ridge"])
def test_row_integral_is_the_prior_average_of_the_likelihood(world, angle):
    """Protects: a fused row's evidence is the average of the likelihood over the isotropic prior, so
    the draws, the sky proposal's density and the row sum agree with each other.  Oracle: calibration,
    40 rows of 4096 draws (1024 with the ridge proposal) against 4e5 isotropic draws of the same likelihood, within 4 standard errors;
    and E_q[p/q] = 1 with E_q[f p/q] = E_p[f] for sky and orientation functions f, as in
    test_cupy_sky_draw_matches_numpy_density.  The same with the ridge proposal of the angles."""
    fr = _fused(world, angle=angle)
    pk = _weaker(_packed(3), 0.35)                  # weak enough for prior draws to integrate
    flat = np.concatenate([_given(fr, pk, _angles(100000, 100 + i)) for i in range(4)])
    L = np.where(np.isfinite(flat), np.exp(flat), 0.0)
    want, se_w = L.mean(), L.std() / math.sqrt(len(L))
    lnz = np.array([r[0] for r in _rows(fr, [pk] * 40, list(range(40)), 1024 if angle else 4096)])
    got, se = np.exp(lnz).mean(), np.exp(lnz).std(ddof=1) / math.sqrt(40)
    assert se < 0.05 * want and abs(got - want) < 4.0 * math.hypot(se, se_w), (got, want, se, se_w)

    up = fr.upload([pk])
    _, lpq, ang = fr.evaluate(up, [12345], 0, 20000 if angle else 200000)
    ra, dec, phi, incl, psi = fr.k.host(ang).T
    prop = fr._sky_of
    th, ph = T.equatorial_to_network(ra, dec, prop.R, prop.gmst)
    if angle is None:
        assert np.max(np.abs(-math.log(4 * math.pi) - prop.log_q(np.cos(th), ph) - lpq[0])) < 1e-9
    w = np.exp(lpq[0])
    for f, mean in ((1.0, 1.0), (np.sin(ph), 0.0), (np.cos(ph), 0.0), (np.cos(th), 0.0), ((ph < np.pi) * 1.0, 0.5),
                    (np.cos(incl), 0.0), (np.sin(phi), 0.0), (np.sin(2 * psi), 0.0), (np.cos(2 * psi) * np.cos(ph), 0.0)):
        x = w * f
        assert abs(x.mean() - mean) < 4.0 * x.std() / math.sqrt(len(x)), mean


@pytest.mark.parametrize("angle", [None, "ridge"])
def test_a_row_does_not_depend_on_the_rows_beside_it(world, angle):
    """Protects: a row is fixed by its seed, its point and its draw count: the rows of a call, their
    number and order, the pieces it was evaluated in, and rows evaluated ahead change no bit, so replay
    of one key reproduces a row made in a batch; and rows of different keys use different draws.
    Oracle: metamorphic, bit for bit against the row evaluated alone."""
    fr = _fused(world, angle=angle)
    packs, seeds, n = [_packed(s) for s in range(5)], [11, 12, 13, 14, 15], 1024 if angle else 4096
    alone = [_rows(fr, [p], [s], n)[0] for p, s in zip(packs, seeds)]
    assert _rows(fr, packs, seeds, n) == alone
    assert _rows(fr, packs[::-1], seeds[::-1], n) == alone[::-1]
    old = fused_row.MAX_DRAWS_PER_CALL, fused_row.MIX_BYTES
    try:
        fused_row.MAX_DRAWS_PER_CALL, fused_row.MIX_BYTES = 375 if angle else 1500, 2 ** 20      # groups of draws cut elsewhere, and short ones
        assert _rows(fr, packs, seeds, n) == alone
    finally:
        fused_row.MAX_DRAWS_PER_CALL, fused_row.MIX_BYTES = old
    # draws: the same key repeats them, another key shares none
    # (the ridge proposal of the angles reads the point too, so there the points change places with the keys)
    a = [fr.k.host(fr.evaluate(fr.upload(packs[:2][::s if angle else 1]), sd, 0, 512)[2]).reshape(2, 512, 5)
         for s, sd in ((1, [11, 12]), (-1, [12, 11]))]
    assert np.array_equal(a[0][0], a[1][1]) and np.array_equal(a[0][1], a[1][0])
    assert not np.isin(a[0][0], a[0][1]).any()


def _angle_draws(fr, pk, point, n, seed=3):
    """n draws of the ridge proposal at one (ra, dec): their angles (n, 5) and ln p/q."""
    xp, up = fr.xp, fr.upload([pk])
    fr.evaluate(up, [1], 0, 1)                      # sets the run's mode count
    ang, lw = xp.asarray(np.tile([point[0], point[1], 0.0, 0.0, 0.0], (n, 1))), xp.zeros(n)
    fr._draw_angles(xp.asarray(fr.run.view(np.uint8)), up, xp.asarray(np.array([seed], dtype=np.uint64)), n, n, 0, ang, lw)
    return fr.k.host(ang), fr.k.host(lw)


@pytest.mark.parametrize("scale,modes,floor", [(1.0, None, 0.2), (3.0, None, 0.2), (3.0, [(2, -2), (2, 2)], 0.03), (0.0, None, 0.9)])
def test_ridge_proposal_integrates_the_orientation(world, scale, modes, floor):
    """Protects: at one sky position the ridge proposal's draws and densities give the integral of the
    likelihood over inclination, phase and polarization, whatever the SNR and the mode content, and
    place many draws where it is large.  Oracle: reference (Gauss-Legendre in cos(inclination) times
    a periodic grid in both angles, of the same likelihood) within 5 standard errors, and an
    effective-sample fraction above ``floor``, where prior draws have 0.0001 to 0.05; without data
    (scale 0) the likelihood is flat.  A proposal with the wrong sign of an angle has a fraction near zero."""
    fr, pk = _fused(world, interp="cubic", angle="ridge"), _weaker(_packed(3), scale)
    if modes:
        at = [MODES.index(lm) for lm in modes]
        pk = {d: (np.ascontiguousarray(v[0][:, at]), np.ascontiguousarray(v[1][np.ix_(at, at)]),
                  np.ascontiguousarray(v[2][np.ix_(at, at)]), v[3], modes) for d, v in pk.items()}
    n = 40000
    ang, lw = _angle_draws(fr, pk, (1.1, 0.4), n)
    assert np.all((ang[:, 2] >= 0) & (ang[:, 2] < 2 * np.pi) & (ang[:, 4] >= 0) & (ang[:, 4] < np.pi))
    assert np.isfinite(ang).all() and np.isfinite(lw).all() and lw.max() < math.log(10.0) + 1e-6    # a tenth is from the prior
    assert abs(np.mean(np.exp(lw)) - 1.0) < 5.0 * np.std(np.exp(lw)) / math.sqrt(n) + 1e-6
    for f in (np.cos(ang[:, 3]), np.sin(ang[:, 2]), np.sin(2 * ang[:, 4]), np.cos(2 * ang[:, 4]) * np.cos(ang[:, 2])):
        x = np.exp(lw) * f                          # E_q[f p / q] = E_p[f] = 0
        assert abs(x.mean()) < 5.0 * x.std() / math.sqrt(n)

    def grid_of(lo, hi, nc, m):
        """(ln L, weights) on nc Gauss-Legendre nodes in cos(inclination) over [lo, hi] and m x m angles."""
        xg, wg = np.polynomial.legendre.leggauss(nc)
        c, phi, psi = (x.ravel() for x in np.meshgrid(0.5 * (hi - lo) * xg + 0.5 * (hi + lo), 2 * np.pi * np.arange(m) / m,
                                                      np.pi * np.arange(m) / m, indexing="ij"))
        v = _given(fr, pk, np.stack([np.full(len(c), 1.1), np.full(len(c), 0.4), phi, np.arccos(c), psi], axis=1))
        return np.where(np.isfinite(v), v, -np.inf), 0.5 * (hi - lo) * xg + 0.5 * (hi + lo), 0.25 * (hi - lo) * wg

    coarse, c, _ = grid_of(-1.0, 1.0, 32, 36)       # then a grid that resolves the peak, over the views that matter
    near = c[coarse.reshape(32, -1).max(axis=1) > coarse.max() - 12.0]
    lo, hi = max(-1.0, near.min() - 0.06), min(1.0, near.max() + 0.06)
    grid, _, wc = grid_of(lo, hi, 24, 140 if scale > 1.0 else 40)
    lnL = _given(fr, pk, ang)
    top = grid[np.isfinite(grid)].max()
    want = np.dot(wc, np.exp(grid - top).reshape(24, -1).mean(axis=1))
    w = np.where(np.isfinite(lnL), np.exp(lnL + lw - top), 0.0)
    print("scale", scale, "SNR", math.sqrt(2 * max(top, 0.0)), "fraction", w.sum() ** 2 / (w ** 2).sum() / n, "ratio", w.mean() / want, "+-", w.std() / math.sqrt(n) / want)
    assert abs(w.mean() - want) < 5.0 * w.std() / math.sqrt(n) + 1e-6 * want
    assert w.sum() ** 2 / (w ** 2).sum() / n > floor


def test_ridge_proposal_shared_memory():
    """Protects: the wrapper asks for the scratch the kernel uses, and a mode set that does not fit a GPU block's
    shared memory is refused by name, not by a launch error.  Oracle: the kernel file's own size, for every l_max."""
    from types import SimpleNamespace

    size = HostKernels()._lib.angle_shared
    for l, ndet in itertools.product(range(2, 9), (1, 3, 6)):
        nlm = (l + 1) ** 2 - 4
        assert fused_row.angle_shared(nlm, ndet, l) == size(nlm, ndet, l, fused_row.ANGLE_NODES, fused_row.ANGLE_TIMES)
    asked = []
    k = SimpleNamespace(_angles=lambda *a, shared_mem: asked.append(shared_mem))
    fused_row.CudaKernels.angles(k, 1, shared_floats=fused_row.angle_shared(60, 6, 7))
    assert asked[0] <= fused_row.SHARED_BYTES
    with pytest.raises(ValueError, match="l_max"):
        fused_row.CudaKernels.angles(k, 1, shared_floats=fused_row.angle_shared(77, 3, 8))


def test_ridge_proposal_finds_an_inclined_precessing_signal(world):
    """Protects: the search for the peak time looks at intermediate inclinations.  A precessing signal seen
    at 1.45 rad peaks at another time in the face-on and the edge-on views, and a search over those views alone gave a
    fraction near zero.  Oracle: calibration, the effective-sample fraction at the signal's own sky."""
    import lalsimulation as lalsim
    import RIFT.lalsimutils as lsu

    P = lsu.ChooseWaveformParams(m1=36.0 * lal.MSUN_SI, m2=20.0 * lal.MSUN_SI)
    P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z = 0.5, 0.2, 0.1, 0.0, 0.3, -0.1
    P.incl, P.phiref, P.psi, P.phi, P.theta = 1.45, 0.7, 1.1, 1.95, -1.27
    P.approx, P.radec, P.dist = lalsim.IMRPhenomXPHM, True, 1e9 * lal.PC_SI
    P.fmin = P.fref = 20.0
    P.tref, P.deltaT, P.deltaF, srate = TREF, 1.0 / 2048, 0.25, 2048.0
    psd, dets, data = lalsim.SimNoisePSDaLIGOZeroDetHighPower, ("H1", "L1"), {}
    ip = lsu.ComplexIP(20.0, 900.0, srate / 2, P.deltaF, psd, True, False, 0.0)
    for scale in (1.0, None):                       # the second pass at the distance of SNR 24
        if scale is None:
            P.dist *= math.sqrt(sum(ip.norm(x) ** 2 for x in data.values())) / 24.0
        for P.detector in dets:
            data[P.detector] = lsu.non_herm_hoff(P)
    T0 = P.manual_copy()
    T0.radec, T0.dist = False, fl.distMpcRef * 1e6 * lal.PC_SI
    T0.incl = T0.phiref = T0.psi = T0.theta = T0.phi = 0.0
    interp, U, V, rho, _, _ = fl.PrecomputeLikelihoodTerms(TREF, 0.1, T0, data, {d: psd for d in dets}, 4, 900.0, True, False, 0.0,
                                                           verbose=False, quiet=True, skip_interpolation=True)
    pk = {}
    for d in dets:
        lms, _, _, u, v, q, _, epoch = fl.PackLikelihoodDataStructuresAsArrays(list(rho[d]), interp[d], rho[d], U[d], V[d])
        pk[d] = (np.ascontiguousarray(np.asarray(q, complex).T), np.ascontiguousarray(np.asarray(u, complex)),
                 np.ascontiguousarray(np.asarray(v, complex)), float(epoch), [tuple(int(x) for x in lm) for lm in lms])
    fr = _fused(world, interp="cubic", angle="ridge", dets=dets, srate=srate)
    n = 4000
    ang, lw = _angle_draws(fr, pk, (1.95, -1.27), n)
    t = _given(fr, pk, ang) + lw
    w = np.exp(np.where(np.isfinite(t), t, -np.inf) - t[np.isfinite(t)].max())
    print("inclined precessing: fraction", w.sum() ** 2 / (w ** 2).sum() / n)
    assert w.sum() ** 2 / (w ** 2).sum() / n > 0.3


def test_prune_floor_allows_for_the_orientation_weight(world):
    """Protects: bandlimited_prune_nats with the ridge proposal skips no draw whose ln L + ln p/q is within
    the stated nats of the reference: the floor on ln L allows for the largest weight of the sky and of the
    orientation.  Oracle: the weights of 20000 drawn points, and the exact floor without the option."""
    pk, floor = _weaker(_packed(3), 0.45), {}
    for angle in (None, "ridge"):
        fr = _fused(world, angle=angle)
        fr._prune_nats = 25.0
        be = _backend(fr, {}, 2048)
        be._version_reference = lambda _v: 100.0
        floor[angle] = fused_row._row_prune_floor(be, fr, (2, 0, 0))
        assert fr.evaluate(fr.upload([pk]), [5], 0, 20000)[1].max() <= 75.0 - floor[angle] + 1e-6
    assert abs(floor[None] - 75.0 - math.log(fr._sky_of.w_prior)) < 1e-12
    assert abs(floor["ridge"] - floor[None] - math.log(fused_row.ANGLE_UNIFORM)) < 1e-12


def test_ridge_proposal_outside_the_data(world):
    """Protects: a draw whose arrival times leave the Q buffer still gets angles and a finite weight.
    Oracle: the prior, which is what the proposal must fall back to without any sample."""
    fr = _fused(world, interp="cubic", angle="ridge")
    pk = {d: (*v[:3], v[3] + 10.0, v[4]) for d, v in _packed(3).items()}
    ang, lw = _angle_draws(fr, pk, (1.1, 0.4), 4000)
    assert np.isfinite(ang).all() and np.isfinite(lw).all()
    assert abs(np.mean(np.exp(lw)) - 1.0) < 0.1


def _pilot(world, angle, packs, run_dir, monkeypatch, n=8192, stages=2):
    """A backend that fitted its sky proposal to the points ``packs``, and the pilot's kept draws."""
    kept = []

    def keeping(*a, **kw):
        out = _sky_proposal.run_pilot(*a, keep_draws=True, **kw)
        kept.extend(out[2])
        return out

    monkeypatch.setattr(cupy_noloop, "run_pilot", keeping)
    fr = _fused(world, interp="cubic", angle=angle)
    be = _backend(fr, {}, 2048)
    be._cp = T._NumpyAsCupy() if fr.xp is np else fr.xp
    be._cp.asnumpy = fr.k.host
    be._R_net_cp, be._sky_prop, be._run_dir = fr.xp.asarray(be._R_net), None, str(run_dir)
    be._run_seed, be._pilot = 7, dict(be._pilot, pilot_draws=n, pilot_stages=stages, pilot_resample=4000)
    be._fit_sky_proposal_from_pilot([((float(i),), pk) for i, pk in enumerate(packs)])
    return be, kept


def test_pilot_without_an_angle_proposal_is_unchanged(world, tmp_path, monkeypatch):
    """Protects: with the option off the pilot draws its orientations from the prior and fits what it
    fitted before the option existed, and its record names no new setting.  Oracle: reference, bit for
    bit (run_pilot with the given-angle likelihood of its own prior draws)."""
    pk = _weaker(_packed(3), 0.5)
    be, _ = _pilot(world, None, [pk], tmp_path, monkeypatch)
    R, gmst, fr = be._R_net, be._gmst, be._fused

    def lnL(p, d):
        ra, dec = _sky_proposal.network_to_equatorial(np.arccos(d["ct"]), d["ph"], R, gmst)
        return _given(fr, p, np.stack([ra, dec, d["phi_orb"], d["incl"], d["psi"]], axis=1))

    want = _sky_proposal.run_pilot([((0.0,), pk)], lnL, be._pilot, 7, R, gmst, direct=True)[0]
    got = be._sky_prop.to_dict()
    if fr.xp is np:
        assert got == want.to_dict()
    assert "angle_proposal" not in be.fit_settings()


def test_pilot_with_the_ridge_proposal_weighs_its_draws_by_the_integrand(world, tmp_path, monkeypatch):
    """Protects: with the option on, each stage's pilot weights, ln L + ln p/q of the sky and of the
    orientation, average to the evidence, so the sky proposal is fitted to the sky posterior; more
    of the stage-1 draws count than with prior orientations; and the pieces a point is evaluated in change
    no bit.  Oracle: calibration (4e5 isotropic draws, within 4 standard errors) for a point weak
    enough for prior draws; metamorphic (smaller calls)."""
    pk = _weaker(_packed(3), 0.45)
    be, kept = _pilot(world, "ridge", [pk], tmp_path / "a", monkeypatch, n=20000)
    flat = np.concatenate([_given(be._fused, pk, _angles(100000, 100 + i)) for i in range(4)])
    L = np.where(np.isfinite(flat), np.exp(flat), 0.0)
    assert len(kept) == 2
    for (d,) in kept:
        w = np.where(np.isfinite(d["log_w"]), np.exp(d["log_w"]), 0.0)
        se = math.hypot(w.std() / math.sqrt(len(w)), L.std() / math.sqrt(len(L)))
        assert se < 0.05 * L.mean() and abs(w.mean() - L.mean()) < 4.0 * se, (w.mean(), L.mean(), se)
    prior = _pilot(world, None, [pk], tmp_path / "b", monkeypatch, n=20000)[0]
    kish = [b._pilot_diagnostics["stages"][0]["kish_neff_per_point"][0] for b in (be, prior)]
    assert kish[0] > 2.0 * kish[1], kish
    monkeypatch.setattr(fused_row, "MAX_DRAWS_PER_CALL", 3000)
    assert _pilot(world, "ridge", [pk], tmp_path / "c", monkeypatch, n=20000)[0]._sky_prop.to_dict() == be._sky_prop.to_dict()


def test_pilot_records_its_angle_proposal(world, tmp_path, monkeypatch):
    """Protects: the proposal file names the angle proposal its pilot used; a run with the option
    set otherwise refuses the file; the same run seed writes the same proposal again, and verify knows it
    by its hash; without the option there are no oriented draws.  Oracle: the exact records."""
    packs = [_weaker(_packed(3), 0.5), _weaker(_packed(4), 0.5)]
    on, _ = _pilot(world, "ridge", packs, tmp_path / "a", monkeypatch, n=4096)
    off, _ = _pilot(world, None, packs, tmp_path / "b", monkeypatch, n=4096)
    again, _ = _pilot(world, "ridge", packs, tmp_path / "c", monkeypatch, n=4096)
    files = [be._artifact_proposal_path() for be in (on, off, again)]
    recs = [json.load(open(f)) for f in files]
    assert recs[0]["fit_settings"] == dict(recs[1]["fit_settings"], angle_proposal="ridge")
    for be, other in ((on, files[1]), (off, files[0])):
        with pytest.raises(RuntimeError, match="fail-closed"):
            _sky_proposal.load_proposal_file(other, be.fit_settings())
    assert {k: v for k, v in recs[0].items() if k != "pilot"} == {k: v for k, v in recs[2].items() if k != "pilot"}
    assert _sky_proposal.load_proposal_file(files[0], again.fit_settings()).to_dict() == on._sky_prop.to_dict()
    rows = {(1, 0, 0): {"sky": on._sky_prop.source_sha16}}
    assert _sky_proposal.verify_sky_records(str(tmp_path / "a"), rows, {})["ok"]
    assert not _sky_proposal.verify_sky_records(str(tmp_path / "b"), rows, {})["ok"]
    with pytest.raises(ValueError, match="fail-closed"):
        off._fused.eval_oriented(packs[0], np.zeros(1), np.zeros(1), 1)


class _Pool:
    """A precompute pool that serves made-up points and records the order they were taken in."""

    def __init__(self, packs):
        self.packs, self.taken = packs, []

    def start_lease(self, rows, lease_overrides=None):
        self.rows = list(rows)

    def get_row(self, idx):
        self.taken.append(idx)
        return self.packs[self.rows[idx]], 0.5


def _backend(fr, packs, tile, target=None, floor=0, k=None):
    """The CuPy backend after initialize, with the kernels of ``fr`` and points from ``packs``."""
    be = cupy_noloop.CupyNoLoop2DSkyBackend()
    be._cp, be._event_cfg, be._pool, be._fused, be._b_tile = T._NumpyAsCupy(), {"manual_logarithm_offset": 0.0}, _Pool(packs), fr, tile
    be._sky_prop = fr._sky_of
    be._R_net, be._R_net_cp, be._gmst = be._sky_prop.R, be._sky_prop.R, be._sky_prop.gmst
    be._target_sigma, be._target_min_draws, be._extr_k, be._extr_kinds = target, floor, k, {1: True, 2: True}
    be._run_dir = "unused" if k else None
    be._load_frozen_sky_proposal_if_present = lambda: None

    def rows_extr(slots_by_row, rngs, kappa, rho):
        """Each row's draws as the time and distance step sees them: its slots, its uniforms, its terms."""
        kappa, rho, n = fr.k.host(kappa), fr.k.host(rho), len(slots_by_row)
        assert kappa.shape == (n * k, fr.run["npts"][0]) and rho.shape == (n * k,) and len(rngs) == n
        return [dict({m: v.tolist() for m, v in sl.items()}, u=rng.random((k, 2)).tolist(),
                     kappa=kappa[r * k:(r + 1) * k].tolist(), rho=rho[r * k:(r + 1) * k].tolist())
                for r, (sl, rng) in enumerate(zip(slots_by_row, rngs))]

    be._extrinsic_draws_rows, be._extr_batched = rows_extr, True
    return be


def _run_lease(be, packs, versions, n_max, tmp, index=None):
    """The lease of points ``packs`` through resident.execute_lease: its shard rows and extrinsic lines."""
    pts, index = list(packs), index or list(range(len(packs)))
    dat, keys, shard = (os.path.join(tmp, "lease" + e) for e in (".dat", ".json", ".jsonl"))
    T._controller_lease_file(dat, np.array(pts))
    Path(keys).write_text(json.dumps(dict(version=versions[0], versions=versions, seed=99, n_max_samples=n_max, keys=[[0, i] for i in index])))
    resident.execute_lease(be, dat, keys, shard)
    rows, extr = ([json.loads(x) for x in open(f)] if os.path.exists(f) else [] for f in (shard, sidecar_path(shard)))
    for f in (shard, sidecar_path(shard)):
        if os.path.exists(f):
            os.remove(f)
    return [{k: v for k, v in r.items() if k not in ("t_pre", "t_int", "t_like")} for r in rows], extr


_TARGET = 0.11


def test_lease_rows_ahead_target_sigma_and_failures(world, tmp_path):
    """Protects: a lease run with several rows per call writes the shard lines, and hands the extrinsic
    step the kept draws, terms and uniforms, of one row per call bit for bit; it does call the kernels for
    several rows, takes each row's precompute once and in order, never mixes versions in a call, and keeps
    a failed precompute to its own row; with a target sigma a row is the fixed row cut at its first tile
    end past the floor within target.  Oracle: metamorphic (one row per call; the fixed row at n_max = the
    draws made), through resident.execute_lease and the backend."""
    pts = [(30.0 + j, 20.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0) for j in range(7)]
    packs = {p: _weaker(_packed(j % 4), 0.2 + 0.05 * j) for j, p in enumerate(pts)}
    packs[pts[3]] = {"_error": "bad point"}
    vers, tmp = [1, 1, 1, 1, 1, 2, 2], str(tmp_path)
    sd = [derive_key_seed(99, v, 0, j) for j, v in enumerate(vers)]
    out = {}
    for k in (1, 3):
        fr = _fused(world, rows_per_call=k)
        calls = []
        begin = fr.begin
        fr.begin = lambda p, s, n: (calls.append(list(s)), begin(p, s, n))[1]
        for name, tgt, floor in (("fixed", None, 0), ("target", _TARGET, 2048)):
            calls.clear()
            be = _backend(fr, packs, 512, tgt, floor, k=3)
            out[k, name] = _run_lease(be, packs, vers, 4096, tmp)
            assert be._pool.taken == list(range(7)) and not fr._ahead and not fr._fetched
            assert calls == ([[x] for j, x in enumerate(sd) if j != 3] if k == 1 else [sd[:3], sd[4:5], sd[5:]])
    for name in ("fixed", "target"):
        rows, extr = out[1, name]
        assert (rows, extr) == out[3, name]
        assert [r["status"] for r in rows] == ["OK"] * 3 + ["FAILED"] + ["OK"] * 3 and rows[3]["reason"] == "bad point"
        assert [r["key_seed"] for r in rows] == sd
        assert [x["i"] for x in extr] == [0, 1, 2, 4, 5, 6] and not any("error" in x for x in extr)
    made = [r["ntotal"] for r in out[1, "target"][0] if r["status"] == "OK"]
    assert 2048 == min(made) < max(made)
    early = [_rows(_fused(world), [packs[p]], [s], 1536, 512)[0] for p, s in zip(pts, sd) if p != pts[3]]
    assert any(cupy_noloop.target_sigma_met(sw, sw2, 1536, _TARGET)[0] for _, sw, sw2, _ in early)      # the floor binds
    for j, r in enumerate(out[1, "target"][0]):
        if r["status"] == "OK":
            again = _run_lease(_backend(_fused(world), packs, 512), {pts[j]: 0}, [vers[j]], r["ntotal"], tmp, index=[j])[0][0]
            assert (again["lnL"], again["sigma"], again["effsamp"]) == (r["lnL"], r["sigma"], r["effsamp"])
            assert r["ntotal"] == 4096 or r["sigma"] <= _TARGET


def test_a_failure_in_a_shared_call_is_charged_to_its_own_row(world, tmp_path):
    """Protects: an exception raised by one row of a call of several leaves the worker while that row is
    the one in flight, after the rows before it are written, unchanged; and no precompute is asked for
    twice.  Oracle: the in-flight file, and the same lease one row per call."""
    pts = [(30.0 + j, 20.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0) for j in range(5)]
    packs, tmp = {p: _packed(j % 4) for j, p in enumerate(pts)}, str(tmp_path)
    good = _run_lease(_backend(_fused(world), packs, 512), packs, [1] * 5, 1024, tmp)[0]
    bad_seed = derive_key_seed(99, 1, 0, 3)
    fr = _fused(world, rows_per_call=5)
    begin = fr.begin

    sizes = []

    def failing(p, seeds, n):
        sizes.append(len(seeds))
        if bad_seed in seeds:
            raise RuntimeError("out of memory")
        return begin(p, seeds, n)

    fr.begin = failing
    be = _backend(fr, packs, 512)
    with pytest.raises(RuntimeError, match="out of memory"):
        _run_lease(be, packs, [1] * 5, 1024, tmp)
    shard = os.path.join(tmp, "lease.jsonl")
    assert json.loads(open(shard + ".inflight").read())["key"] == [1, 0, 3]
    rows = [{k: v for k, v in json.loads(x).items() if k not in ("t_pre", "t_int", "t_like")} for x in open(shard)]
    assert rows == good[:3] and sorted(be._pool.taken) == list(range(5)) and sizes == [5, 1, 1, 1, 1]


def test_a_call_out_of_memory_leaves_none_of_its_arrays_to_the_retry(world, tmp_path):
    """Protects: when a call of several rows runs out of memory, in a kernel or after some of its rows are
    summed, the first row's retry starts with none of that call's arrays alive; the lease's rows and
    extrinsic lines are those of one row per call; and the next lease shares calls again.
    Oracle: weak references to every array the call made; the same lease one row per call."""
    pts = [(30.0 + j, 20.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0) for j in range(4)]
    packs, tmp = {p: _packed(j) for j, p in enumerate(pts)}, str(tmp_path)
    good = _run_lease(_backend(_fused(world), packs, 512, k=3), packs, [1] * 4, 1024, tmp)
    for where, call in (("lnL", 1), ("finish", 3)):
        fr = _fused(world, rows_per_call=4)
        refs, sizes, alive, count, freed = [], [], [], [], []

        class Recording:                            # xp, remembering what empty makes
            def __getattr__(self, name, xp=fr.xp):
                return getattr(xp, name)

            def empty(self, *a, xp=fr.xp, **kw):
                refs.append(weakref.ref(out := xp.empty(*a, **kw)))
                return out

        def stack(arrs, real=fr.k.stack):
            refs.append(weakref.ref(out := real(arrs)))
            return out

        def failing(*a, real=getattr(fr.k if where == "lnL" else fr, where), **kw):
            count.append(1)
            if len(count) == call:
                raise MemoryError("Out of memory allocating 268435456 bytes")
            return real(*a, **kw)

        def begin(p, seeds, n, real=fr.begin):
            sizes.append(len(seeds))
            if len(sizes) == 2:
                alive.extend(r().shape for r in refs if r() is not None)
            return real(p, seeds, n)

        def free_memory(real=fr.k.free_memory):
            freed.append(len(sizes))
            real()

        setattr(fr.k if where == "lnL" else fr, where, failing)
        fr.xp, fr.k.stack, fr.begin, fr.k.free_memory = Recording(), stack, begin, free_memory
        be = _backend(fr, packs, 512, k=3)
        assert _run_lease(be, packs, [1] * 4, 1024, tmp) == good, where
        assert len(refs) > 8 and not alive and freed == [1], (where, len(refs), alive, freed)
        assert sizes == [4, 1, 1, 1, 1] and be._pool.taken == [0, 1, 2, 3] and not fr._fetched, (where, sizes)
        sizes.clear()
        assert _run_lease(be, packs, [1] * 4, 1024, tmp) == good and sizes == [4], where


def test_kept_extrinsic_draws_follow_the_row_weights(world):
    """Protects: the draws a fused row keeps are its own draws, chosen in proportion to their weights.
    Oracle: reference: each kept point's ln L from the row's likelihood at the kept angles, and the kept
    points' mean of cos(incl) against the row's weighted mean, within 4 standard errors (4000 slots);
    kappa(t) and rho at kept points, which their time and distance draws start from, against the NoLoop
    likelihood's to 1e-10."""
    fr, pk = _fused(world), _packed(2)
    be = _backend(fr, None, 1024, k=4000)
    be._fetch_packed, be._extr_rng = lambda _row: (pk, 0.0), np.random.default_rng(0)
    fused_row.integrate_row(be, (1, 0, 0), (0.0,), 77, 8192, cupy_noloop.target_sigma_met)
    s = be._extr_slots
    assert np.allclose(_given(fr, pk, np.stack([s[k] for k in ("ra", "dec", "phiorb", "incl", "psi")], axis=1)), s["lnL_marg"], atol=1e-12)
    # the two terms of ln L(t, D) that the time and distance draws start from
    sl = {n: v[:50] for n, v in s.items()}
    kappa, rho = (np.asarray(fr.k.host(a)) for a in fr.kappa_rho(be._row_uploaded, [sl]))
    got = {}
    _noloop(world, pk, np.stack([sl[n] for n in ("ra", "dec", "phiorb", "incl", "psi")], axis=1), "sinc",
            loglikelihood=lambda k, r: got.update(kappa=np.array(k), rho=np.array(r[:, 0])) or k, return_lnLt=True)
    assert np.allclose(kappa, got["kappa"], rtol=0, atol=1e-10) and np.allclose(rho, got["rho"], rtol=1e-12)
    ln, lw, ang = fr.evaluate(fr.upload([pk]), [77], 0, 8192)
    w = np.exp(ln[0] + lw[0] - np.max(ln[0] + lw[0]))
    x, y = np.cos(fr.k.host(ang)[:, 3]), np.cos(s["incl"])
    assert abs(y.mean() - np.sum(w * x) / w.sum()) < 4.0 * y.std() / math.sqrt(4000)


def test_kept_draws_are_read_once_and_finished_at_their_own_point(world, monkeypatch):
    """Protects: a fused row reads the angles of its kept draws from the device once, after its last
    tile, and they are still the draws the reservoir chose; and each draw's time and distance, by
    either extrinsic_method, belong to that draw's own angles.
    Oracle: reference.  The reservoir run tile by tile on the whole row's draws, evaluated in one piece, with
    the angles of every take gathered at the time: equal to the last bit, for a row held in 6 pieces that
    tiles straddle.  And lnL_draw against kappa(t) x - rho x^2 / 2 with kappa and rho of each draw evaluated alone,
    to 1e-8, at times and distances that differ between the draws."""
    from RIFT.ledger.extrinsic import _reflected_bandlimited_value, distance_log_density, reservoir_step

    fr, pk, k, n, tile = _fused(world), _packed(2), 16, 8192, 1000
    ln, lw, ang = fr.evaluate(fr.upload([pk]), [77], 0, n)
    tot, ang = ln[0] + lw[0], np.asarray(fr.k.host(ang))
    rng, want, s_old, m = np.random.default_rng([77, cupy_noloop._EXTR_STREAM]), np.empty((k, 6)), 0.0, -np.inf
    for s0 in range(0, n, tile):
        t = tot[s0:s0 + tile]
        m_new = max(m, t.max())
        wc, s_old = np.exp(t - m_new), s_old * math.exp(m - m_new)
        take, idx = reservoir_step(rng, k, s_old, wc)
        if idx is not None:
            want[take] = np.column_stack([ang[s0 + idx], ln[0][s0 + idx]])
        s_old, m = s_old + wc.sum(), m_new

    be = _backend(fr, None, tile, k=k)
    be._fetch_packed, be._extr_rng, be._extr_batched = lambda _row: (pk, 0.0), np.random.default_rng(0), False
    monkeypatch.setattr(fused_row, "MAX_DRAWS_PER_CALL", 1500)
    reads, host = [], fr.k.host
    monkeypatch.setattr(fr.k, "host", lambda a: reads.append(a.shape) or host(a))
    fused_row.integrate_row(be, (1, 0, 0), (0.0,), 77, n, cupy_noloop.target_sigma_met)
    assert 1 <= sum(sh[-1] == 5 for sh in reads) <= 6, reads
    kept = be._extr_slots
    np.testing.assert_array_equal(np.stack([kept[name] for name in be._EXTR_NAMES], axis=1), want)

    # time and distance by the backend's own two methods
    cfg, xp = world[0], fr.xp
    del be._extrinsic_draws_rows                    # the stand-in of _backend
    be._fl, be._extr_lut, be._event_cfg = fl, world[1], dict(cfg)
    be._cp = xp if xp is not np else be._cp
    be._tvals_cp = fl.marginalization_time_grid(0.05, 1.0 / SRATE, xpy=np)
    be._distmarg_fn = cupy_noloop._build_distmarg_cupy(world[1], cfg, float(fl.distMpcRef), xp)
    be._ln_dprior = distance_log_density("Euclidean", cfg["d_min"], cfg["d_max"])
    after = be._extr_rng.bit_generator.state
    for batched in (False, True):
        be._extr_batched, be._extr_rng.bit_generator.state = batched, after
        out = be._extrinsic_draws(be._row_uploaded)
        assert len(set(out["tgeo"])) > k // 2 and len(set(out["dist"])) > k // 2
        for j in range(k):
            one = {name: kept[name][j:j + 1] for name in be._EXTR_NAMES}
            assert all(out[name][j] == one[name][0] for name in ("ra", "dec", "phiorb", "incl", "psi"))
            kappa, rho = (np.asarray(host(a)) for a in fr.kappa_rho(be._row_uploaded, [one]))
            x = float(fl.distMpcRef) / out["dist"][j]
            at = _reflected_bandlimited_value(kappa[0], (out["tgeo"][j] - be._tvals_cp[0]) * SRATE)
            assert abs(at * x - 0.5 * rho[0] * x * x - out["lnL_draw"][j]) < 1e-8, (batched, j)


def test_bandlimited_sinc_matches_noloop_and_replays(world):
    """Compare the same angles against NoLoop. A fixed-grid substitution must fail.
    The same row must replay exactly alone and across the four-row batch boundary."""
    from RIFT.likelihood import time_marginalization_quadrature as tq

    fr = _fused(world, bandlimited=True)
    packs = [_packed(i) for i in range(5)]
    ang = _angles(256, 11)
    be = _tiled(world, "sinc")
    coarse = _tiled_lnL(be, packs[0], ang)
    be._time_quadrature = "bandlimited"
    want = _tiled_lnL(be, packs[0], ang)
    got = _given(fr, packs[0], ang)
    assert tq.last_report()["n_refined_rows"] > 0
    assert np.max(np.abs(want[np.isfinite(want)] - coarse[np.isfinite(want)])) > 1e-4
    np.testing.assert_allclose(got, want, rtol=0, atol=1e-9, equal_nan=False)
    seeds = list(range(11, 16))
    alone = [_rows(fr, [pk], [seed], 129)[0] for pk, seed in zip(packs, seeds)]
    assert _rows(fr, packs, seeds, 129) == alone
    assert _rows(fr, packs[::-1], seeds[::-1], 129) == alone[::-1]


def test_bandlimited_target_extension_bounds_work_and_keeps_tile(world, monkeypatch):
    """A large target-sigma tile must not allocate the whole draw-by-time matrix.
    Subdivision must preserve the draw indices, tile reduction and stop decision."""
    fr = _fused(world, bandlimited=True)
    pk = _packed(11)
    tile = 129
    evaluate = fr.evaluate
    calls = []

    def record(up, seeds, i0, n, **kwargs):
        calls.append((i0, n))
        return evaluate(up, seeds, i0, n, **kwargs)

    monkeypatch.setattr(fr, "evaluate", record)
    monkeypatch.setattr(fused_row, "BANDLIMITED_DRAWS", 64)
    state = fr.begin([pk], [37], tile)[0]
    got = fr.finish(state, 3 * tile, tile, stop=lambda sw, sw2, m, n: n == 2 * tile)
    assert calls == [(0, 64), (64, 64), (128, 1), (129, 64), (193, 64), (257, 1)]
    expected = _rows(fr, [pk], [37], 2 * tile, tile)[0]
    np.testing.assert_allclose(got, expected, rtol=1e-12, atol=1e-12)


def test_bandlimited_pregrid_and_kept_correlations(world):
    """Exercise a long, partly zero-extended window and a refined Q grid.
    Conditional reconstruction must receive the original samples, without quadrature."""
    raw = _packed(17)
    fine = {d: (np.ascontiguousarray(fl.build_reflected_q_pregrid(v[0].T, factor=2, xpy=np)[0].T), *v[1:])
            for d, v in raw.items()}
    ang = _angles(33, 9)
    be = _tiled(world, "cubic", 2, half=0.32)
    be._time_quadrature = "bandlimited"
    fr = _fused(world, "cubic", 2, half=0.32, bandlimited=True)
    np.testing.assert_allclose(_given(fr, fine, ang), _tiled_lnL(be, fine, ang), rtol=0, atol=1e-9, equal_nan=False)
    fixed = _fused(world, "cubic", 2, half=0.32)
    slots = dict(zip(("ra", "dec", "phiorb", "incl", "psi"), ang.T))
    for x, y in zip(fr.kappa_rho(fr.upload([fine]), [slots]), fixed.kappa_rho(fixed.upload([fine]), [slots])):
        np.testing.assert_array_equal(fr.k.host(x), fixed.k.host(y))

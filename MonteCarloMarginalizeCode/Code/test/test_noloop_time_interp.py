# RIFT-CI-GATE: q-window-stencil
# ^ registers this file with .travis/test-q-window-stencil.sh, run by ci.yml's
#   q-window-stencil-check job.  Membership lives here, in the test file, so that
#   adding a test needs no edit to any shared list.  Do not reword the line above.
# ---------------------------------------------------------------------------------
# WHY THIS FILE IS IN q-window-stencil-check.  Moved verbatim from the comment block
# above that job's hand-maintained file list in .github/workflows/ci.yml; it lives
# here now so that registering a test needs no edit to a shared file.
#
# test_noloop_time_interp pins the cubic Q_lm window against the nearest-sample window at
# integer offsets, against linear interpolation at midpoints, and against an exact cubic
# polynomial.  It was registered by this PR: it matched no job in ci.yml before, so its
# three tests had never run in CI -- the same silent loss this gate exists to stop.
# ---------------------------------------------------------------------------------
import os

os.environ.setdefault("RIFT_LOWLATENCY", "1")

import numpy as np

from RIFT.likelihood.factored_likelihood import (
    _cubic_Q_window_numpy,
    _nearest_Q_window_numpy,
)


def test_cubic_q_window_matches_nearest_at_integer_samples():
    q = (np.arange(40) + 1j * np.arange(40, 80)).reshape(20, 2)
    start = np.asarray([2, 7, 12], dtype=np.int32)

    nearest = _nearest_Q_window_numpy(q, start, 5)
    cubic = _cubic_Q_window_numpy(q, start, np.zeros(len(start)), 5)

    assert np.allclose(cubic, nearest)


def test_cubic_q_window_reproduces_linear_midpoints():
    q = (np.arange(40) + 1j * np.arange(40, 80)).reshape(20, 2)
    start = np.asarray([3], dtype=np.int32)

    cubic = _cubic_Q_window_numpy(q, start, np.asarray([0.5]), 4)
    expected = 0.5 * (q[3:7] + q[4:8])

    assert np.allclose(cubic[0], expected)


def test_cubic_q_window_reproduces_cubic_polynomial():
    times = np.arange(30, dtype=float)
    values = times**3 - 2.0 * times**2 + 0.5 * times - 7.0
    q = np.column_stack([values, values + 1j * values])
    start = np.asarray([10], dtype=np.int32)
    frac = np.asarray([0.37])

    cubic = _cubic_Q_window_numpy(q, start, frac, 3)
    target_times = start[0] + frac[0] + np.arange(3)
    expected_values = target_times**3 - 2.0 * target_times**2 + 0.5 * target_times - 7.0
    expected = np.column_stack([expected_values, expected_values + 1j * expected_values])

    assert np.allclose(cubic[0], expected)


# _q_inner_product_numpy builds the CPU Q window in tiles of extrinsic rows and contracts each
# tile; the untiled window was 16*n_extrinsic*npts*n_lm bytes (~10 GiB at 40000 x 800 x 21).
def _untiled_q_product(q, a, start, frac, npts, stencil, stride):
    from RIFT.likelihood.factored_likelihood import _q_window_numpy_interp
    window = _q_window_numpy_interp(q, start, frac, npts, stencil, time_stride=stride)
    return np.einsum("ej,etj->et", a, window)


def test_cpu_q_product_tiling_is_exact(monkeypatch):
    import RIFT.likelihood.factored_likelihood as FL
    rng = np.random.default_rng(3)
    n_time, n_lm, n_ext, npts = 120, 5, 23, 17
    q = rng.normal(size=(n_time, n_lm)) + 1j * rng.normal(size=(n_time, n_lm))
    a = rng.normal(size=(n_ext, n_lm)) + 1j * rng.normal(size=(n_ext, n_lm))
    # rows hanging off both ends exercise the zero extension
    start = rng.integers(-10, n_time - npts + 10, size=n_ext).astype(np.int32)
    frac = rng.uniform(0.0, 1.0, size=n_ext)
    cases = [("nearest", 1), ("nearest", 2), ("cubic", 1), ("cubic", 3), ("sinc", 1)]
    for stencil, stride in cases:
        f = None if stencil == "nearest" else frac
        ref = _untiled_q_product(q, a, start, f, npts, stencil, stride)
        for rows in (1, 7, n_ext, 10 * n_ext):
            monkeypatch.setattr(FL, "_Q_CPU_WINDOW_MAX_BYTES", rows * 16 * npts * n_lm)
            got = FL._q_inner_product_numpy(q, a, start, f, npts, stencil, time_stride=stride)
            assert got.shape == (n_ext, npts)
            assert got.tobytes() == ref.tobytes(), (stencil, stride, rows)


def test_cpu_q_product_peak_memory_is_one_tile(monkeypatch):
    import tracemalloc
    import RIFT.likelihood.factored_likelihood as FL
    rng = np.random.default_rng(4)
    n_time, n_lm, n_ext, npts = 400, 21, 1500, 200     # untiled window: 100.8 MB
    q = rng.normal(size=(n_time, n_lm)) + 1j * rng.normal(size=(n_time, n_lm))
    a = rng.normal(size=(n_ext, n_lm)) + 1j * rng.normal(size=(n_ext, n_lm))
    start = rng.integers(0, n_time - npts, size=n_ext).astype(np.int32)
    frac = rng.uniform(0.0, 1.0, size=n_ext)
    cap = 1 << 20
    monkeypatch.setattr(FL, "_Q_CPU_WINDOW_MAX_BYTES", cap)
    tracemalloc.start()
    try:
        FL._q_inner_product_numpy(q, a, start, frac, npts, "cubic")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    out_bytes = 16 * n_ext * npts
    # one live tile (each is freed before the next is built), plus small per-row temporaries
    assert peak < out_bytes + 1.6 * cap, peak


def _brute_cubic(series, pos):
    """Four-point Lagrange value of series (n_time, ...) at real position pos, zero extended.
    Written out independently of the window builders."""
    i0 = int(np.floor(pos))
    u = pos - i0
    taps = {-1: -u * (u - 1) * (u - 2) / 6, 0: (u + 1) * (u - 1) * (u - 2) / 2,
            1: -(u + 1) * u * (u - 2) / 2, 2: (u + 1) * u * (u - 1) / 6}
    val = np.zeros(series.shape[1:], dtype=complex)
    for off, w in taps.items():
        if 0 <= i0 + off < series.shape[0]:
            val = val + w * series[i0 + off]
    return val


def test_time_indexed_self_terms_follow_the_stride(monkeypatch):
    """_time_indexed_self_term and its SVD-compressed form gather U(t), V(t) at
    ifirst + stride*j + frac.  Checked against a brute-force sum, with one-row tiles."""
    import RIFT.likelihood.factored_likelihood as FL
    rng = np.random.default_rng(5)
    n_full, n_lm, n_ext, npts, stride = 90, 3, 6, 9, 2
    U = rng.normal(size=(n_full, n_lm, n_lm)) + 1j * rng.normal(size=(n_full, n_lm, n_lm))
    V = rng.normal(size=(n_full, n_lm, n_lm)) + 1j * rng.normal(size=(n_full, n_lm, n_lm))
    F = rng.normal(size=n_ext) + 1j * rng.normal(size=n_ext)
    Y = rng.normal(size=(n_ext, n_lm)) + 1j * rng.normal(size=(n_ext, n_lm))
    ifirst = rng.integers(-2, n_full - stride * npts + 2, size=n_ext).astype(np.int32)
    frac = rng.uniform(0.0, 1.0, size=n_ext)
    monkeypatch.setattr(FL, "_Q_CPU_WINDOW_MAX_BYTES", 1)
    comp = FL.compress_time_indexed_cross_terms(U, V, 1e-14)   # keeps every component of a random U
    for stencil in ("nearest", "cubic"):
        ref = np.zeros((n_ext, npts))
        for e in range(n_ext):
            for t in range(npts):
                if stencil == "nearest":
                    i = ifirst[e] + stride * t
                    Ut, Vt = (U[i], V[i]) if 0 <= i < n_full else (0 * U[0], 0 * V[0])
                else:
                    pos = ifirst[e] + stride * t + frac[e]
                    Ut, Vt = _brute_cubic(U, pos), _brute_cubic(V, pos)
                ref[e, t] = np.real(abs(F[e]) ** 2 * (np.conj(Y[e]) @ Ut @ Y[e])
                                    + F[e] ** 2 * (Y[e] @ Vt @ Y[e]))
        f = None if stencil == "nearest" else frac
        got = FL._time_indexed_self_term(U, V, F, Y, ifirst, f, npts, stencil, stride=stride)
        got_c = FL._time_indexed_self_term_compressed(comp, F, Y, ifirst, f, npts, stencil,
                                                      stride=stride)
        scale = np.max(np.abs(ref))
        assert np.max(np.abs(got - ref)) < 1e-12 * scale, stencil
        assert np.max(np.abs(got_c - ref)) < 1e-10 * scale, stencil


def _calmarg_inputs(n_ex=7, npts=20, n_block=600, seed=8):
    rng = np.random.RandomState(seed)

    class P(object):
        pass
    p = P()
    p.phi = rng.uniform(0, 2 * np.pi, n_ex)
    p.theta = np.arcsin(rng.uniform(-1, 1, n_ex))
    p.phiref = rng.uniform(0, 2 * np.pi, n_ex)
    p.incl = np.arccos(rng.uniform(-1, 1, n_ex))
    p.psi = rng.uniform(0, np.pi, n_ex)
    p.dist = rng.uniform(200, 900, n_ex) * 1e6 * 3.0856775814913673e16
    p.tref = 1000000014.0
    p.deltaT = 1.0 / 4096.0
    lms = np.array([[2, 2], [2, -2]])
    dets = ("H1", "L1")
    block = {d: rng.normal(size=(2, n_block)) + 1j * rng.normal(size=(2, n_block)) for d in dets}
    ct = {d: np.zeros((2, 2), complex) for d in dets}
    lookup = {d: lms for d in dets}
    epoch = {d: p.tref - 0.02 for d in dets}
    tvals = (np.arange(npts) - npts // 2) * p.deltaT
    return tvals, p, lookup, block, ct, epoch


def test_calmarg_loop_follows_td_stride():
    """With n_cal identical realizations, the calmarg loop reduction equals the n_cal=1
    likelihood, on the td sub-sample grid too (both gather every td_subsample-th entry)."""
    import RIFT.likelihood.factored_likelihood as FL
    tvals, p, lookup, block, ct, epoch = _calmarg_inputs()
    K, n_cal = 2, 3
    kw = dict(Lmax=2, xpy=np, td_subsample=K, time_interp="cubic")
    one = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, block, ct, ct, epoch, **kw))
    stacked = {d: np.concatenate([block[d]] * n_cal, axis=1) for d in block}
    many = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, stacked, ct, ct, epoch, n_cal=n_cal, cal_method="loop", **kw))
    unstrided = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, block, ct, ct, epoch, **dict(kw, td_subsample=1)))
    assert np.all(np.isfinite(one))
    assert np.max(np.abs(one - unstrided)) > 1e-3     # the stride matters for these inputs
    assert np.allclose(many, one, rtol=0, atol=1e-10)


def test_fused_calmarg_numpy_gather_tiling_is_exact(monkeypatch):
    """Q_fused_calmarg_numpy gathers Q in tiles of extrinsic rows: one-row tiles give the
    same bits as the default, and the fused and loop reductions agree."""
    import RIFT.likelihood.factored_likelihood as FL
    import RIFT.likelihood.Q_fused_calmarg as QF
    tvals, p, lookup, block, ct, epoch = _calmarg_inputs(n_block=400)
    rng = np.random.RandomState(9)
    n_cal = 3
    stacked = {d: np.concatenate([block[d] * (1 + 0.3 * rng.normal()) for _ in range(n_cal)], axis=1)
               for d in block}
    kw = dict(Lmax=2, xpy=np, n_cal=n_cal)
    fused = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, stacked, ct, ct, epoch, cal_method="fused", **kw))
    monkeypatch.setattr(QF, "_GATHER_MAX_BYTES", 1)
    fused_tiled = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, stacked, ct, ct, epoch, cal_method="fused", **kw))
    loop = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
        tvals, p, lookup, stacked, ct, ct, epoch, cal_method="loop", **kw))
    assert np.all(np.isfinite(fused))
    assert fused_tiled.tobytes() == fused.tobytes()
    assert np.allclose(fused, loop, rtol=0, atol=1e-9)


def _legacy_untiled_q_product(Q_block, A, start, frac, npts, stencil, time_stride=1):
    """The contraction NoLoop did before tiling: the whole window, then a conj(broadcast)."""
    from RIFT.likelihood.factored_likelihood import _q_window_numpy_interp
    W = _q_window_numpy_interp(Q_block, start, frac, npts, stencil, time_stride=time_stride)
    FY = np.broadcast_to(np.conj(A)[:, np.newaxis], W.shape)
    return np.einsum("...i,...i", np.conj(FY), W)


def test_noloop_with_one_row_tiles_matches_the_untiled_contraction(monkeypatch):
    """Whole NoLoop lnL(t), every stencil, with and without phase marginalization:
    one-row tiles give the same bits as the untiled legacy contraction."""
    import RIFT.likelihood.factored_likelihood as FL
    tvals, p, lookup, block, ct, epoch = _calmarg_inputs(n_ex=11, npts=24)
    for stencil in ("nearest", "cubic", "sinc"):
        for pm in (False, True):
            kw = dict(Lmax=2, xpy=np, return_lnLt=True, time_interp=stencil,
                      phase_marginalization=pm)
            with monkeypatch.context() as m:
                m.setattr(FL, "_q_inner_product_numpy", _legacy_untiled_q_product)
                ref = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
                    tvals, p, lookup, block, ct, ct, epoch, **kw))
            with monkeypatch.context() as m:
                m.setattr(FL, "_Q_CPU_WINDOW_MAX_BYTES", 1)
                got = np.asarray(FL.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop(
                    tvals, p, lookup, block, ct, ct, epoch, **kw))
            assert np.any(ref != 0)
            assert got.tobytes() == ref.tobytes(), (stencil, pm)


def test_cpu_q_product_rejects_mismatched_rows():
    import pytest
    import RIFT.likelihood.factored_likelihood as FL
    q = np.ones((50, 2), complex)
    start = np.zeros(4, dtype=np.int32)
    with pytest.raises(ValueError, match="rows"):
        FL._q_inner_product_numpy(q, np.ones((5, 2), complex), start, None, 8, "nearest")


def test_fused_calmarg_numpy_matches_brute_force_at_block_edges(monkeypatch):
    """Windows that start before a realization block or run past its end read zeros,
    never the neighbouring block.  One-row tiles; brute-force sum written out."""
    import RIFT.likelihood.Q_fused_calmarg as QF
    rng = np.random.default_rng(12)
    n_det, n_cal, N, n_lms, n_ext, npts = 2, 3, 30, 3, 9, 12
    Q = rng.normal(size=(n_det, n_cal * N, n_lms)) + 1j * rng.normal(size=(n_det, n_cal * N, n_lms))
    A = rng.normal(size=(n_det, n_ext, n_lms)) + 1j * rng.normal(size=(n_det, n_ext, n_lms))
    ifirst = rng.integers(-npts - 2, N + 2, size=(n_det, n_ext))
    ifirst[0, 0], ifirst[1, 1] = -5, N - 4          # partial overlap at both ends
    invDist = rng.uniform(0.5, 2.0, n_ext)
    rho_sq = np.broadcast_to(rng.uniform(0.0, 3.0, n_ext)[:, None], (n_ext, npts)).copy()
    w_t = rng.uniform(0.5, 1.0, npts)
    monkeypatch.setattr(QF, "_GATHER_MAX_BYTES", 1)
    got = QF.Q_fused_calmarg_numpy(Q, A, ifirst, invDist, rho_sq, w_t, n_cal, N)
    ref = np.empty(n_ext)
    for e in range(n_ext):
        total = 0.0
        for c in range(n_cal):
            for t in range(npts):
                kappa = 0j
                for d in range(n_det):
                    i = ifirst[d, e] + t
                    if 0 <= i < N:
                        kappa += A[d, e] @ Q[d, c * N + i]
                total += w_t[t] * np.exp((kappa * invDist[e]).real - 0.5 * rho_sq[e, t])
        ref[e] = np.log(total) - np.log(n_cal)
    assert np.allclose(got, ref, rtol=0, atol=1e-12)


def test_contiguous_q_windows_match_zero_padded_buffer():
    """Cross both ends of a noncontiguous buffer, including empty overlaps."""
    from RIFT.likelihood.factored_likelihood import _q_window_numpy_interp
    rng = np.random.default_rng(932)
    starts = np.array([-64, -7, 0, 13, 24, 28, 65])
    fractions = np.linspace(0., .91, len(starts))
    for dtype in (np.complex64, np.complex128):
        q = (rng.normal(size=(25, 6)) + 1j * rng.normal(size=(25, 6)))
        q = q.astype(dtype)[::-1, ::2]
        padded = np.pad(q, ((128, 128), (0, 0)))
        for stencil in ('nearest', 'cubic', 'sinc'):
            actual = _q_window_numpy_interp(q, starts, fractions, 19, stencil)
            expected = _q_window_numpy_interp(
                padded, starts + 128, fractions, 19, stencil)
            np.testing.assert_array_equal(actual, expected)

"""Time and distance of many kept draws at once, on the host.

:func:`draw_time` and :func:`draw_distance` answer the question of the functions of those names in
:mod:`RIFT.ledger.extrinsic`, from the same uniforms.  Those evaluate the distance table on the GPU
from the host at least three times a row, and every such call waits for the device; their distance
grids are also finer.  Here the caller hands over kappa(t) of all draws after one transfer, and the
arrays of a few hundred to a few thousand points per draw stay on the host.  The time grids are the same, so a
time differs from theirs by round-off; the distance grid is coarser, so a distance differs by less
than 0.02 of the width of its conditional density (relative change 4e-4 at most on GW150914,
2.7e-3 seen at very low SNR, where that density is wide).  Engine setting `extrinsic_method` = "batched".

Every grid size is a draw's own, so a draw does not depend on the draws computed beside it, except
that a time can differ in its last bit (1e-17 s) with their number.
"""
from __future__ import annotations

import functools
import math

import numpy as np
from scipy import fft as scipy_fft

from .extrinsic import N_GRID_MAX

SPAN_NATS = 45.0          # densities further than this below their peak are left out (time) or lie
#                           outside the grid (distance)
STEP_NATS = 0.25          # the distance grid is refined until ln of the density steps by no more than this
STEP_WITHIN_NATS = 20.0   # between nodes this close to the peak
_SCREEN = 4               # nodes per sample on which a finer time grid is screened
_WIDE = 2                 # a draw with more than _WIDE * f screening cells (padding included) to evaluate takes
#                           one FFT to f nodes per sample instead.  Each node of a cell costs a product with every
#                           coefficient, and at low SNR the whole window can lie within SPAN_NATS
_BLOCK_NODES = 2 ** 21    # nodes of the FFTs held at once, at least one draw: about 300 MB with the table call
_N_LEVEL = 64             # nodes of the search for the kappa that lies SPAN_NATS below a draw's peak


def _groups(sizes):
    """(size, ascending indices) for each distinct value of the integer array ``sizes``."""
    for s in np.unique(sizes):
        yield int(s), np.flatnonzero(sizes == s)


def _row_blocks(r, sel, per_block):
    """``sel``, indices into the ascending row numbers ``r``, in blocks of at most ``per_block`` rows (None: one)."""
    if len(sel) == 0:
        return []
    if per_block is None:
        return [sel]
    rank = np.cumsum(np.diff(r[sel], prepend=r[sel[0]]) > 0)
    return [sel[rank // per_block == b] for b in range(int(rank[-1]) // per_block + 1)]


def _far_level(top, low, rho, table):
    """One kappa per row below which ``table(kappa, rho)`` lies more than SPAN_NATS under its value
    at ``top`` (-inf: nowhere down to ``low``).  The table grows with kappa at fixed rho: its slope
    is the mean of x > 0."""
    level = low[:, None] + (top - low)[:, None] * np.linspace(0.0, 1.0, _N_LEVEL)
    val = np.asarray(table(level, np.repeat(rho[:, None], _N_LEVEL, axis=1)))
    far = val < val[:, -1:] - SPAN_NATS                      # -inf, outside the table, counts as far
    n_far = np.sum(np.logical_and.accumulate(far, axis=1), axis=1)
    return np.where(n_far > 0, level[np.arange(len(level)), np.maximum(n_far - 1, 0)], -np.inf)


class _Series:
    """kappa(u) = sum_m c_m cos(pi m (u + 1/2) / n), u in samples: the 2n-periodic even reflection of
    each row (tmq.reflected_bandlimited_upsample), whose Nyquist bin is zero."""

    def __init__(self, kappa):
        self.n = n = kappa.shape[-1]
        self.spec = scipy_fft.rfft(np.concatenate((kappa, kappa[:, ::-1]), axis=-1), axis=-1)
        self.spec[:, n] = 0.0
        self.kappa = kappa
        m = np.arange(n)
        self.c = (self.spec[:, :n] * np.exp(-0.5j * np.pi / n * m)).real / n
        self.c[:, 0] *= 0.5
        self.bend = np.sum(np.abs(self.c) * (np.pi / n * m) ** 2, axis=-1)     # bounds |kappa''|

    def upsample(self, rows, f: int):
        """kappa at the (n - 1) f + 1 nodes u = i / f."""
        if f == 1:
            return self.kappa[rows]
        n = self.n
        return scipy_fft.irfft(self.spec[rows], n=2 * n * f, axis=-1)[:, :(n - 1) * f + 1] * f

    def cells(self, row, first, count: int, f: int):
        """kappa at u = (first + q) / f, q = 0 .. count - 1, for each integer ``first``; row[i], in
        ascending order, is the row of first[i]."""
        n, w = self.n, np.pi / self.n
        m = np.arange(n)
        # cos and sin of pi m (first / f + 1/2) / n from one table: the argument is a multiple of
        # pi / (2 n f), so an integer index modulo 4 n f
        k = (m * (2 * first[:, None] + f)) % (4 * n * f)
        ang = np.arange(4 * n * f) * (w / (2 * f)) if 4 * n * f <= k.size else k * (w / (2 * f))
        cos, sin = (np.cos(ang)[k], np.sin(ang)[k]) if ang.ndim == 1 else (np.cos(ang), np.sin(ang))
        step = np.outer(m, np.arange(count)) * (w / f)
        cos_step, sin_step = np.cos(step), np.sin(step)
        # one product per draw: a BLAS result can depend on the shape, and so on the other draws
        ends = np.flatnonzero(np.diff(row)) + 1
        return np.concatenate([
            (self.c[row[i]] * cos[i:j]) @ cos_step - (self.c[row[i]] * sin[i:j]) @ sin_step
            for i, j in zip(np.concatenate(([0], ends)), np.concatenate((ends, [len(row)])))])

    def at(self, u):
        """kappa of each row at its own u."""
        return np.sum(self.c * np.cos(np.pi / self.n * (u[:, None] + 0.5) * np.arange(self.n)), axis=-1)


def _ln_density(series, rows, rho, f: int, table):
    """(lnl, lo): lnl[j] is table(kappa, rho) of row rows[j] at the nodes u = (lo[j] + i) / f, on a
    stretch that holds every node within SPAN_NATS of the row's peak; -inf at nodes left out."""
    n, last = series.n, (series.n - 1) * f
    if f <= _SCREEN:
        k_up = series.upsample(rows, f)
        cut = _far_level(np.max(k_up, axis=-1), np.min(k_up, axis=-1), rho[rows], table)
        near, g = k_up > cut[:, None], 1
    else:
        # Screen on nodes 1 / _SCREEN apart, then evaluate the finer nodes only in the cells that can
        # reach the level: between two nodes kappa rises above both by at most |kappa''| h^2 / 8.
        y = series.upsample(rows, _SCREEN)
        cut = _far_level(np.max(y, axis=-1), np.min(y, axis=-1), rho[rows], table)
        near = y + (series.bend[rows] / (8.0 * _SCREEN ** 2))[:, None] > cut[:, None]
        near[:, :-1] |= near[:, 1:]                              # a cell is named by its left node
        g = f // _SCREEN
    # the width is measured with nodes up to 8 from the peak: keep 16 more on each side
    pad = -(-16 // g)
    count = np.zeros((len(rows), near.shape[1] + 2 * pad + 1), dtype=np.int32)       # of near nodes before each
    np.cumsum(near, axis=-1, out=count[:, pad + 1:pad + 1 + near.shape[1]])
    count[:, pad + 1 + near.shape[1]:] = count[:, pad + near.shape[1]][:, None]
    near = count[:, 2 * pad + 1:] > count[:, :near.shape[1]]
    r, c = np.nonzero(near)
    lo = np.argmax(near, axis=-1) * g
    hi = np.minimum((near.shape[1] - np.argmax(near[:, ::-1], axis=-1)) * g - 1, last)
    width = int(np.max(hi - lo)) + 1
    lo = np.minimum(lo, last + 1 - width)
    lnl = np.full((len(rows), width), -np.inf)
    if g == 1:
        node, k = c, k_up[r, c]
        lnl[r, node - lo[r]] = table(k, rho[rows][r])
    else:
        wide = np.sum(near, axis=-1) > _WIDE * f     # each row's own choice of route
        for take, whole in ((~wide[r], False), (wide[r], True)):
            for sel in _row_blocks(r, np.flatnonzero(take), max(1, _BLOCK_NODES // (2 * n * f)) if whole else None):
                node = c[sel][:, None] * g + np.arange(g)
                ok = node <= last
                r2 = np.broadcast_to(r[sel][:, None], node.shape)[ok]
                if whole:
                    own, at = np.unique(r2, return_inverse=True)
                    k = series.upsample(rows[own], f)[at, node[ok]]
                else:
                    k = series.cells(rows[r[sel]], c[sel] * g, g, f)[ok]
                lnl[r2, node[ok] - lo[r2]] = table(k, rho[rows][r2])
    return lnl, lo


def draw_time(t0: float, dt: float, kappa, rho, table, uniforms):
    """(t, kappa(t)), one per row of ``kappa`` (N, n_time) sampled from ``t0`` at spacing ``dt``: t
    from p(t) ∝ exp(table(kappa(t), rho)) with kappa(t) band-limited between its samples, as
    extrinsic.draw_time.  ``table`` is the distance-marginalized ln L; ``uniforms`` is (N, 2)."""
    from RIFT.likelihood import time_marginalization_quadrature as tmq

    kappa, rho = np.asarray(kappa, dtype=float), np.asarray(rho, dtype=float)
    uniforms = np.asarray(uniforms, dtype=float)
    series = _Series(kappa)

    def factors_of(lnl, dx):
        sigma, _, meas = tmq.peak_width_from_lnL(lnl, dx)
        return tmq.required_upsample_factors(np.where(meas, sigma, np.inf), dx)

    u_out = np.empty(len(kappa))
    todo = np.arange(len(kappa))
    factors = factors_of(_ln_density(series, todo, rho, 1, table)[0], dt)
    while len(todo):
        again = []
        for f, sel in _groups(factors[todo]):
            rows = todo[sel]
            if f > tmq.UPSAMPLE_FACTOR_MAX:
                raise RuntimeError(f"time draw needs an upsampling factor above {tmq.UPSAMPLE_FACTOR_MAX} (fail-closed)")
            lnl, lo = _ln_density(series, rows, rho, f, table)
            good = factors_of(lnl, dt / f) <= 1
            if not good.all():
                again.append(rows[~good])
                factors[rows[~good]] = 2 * f
                lnl, lo, rows = lnl[good], lo[good], rows[good]
            if len(rows):
                u_out[rows] = (lo + tmq.draw_piecewise_linear_log_posterior(lnl, 1.0, uniforms=uniforms[rows])[0]) / f
        todo = np.sort(np.concatenate(again)) if again else todo[:0]
    return t0 + u_out * dt, series.at(u_out)


def _exp_grid(h, n: int):
    """exp(-h i), i = 0 .. n-1, one row per entry of ``h``: two exponentials of about sqrt(n) nodes
    and their products, instead of n."""
    m = int(math.ceil(math.sqrt(n)))
    coarse = np.exp(-h[:, None] * (m * np.arange(-(-n // m))))
    fine = np.exp(-h[:, None] * np.arange(m))
    return (coarse[:, :, None] * fine[:, None, :]).reshape(len(h), -1)[:, :n]


@functools.lru_cache(maxsize=16)
def _coarse_grid(u_lo: float, u_hi: float, d_ref: float, n: int):
    u = np.linspace(u_lo, u_hi, n)
    x = d_ref * np.exp(-u)
    return u, x, 0.5 * x * x, 3.0 * u                            # 3 u: 2 ln D of the prior, and the Jacobian D


def draw_distance(kappa, rho, d_min: float, d_max: float, d_ref: float, ln_dprior, uniforms):
    """(D, lnI): D from p(D) ∝ prior(D) exp(kappa x - rho x^2 / 2), x = d_ref / D, and lnI its ln
    integral, over the span extrinsic.draw_distance uses and by its rule (a cell by its trapezoid
    mass, then exactly for the density linear in the cell).  The grid is coarser: 2001 nodes on the
    span, refined where ln of the density steps by more than STEP_NATS between nodes within
    STEP_WITHIN_NATS of the peak.  A draw lies within one such cell of the other function's, about
    0.01 of the density's width, and lnI within 1e-4 nat.  ``ln_dprior`` is
    the normalized log density in D. Only Euclidean draws use the cached 3 ln D shortcut;
    ``uniforms`` is (N, 2)."""
    kappa, rho = np.asarray(kappa, dtype=float), np.asarray(rho, dtype=float)
    uniforms = np.asarray(uniforms, dtype=float)
    lnorm = getattr(ln_dprior, 'euclidean_log_norm', None)
    u_lo, u_hi = math.log(d_min), math.log(d_max)
    x_lo, x_hi = d_ref / d_max, d_ref / d_min

    x0 = np.divide(kappa, rho, out=np.full(len(kappa), x_lo), where=rho > 0.0)
    snr = np.sqrt(np.maximum(rho, 0.0)) * np.minimum(np.maximum(np.abs(x0), x_lo), x_hi)
    n_coarse = np.minimum(np.maximum(4001, 8.0 * np.maximum(snr, 1.0) * (u_hi - u_lo) + 1), N_GRID_MAX).astype(int)
    a, b = np.empty(len(kappa)), np.empty(len(kappa))
    for n, rows in _groups(n_coarse):
        u, x, half_x2, u3 = _coarse_grid(u_lo, u_hi, d_ref, n)
        lp = kappa[rows][:, None] * x
        lp -= rho[rows][:, None] * half_x2
        lp += u3 if lnorm is not None else ln_dprior(np.exp(u)) + u
        keep = lp > np.max(lp, axis=-1, keepdims=True) - SPAN_NATS
        a[rows] = u[np.maximum(np.argmax(keep, axis=-1) - 1, 0)]
        b[rows] = u[np.minimum(n - np.argmax(keep[:, ::-1], axis=-1), n - 1)]

    out_d, out_lni = np.empty(len(kappa)), np.empty(len(kappa))
    todo, n = np.arange(len(kappa)), 2001
    while len(todo):
        h = (b[todo] - a[todo]) / (n - 1)
        x = _exp_grid(h, n)
        x *= (d_ref * np.exp(-a[todo]))[:, None]
        lp = (-0.5 * rho[todo])[:, None] * x                     # (kappa - rho x / 2) x + 3 u + constant
        lp += kappa[todo][:, None]
        lp *= x
        if lnorm is not None:
            lp += (3.0 * h)[:, None] * np.arange(n)
        else:
            u = a[todo, None] + h[:, None] * np.arange(n)
            lp += ln_dprior(np.exp(u)) + u
        top = np.max(lp, axis=-1)
        lp -= top[:, None]
        near = lp > -STEP_WITHIN_NATS
        step = np.max(np.abs(np.diff(lp, axis=-1)) * (near[:, 1:] | near[:, :-1]), axis=-1)
        good = np.ones(len(todo), dtype=bool) if n >= N_GRID_MAX else step <= STEP_NATS
        if good.any():
            rows, h = todo[good], h[good]
            f = np.exp(lp[good])
            cdf = np.cumsum(f[:, :-1] + f[:, 1:], axis=-1)
            tot = cdf[:, -1]
            offset = lnorm + 3.0 * a[rows] if lnorm is not None else 0.0
            out_lni[rows] = offset + top[good] + np.log(0.5 * h * tot)
            c = np.minimum(np.sum(cdf <= (uniforms[rows, 0] * tot)[:, None], axis=-1), n - 2)
            j = np.arange(len(rows))
            fa, fb, r = f[j, c], f[j, c + 1], uniforms[rows, 1]
            # density linear in the cell, fa at its left end and fb at its right: invert its CDF
            flat = np.abs(fb - fa) <= 1e-12 * np.maximum(fa, fb)
            frac = np.where(flat, r, (np.sqrt(fa * fa + (fb * fb - fa * fa) * r) - fa) / np.where(flat, 1.0, fb - fa))
            out_d[rows] = np.exp(a[rows] + (c + frac) * h)
        todo, n = todo[~good], min(4 * n - 3, N_GRID_MAX)
    return out_d, out_lni

"""Experimental detector-network proposal for the tiled CuPy resident.

Only the terminal draws enter the importance estimate. All point-specific
state, including the device upload, lives for one call of integrate().
"""

from time import monotonic
import numpy as np
from scipy.stats import truncnorm, vonmises
from RIFT.likelihood.helicity_angles import JointAngles
from RIFT.likelihood.vectorized_lal_tools import ComputeDetAMResponse, TimeDelayFromEarthCenter
from RIFT.likelihood.SphericalHarmonics_gpu import SphericalHarmonicsVectorized
from ._sky_proposal import build_network_frame, network_to_equatorial

SIZE = 64
TAU = 2 * np.pi
FLOOR = 0.2
BASE = np.array([0.004, 1 / np.sqrt(32.0), 0.18])
# Independent stream for fresh conditional draws. Fixed for replay.
_DRAW_STREAM = 241011


def coincident(left, right, epoch_difference, dt, travel):
    """Maximize summed quadrupole power within the physical lag window in linear time."""
    from collections import deque

    if not (dt > 0 and travel > 0):
        raise ValueError("invalid baseline or sampling interval")
    window = deque()
    best, pair, j = -np.inf, None, 0
    for i, strength in enumerate(left):
        # j increases as the arrival-time difference decreases.
        while j < len(right) and epoch_difference + (i - j) * dt >= -travel:
            while window and right[window[-1]] < right[j]:
                window.pop()
            window.append(j)
            j += 1
        while window and epoch_difference + (i - window[0]) * dt > travel:
            window.popleft()
        if window and strength + right[window[0]] > best:
            pair = i, window[0]
            best = strength + right[window[0]]
    if pair is None:
        raise ValueError("no physical delays on the full Q grids")
    return pair


def j_frame(point, frequency):
    """Return a proper rotation with J as its third column in the (incl, phiref) chart."""
    from lalsimulation import SimInspiralTransformPrecessingWvf2PE

    if len(point) != 8 or not np.isfinite(frequency) or frequency <= 0:
        raise ValueError("J proposal needs masses, Cartesian spins and positive reference frequency")
    m1, m2, *spins = map(float, point)
    # Inverse LAL transform takes solar masses. Probe the three chart axes
    # to avoid duplicating LAL's orbital angular momentum and phase conventions.
    def projection(i, p):
        return np.cos(SimInspiralTransformPrecessingWvf2PE(i, *spins, m1, m2, frequency, p)[0])

    h = np.pi / 2
    z = np.array([projection(h, 0.), projection(h, h), projection(0., 0.)])
    norm = np.linalg.norm(z)
    if not np.isfinite(norm) or abs(norm - 1.) > 1.e-8:
        raise ValueError("undefined J axis")
    z /= norm
    # Shortest rotation from the north pole, with a second chart near the south pole.
    pole = np.array([0., 0., 1. if z[2] >= 0 else -1.])
    x = np.array([1., 0., 0.]) - z[0] * (z + pole) / (1. + abs(z[2]))
    return np.column_stack((x, np.cross(z, x), z))


def waveform_angles(c, phi, frame):
    if frame is None:
        return np.arccos(c), phi
    r = np.sqrt(np.maximum(0., 1. - c*c))
    x, y, z = frame @ np.array([r*np.cos(phi), r*np.sin(phi), c])
    return np.arccos(np.clip(z, -1., 1.)), np.arctan2(y, x) % TAU


def timing_order(dets, sites, strength):
    """Rank distinct baselines by timing leverage. Names break ties reproducibly."""
    from itertools import combinations

    indices = sorted(range(len(dets)), key=lambda i: dets[i])
    pairs = []
    for i, j in combinations(indices, 2):
        length = np.linalg.norm(sites[i].location - sites[j].location)
        if length >= 1.:
            a, b = strength[i], strength[j]
            weight = a*b/(a+b) if a+b > 0 else 0.
            pairs.append((length**2 * weight, length, i, j))
    if not pairs:
        return sorted(indices, key=lambda i: -strength[i]), False
    _, _, i, j = max(pairs, key=lambda pair: pair[:2])
    return [i, j] + [k for k in indices if k not in (i, j)], True


def delayed_q(q, indices, epoch_delta, dt, displacement, ra, dec, gmst):
    """Linear Q interpolation for the pilot only, retaining the actual time support."""
    delay = TimeDelayFromEarthCenter(displacement, ra, dec, gmst, xpy=np)
    x = indices[:, None] + (epoch_delta + delay.reshape(len(indices), -1))/dt
    valid = (x >= 0) & (x <= len(q)-1)
    x = np.clip(x, 0, len(q)-1)
    lo = x.astype(int)
    frac = (x-lo)[..., None]
    return q[lo]*(1-frac) + q[np.minimum(lo+1, len(q)-1)]*frac, valid


def bank(backend, pk, seed, frame=None):
    """Use one baseline to label directions. Profile all detectors at a common time."""
    import lalsimulation as ls
    from lal import C_SI

    rng = np.random.default_rng(seed)
    dets = backend._detectors
    if not dets:
        raise ValueError("ring-bank requires a detector")
    sites = [ls.DetectorPrefixToLALDetector(d) for d in dets]
    dt = backend._q_delta_t or backend._deltaT
    ci, phi = np.meshgrid(np.arange(1, 16, 2) / 16, (np.arange(16) + rng.random()) * TAU / 16)
    ci, phi = ci.ravel(), phi.ravel()
    incl, phase = waveform_angles(np.r_[-ci, ci], np.tile(phi, 2), frame)
    rows, times, power, strength = [], [], [], []
    for d in dets:
        q, u, v, t, lm = pk[d]
        lm = list(map(tuple, lm))
        if any(l > 4 for l, m in lm) or not {(2, 2), (2, -2)}.issubset(lm):
            raise ValueError("ring-bank requires both quadrupole signs and l_max <= 4")
        idx = [lm.index((2, m)) for m in (-2, 2)]
        power.append(np.sum(abs(q[:, idx]) ** 2, axis=1))
        j = int(np.argmax(power[-1]))
        norm = np.diag(u).real[idx].sum()
        strength.append(float(power[-1][j]/norm) if norm > 0 else 0.)
        y = SphericalHarmonicsVectorized(np.asarray(lm), incl, -phase, xpy=np, l_max=4)
        times.append((t, j))
        rows.append((q, u, v, y))
    order, distinct = timing_order(dets, sites, strength)
    sites, rows, times, power = ([seq[k] for k in order] for seq in (sites, rows, times, power))
    t, i = times[0]
    if distinct:
        s, j = times[1]
        rotation = build_network_frame(sites[0].location, sites[1].location)
        travel = np.linalg.norm(sites[0].location - sites[1].location) / C_SI
        a, b, mu, recovered = time_pairs(i, j, t-s, dt, travel, power[0], power[1])
        anchors = (a, b)
    else:
        # No timing annulus. Cover the full sphere at the strongest site's peak.
        rotation = np.eye(3)
        mu = (np.arange(32) + .5)/16 - 1.
        anchors = (np.full(len(mu), i),)
        recovered = False
    az = (np.arange(32) + rng.random()) * TAU / 32
    ct, az = np.broadcast_arrays(mu[:, None], az)
    ra, dec = network_to_equatorial(np.arccos(ct.ravel()), az.ravel(), rotation, backend._gmst)
    terms = []
    valid = np.ones(ct.shape, dtype=bool)
    for k, (site, (q, u, v, y)) in enumerate(zip(sites, rows)):
        f = ComputeDetAMResponse(site.response, ra, dec, np.zeros_like(ra), backend._gmst, xpy=np)
        if k < len(anchors):
            data = q[anchors[k]]
        else:
            data, inside = delayed_q(q, anchors[0], t-times[k][0], dt,
                                     site.location-sites[0].location, ra, dec, backend._gmst)
            valid &= inside
        terms.append((f, y, data, u, v))
    centers = reduce_bank(terms, ct, az, ci, phi, backend._cp, valid)[0]
    pair = [dets[k] for k in order[:2]] if distinct else []
    return centers, recovered, rotation, pair


def time_pairs(i, j, delta, dt, travel, left, right):
    # Probe early and late samples in each detector. Never tune the offsets to an anchor.
    shifts = np.unique(np.rint(np.linspace(-0.0025, 0.0025, 11) / dt).astype(int))
    da, db = np.meshgrid(shifts, shifts)

    def neighbors(i, j):
        a, b = i + da.ravel(), j + db.ravel()
        mu = (delta + (a - b) * dt) / travel
        valid = (abs(mu) <= 1) & (a >= 0) & (b >= 0) & (a < len(left)) & (b < len(right))
        return a, b, mu, valid

    a, b, mu, valid = neighbors(i, j)
    recovered = not valid.any()
    if recovered:
        a, b, mu, valid = neighbors(*coincident(left, right, delta, dt, travel))
    return a[valid], b[valid], mu[valid], recovered


def reduce_bank(terms, ct, az, ci, phi, xp, valid=None):
    """Contract each Q row once per orientation, broadcasting across azimuths.

    Layout is sign, sector, time pair, azimuth within sector, orientation.
    Only the winning index, complex amplitude and score per sector leave the GPU.
    """
    n = len(ci)
    if ct.shape != az.shape or ct.shape[1] != 32 or not terms:
        raise ValueError("expected 32 azimuths per time pair and at least one detector")
    z = h = k = 0.0
    for response, y, q, u, v in terms:
        f = xp.asarray(response).reshape(-1, 32, 1)
        y, q, u, v = (xp.asarray(a, dtype=xp.complex128) for a in (y, q, u, v))
        # Anchor rows broadcast over azimuth. Other sites have a different
        # arrival time at every azimuth, but the same orientation grid.
        proj = (q.reshape(-1, q.shape[-1]) @ y.conj().T).reshape(len(ct), -1, 2*n)
        z += f.conj() * proj
        h += abs(f) ** 2 * xp.sum(y.conj() * (y @ u.T), axis=1).real
        k += f**2 * xp.sum(y * (y @ v.T), axis=1)
    det = h * h - abs(k) ** 2
    good = (h > 0) & (det > 1.0e-10 * h * h)
    if valid is not None:
        good &= xp.asarray(valid)[..., None]
    amp = 2 * (h * z - k.conj() * z.conj()) / xp.where(good, det, 1.0)
    score = xp.where(good, 0.5 * (amp.conj() * z).real, -xp.inf)
    block = score.reshape(-1, 16, 2, 2, n).transpose(3, 1, 0, 2, 4).reshape(2, 16, -1)
    winner = block.argmax(axis=-1)
    p, c = winner // n, winner % n
    ix = (p // 2) * 32 + 2 * xp.arange(16) + p % 2
    col = c + n * xp.arange(2)[:, None]
    scale = amp.reshape(-1, 2 * n)[ix, col]
    best = score.reshape(-1, 2 * n)[ix, col]
    result = xp.stack((ix, c, scale.real, scale.imag, best))
    result = result if xp is np else xp.asnumpy(result)
    best = result[4]
    # A short third Q series may clip whole sectors. Seed those searches
    # from valid sectors instead of evaluating an out-of-range sample.
    for sign in range(2):
        missing = ~np.isfinite(best[sign])
        if missing.any():
            available = np.flatnonzero(~missing)
            if not len(available):
                raise ValueError("singular sector or no common network timing support")
            result[:, sign, missing] = result[:, sign, np.resize(available, missing.sum())]
    ix, c, re, im, best = result
    ix, c = ix.astype(int), c.astype(int)
    scale = re + 1j * im
    x = np.stack([ct.ravel()[ix], az.ravel()[ix], ci[c], phi[c], (-0.5 * np.angle(scale)) % np.pi], axis=-1)
    return x, abs(scale), best


def wrap(x):
    z = x.copy()
    z[..., 0] = 1 - abs((z[..., 0] + 1) % 4 - 2)
    z[..., 2] = 1 - abs(z[..., 2] % 2 - 1)
    z[..., 1] %= TAU
    z[..., 3] %= TAU
    z[..., 4] %= np.pi
    return z


def distinct(x, y, n):
    """Prefer well separated sky peaks. Backfill if fewer than n survive."""
    order = np.argsort(-y)
    chosen = []
    for threshold in (1.0, 0.4, 0.1, 0.0):
        for i in order:
            if i in chosen:
                continue
            a = x[chosen]
            dist = np.hypot((x[i, 0] - a[:, 0]) / 0.008, np.angle(np.exp(1j * (x[i, 1] - a[:, 1]))) / 0.24)
            if np.all(dist >= threshold):
                chosen.append(i)
                if len(chosen) == n:
                    return chosen
    raise ValueError("too few candidates")


def curvature(score, peak, sign):
    """Diagonal conditional widths, bounded against grid and boundary effects."""
    a = np.tile(peak, (7, 1))
    steps = 0.5 * BASE
    a[1:4, :3] += np.diag(steps)
    a[4:, :3] -= np.diag(steps)
    valid = (abs(a[:, 0]) <= 1.0) & (a[:, 2] >= 0.0) & (a[:, 2] <= 1.0)
    a[~valid] = peak
    x, b, c, u, v = a.T
    z = score(x, b, sign * c, u, v)
    drop = 2 * z[0] - z[1:4] - z[4:]
    keep = valid[1:4] & valid[4:] & np.isfinite(drop) & (drop > 0)
    sd = 1.5 * steps / np.sqrt(np.where(keep, drop, 1.0))
    return np.where(keep, np.clip(sd, 0.5 * BASE, 2 * BASE), BASE)


def _local(peak, model, widths=BASE):
    ct, az, ci, phi, psi = peak

    def normal(mu, sd, low):
        return truncnorm((low - mu) / sd, (1.0 - mu) / sd, loc=mu, scale=sd)

    return (
        normal(ct, widths[0], -1.0),
        vonmises(widths[1] ** -2, loc=az),
        normal(ci, widths[2], 0.0),
        phi,
        psi,
        model,
    )


def sample(rng, n, sign, components):
    """Draw from a mixture relative to the uniform conditional hemisphere prior."""
    labels = rng.choice(4, size=n, p=[FLOOR] + [(1.0 - FLOOR) / 3] * 3)
    a, b, c, phi, psi = rng.uniform([-1.0, 0.0, 0.0, 0.0, 0.0], [1.0, TAU, 1.0, TAU, np.pi], size=(n, 5)).T
    for j, (ring, along, incl, x, y, angles) in enumerate(components, 1):
        take = labels == j
        k = int(take.sum())
        if k:
            a[take] = ring.rvs(size=k, random_state=rng)
            b[take] = along.rvs(size=k, random_state=rng) % TAU
            c[take] = incl.rvs(size=k, random_state=rng)
            u, v, _ = angles.draw(rng, k)
            phi[take], psi[take] = (u + x) % TAU, (v + y) % np.pi

    # Sum products of densities. Each angle law is conditional on its own peak.
    log_q_over_p = np.full(n, np.log(FLOOR))
    for ring, along, incl, x, y, angles in components:
        local = (
            np.log((1.0 - FLOOR) / 3 * 4 * np.pi)
            + ring.logpdf(a)
            + along.logpdf(b)
            + incl.logpdf(c)
            - angles.log_ratio(phi - x, psi - y)
        )
        log_q_over_p = np.logaddexp(log_q_over_p, local)
    return a, b, sign * c, phi, psi, -log_q_over_p


def refine(initial, seed, score):
    """Six rounds of local search followed by full reranking."""
    signs = np.array([-1, 1])[:, None, None]
    rng = np.random.default_rng(seed)

    def evaluate(x, native):
        a, b, c, d, e = x.reshape(-1, 5).T
        return score(a, b, c * np.repeat([-1, 1], len(c) // 2), d, e, native).reshape(x.shape[:-1])

    x = initial.copy()
    y = evaluate(x, True)
    for r in range(6):
        d = rng.normal(size=(2, 16, 31, 5)) * [0.008, 0.12, 0.11, 0.21, 0.15] * (0.68**r)
        d[..., 4] = signs * (d[..., 4] - d[..., 3])
        d[:, :, 1::5, 3] += np.pi
        d[:, :, 2::5, 3:] = 0
        d[:, :, 3::5, :3] = 0
        trial = wrap(x[:, :, None, :] + d)
        z = evaluate(trial, True)
        best = z.argmax(axis=-1)
        new = np.take_along_axis(trial, best[..., None, None], axis=2).squeeze(2)
        x = np.where((z.max(axis=-1) > y)[..., None], new, x)
        y = np.maximum(y, z.max(axis=-1))

    y = evaluate(x, False)
    if not np.isfinite(y).all():
        raise ValueError("nonfinite ring refinement")
    return {s: p[distinct(p, w, 3)] for s, p, w in zip((-1, 1), x, y)}


def summarize(w, total):
    peak = w.max()
    if not np.isfinite(peak):
        raise ValueError("no finite weight in ring-bank hemisphere")
    rel = np.exp(w - peak)
    return dict(
        count=len(w),
        lnL=float(peak + np.log(rel.sum() / total)),
        ess=float(rel.sum() ** 2 / np.sum(rel**2)),
    )


def cosine_bins(c, w, n):
    """Sixteen equal-width bins on [-1,1], normalized against all n draws."""
    ix = np.clip(np.floor((c + 1.) * 8).astype(int), 0, 15)
    result = []
    for j in range(16):
        values = w[ix == j]
        if np.isfinite(values).any():
            result.append(summarize(values, n))
        else:
            result.append(dict(count=len(values), lnL=None, ess=0.))
    return result


def integrate(backend, pk, seed, n, frame=None):
    """Return offset-free log integral, Kish ESS, tile time and row diagnostics."""
    if n < 2 or n % 2:
        raise ValueError("ring-bank needs an even number of fresh draws >= 2")
    start = monotonic()
    initial, recovered, rotation, pair = bank(backend, pk, seed, frame)
    profile_time = monotonic() - start
    cp = backend._cp
    uploaded = backend._upload_packed_once(pk)
    tile = backend._b_tile
    offset = float(backend._event_cfg["manual_logarithm_offset"])
    calls = [0, 0]
    t_like = 0.0

    def score(ct, az, ci, phi, psi, native=False):
        nonlocal t_like
        ra, dec = network_to_equatorial(np.arccos(ct), az, rotation, backend._gmst)
        inc, phase = waveform_angles(ci, phi, frame)
        args = ra, dec, phase, inc, psi
        out = []
        tick = monotonic()
        for j in range(0, len(phi), tile):
            if backend._cancel_requested:
                raise ValueError("cancelled")
            pars = [cp.asarray(x[j : j + tile]) for x in args]
            z = backend._eval_uploaded_tile(uploaded, *pars, return_lnLt=native)
            if native:
                z = z.max(axis=-1)
            out.append((z if cp is np else cp.asnumpy(z)).reshape(-1))
        t_like += monotonic() - tick
        calls[int(native)] += len(phi)
        logl = np.concatenate(out) - offset
        if logl.shape != phi.shape or not (np.isfinite(logl) | np.isneginf(logl)).all():
            raise ValueError("invalid coherent tile result")
        return logl

    peaks = refine(initial, seed, score)
    search_time = monotonic() - start
    rng = np.random.default_rng([int(seed), _DRAW_STREAM])
    u, v = np.meshgrid(np.arange(SIZE) * TAU / SIZE, np.arange(SIZE) * np.pi / SIZE)
    u, v = u.ravel(), v.ravel()
    sides = {}
    cosines = []
    weights = []
    for sign, name in [(-1, "negative"), (1, "positive")]:
        components = []
        for peak in peaks[sign]:
            ct, az, ci, x, y = peak
            z = score(
                np.full_like(u, ct),
                np.full_like(u, az),
                np.full_like(u, sign * ci),
                (u + x) % TAU,
                (v + y) % np.pi,
                native=True,
            )
            model = JointAngles(z.reshape(SIZE, SIZE), sign, uniform_fraction=0.2)
            components.append(_local(peak, model, curvature(score, peak, sign)))
        # The equal allocation assigns each sign its original prior mass of 1/2.
        a, b, c, phi, psi, corr = sample(rng, n // 2, sign, components)
        w = score(a, b, c, phi, psi) + corr
        sides[name] = summarize(w, n)
        weights.append(w)
        cosines.append(c)
    all_w = np.concatenate(weights)
    total = summarize(all_w, n)
    diag = dict(
        branches=sides,
        timing_pair=pair,
        coincident_fallback=recovered,
        profile_s=profile_time,
        search_s=search_time,
        pilot_native=calls[1],
        pilot_full=calls[0] - n,
    )
    if frame is not None:
        diag.update(frame="J", cos_beta=float(frame[2, 2]),
                    cos_theta_jn=cosine_bins(np.concatenate(cosines), all_w, n))
    return total["lnL"], total["ess"], t_like, diag

"""Opt-in feedback from a completed ordinary ILE wave, before the next ILE."""
import json
import re
from pathlib import Path
import tempfile

import numpy as np
from scipy.special import logsumexp

from RIFT.misc import fit_check as fc, puff_batch as pb


def measured(x, fit, rows, copies):
    """One likelihood estimate per proposal. Average equal-budget copies in L."""
    fc.require(copies >= 1 and len(x) >= 2 and rows.shape == (copies * len(x), 10)
               and np.isfinite(rows).all() and (rows[:, 9] >= 0).all()
               and fit.shape == (len(x),) and np.isfinite(fit).all(), "invalid ILE coverage")
    parents = fc.match(x, rows)
    fc.require(np.all(np.bincount(parents, minlength=len(x)) == copies),
               "missing or repeated ILE measurements")
    groups = rows[np.argsort(parents, kind="stable")].reshape(len(x), copies, 10)
    logl = groups[:, :, 8]
    total = logsumexp(logl, axis=1)
    sigma = np.linalg.norm(np.exp(logl - total[:, None]) * groups[:, :, 9], axis=1)
    return np.column_stack((x, total - np.log(copies), sigma))


def prepare(root, k, suffix, copies, prefix=None):
    """PUFF and TEST share the same immutable, iteration-specific measurements."""
    grid = root / f"overlap-grid-{k}.{suffix}"
    x, _ = pb.grid(grid)
    n = len(x) if prefix is None else min(len(x), prefix)
    fc.require(n >= 2, "empty fit prefix")
    source, version = root, k
    if (root / f"internal_fetch_from_{k-1}.json").exists():
        # Native convergence sub-DAG fetch samples the last grid, possibly
        # thinning and permuting it. Match physical keys, never file order.
        source = root / f"iteration_{k-1}_cip"
        version = max(int(m[1]) for path in source.glob(f"overlap-grid-*.{suffix}")
                      if (m := re.fullmatch(r"overlap-grid-([1-9][0-9]*)\." + re.escape(suffix), path.name)))
        full, _ = pb.grid(source / f"overlap-grid-{version}.{suffix}")
        fc.match(full, x[:n])
    workers = sorted((source / f"iteration_{version-1}_cip").glob(f"overlap-grid-{version}-*.{suffix}"))
    fit = pb.frozen_values(workers or [source / f"overlap-grid-{version}.{suffix}"], x[:n])
    rows = pb.measurements(root / f"iteration_{k}_ile", suffix == "dat")
    ile = measured(x[:n], fit, rows, copies)
    folder = root / f"fit_weights-{k}"
    if folder.exists():
        existing(root, k, copies, prefix)
        fc.load_weights(folder, grid)
        with np.load(folder / "parents.npz", allow_pickle=False) as stored:
            fc.require(all(np.array_equal(stored[key], value) for key, value in
                           (("coordinates", x[:n]), ("fit", fit), ("ile", ile[:, 8]),
                            ("sigma", ile[:, 9]))), "changed feedback inputs")
        return folder
    delta = ile[:, 8] - fit
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        path = Path(tmp)
        table = path / "parents.npz"
        np.savez(table, parent=np.arange(n), coordinates=x[:n], fit=fit, ile=ile[:, 8],
                 sigma=ile[:, 9], delta=delta)
        report = dict(schema="fit-feedback-v1", iteration=k, grid=fc.digest(grid),
                      parents_sha256=fc.digest(table), retained=len(x), evaluated=n,
                      copies=copies, **fc.diagnose(ile, delta))
        (path / "report.json").write_text(json.dumps(report, allow_nan=False, indent=2))
        path.rename(folder)
    return folder


def existing(root, k, copies, prefix):
    folder = root / f"fit_weights-{k}"
    info = json.loads((folder / "report.json").read_text())
    expected = info["retained"] if prefix is None else min(prefix, info["retained"])
    fc.require(info["schema"] == "fit-feedback-v1" and info["iteration"] == k and info["evaluated"] == expected
               and info["copies"] == copies, "inconsistent feedback configuration")
    return folder


def coordinates(x, names):
    m, b, u, v, z, r, s, w = x.T
    q = b/m
    values = dict(zip(fc.KEY, x.T))
    values.update(mc=(m*b)**.6/(m+b)**.2, eta=q/(1+q)**2, q=q, mtotal=m+b,
                  chi1_perp=np.hypot(u,v), chi2_perp=np.hypot(r,s),
                  xi=(z+q*w)/(1+q), chi_eff=(z+q*w)/(1+q),
                  chi1=np.linalg.norm(x[:, 2:5], axis=1), chi2=np.linalg.norm(x[:, 5:8], axis=1),
                  chi_p=np.maximum(np.hypot(u,v), q*(4*q+3)/(4+3*q)*np.hypot(r,s)))
    # A periodic phase must not introduce a discontinuity at 2 pi.
    columns = []
    for name in names:
        if name in ("phi1", "phi2"):
            phase = np.arctan2(v, u) if name == "phi1" else np.arctan2(s, r)
            columns.extend([np.sin(phase), np.cos(phase)])
        else:
            columns.append(values[name])
    return np.column_stack(columns)


def gaussian_kl(a, b):
    """KL(a || b) with analytic weights. Singular moments are inconclusive."""
    def moments(data, mass):
        mean = np.average(data, weights=mass, axis=0)
        z = data - mean
        denom = 1 - mass @ mass
        if denom <= 0:
            raise np.linalg.LinAlgError
        cov = (z.T * mass) @ z / denom
        chol = np.linalg.cholesky(cov)
        return mean, cov, 2 * np.log(np.diag(chol)).sum()
    try:
        m, c, logc = moments(*a)
        n, d, logd = moments(*b)
        val = (np.trace(np.linalg.solve(d, c)) + (m-n) @ np.linalg.solve(d, m-n)
               - len(m) + logd - logc) / 2
        return max(0., float(val)) if np.isfinite(val) else None
    except np.linalg.LinAlgError:
        return None


def assess(root, i, suffix, copies, prefix, names, minimum, max_shift, threshold):
    fc.require(0 < minimum <= 1 and 0 <= max_shift < np.inf and 0 < threshold < np.inf,
               "invalid feedback thresholds")
    views = []
    reliable = True
    for k in range(i-1, max(i-3, 0), -1):
        folder = existing(root, k, copies, prefix)
        info = json.loads((folder / "report.json").read_text())
        _, x, _, mass = fc.load_weights(folder, root / f"overlap-grid-{k}.{suffix}")
        reliable &= (info["raw_ess"] >= minimum * len(mass)
                     and max(info["shift_mb"].values()) <= max_shift)
        views.append((coordinates(x, names), mass))
    def uniform(x):
        return x, np.full(len(x), 1/len(x))
    fresh, _ = pb.grid(root / f"overlap-grid-{i}.{suffix}")
    prediction = gaussian_kl(uniform(coordinates(fresh, names)), views[0])
    closure = gaussian_kl(uniform(views[0][0]), views[0])
    corrected = gaussian_kl(*views) if len(views) == 2 else None
    return dict(iteration=i, measured=i-1, parameters=names, corrected=corrected,
                predictive=prediction, closure=closure, reliable=bool(reliable),
                passed=bool(reliable and corrected is not None and corrected < threshold))


def select(mass, size, fraction, mode, minimum, seed):
    """Replace a bounded share of exploration centres, never the main posterior."""
    fc.require(0 < fraction < 1 and mode in ("corrected", "residual") and 0 < minimum <= 1
               and np.isfinite(mass).all() and (mass >= 0).all() and np.isclose(mass.sum(), 1),
               "invalid placement settings")
    p = mass if mode == "corrected" else np.maximum(mass - 1/len(mass), 0)
    if fc.ess(mass) < minimum * len(mass) or p.sum() <= 1e-14:
        return np.array([], dtype=int), np.array([], dtype=int)
    rng = np.random.default_rng(seed)
    count = int(size * fraction)
    return rng.choice(size, count, replace=False), rng.choice(len(p), count, p=p/p.sum())


def mix_grid(points, opts, msun):
    grid = Path(opts.inj_file)
    tag = re.fullmatch(r"overlap-grid-(\d+)\.(xml\.gz|dat)", grid.name)
    fc.require(tag and opts.random_seed is not None and opts.fit_puff_min_ess_fraction is not None
               and 0 < opts.fit_puff_fraction < 1 and 0 < opts.fit_puff_min_ess_fraction <= 1
               and not opts.covariance_inj_file, "invalid fit PUFF options or grid")
    k, suffix = int(tag[1])-1, tag[2]
    if k == 0:
        return points
    folder = existing(grid.parent, k, opts.fit_copies, opts.fit_limit)
    _, x, _, mass = fc.load_weights(folder, grid.parent / f"overlap-grid-{k}.{suffix}")
    slots, parents = select(mass, len(points), opts.fit_puff_fraction, opts.fit_puff_mode,
                            opts.fit_puff_min_ess_fraction, [opts.random_seed, k])
    result = list(points)
    for slot, parent in zip(slots, parents):
        point = points[slot].copy()
        point.m1, point.m2 = x[parent, :2] * msun
        point.s1x, point.s1y, point.s1z, point.s2x, point.s2y, point.s2z = x[parent, 2:]
        result[slot] = point
    np.savez(folder / "puff.npz", slots=slots, parents=parents, mode=opts.fit_puff_mode)
    return result

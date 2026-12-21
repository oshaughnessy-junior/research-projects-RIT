"""Private refinement from a completed classic vacuum BBH batch."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

import numpy as np
from scipy.spatial import cKDTree

from RIFT.misc import hyperpipeline_io as hp
from RIFT.misc.placement_selection import digest
from RIFT.misc.puff_target import _neighbors


def grid(path):
    """Read exactly the serialized coordinates, and provide an order-preserving subset writer."""
    if path.suffix == ".dat":
        data, names = hp.read_table(str(path))
        if tuple(names) != tuple(hp.build_column_list()):
            raise ValueError("expected a vacuum BBH grid")
        x = np.column_stack([data[k] for k in names[2:]])
        header, rows = [], []
        for line in path.read_text().splitlines():
            if line.startswith("#"):
                header.append(line)
            elif line.strip():
                rows.append(line)

        def write(out, ids):
            out.write_text("\n".join(header + [rows[i] for i in ids]) + "\n")
    else:
        from RIFT import lalsimutils as ls
        doc = ls.utils.load_filename(str(path), contenthandler=ls.cthdler)
        table = ls.lsctables.SimInspiralTable.get_table(doc)
        rows = list(table)
        if any(getattr(r, name, None) not in (0, None)
               for r in rows for name in ("alpha", "alpha4", "alpha5", "alpha6", "psi3", "beta")):
            raise ValueError("expected a vacuum BBH grid")
        x = np.array([[r.mass1, r.mass2, r.spin1x, r.spin1y, r.spin1z,
                       r.spin2x, r.spin2y, r.spin2z] for r in rows], dtype=float)

        def write(out, ids):
            from copy import copy
            del table[:]
            for j, i in enumerate(ids):
                row = copy(rows[i])
                row.simulation_id = j
                table.append(row)
            ls.utils.write_filename(doc, str(out), compress="gz")
    if x.shape != (len(rows), 8) or not len(x) or not np.isfinite(x).all():
        raise ValueError("invalid BBH grid")
    return x, write


def freeze(path, values, shift, scale):
    """Called by CIP while the draw-to-fit association is still known."""
    path = Path(path)
    x, _ = grid(path)
    if not np.isfinite(scale) or scale <= 0 or not np.isfinite(shift):
        raise ValueError("invalid likelihood scale or shift")
    fit = (np.asarray(values, dtype=float) + shift) / scale
    if fit.shape != (len(x),) or not np.isfinite(fit).all():
        raise ValueError("invalid frozen fit")
    np.savez(str(path) + ".puff.npz", x=x, fit=fit, grid=digest(path))


def match(source, query):
    dist, idx = cKDTree(np.arcsinh(source / 1e-5)).query(
        np.arcsinh(query / 1e-5), k=2, p=np.inf, distance_upper_bound=4e-7)
    if not np.isfinite(dist[:, 0]).all() or np.isfinite(dist[:, 1]).any():
        raise ValueError("missing or ambiguous physical parent")
    return idx[:, 0]


def frozen_values(paths, parents):
    blocks = []
    for path in paths:
        with np.load(str(path) + ".puff.npz", allow_pickle=False) as data:
            if data["grid"] != digest(path):
                raise ValueError("stale frozen fit")
            blocks.append(np.column_stack((data["x"], data["fit"])))
    if not blocks:
        raise ValueError("no frozen CIP workers")
    # A resampling repeat is harmless only if the bound prediction agrees.
    rows = np.unique(np.vstack(blocks), axis=0)
    if not np.isfinite(rows).all():
        raise ValueError("nonfinite frozen fit")
    return rows[match(rows[:, :8], parents), 8]


def measurements(directory, ascii_grid):
    rows = []
    for file in sorted(directory.glob("CME_out-*.xml_*_.dat")):
        if ascii_grid:
            data, names = hp.read_table(str(file))
            if tuple(names) != tuple(hp.build_column_list()):
                raise ValueError("unexpected ILE schema")
            rows.append(np.column_stack([data[k] for k in names[2:] + names[:2]]))
        else:
            data = np.loadtxt(file, ndmin=2)
            if data.shape[1] != 13:
                raise ValueError("expected a 13-column BBH ILE row")
            rows.append(data[:, 1:11])
    if not rows:
        raise ValueError("missing primary ILE measurements")
    return np.vstack(rows)


def targets(x, fit, ile, copies):
    """A repeated draw gets one vote. Every copy must support the excess."""
    if (len(x) < 2 or fit.shape != (len(x),) or not np.isfinite(fit).all()
            or not np.isfinite(x).all() or np.any(x[:, 0] < x[:, 1]) or np.any(x[:, 1] <= 0)
            or np.any(np.linalg.norm(x[:, 2:].reshape(-1, 3), axis=1) > 1 + 4e-7)):
        raise ValueError("invalid primary BBH points or fitted values")
    if copies < 1 or ile.ndim != 2 or ile.shape[1] != 10 or not np.isfinite(ile).all() or np.any(ile[:, 9] <= 0):
        raise ValueError("invalid ILE measurement or uncertainty")
    unique, first, counts = np.unique(x, axis=0, return_index=True, return_counts=True)
    if len(unique) < 2:
        raise ValueError("need two distinct primary points")
    if not np.array_equal(fit[first][match(unique, x)], fit):
        raise ValueError("conflicting predictions for repeated parents")
    idx = match(unique, ile[:, :8])
    if not np.array_equal(np.bincount(idx, minlength=len(unique)), counts * copies):
        raise ValueError("incomplete or extra primary ILE measurements")
    # Conservative placement heuristic, never used for posterior weighting.
    lower = np.full(len(unique), np.inf)
    np.minimum.at(lower, idx, ile[:, 8] - ile[:, 9])
    excess = lower - fit[first]
    near = _neighbors(unique, min(32, len(unique) - 1))
    support = np.mean(np.maximum(excess[near], 0), axis=1)
    score = np.sqrt(np.maximum(excess, 0) * support)
    # Never let a large fit error far down the tail monopolize the batch.
    size = int(np.ceil(len(unique) / 10))
    cutoff = np.partition(lower, -size)[-size]
    score *= np.exp(np.minimum(0., lower - cutoff))
    ranked = np.argsort(-score, kind="stable")
    pool = ranked[score[ranked] > 0][:size]
    return first[pool] if len(pool) else first, dict(
        fallback=not len(pool), parent_rows=first.tolist(), lower=lower.tolist(),
        excess=excess.tolist(), support=support.tolist(), score=score.tolist())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    cfg = json.loads(parser.parse_args().config.read_text())
    root, out = Path(cfg["root"]), Path(cfg["output"])
    it, count, seed = cfg["iteration"], cfg["count"], cfg["seed"]
    suffix = cfg["suffix"]
    previous = root / f"overlap-grid-{it-1}.{suffix}"
    full, write = grid(previous)
    x = full[:cfg["limit"]]
    if cfg["workers"]:
        sources = sorted((root / f"iteration_{it-2}_cip").glob(f"overlap-grid-{it-1}-*.{suffix}"))
    else:
        sources = [previous]
    fit = frozen_values(sources, x)
    ascii_grid = suffix == "dat"
    ile = measurements(root / f"iteration_{it-1}_ile", ascii_grid)
    pool, receipt = targets(x, fit, ile, cfg["copies"])
    primary, _ = grid(root / f"overlap-grid-{it}.{suffix}")
    if ascii_grid:
        from RIFT.misc.placement_selection import ascii_points
        archive = ascii_points(root / "all.net")
    else:
        archive = np.loadtxt(root / "all.net", ndmin=2, usecols=range(1, 9))
    digits = cfg["digits"]
    seen = set(map(tuple, np.round(np.vstack((archive, primary, full)), digits)))
    rng = np.random.default_rng(seed)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        seeds = Path(tmp) / ("centers." + suffix)
        # Draw extra proposals before physical rejection. Never dispatch a short slice.
        ids = rng.choice(pool, max(32, count * 4), replace=True)
        write(seeds, ids)
        base = Path(tmp) / "candidates"
        subprocess.run([cfg["exe"], *cfg["args"], "--inj-file", str(seeds),
                        "--covariance-inj-file", str(previous), "--inj-file-out", str(base),
                        "--random-seed", str(int(rng.integers(2**32))), "--fail-if-empty"], check=True)
        children, export = grid(base.with_suffix("." + suffix))
        keep = []
        for j in rng.permutation(len(children)):
            point = children[j]
            key = tuple(np.round(point, digits))
            if (key in seen or not point[0] >= point[1] > 0
                    or np.any(np.linalg.norm(point[2:].reshape(2, 3), axis=1) > 1)):
                continue
            keep.append(int(j))
            seen.add(key)
            if len(keep) == count:
                break
        if len(keep) != count:
            raise ValueError(f"only {len(keep)} distinct physical children for {count} slots")
        export(out, keep)
    receipt.update(seed=seed, scheduled=len(x), exported=len(full), pool=pool.tolist(), attempted=ids.tolist(), chosen=keep,
                   parents=digest(previous), output=digest(out), measurements=len(ile))
    (out.parent / "puff.json").write_text(json.dumps(receipt, allow_nan=False) + "\n")

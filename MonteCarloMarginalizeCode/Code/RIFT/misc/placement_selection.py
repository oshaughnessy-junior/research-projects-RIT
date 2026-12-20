"""Score private CIP draws with both fitted models. Never load worker pickles."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
from scipy.spatial import cKDTree
from scipy.stats import rankdata

GP_KEYS = ("x_train", "alpha", "feature_mean", "feature_scale", "length_scale",
           "constant", "target_mean", "target_scale")


def digest(path):
    with open(path, "rb") as stream:
        hasher = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
        return hasher.hexdigest()


def forest_arrays(model):
    trees = [est.tree_ for est in model.estimators_]
    roots = np.cumsum([0] + [tree.node_count for tree in trees[:-1]])
    arrays = {"roots": roots, "depth": max(tree.max_depth for tree in trees)}
    for key in ("children_left", "children_right"):
        arrays[key] = np.concatenate([
            np.where(child < 0, -1, child + start)
            for tree, start in zip(trees, roots) for child in [getattr(tree, key)]])
    arrays["feature"] = np.concatenate([t.feature for t in trees])
    arrays["threshold"] = np.concatenate([t.threshold for t in trees])
    arrays["value"] = np.concatenate([t.value[:, 0, 0] for t in trees])
    return arrays


def forest_predict(data, x):
    # sklearn converts the input to float32 before comparing with double splits.
    x = np.asarray(x, dtype=np.float32)
    nodes = np.broadcast_to(data["roots"][:, None], (len(data["roots"]), len(x))).copy()
    left, right = data["children_left"], data["children_right"]
    features, thresholds = data["feature"], data["threshold"]
    for _ in range(int(data["depth"])):
        tree, row = np.where(left[nodes] >= 0)
        if not len(row):
            break
        idx = nodes[tree, row]
        nodes[tree, row] = np.where(x[row, features[idx]] <= thresholds[idx],
                                    left[idx], right[idx])
    if np.any(left[nodes] >= 0):
        raise ValueError("incomplete RF traversal")
    predictions = data["value"][nodes]
    return predictions.mean(axis=0), predictions.std(axis=0)


def snapshot(model, grid, archive, names, training, draws, shift):
    arrays = (forest_arrays(model) if hasattr(model, "estimators_") else
              {key: getattr(model, key) for key in GP_KEYS})
    np.savez_compressed(grid + ".npz", archive=digest(archive), grid=digest(grid),
                        names=names, training=training, draws=draws, shift=float(shift), **arrays)


def coverage_distance(training, x, periods):
    scale = training.std(axis=0)
    scale[np.ptp(training, axis=0) == 0] = 1
    data, queries = training / scale, x / scale
    box = np.zeros(len(scale))
    for column, period in periods.items():
        box[column] = period / scale[column]
        data[:, column] %= box[column]
        queries[:, column] %= box[column]
    return cKDTree(data, boxsize=box if periods else None).query(queries)[0]


def choose(physical, measured, primary, training, x, rf, gp, spread, count, digits,
           periods=None, inside=None):
    """Return indices in the original pooled grid and an audit of eligible rows."""
    if count < 1 or not 0 <= digits <= 15:
        raise ValueError("invalid placement budget or precision")
    for a in (physical, measured, primary, training, x, rf, gp, spread):
        if not len(a) or not np.isfinite(a).all():
            raise ValueError("placement needs finite, nonempty inputs")
    seen = set(map(tuple, np.round(np.vstack((measured, primary)), digits)))
    eligible = []
    for i, key in enumerate(map(tuple, np.round(physical, digits))):
        if key not in seen and (inside is None or inside[i]):
            eligible.append(i)
            seen.add(key)
    if len(eligible) < count:
        raise ValueError(f"only {len(eligible)} distinct new placement rows for {count} slots")
    coverage = coverage_distance(training, x, periods or {})
    disagreement = np.abs(rf - gp)

    def rank(values):
        return rankdata(values[eligible]) / len(eligible)

    lower = np.minimum(rf, gp)
    base = rank(lower) * (1 + rank(disagreement) + rank(spread) + rank(coverage))
    # A rank alone can make a 50-nat loss look like one step. Discount
    # points below the last slot by the relative conservative likelihood.
    # A single optimistic prediction cannot set the scale for the batch.
    cutoff = np.partition(lower[eligible], -count)[-count]
    penalty = np.exp(np.minimum(lower[eligible] - cutoff, 0.0))
    base *= penalty
    # Space the actual ILE points, including spins absent from the fit.
    reference = np.vstack((primary, physical[eligible]))
    units = reference.std(axis=0)
    units[np.ptp(reference, axis=0) == 0] = 1
    pool = physical[eligible] / units
    distance = cKDTree(primary / units).query(pool)[0]
    rows = [dict(index=i, rf=float(rf[i]), gp=float(gp[i]), spread=float(spread[i]),
                 disagreement=float(disagreement[i]), coverage=float(coverage[i]),
                 base=float(b), likelihood_factor=float(factor))
            for i, b, factor in zip(eligible, base, penalty)]
    picks = []
    available = np.ones(len(eligible), dtype=bool)
    for _ in range(count):
        scores = base * (distance / (1 + distance))
        scores[~available] = -np.inf
        j = int(np.argmax(scores))
        rows[j].update(order=len(picks), separation=float(distance[j]), score=float(scores[j]))
        picks.append(eligible[j])
        distance = np.minimum(distance, np.linalg.norm(pool - pool[j], axis=1))
        available[j] = False
    return picks, rows


def ascii_points(path):
    from RIFT.misc import hyperpipeline_io
    data, _ = hyperpipeline_io.read_table(str(path))
    return np.column_stack([data[k] for k in ("m1", "m2", "a1x", "a1y", "a1z", "a2x", "a2y", "a2z")])


def grids(paths, output):
    """Load primary, RF and GP in order. Copy source rows without inverse transforms."""
    if output.suffix == ".dat":
        points = [ascii_points(p) for p in paths]
        lines = [p.read_text().splitlines(True) for p in paths[1:]]
        headers = [[s for s in group if s.startswith("#")] for group in lines]
        if headers[0] != headers[1]:
            raise ValueError("candidate grid headers differ")
        rows = [s for group in lines for s in group if s.strip() and not s.startswith("#")]

        def write(indices):
            output.write_text("".join(headers[0] + [rows[i].rstrip() + "\n" for i in indices]))
    else:
        from RIFT import lalsimutils as ls
        docs = [ls.utils.load_filename(str(p), contenthandler=ls.cthdler) for p in paths]
        tables = [ls.lsctables.SimInspiralTable.get_table(doc) for doc in docs]
        points = [np.array([[r.mass1, r.mass2, r.spin1x, r.spin1y, r.spin1z,
                             r.spin2x, r.spin2y, r.spin2z] for r in table]) for table in tables]
        rows = list(tables[1]) + list(tables[2])

        def write(indices):
            del tables[1][:]
            for j, i in enumerate(indices):
                row = rows[i]
                row.process_id = row.simulation_id = j
                tables[1].append(row)
            ls.utils.write_filename(docs[1], str(output), compress="gz")
    return points, write


def main(argv=None):
    from RIFT.interpolators.cached_matern_gp import CachedMaternMean
    from RIFT import lalsimutils
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("archive", "primary", "rf", "gp", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("count", "digits", "rf-count", "gp-count"):
        parser.add_argument("--" + name, type=int, required=True)
    args = parser.parse_args(argv)
    paths = (args.primary, args.rf, args.gp)
    (primary, rf_points, gp_points), write = grids(paths, args.output)
    if args.output.suffix == ".dat":
        measured = ascii_points(args.archive)
    else:
        measured = np.loadtxt(args.archive, usecols=range(1, 9), ndmin=2)
    archive = digest(args.archive)
    with np.load(str(args.rf) + ".npz", allow_pickle=False) as forest, \
            np.load(str(args.gp) + ".npz", allow_pickle=False) as kernel:
        if not np.array_equal(forest["names"], kernel["names"]):
            raise ValueError("different fit coordinates")
        for model, path, points, n in ((forest, args.rf, rf_points, args.rf_count),
                                        (kernel, args.gp, gp_points, args.gp_count)):
            if model["grid"] != digest(path) or model["archive"] != archive:
                raise ValueError("stale placement snapshot")
            if len(points) != n or model["draws"].shape != (n, len(model["names"])):
                raise ValueError("wrong candidate count or dimension")
        x = np.vstack([forest["draws"], kernel["draws"]])
        training = np.unique(np.vstack([forest["training"], kernel["training"]]), axis=0)
        # RF may cap its training set independently. Do not score a draw as
        # interior if the other model would have rejected it.
        inside = np.ones(len(x), dtype=bool)
        for model in (forest, kernel):
            retained = model["training"]
            inside &= np.all((x >= retained.min(axis=0)) & (x <= retained.max(axis=0)), axis=1)
        periods = lalsimutils.periodic_fit_columns(forest["names"])
        rf, spread = forest_predict(forest, x)
        rf += float(forest["shift"])
        gp = CachedMaternMean(backend="numpy", **{k: kernel[k] for k in GP_KEYS}).predict(x)
        gp = np.asarray(gp).reshape(-1) + float(kernel["shift"])
        picks, rows = choose(np.vstack((rf_points, gp_points)), measured, primary,
                             training, x, rf, gp, spread, args.count, args.digits, periods, inside)
    for row in rows:
        idx = row["index"]
        row.update(source="rf" if idx < len(rf_points) else "gp",
                   row=idx if idx < len(rf_points) else idx - len(rf_points))
    write(picks)
    receipt = dict(archive=archive, inputs={p.name: digest(p) for p in paths},
                   output=digest(args.output), picks=picks, candidates=rows)
    args.output.parent.joinpath("selection.json").write_text(json.dumps(receipt, indent=2, allow_nan=False) + "\n")

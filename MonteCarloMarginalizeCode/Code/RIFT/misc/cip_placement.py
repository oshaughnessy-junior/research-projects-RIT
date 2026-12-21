"""Optional proposal grids for ordinary BasicIteration ILE passes."""
import io
import random
import re
import shlex
from typing import NamedTuple


class Placement(NamedTuple):
    iteration: int
    model: str
    count: int
    rank: int

    @property
    def name(self):
        return f"placement_{self.iteration}_{self.model.replace('-', '_')}"


HELP = ("Extra interior ILE points for zero-based follow-on iteration ITER. "
        "Repeat for both models, e.g. 2:rf:64 and 2:gp-matern-cupy:64:256 "
        "(or gp-matern-numpy). Only measured ILE rows enter later fits.")


def schedule(specs, start, stop):
    result = {}
    for spec in specs:
        match = re.fullmatch(r"([0-9]+):(rf|gp-matern-(?:cupy|numpy)):([0-9]+)(?::([0-9]+))?", spec)
        if not match:
            raise ValueError(f"invalid --cip-placement {spec}")
        it, model, count, rank = match.groups()
        lane = Placement(int(it), model, int(count), int(rank or 0))
        if not start < lane.iteration < stop or not lane.count:
            raise ValueError(f"--cip-placement needs a follow-on iteration and positive count: {spec}")
        if (model == "rf" and rank is not None) or (model != "rf" and not lane.rank):
            raise ValueError("specify a positive placement rank only for projected GP")
        lanes = result.setdefault(lane.iteration, [])
        if any(other.model.split('-')[0] == model.split('-')[0] for other in lanes):
            raise ValueError(f"duplicate --cip-placement model: {spec}")
        lanes.append(lane)
    return result


def arguments(stage, lane, training_box=False):
    """Retain the physical coordinates, priors and integration settings."""
    # BasicIteration has already quoted bracketed ranges for Condor.
    # Preserve their exact spelling while removing model and export controls.
    replace = {"--fit-method", "--n-output-samples", "--gp-matern-projection",
               "--gp-matern-max-train-points", "--gp-predict-backend", "--fit-save-gp",
               "--contingency-unevolved-neff", "--internal-bound-factor-if-n-eff-small"}
    incompatible = {"--fit-load-gp", "--fit-load-quadratic", "--fit-load-quadratic-path",
                    "--fit-save-jax", "--fname", "--fname-lalinference", "--fname-output-samples",
                    "--fname-output-integral", "--integrate-prior", "--not-worker",
                    "--no-save-samples", "--posterior-unique-draw", "--fit-uncertainty-added",
                    "--using-eos-index", "--save-hyperfile-only", "--output-prior-dictionary-file",
                    "--check-good-enough", "--internal-placement-training-box", "--internal-placement-committee"}
    # shlex validates the values but Condor needs the original quoting.
    # Keep each token's source span, including quoted spaces in e.g. fit paths.
    stream = io.StringIO(stage)
    lexer = shlex.shlex(stream, posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    kept = []
    while True:
        start = stream.tell()
        token = lexer.get_token()
        if token is None:
            break
        flag, equals, value = token.partition("=")
        if flag in replace:
            if not equals:
                value = lexer.get_token()
            if not value or value.startswith("--"):
                raise ValueError(f"missing value for {flag}")
            continue
        # argparse accepts unambiguous prefixes. Never let abbreviated
        # load, output or dispatch flags bypass the independent fit.
        if flag.startswith("--") and any(opt.startswith(flag) for opt in incompatible | replace):
            raise ValueError(f"--cip-placement cannot inherit {flag}")
        kept.append(stage[start:stream.tell()].strip())
    args = " ".join(kept + ["--no-plots", "--n-output-samples", str(lane.count)])
    if training_box:
        args += " --internal-placement-training-box"
    if lane.model == "rf":
        return args + " --fit-method rf"
    return (args + " --fit-method gp-matern --gp-matern-projection "
            + lane.model.split("-")[-1] + f" --gp-matern-max-train-points {lane.rank}")

def check_ile(args):
    """Validate the likelihood path before scheduling any additional points."""
    flags = set(shlex.split(args))
    if "--vectorized" not in flags or not flags.intersection({"--time-marginalization", "-m"}):
        raise ValueError("--cip-placement requires --time-marginalization --vectorized")
    if flags.intersection({"--zero-likelihood", "--calibration-dump-responsibilities"}):
        raise ValueError("--cip-placement requires measured marginal likelihoods")
    if "--gpu" not in flags:
        if not flags.intersection({"--rotation-slow", "--freqresponse"}):
            raise ValueError("--cip-placement requires --gpu --force-xpy even on CPU")
    elif "--force-xpy" not in flags:
        args += " --force-xpy "
    return args


def seeded_ile(args, copies):
    """Split a literal seed across auxiliary jobs and their Condor copies."""
    if copies < 1:
        raise ValueError("placement requires at least one ILE copy")
    pattern = r"""(?<!\S)--seed(?:=|\s+)(['"]?)([0-9]+)\1(?!\S)"""
    matches = re.findall(pattern, args)
    flags = [s for s in shlex.split(args) if s.partition("=")[0] == "--seed"]
    if len(matches) != len(flags) or len(matches) > 1:
        raise ValueError("placement needs a single literal nonnegative --seed or no seed")
    if not matches:
        return args, None
    seed = int(matches[0][1])
    # Condor appends an unpadded process number. Fixed-width prefixes
    # keep the concatenation injective and below NumPy's uint32 limit.
    scale = 10 ** (9 - len(str(copies - 1)))
    if scale < 1:
        raise ValueError("too many placement copies for distinct 32-bit seeds")

    def prefixes():
        rng = random.Random(seed)
        start = rng.randrange(scale, 4 * scale)
        for i in range(3 * scale):
            prefix = scale + (start - scale + i) % (3 * scale)
            if not str(seed).startswith(str(prefix)):
                yield prefix
        raise ValueError("exhausted placement seed prefixes")

    return re.sub(pattern, "--seed $(macroplacementseed)$(process)", args), prefixes()

def limit_to_training_box(predict, training):
    """Restrict proposal mass to the marginal ranges of retained fit features."""
    import numpy as np

    x = np.asarray(training, dtype=float)
    if x.ndim != 2 or not len(x) or not np.isfinite(x).all():
        raise ValueError("placement needs finite training coordinates")
    low, high = x.min(axis=0), x.max(axis=0)

    def bounded(values):
        values = np.atleast_2d(values)
        if values.shape[1:] != low.shape:
            raise ValueError("placement feature dimensions changed")
        inside = np.all((values >= low) & (values <= high), axis=1)
        result = np.full(len(values), -np.inf)
        if inside.any():
            result[inside] = np.asarray(predict(values[inside])).reshape(-1)
        return result

    return bounded


def selection_schedule(specs, placements):
    selected = {}
    for spec in specs:
        if not re.fullmatch(r"[0-9]+:[0-9]+", spec):
            raise ValueError(f"invalid --cip-placement-select {spec}")
        it, count = map(int, spec.split(":"))
        lanes = placements.get(it, ())
        if len(lanes) != 2 or it in selected or not 0 < count <= sum(p.count for p in lanes):
            raise ValueError("--cip-placement-select needs an RF and GP pair and one valid budget per iteration")
        selected[it] = Placement(it, "selected", count, 0)
    return selected


def puff_schedule(specs, start, stop):
    requests = {}
    for spec in specs:
        if not re.fullmatch(r"[0-9]+:[0-9]+:[0-9]+", spec):
            raise ValueError(f"invalid --cip-placement-puff {spec}")
        it, count, seed = map(int, spec.split(":"))
        if it in requests or not start + 2 <= it < stop or count < 1:
            raise ValueError("targeted puff needs one positive budget after a measured CIP grid")
        requests[it] = Placement(it, "puff", count, 0), seed
    return requests

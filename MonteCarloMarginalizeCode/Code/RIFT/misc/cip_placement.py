"""Optional proposal grids for ordinary BasicIteration ILE passes."""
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


def arguments(stage, lane):
    """Retain the physical coordinates, priors and integration settings."""
    # BasicIteration has already quoted bracketed ranges for Condor.
    # Preserve their exact spelling while removing model and export controls.
    replace = ("--fit-method", "--n-output-samples", "--gp-matern-projection",
               "--gp-matern-max-train-points", "--gp-predict-backend", "--fit-save-gp")
    for token in shlex.split(stage):
        flag = token.partition("=")[0]
        if flag not in replace and flag.startswith((
                "--fit-load", "--fit-save", "--fname", "--integrate-prior", "--not-worker",
                "--no-save-samples", "--posterior-unique-draw", "--fit-uncertainty-added",
                "--using-eos-index", "--save-hyperfile-only", "--output-prior-dictionary-file")):
            raise ValueError(f"--cip-placement cannot inherit {flag}")
    for flag in replace:
        stage = re.sub(r"(?<!\S)" + flag + r"(?:=|\s+)\S+", "", stage)
    args = f"{stage.strip()} --no-plots --n-output-samples {lane.count}"
    if lane.model == "rf":
        return args + " --fit-method rf"
    return (args + " --fit-method gp-matern --gp-matern-projection "
            + lane.model.split("-")[-1] + f" --gp-matern-max-train-points {lane.rank}")

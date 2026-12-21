#!/usr/bin/env python3
"""Select BBH seed rows for util_ParameterPuffball.py after matching ILE."""

import argparse
import csv
import gzip
import xml.etree.ElementTree as ET

import numpy as np

from RIFT.misc.puff_target import select_parents


def xml_open(path, mode):
    return (gzip.open if path.endswith(".gz") else open)(path, mode)


def load_grid(path):
    with xml_open(path, "rb") as handle:
        doc = ET.parse(handle)
    (table,) = doc.findall(".//Table[@Name='sim_inspiral:table']")
    names = [col.get("Name").split(":")[-1] for col in table.findall("Column")]
    fields = "mass1 mass2 spin1x spin1y spin1z spin2x spin2y spin2z".split()
    cols = [names.index(k) for k in fields]
    unsupported = [
        names.index(k)
        for k in ("alpha", "alpha4", "alpha5", "alpha6", "psi3", "beta")
        if k in names
    ]
    (stream,) = table.findall("Stream")
    if stream.get("Delimiter", ",") != ",":
        raise ValueError("expected a comma-separated XML stream")
    lines = [s.strip() for s in (stream.text or "").splitlines() if s.strip()]
    grid = []
    for line in lines:
        row = next(csv.reader([line], escapechar="\\", strict=True))
        if len(row) == len(names) + 1 and not row[-1]:
            row.pop()
        if len(row) != len(names):
            raise ValueError("expected one full sim_inspiral row per line")
        if any(float(row[i] or 0) != 0 for i in unsupported):
            raise ValueError("expected quasicircular vacuum BBH rows")
        grid.append([float(row[i]) for i in cols])
    return doc, stream, lines, grid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--parents", required=True, help="vacuum BBH sim_inspiral XML[.gz]"
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--frozen-export", action="append",
                        help="CIP grid with its bound .puff.npz predictions. Repeat for workers.")
    source.add_argument(
        "--fit-log-likelihood",
        help="single column of frozen fit values in exact XML row order",
    )
    parser.add_argument("--ile", required=True, help="complete 13-column ILE table")
    parser.add_argument("--output", required=True, help="new XML[.gz] for puff centers")
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--strategy", choices=("top", "local"), default="top")
    parser.add_argument("--fraction", type=float, default=0.1)
    parser.add_argument("--neighbors", type=int, default=32)
    args = parser.parse_args()
    try:
        doc, stream, lines, x = load_grid(args.parents)
        if args.frozen_export:
            from pathlib import Path
            from RIFT.misc.puff_batch import frozen_values
            fit = frozen_values(list(map(Path, args.frozen_export)), np.asarray(x))
        else:
            fit = np.loadtxt(args.fit_log_likelihood, ndmin=2)
            if fit.shape[1] != 1:
                raise ValueError("expected a single fitted log likelihood column")
            fit = fit[:, 0]
        ile = np.loadtxt(args.ile, ndmin=2)
        ids = select_parents(
            x,
            fit,
            ile,
            args.count,
            args.seed,
            args.strategy,
            args.fraction,
            args.neighbors,
        )
        # Retain unmodified numeric precision, IDs and auxiliary columns.
        chosen = [lines[i] for i in ids]
        for i in range(len(chosen) - 1):
            if not chosen[i].endswith(","):
                chosen[i] += ","
        stream.text = "\n" + "\n".join(chosen) + "\n"
        with xml_open(args.output, "xb") as handle:
            doc.write(handle, encoding="utf-8", xml_declaration=True)
    except (
        OSError,
        ET.ParseError,
        csv.Error,
        ValueError,
        np.linalg.LinAlgError,
    ) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()

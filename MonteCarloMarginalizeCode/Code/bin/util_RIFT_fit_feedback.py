#!/usr/bin/env python
"""Produce one iteration's fit weights after ordinary ILE has finished."""
import argparse
from pathlib import Path
from RIFT.misc.fit_feedback import prepare


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iteration", type=int, required=True)
    parser.add_argument("--fit-suffix", choices=("xml.gz", "dat"), required=True)
    parser.add_argument("--fit-copies", type=int, required=True)
    parser.add_argument("--fit-limit", type=int)
    args = parser.parse_args()
    folder = prepare(Path.cwd(), args.iteration, args.fit_suffix, args.fit_copies, args.fit_limit)
    print((folder / "report.json").read_text())


if __name__ == "__main__":
    main()

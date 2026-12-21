#!/usr/bin/env python
"""Optional AND gate around this installation's convergence_test_samples.py."""
import argparse
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


def main():
    from RIFT.misc.fit_check import gate

    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--fit-report")
    mode.add_argument("--fit-feedback", choices=("report", "veto"))
    parser.add_argument("--fit-suffix", choices=("dat", "xml.gz"), default="xml.gz")
    parser.add_argument("--fit-copies", type=int, default=1)
    parser.add_argument("--fit-limit", type=int)
    parser.add_argument("--fit-shuffled-prefix", action="store_true")
    parser.add_argument("--fit-kl-threshold", type=float, default=0.02)
    parser.add_argument("--min-raw-fraction", type=float, required=True)
    parser.add_argument("--max-shift-mb", type=float, required=True)
    parser.add_argument("--samples", action="append", required=True)
    parser.add_argument("--iteration", type=int, required=True)
    parser.add_argument("--write-file-on-success", default=Path("INTRINSIC_CONVERGED"), type=Path)
    args, rest = parser.parse_known_args()
    marker = args.write_file_on_success
    if len(args.samples) != 2 or marker.exists():
        parser.error("need current and previous samples and a fresh marker path")
    # A Python crash also exits 1. Require the child's private success marker.
    with TemporaryDirectory() as directory:
        proof = Path(directory) / "passed"
        cmd = [sys.executable, str(Path(__file__).with_name("convergence_test_samples.py")),
               "--samples", args.samples[0], "--samples", args.samples[1],
               "--iteration", str(args.iteration), "--write-file-on-success", str(proof)]
        result = subprocess.run(cmd + rest, check=False)
        ordinary = result.returncode == 1 and proof.is_file()
        if not ordinary and (result.returncode != 0 or proof.exists()):
            return 2
    if args.fit_feedback:
        import json
        from RIFT.misc.fit_feedback import assess
        params = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
        params.add_argument("--parameter", action="append", required=True)
        names = params.parse_known_args(rest)[0].parameter
        i = args.iteration
        root = Path(args.samples[0]).parent
        if (i < 2 or args.fit_shuffled_prefix != (args.fit_limit is not None)
                or list(map(Path, args.samples)) != [root / f"posterior_samples-{j}.dat" for j in (i,i-1)]):
            parser.error("inconsistent feedback sample files or prefix")
        report = assess(root, i, args.fit_suffix, args.fit_copies, args.fit_limit, names,
                        args.min_raw_fraction, args.max_shift_mb, args.fit_kl_threshold)
        report.update(ordinary_stop=ordinary, mode=args.fit_feedback)
        text = json.dumps(report, allow_nan=False, indent=2)
        print(text)
        (root / f"fit_convergence-{i}.json").write_text(text)
        if not ordinary or (args.fit_feedback == "veto" and not report["passed"]):
            return 0
    elif not ordinary or not gate(args.fit_report, args.samples[0], args.iteration,
                args.min_raw_fraction, args.max_shift_mb):
        print("Fit check vetoed convergence")
        return 0
    marker.touch(exist_ok=False)
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Fit gate error: {exc}", file=sys.stderr)
        sys.exit(2)

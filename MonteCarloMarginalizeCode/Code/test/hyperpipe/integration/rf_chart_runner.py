"""Run EOS_POST in a temporary test directory using the checkout under test."""
import contextlib
from pathlib import Path
import runpy
import sys

BIN = Path(__file__).resolve().parents[3] / 'bin'


def invoke(script, args):
    # These scripts own process globals. Run only on the main thread.
    previous = sys.argv
    try:
        sys.argv = [str(BIN / script)] + args.split()
        with contextlib.redirect_stdout(sys.stderr):
            return runpy.run_path(sys.argv[0], run_name='__main__')
    finally:
        sys.argv = previous

"""Fixtures shared by the ledger test files.  A module-scoped fixture is built once per file."""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ledger_common import _command, run_bounded  # noqa: E402


@pytest.fixture(scope="module")
def clean_run(tmp_path_factory):
    run_dir = str(tmp_path_factory.mktemp("ledger") / "clean")
    cmd, env = _command(run_dir)
    assert run_bounded(cmd, env=env).returncode == 0
    return run_dir

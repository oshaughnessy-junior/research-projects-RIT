"""Regression tests for Issue #231:

1. ``--distance-marginalization`` is only implemented on the xpy/NoLoop likelihood
   path (``--time-marginalization --vectorized --gpu``, plus ``--force-xpy`` when
   CuPy/GPU is absent).  Previously, invoking it without reaching that path skipped
   ``sampler.add_parameter("distance", ...)`` while ``likelihood_function`` still
   required ``distance``, raising ``TypeError`` on every intrinsic point.
2. When EVERY intrinsic point in the batch loop fails and is skipped, the driver
   must exit non-zero (unless an explicit soft-fail option was requested) rather
   than returning exit code 0 with zero output files.
"""
import os
import subprocess
import sys
import tempfile
from types import SimpleNamespace

import numpy as np
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
BIN = os.path.abspath(os.path.join(HERE, "..", "bin", "integrate_likelihood_extrinsic_batchmode"))

pytestmark = pytest.mark.skipif(not os.path.exists(BIN), reason="ILE executable not in this tree")


@pytest.fixture(scope="module")
def dummy_lookup_table():
    with tempfile.TemporaryDirectory(prefix="ile_dmarg_231_") as tmp:
        path = os.path.join(tmp, "lookup.npz")
        np.savez(path, phase_marginalization=np.array(False))
        yield path


@pytest.mark.parametrize(
    "extra_flags,expected_token",
    [
        (["--time-marginalization", "--vectorized"], "--force-xpy"),
        (["--vectorized", "--gpu", "--force-xpy"], "--time-marginalization"),
        (["--time-marginalization", "--gpu", "--force-xpy"], "--vectorized"),
    ],
    ids=["no-gpu-no-force-xpy", "no-time-marg", "no-vectorized"],
)
def test_distance_marginalization_refuses_non_noloop_paths(dummy_lookup_table, extra_flags, expected_token):
    cmd = [
        sys.executable, BIN,
        "--event-time", "1000000000.0",
        "--sampler-method", "AV",
        "--distance-marginalization",
        "--distance-marginalization-lookup-table", dummy_lookup_table,
    ] + extra_flags
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=60)
    assert proc.returncode != 0, "expected refusal, got exit 0:\n" + proc.stdout[-1500:]
    assert "--distance-marginalization was requested, but this configuration does not reach" in proc.stdout, (
        proc.stdout[-1500:]
    )
    assert expected_token in proc.stdout, proc.stdout[-1500:]


def test_psi_marginalization_refusal_precedes_distance_marginalization(dummy_lookup_table):
    """Ensure test_psi_marginalization.py's refusal ordering stays intact."""
    cmd = [
        sys.executable, BIN,
        "--event-time", "1000000000.0",
        "--psi-marginalization",
        "--distance-marginalization",
        "--distance-marginalization-lookup-table", dummy_lookup_table,
    ]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=60)
    assert proc.returncode != 0
    assert "--psi-marginalization was requested, but this configuration cannot honour it" in proc.stdout, (
        proc.stdout[-1500:]
    )


def test_signature_agreement_guard_catches_missing_distance():
    """Exec the driver's own pre-integration signature check against a drifted signature."""
    with open(BIN) as f:
        src = f.read()
    marker = "    _missing_like_args = [p for p in args if (p not in unpinned_params) and (p not in pinned_params)]"
    start = src.index(marker)
    end = src.index("    # if exactly zero likelihood function", start)
    block = "\n".join(line[4:] for line in src[start:end].splitlines())

    def likelihood_function(right_ascension, declination, phi_orb, inclination, psi, distance):
        pass

    args = likelihood_function.__code__.co_varnames[:likelihood_function.__code__.co_argcount]
    ns_bad = {
        "args": args,
        "unpinned_params": ["right_ascension", "declination", "phi_orb", "inclination", "psi"],
        "pinned_params": {"n": 100},
    }
    with pytest.raises(ValueError, match="distance"):
        exec(compile(block, BIN, "exec"), ns_bad)

    ns_pinned = {
        "args": args,
        "unpinned_params": ["right_ascension", "declination", "phi_orb", "inclination", "psi"],
        "pinned_params": {"distance": 100.0},
    }
    exec(compile(block, BIN, "exec"), ns_pinned)


def _exec_all_skipped_tail(n_attempted, n_skipped, *, soft_cuda=False, empty_file=False):
    with open(BIN) as f:
        src = f.read()
    start = src.index("if _n_points_attempted > 0 and _n_points_skipped == _n_points_attempted:")
    end = src.index("# ---- Calibration pilot output", start)
    block = src[start:end]

    exits = []
    printed = []
    ns = {
        "_n_points_attempted": n_attempted,
        "_n_points_skipped": n_skipped,
        "opts": SimpleNamespace(
            internal_soft_fail_on_cuda_error=soft_cuda,
            internal_make_empty_file_on_error=empty_file,
        ),
        "print": lambda *a, **k: printed.append(" ".join(str(x) for x in a)),
        "sys": SimpleNamespace(exit=lambda code=0: exits.append(code)),
    }
    exec(compile(block, BIN, "exec"), ns)
    return exits, printed


def test_all_points_skipped_exits_nonzero():
    exits, printed = _exec_all_skipped_tail(3, 3)
    assert exits == [1]
    assert any("HARD FAILURE: all 3 intrinsic point(s) failed and were skipped" in s for s in printed)


def test_partial_skip_does_not_exit_nonzero():
    exits, _ = _exec_all_skipped_tail(3, 2)
    assert exits == []


def test_empty_point_list_does_not_exit_nonzero():
    exits, _ = _exec_all_skipped_tail(0, 0)
    assert exits == []


def test_soft_fail_opt_in_preserves_exit_zero():
    exits_empty, _ = _exec_all_skipped_tail(2, 2, empty_file=True)
    exits_cuda, _ = _exec_all_skipped_tail(2, 2, soft_cuda=True)
    assert exits_empty == []
    assert exits_cuda == []


def test_unclassified_handler_wording_preserved():
    with open(BIN) as f:
        src = f.read()
    assert "Cause not classified -- read the traceback above; it names the failing call." in src
    assert "_n_points_attempted += 1" in src
    assert "_n_points_skipped += 1" in src

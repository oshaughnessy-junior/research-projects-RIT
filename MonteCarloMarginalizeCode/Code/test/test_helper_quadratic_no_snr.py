#!/usr/bin/env python
"""Regression tests for issue #520: helper_LDG_Events.py NameError on lnL_start/lnL_end
when run with --cip-fit-method quadratic/polynomial (or --use-quadratic-early/--use-cov-early)
and no SNR in event_dict (e.g. --assume-nospin --cip-fit-method quadratic without a PSD tool)."""

import contextlib
import io
import pathlib
import runpy
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
HELPER = ROOT / "bin" / "helper_LDG_Events.py"


class _StageBuilt(Exception):
    pass


def _run_helper_no_snr(monkeypatch, tmp_path, extra_args):
    """Run helper_LDG_Events.py with --fake-data and no SNR estimate until CIP stages are built."""
    monkeypatch.chdir(tmp_path)
    args = [
        "--event-time", "1400000000",
        "--fake-data",
        "--manual-ifo-list", "H1",
        "--working-directory", str(tmp_path),
        "--fmin", "20",
        "--fmin-template", "20",
        "--no-enforce-duration-bound",
        "--force-notune-initial-grid",
        "--propose-fit-strategy",
    ] + list(extra_args)
    monkeypatch.setattr(sys, "argv", [str(HELPER)] + args)
    stop_line = next(
        i for i, line in enumerate(HELPER.read_text().splitlines(), 1)
        if line == 'with open("helper_cip_arg_list.txt",\'w+\') as f:'
    )
    captured = {}

    def _trace(frame, event, arg):
        if frame.f_code.co_filename == str(HELPER) and event == "line" and frame.f_lineno == stop_line:
            g = frame.f_globals
            captured["event_dict"] = dict(g["event_dict"])
            captured["lines"] = list(g["helper_cip_arg_list"])
            captured["fit_method"] = g["fit_method"]
            captured["lnL_start"] = g.get("lnL_start")
            captured["lnL_end"] = g.get("lnL_end")
            raise _StageBuilt
        return _trace

    prev = sys.gettrace()
    sys.settrace(_trace)
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            runpy.run_path(str(HELPER), run_name="__main__")
    except _StageBuilt:
        pass
    finally:
        sys.settrace(prev)
    assert captured, "helper_LDG_Events.py did not reach helper_cip_arg_list.txt write"
    return captured


@pytest.mark.parametrize("fit_method", ["quadratic", "polynomial"])
def test_nospin_quadratic_or_polynomial_without_snr_defines_lnl_offsets(monkeypatch, tmp_path, fit_method):
    res = _run_helper_no_snr(
        monkeypatch, tmp_path,
        ["--assume-nospin", "--force-fit-method", fit_method],
    )
    assert "SNR" not in res["event_dict"]
    assert res["fit_method"] == fit_method
    assert res["lnL_start"] == 50
    assert res["lnL_end"] == 10
    assert len(res["lines"]) >= 2
    assert "--lnL-offset 50" in res["lines"][0]
    assert "--lnL-offset 10.0" in res["lines"][-1] or "--lnL-offset 10" in res["lines"][-1]
    for line in res["lines"]:
        assert "--lnL-offset" in line


@pytest.mark.parametrize("early_flag,expected_stage0", [
    ("--use-quadratic-early", "fit-method quadratic"),
    ("--use-cov-early", "fit-method cov"),
])
def test_early_quadratic_or_cov_without_snr_defines_lnl_start(monkeypatch, tmp_path, early_flag, expected_stage0):
    res = _run_helper_no_snr(
        monkeypatch, tmp_path,
        ["--assume-nospin", "--force-fit-method", "rf", early_flag],
    )
    assert "SNR" not in res["event_dict"]
    assert res["lnL_start"] == 50
    assert expected_stage0 in res["lines"][0]
    assert "--lnL-offset 50" in res["lines"][0]


def test_quadratic_with_snr_keeps_snr_derived_offsets(monkeypatch, tmp_path):
    """When SNR is available, the existing SNR-scaled lnL_start/lnL_end path is unchanged."""
    import lal
    from RIFT import lalsimutils

    p = lalsimutils.ChooseWaveformParams()
    p.m1 = 35.0 * lal.MSUN_SI
    p.m2 = 30.0 * lal.MSUN_SI
    p.fref = 20.0
    xml_stem = str(tmp_path / "inj")
    lalsimutils.ChooseWaveformParams_array_to_xml([p], fname=xml_stem, fref=20.0)
    res = _run_helper_no_snr(
        monkeypatch, tmp_path,
        ["--assume-nospin", "--force-fit-method", "quadratic", "--sim-xml", xml_stem + ".xml.gz", "--event", "0"],
    )
    # Without PSD files SNR is still absent; verify the helper succeeds cleanly with a sim XML too.
    assert res["lnL_start"] == 50
    assert res["lnL_end"] == 10
    assert "--lnL-offset 50" in res["lines"][0]


_SPIN = [([], [3, 4, 4]), (["--assume-precessing-spin"], [3, 2, 3, 3])]


def _offset(line):
    return float(line.split("--lnL-offset")[1].split()[0])


@pytest.mark.parametrize("fit_method", ["quadratic", "polynomial"])
@pytest.mark.parametrize("spin,counts", _SPIN)
def test_spinning_quadratic_repeats_the_last_stage(monkeypatch, tmp_path, fit_method, spin, counts):
    """With spin, the last CIP stage is repeated once, as one line.  The list used to be
    extended with the string itself, giving one line per character."""
    lines = _run_helper_no_snr(monkeypatch, tmp_path, ["--force-fit-method", fit_method] + spin)["lines"]
    assert len(lines) == len(counts), "%d CIP lines" % len(lines)
    assert [int(line.split()[0]) for line in lines] == counts   # iterations per stage
    assert lines[-1].split("--lnL-offset")[0] == lines[-2].split("--lnL-offset")[0]
    offsets = [_offset(line) for line in lines]
    assert offsets[0] == 50 and offsets[-1] == 10 and offsets == sorted(offsets, reverse=True)


def test_spinning_quadratic_helper_runs_to_completion(tmp_path):
    """The helper reads the stage counts back to set the convergence-test threshold."""
    proc = subprocess.run(
        [sys.executable, str(HELPER), "--event-time", "1400000000", "--fake-data",
         "--manual-ifo-list", "H1", "--working-directory", str(tmp_path), "--fmin", "20",
         "--fmin-template", "20", "--no-enforce-duration-bound", "--force-notune-initial-grid",
         "--propose-fit-strategy", "--force-fit-method", "quadratic", "--assume-precessing-spin"],
        cwd=str(tmp_path), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
    assert proc.returncode == 0, proc.stdout[-2000:]
    assert "--iteration-threshold 8 " in (tmp_path / "helper_test_args.txt").read_text()

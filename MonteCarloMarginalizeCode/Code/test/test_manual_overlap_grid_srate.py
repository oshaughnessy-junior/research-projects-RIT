#!/usr/bin/env python
"""Regression tests for issue #376: util_ManualOverlapGrid.py must honour --srate on the
LALSuite waveform path while keeping the default 16384 Hz unchanged."""

import contextlib
import io
import pathlib
import runpy
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "bin" / "util_ManualOverlapGrid.py"


class _BaseBuilt(Exception):
    pass


def _run_until_ip_built(monkeypatch, tmp_path, extra_args):
    """Execute util_ManualOverlapGrid.py up through base waveform & InnerProduct construction."""
    monkeypatch.chdir(tmp_path)
    args = [
        "--approx", "IMRPhenomD",
        "--mass1", "35",
        "--mass2", "30",
        "--seglen", "8",
        "--fmin", "20",
        "--fmax", "1500",
        "--parameter", "mc",
        "--parameter-range", "[27,29]",
        "--grid-cartesian-npts", "1",
    ] + list(extra_args)
    monkeypatch.setattr(sys, "argv", [str(SCRIPT)] + args)
    stop_line = next(
        i for i, line in enumerate(SCRIPT.read_text().splitlines(), 1)
        if line.strip().startswith("nmBase = IP.norm(hfBase)")
    )
    captured = {}

    def _trace(frame, event, arg):
        if frame.f_code.co_filename == str(SCRIPT) and event == "line" and frame.f_lineno == stop_line:
            g = frame.f_globals
            captured["P_deltaT"] = g["P"].deltaT
            captured["Pbase_deltaT"] = g["Pbase"].deltaT
            captured["hfBase_len"] = int(g["hfBase"].data.length)
            captured["IP_fNyq"] = float(g["IP"].fNyq)
            captured["opts_srate"] = int(g["opts"].srate)
            raise _BaseBuilt
        return _trace

    prev = sys.gettrace()
    sys.settrace(_trace)
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            runpy.run_path(str(SCRIPT), run_name="__main__")
    except _BaseBuilt:
        pass
    finally:
        sys.settrace(prev)
    assert captured, "util_ManualOverlapGrid.py did not reach IP construction"
    return captured


def test_default_srate_is_16384(monkeypatch, tmp_path):
    res = _run_until_ip_built(monkeypatch, tmp_path, [])
    assert res["opts_srate"] == 16384
    assert res["P_deltaT"] == pytest.approx(1.0 / 16384.0)
    assert res["Pbase_deltaT"] == pytest.approx(1.0 / 16384.0)
    assert res["hfBase_len"] == 8 * 16384
    assert res["IP_fNyq"] == pytest.approx(8192.0)


@pytest.mark.parametrize("srate", [4096, 8192])
def test_explicit_srate_controls_lalsuite_grid_and_nyquist(monkeypatch, tmp_path, srate):
    res = _run_until_ip_built(monkeypatch, tmp_path, ["--srate", str(srate)])
    assert res["opts_srate"] == srate
    assert res["P_deltaT"] == pytest.approx(1.0 / srate)
    assert res["Pbase_deltaT"] == pytest.approx(1.0 / srate)
    assert res["hfBase_len"] == 8 * srate
    assert res["IP_fNyq"] == pytest.approx(srate / 2.0)


@pytest.mark.parametrize("bad_srate", ["0", "-4096"])
def test_nonpositive_srate_rejected(monkeypatch, tmp_path, bad_srate):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", [
        str(SCRIPT), "--approx", "IMRPhenomD", "--mass1", "35", "--mass2", "30",
        "--seglen", "8", "--srate", bad_srate,
    ])
    err = io.StringIO()
    with pytest.raises(SystemExit) as excinfo:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            runpy.run_path(str(SCRIPT), run_name="__main__")
    assert excinfo.value.code != 0
    assert "--srate must be positive" in err.getvalue()

"""Tests for the representative CuPy/CUDA availability probe (Issue #229).

Verifies that:
1. Absent ``cupy`` (``ImportError``) preserves the ``no cupy`` message and
   ``status == "not_installed"``.
2. Side 1 (NVRTC/header mismatch where ``cupy.array(5)`` succeeds but a
   reduction fails) and Side 2 (driver/wheel mismatch where ``cupy.dot`` raises
   ``CUBLAS_STATUS_NOT_INITIALIZED``) both fail the probe cleanly, report the
   actual exception ``repr``, and never mislabel the failure as ``no cupy``.
3. ``integrate_likelihood_extrinsic_batchmode --gpu --force-gpu-only`` exits 35
   at startup with the probe error detail when CuPy fails the cuBLAS probe.
4. No ``junk_to_check_installed`` trivial probes remain under ``RIFT/`` or ``bin/``.
"""
from __future__ import annotations

import builtins
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import types

import numpy as np
import pytest
from scipy import special as scipy_special

from RIFT.misc import cupy_probe

CODE_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _reset_cupy_probe_cache():
    cupy_probe.reset_probe_cache()
    yield
    cupy_probe.reset_probe_cache()


def _make_fake_cupy(*, fail_sum=None, fail_dot=None, bad_sum=None, bad_dot=None, counts=None):
    mod = types.ModuleType("cupy")
    mod.array = lambda x, dtype=None: np.array(x, dtype=dtype)
    mod.asarray = lambda x, dtype=None: np.asarray(x, dtype=dtype)
    mod.asnumpy = lambda x: np.asarray(x)
    mod.arange = lambda n, dtype=None: np.arange(n, dtype=dtype)
    mod.ones = lambda shape, dtype=None: np.ones(shape, dtype=dtype)

    def _sum(arr):
        if counts is not None:
            counts["sum"] = counts.get("sum", 0) + 1
        if fail_sum is not None:
            raise fail_sum
        if bad_sum is not None:
            return bad_sum
        return np.sum(arr)

    def _dot(a, b):
        if counts is not None:
            counts["dot"] = counts.get("dot", 0) + 1
        if fail_dot is not None:
            raise fail_dot
        if bad_dot is not None:
            return bad_dot
        return np.dot(a, b)

    mod.sum = _sum
    mod.dot = _dot
    return mod


def _block_import(monkeypatch, blocked_names, exc_factory=None):
    real_import = builtins.__import__

    def _guarded(name, globals=None, locals=None, fromlist=(), level=0):
        top = name.split(".")[0]
        if name in blocked_names or top in blocked_names:
            if exc_factory is not None:
                raise exc_factory(name)
            raise ModuleNotFoundError(f"No module named '{name}'", name=name)
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _guarded)
    for name in list(sys.modules):
        if name in blocked_names or name.split(".")[0] in blocked_names:
            monkeypatch.delitem(sys.modules, name, raising=False)


def test_probe_absent_cupy_reports_not_installed(monkeypatch, capsys):
    _block_import(monkeypatch, {"cupy", "cupyx"})
    res = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, special_fallback=scipy_special)
    out = capsys.readouterr().out
    assert not res.ok
    assert res.status == "not_installed"
    assert res.xpy is np
    assert res.xpy_special is scipy_special
    assert res.cupy is None
    assert " no cupy (mcsamplerGPU)" in out
    assert "cupy unavailable" not in out


def test_probe_shlib_or_submodule_importerror_reports_error_not_absent(monkeypatch, capsys):
    """A broken shared library (ImportError) or missing internal submodule
    (ModuleNotFoundError with name != 'cupy') must be reported as 'error',
    never mislabeled 'no cupy'."""
    _block_import(
        monkeypatch,
        {"cupy"},
        exc_factory=lambda _n: ImportError("libnvrtc.so.12: cannot open shared object file"),
    )
    res = cupy_probe.probe_cupy("mcsamplerGPU")
    out = capsys.readouterr().out
    assert not res.ok
    assert res.status == "error"
    assert "libnvrtc.so.12" in (res.error or "")
    assert "libnvrtc.so.12" in out
    assert "no cupy" not in out.lower()

    monkeypatch.undo()
    _block_import(
        monkeypatch,
        {"cupy"},
        exc_factory=lambda _n: ModuleNotFoundError("No module named 'cupy._core'", name="cupy._core"),
    )
    res2 = cupy_probe.probe_cupy("mcsamplerGPU")
    out2 = capsys.readouterr().out
    assert not res2.ok
    assert res2.status == "error"
    assert "cupy._core" in out2
    assert "no cupy" not in out2.lower()


def test_probe_explicit_none_special_fallback_is_preserved(monkeypatch):
    """Passing special_fallback=None (as mcsamplerEnsemble does) must return None,
    not overwrite it with scipy.special."""
    _block_import(monkeypatch, {"cupy", "cupyx"})
    res_none = cupy_probe.probe_cupy("mcsamplerEnsemble", need_special=True, special_fallback=None, quiet=True)
    assert res_none.xpy_special is None
    res_default = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, quiet=True)
    assert res_default.xpy_special is scipy_special


def test_probe_caches_device_check_per_module_and_cuda_visible_devices(monkeypatch):
    counts = {}
    fake_cp = _make_fake_cupy(counts=counts)
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")

    assert cupy_probe.probe_cupy("a").ok
    assert cupy_probe.probe_cupy("b").ok
    assert counts == {"sum": 1, "dot": 1}

    # Changing CUDA_VISIBLE_DEVICES invalidates the cache
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1")
    assert cupy_probe.probe_cupy("c").ok
    assert counts == {"sum": 2, "dot": 2}

    # Swapping sys.modules['cupy'] invalidates the cache
    counts2 = {}
    fake_cp2 = _make_fake_cupy(counts=counts2)
    monkeypatch.setitem(sys.modules, "cupy", fake_cp2)
    assert cupy_probe.probe_cupy("d").ok
    assert counts2 == {"sum": 1, "dot": 1}


def test_probe_quiet_suppresses_only_not_installed(monkeypatch, capsys):
    _block_import(monkeypatch, {"cupy", "cupyx"})
    res = cupy_probe.probe_cupy("SphericalHarmonics_gpu", quiet=True)
    assert res.status == "not_installed"
    assert capsys.readouterr().out == ""

    monkeypatch.undo()
    fake_cp = _make_fake_cupy(fail_sum=RuntimeError("NVRTC_ERROR_COMPILATION: cuda_fp8.hpp"))
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    res_err = cupy_probe.probe_cupy("SphericalHarmonics_gpu", quiet=True)
    out = capsys.readouterr().out
    assert res_err.status == "error"
    assert "NVRTC_ERROR_COMPILATION" in out
    assert " no cupy" not in out


def test_probe_catches_nvrtc_reduction_mismatch_side1(monkeypatch, capsys):
    fake_cp = _make_fake_cupy(
        fail_sum=RuntimeError("NVRTC_ERROR_COMPILATION: cuda_fp8.hpp")
    )
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    res = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, special_fallback=scipy_special)
    out = capsys.readouterr().out
    assert not res.ok
    assert res.status == "error"
    assert res.xpy is np
    assert res.xpy_special is scipy_special
    assert "NVRTC_ERROR_COMPILATION" in (res.error or "")
    assert "cuda_fp8.hpp" in out
    assert "cupy unavailable (mcsamplerGPU)" in out
    assert " no cupy" not in out


def test_probe_catches_cublas_abi_mismatch_side2(monkeypatch, capsys):
    fake_cp = _make_fake_cupy(
        fail_dot=RuntimeError("CUBLAS_STATUS_NOT_INITIALIZED")
    )
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    res = cupy_probe.probe_cupy("mcsamplerAV", need_special=True, special_fallback=scipy_special)
    out = capsys.readouterr().out
    assert not res.ok
    assert res.status == "error"
    assert res.xpy is np
    assert "CUBLAS_STATUS_NOT_INITIALIZED" in (res.error or "")
    assert "CUBLAS_STATUS_NOT_INITIALIZED" in out
    assert "cupy unavailable (mcsamplerAV)" in out
    assert " no cupy" not in out


@pytest.mark.parametrize(
    "kwargs,expected_fragment",
    [
        ({"bad_sum": float("nan")}, "reduction probe returned"),
        ({"bad_sum": 0.0}, "reduction probe returned"),
        ({"bad_dot": np.full((2, 2), float("nan"))}, "cuBLAS dot probe returned"),
        ({"bad_dot": np.full((2, 2), 5.0)}, "cuBLAS dot probe returned"),
    ],
)
def test_probe_rejects_corrupt_numeric_results(monkeypatch, capsys, kwargs, expected_fragment):
    fake_cp = _make_fake_cupy(**kwargs)
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    res = cupy_probe.probe_cupy("mcsamplerGPU")
    out = capsys.readouterr().out
    assert not res.ok
    assert res.status == "error"
    assert expected_fragment in (res.error or "")
    assert expected_fragment in out


def test_probe_healthy_cupy_with_and_without_cupyx_special(monkeypatch, capsys):
    fake_cp = _make_fake_cupy()
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)

    fake_cupyx = types.ModuleType("cupyx")
    fake_cupyx_scipy = types.ModuleType("cupyx.scipy")
    fake_cupyx_special = types.ModuleType("cupyx.scipy.special")
    fake_cupyx_special.logsumexp = scipy_special.logsumexp
    fake_cupyx.scipy = fake_cupyx_scipy
    fake_cupyx_scipy.special = fake_cupyx_special
    monkeypatch.setitem(sys.modules, "cupyx", fake_cupyx)
    monkeypatch.setitem(sys.modules, "cupyx.scipy", fake_cupyx_scipy)
    monkeypatch.setitem(sys.modules, "cupyx.scipy.special", fake_cupyx_special)

    res = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, special_fallback=scipy_special)
    assert res.ok
    assert res.status == "ok"
    assert res.error is None
    assert res.xpy is fake_cp
    assert res.xpy_special is fake_cupyx_special
    assert res.identity_convert is fake_cp.asnumpy
    assert res.identity_convert_togpu is fake_cp.asarray
    assert capsys.readouterr().out == ""

    delattr(fake_cupyx_special, "logsumexp")
    res2 = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, special_fallback=scipy_special)
    out2 = capsys.readouterr().out
    assert res2.ok
    assert res2.xpy is fake_cp
    assert res2.xpy_special is scipy_special
    assert "no cupyx.scipy.special.logsumexp" in out2


def test_modules_report_broken_cupy_stack_in_subprocess(tmp_path):
    """Importing RIFT integrators/likelihood with a broken CuPy stack must log
    the real failure and never misreport it as 'no cupy'."""
    fake_cupy = tmp_path / "cupy.py"
    fake_cupy.write_text(textwrap.dedent("""
        import numpy as _np
        def array(x, dtype=None):
            return _np.array(x, dtype=dtype)
        def arange(n, dtype=None):
            return _np.arange(n, dtype=dtype)
        def ones(shape, dtype=None):
            return _np.ones(shape, dtype=dtype)
        def asarray(x, dtype=None):
            return _np.asarray(x, dtype=dtype)
        def asnumpy(x):
            return _np.asarray(x)
        def sum(a):
            raise RuntimeError("NVRTC_ERROR_COMPILATION: synthetic cuda_fp8.hpp mismatch")
        def dot(a, b):
            return _np.dot(a, b)
    """), encoding="utf-8")

    env = dict(os.environ)
    env["PYTHONPATH"] = f"{tmp_path}{os.pathsep}{CODE_ROOT}"
    script = textwrap.dedent("""
        import numpy as np
        from RIFT.integrators import mcsamplerGPU, mcsamplerAdaptiveVolume, mcsamplerPortfolio, mcsamplerEnsemble
        from RIFT.likelihood import factored_likelihood, SphericalHarmonics_gpu, vectorized_lal_tools, priors_utils
        for mod in (mcsamplerGPU, mcsamplerAdaptiveVolume, mcsamplerPortfolio, mcsamplerEnsemble):
            assert mod.cupy_ok is False, mod.__name__
            assert mod.xpy_default is np, mod.__name__
            assert mod.cupy_probe_status == "error", (mod.__name__, mod.cupy_probe_status)
            assert "NVRTC_ERROR_COMPILATION" in (mod.cupy_probe_error or ""), mod.__name__
        assert mcsamplerEnsemble.xpy_special_default is None
        assert factored_likelihood.xpy_default is np
        assert factored_likelihood.cupy_probe_status == "error"
        assert SphericalHarmonics_gpu.cupy_here is False
        assert SphericalHarmonics_gpu.cupy_probe_status == "error"
        assert vectorized_lal_tools.xpy_default is np
        assert priors_utils.has_cupy is False
    """)
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + "\n" + proc.stderr
    assert "NVRTC_ERROR_COMPILATION" in proc.stdout
    assert "no cupy" not in proc.stdout.lower()


def test_ile_batchmode_force_gpu_only_catches_cublas_mismatch_at_startup(tmp_path):
    """Side 2 of Issue #229: a broken cuBLAS stack that passes cupy.array(5)
    must fail with exit 35 at startup under --gpu --force-gpu-only."""
    fake_cupy = tmp_path / "cupy.py"
    fake_cupy.write_text(textwrap.dedent("""
        import numpy as _np
        def array(x, dtype=None):
            return _np.array(x, dtype=dtype)
        def arange(n, dtype=None):
            return _np.arange(n, dtype=dtype)
        def ones(shape, dtype=None):
            return _np.ones(shape, dtype=dtype)
        def asarray(x, dtype=None):
            return _np.asarray(x, dtype=dtype)
        def asnumpy(x):
            return _np.asarray(x)
        def sum(a):
            return _np.sum(a)
        def dot(a, b):
            raise RuntimeError("CUBLAS_STATUS_NOT_INITIALIZED")
    """), encoding="utf-8")

    env = dict(os.environ)
    env["PYTHONPATH"] = f"{tmp_path}{os.pathsep}{CODE_ROOT}"
    drv = CODE_ROOT / "bin" / "integrate_likelihood_extrinsic_batchmode"
    proc = subprocess.run(
        [sys.executable, str(drv), "--gpu", "--force-gpu-only"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 35, f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "CUBLAS_STATUS_NOT_INITIALIZED" in proc.stdout
    assert "GPU requested but no GPU/cupy found: Hard fail by request" in proc.stdout
    assert "no cupy" not in proc.stdout.lower()


def test_ile_status_json_records_backend_field():
    """Issue #229 point 4: integrator_status.json must record the array backend."""
    drv = CODE_ROOT / "bin" / "integrate_likelihood_extrinsic_batchmode"
    text = drv.read_text(encoding="utf-8")
    assert '"backend": _ile_array_backend' in text
    assert '_ile_array_backend = "cupy" if (opts.gpu and xpy_default is not numpy) else "numpy"' in text


def test_no_trivial_junk_cupy_probes_remain():
    """Guard against re-introducing bare `junk_to_check_installed = cupy.array(5)` probes."""
    offenders = []
    for root in (CODE_ROOT / "RIFT", CODE_ROOT / "bin"):
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            if path.suffix not in (".py", "") or "__pycache__" in path.parts:
                continue
            try:
                text = path.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            if "junk_to_check_installed" in text:
                offenders.append(str(path.relative_to(CODE_ROOT)))
    assert offenders == [], f"Trivial CuPy probes still present: {offenders}"

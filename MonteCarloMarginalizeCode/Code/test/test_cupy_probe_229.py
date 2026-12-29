"""Tests for the representative CuPy/CUDA availability probe (Issue #229).

Verifies that:
1. Absent ``cupy`` (``ModuleNotFoundError`` with ``exc.name == "cupy"``)
   preserves the ``no cupy`` message and ``status == "not_installed"``.
2. Broken CUDA shared libraries (``ImportError``) or missing internal
   submodules (``ModuleNotFoundError`` with ``exc.name != "cupy"``) report
   ``status == "error"`` with ``repr(exc)``, never ``no cupy``.
3. Missing CUDA devices (``getDeviceCount() == 0`` / ``cudaErrorNoDevice``)
   report ``status == "no_device"`` and honor ``quiet=True``.
4. Side 1 (NVRTC/header mismatch where ``cupy.array(5)`` and precompiled 1-D
   CUB sums succeed but strided 2-D / ``ReductionKernel`` compilations fail)
   and Side 2 (driver/wheel mismatch where 2-D ``cupy.dot`` raises
   ``CUBLAS_STATUS_NOT_INITIALIZED``) both fail cleanly with ``repr(exc)``.
5. Cache invalidates across ``os.getpid()`` (fork), ``getDevice()`` changes,
   ``CUDA_VISIBLE_DEVICES`` / ``CUDA_PATH`` changes, ``cupy`` swaps, and
   ``mark_probe_failed()``.
6. All GMM/Ensemble/likelihood/driver modules (including ``MonteCarloEnsemble``,
   ``gaussian_mixture_model``, ``factored_likelihood_LISA``, and
   ``factored_likelihood_multirate``) agree on broken CuPy stacks even when
   ``getDeviceCount() == 1``.
7. ``integrate_likelihood_extrinsic_batchmode --gpu --force-gpu-only`` exits 35
   at startup with the probe error detail when CuPy fails the cuBLAS probe.
8. No ``junk_to_check_installed`` trivial probes remain under ``RIFT/`` or ``bin/``.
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


def _make_fake_cupy(
    *,
    fail_sum=None,
    fail_rk=None,
    fail_dot=None,
    bad_sum=None,
    bad_dot=None,
    device_count=1,
    device_id=0,
    with_reduction_kernel=True,
    counts=None,
):
    mod = types.ModuleType("cupy")
    mod.array = lambda x, dtype=None: np.array(x, dtype=dtype)
    mod.asarray = lambda x, dtype=None: np.asarray(x, dtype=dtype)
    mod.asnumpy = lambda x: np.asarray(x)
    mod.arange = lambda n, dtype=None: np.arange(n, dtype=dtype)
    mod.ones = lambda shape, dtype=None: np.ones(shape, dtype=dtype)

    state = {"dev_id": device_id, "dev_count": device_count}
    cuda_mod = types.SimpleNamespace(
        runtime=types.SimpleNamespace(
            getDeviceCount=lambda: state["dev_count"],
            getDevice=lambda: state["dev_id"],
        )
    )
    mod.cuda = cuda_mod
    mod._state = state

    def _sum(arr, axis=None):
        if counts is not None:
            counts["sum"] = counts.get("sum", 0) + 1
            counts["last_sum_axis"] = axis
        if fail_sum is not None:
            raise fail_sum
        if bad_sum is not None:
            return bad_sum
        return np.sum(arr, axis=axis)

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

    if with_reduction_kernel:
        class _FakeReductionKernel:
            def __init__(self, *args, **kwargs):
                pass

            def __call__(self, arr):
                if counts is not None:
                    counts["rk"] = counts.get("rk", 0) + 1
                if fail_rk is not None:
                    raise fail_rk
                return np.sum(arr)

        mod.ReductionKernel = _FakeReductionKernel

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


def test_probe_no_device_honors_quiet_and_never_says_no_cupy(monkeypatch, capsys):
    fake_cp = _make_fake_cupy(device_count=0)
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)

    res_q = cupy_probe.probe_cupy("SphericalHarmonics_gpu", quiet=True)
    assert not res_q.ok
    assert res_q.status == "no_device"
    assert capsys.readouterr().out == ""

    res_v = cupy_probe.probe_cupy("mcsamplerGPU", quiet=False)
    out = capsys.readouterr().out
    assert not res_v.ok
    assert res_v.status == "no_device"
    assert "no CUDA device (mcsamplerGPU)" in out
    assert "no cupy" not in out.lower()


def test_probe_explicit_none_special_fallback_is_preserved(monkeypatch):
    _block_import(monkeypatch, {"cupy", "cupyx"})
    res_none = cupy_probe.probe_cupy("mcsamplerEnsemble", need_special=True, special_fallback=None, quiet=True)
    assert res_none.xpy_special is None
    res_default = cupy_probe.probe_cupy("mcsamplerGPU", need_special=True, quiet=True)
    assert res_default.xpy_special is scipy_special


def test_probe_caches_device_check_and_invalidates_on_env_device_pid_and_mark_failed(monkeypatch, capsys):
    counts = {}
    fake_cp = _make_fake_cupy(counts=counts, device_id=0)
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    monkeypatch.setenv("CUDA_PATH", "/usr/local/cuda-12.9")

    assert cupy_probe.probe_cupy("a").ok
    assert cupy_probe.probe_cupy("b").ok
    assert counts["sum"] == 1 and counts["rk"] == 1 and counts["dot"] == 1
    assert counts["last_sum_axis"] == 0

    # Changing CUDA_VISIBLE_DEVICES invalidates cache
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1")
    assert cupy_probe.probe_cupy("c").ok
    assert counts["sum"] == 2

    # Changing CUDA_PATH invalidates cache
    monkeypatch.setenv("CUDA_PATH", "/usr/local/cuda-13.1")
    assert cupy_probe.probe_cupy("d").ok
    assert counts["sum"] == 3

    # Switching active device via Device(1).use() invalidates cache
    fake_cp._state["dev_id"] = 1
    assert cupy_probe.probe_cupy("e").ok
    assert counts["sum"] == 4

    # Forking (new PID) invalidates cache
    real_pid = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: real_pid + 999)
    assert cupy_probe.probe_cupy("f").ok
    assert counts["sum"] == 5

    # mark_probe_failed propagates driver post-probe failure to downstream modules
    cupy_probe.mark_probe_failed(fake_cp, "RuntimeError('mem_info failed')")
    res_fail = cupy_probe.probe_cupy("downstream")
    out = capsys.readouterr().out
    assert not res_fail.ok
    assert res_fail.status == "error"
    assert "mem_info failed" in (res_fail.error or "")
    assert "mem_info failed" in out
    assert counts["sum"] == 5  # did not re-run check_cupy_device


def test_probe_quiet_suppresses_only_not_installed_and_no_device(monkeypatch, capsys):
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


def test_probe_catches_nvrtc_reduction_and_reduction_kernel_mismatch_side1(monkeypatch, capsys):
    fake_cp = _make_fake_cupy(
        fail_rk=RuntimeError("NVRTC_ERROR_COMPILATION: cuda_fp8.hpp")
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
        ({"bad_sum": np.full(3, float("nan"))}, "reduction probe returned"),
        ({"bad_sum": np.zeros(3)}, "reduction probe returned"),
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


def test_probe_healthy_cupy_and_special_import_policies(monkeypatch, capsys):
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

    res = cupy_probe.probe_cupy(
        "mcsamplerGPU", need_special=True, special_fallback=scipy_special, require_special_import=True
    )
    assert res.ok and res.status == "ok" and res.xpy is fake_cp and res.xpy_special is fake_cupyx_special
    assert capsys.readouterr().out == ""

    # Missing logsumexp: GPU samplers fall back to scipy.special; Ensemble keeps cupyx_special silently
    delattr(fake_cupyx_special, "logsumexp")
    res_gpu = cupy_probe.probe_cupy(
        "mcsamplerGPU", need_special=True, special_fallback=scipy_special, require_special_import=True
    )
    assert res_gpu.ok and res_gpu.xpy_special is scipy_special
    assert "no cupyx.scipy.special.logsumexp" in capsys.readouterr().out

    res_ens = cupy_probe.probe_cupy(
        "mcsamplerEnsemble",
        need_special=True,
        special_fallback=None,
        require_special_import=True,
        require_special_logsumexp=False,
        quiet=True,
    )
    assert res_ens.ok and res_ens.xpy_special is fake_cupyx_special
    assert capsys.readouterr().out == ""

    # Missing cupyx.scipy.special altogether with require_special_import=True falls back to numpy
    _block_import(monkeypatch, {"cupyx"})
    monkeypatch.setitem(sys.modules, "cupy", fake_cp)
    res_missing = cupy_probe.probe_cupy(
        "mcsamplerEnsemble",
        need_special=True,
        special_fallback=None,
        require_special_import=True,
        require_special_logsumexp=False,
        quiet=True,
    )
    assert not res_missing.ok and res_missing.status == "error" and res_missing.xpy is np and res_missing.xpy_special is None


def test_modules_report_broken_cupy_stack_in_subprocess(tmp_path):
    """Importing RIFT integrators (including GMM/Ensemble internals) and
    likelihood modules with a broken CuPy stack where getDeviceCount()==1 must
    agree on NumPy fallback and never misreport the failure as 'no cupy'."""
    fake_cupy = tmp_path / "cupy.py"
    fake_cupy.write_text(textwrap.dedent("""
        import types as _types
        import numpy as _np
        cuda = _types.SimpleNamespace(
            runtime=_types.SimpleNamespace(getDeviceCount=lambda: 1, getDevice=lambda: 0)
        )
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
        def sum(a, axis=None):
            raise RuntimeError("NVRTC_ERROR_COMPILATION: synthetic cuda_fp8.hpp mismatch")
        def dot(a, b):
            return _np.dot(a, b)
    """), encoding="utf-8")

    env = dict(os.environ)
    env["PYTHONPATH"] = f"{tmp_path}{os.pathsep}{CODE_ROOT}"
    script = textwrap.dedent("""
        import numpy as np
        from RIFT.integrators import (
            mcsamplerGPU, mcsamplerAdaptiveVolume, mcsamplerPortfolio,
            mcsamplerEnsemble, MonteCarloEnsemble, gaussian_mixture_model,
        )
        from RIFT.likelihood import (
            factored_likelihood, factored_likelihood_LISA, factored_likelihood_multirate,
            SphericalHarmonics_gpu, vectorized_lal_tools, priors_utils,
        )
        for mod in (
            mcsamplerGPU, mcsamplerAdaptiveVolume, mcsamplerPortfolio,
            mcsamplerEnsemble, MonteCarloEnsemble, gaussian_mixture_model,
        ):
            assert mod.cupy_ok is False, mod.__name__
            assert mod.xpy_default is np, mod.__name__
            assert mod.cupy_probe_status == "error", (mod.__name__, mod.cupy_probe_status)
            assert "NVRTC_ERROR_COMPILATION" in (mod.cupy_probe_error or ""), mod.__name__
        for mod in (mcsamplerEnsemble, MonteCarloEnsemble, gaussian_mixture_model):
            assert mod.xpy_special_default is None, mod.__name__
        assert factored_likelihood.xpy_default is np
        assert factored_likelihood.cupy_probe_status == "error"
        assert factored_likelihood_LISA.xpy_default is np
        assert factored_likelihood_LISA.cupy_probe_status == "error"
        assert factored_likelihood_multirate._select_xpy() is np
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
        import types as _types
        import numpy as _np
        cuda = _types.SimpleNamespace(
            runtime=_types.SimpleNamespace(getDeviceCount=lambda: 1, getDevice=lambda: 0)
        )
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
        def sum(a, axis=None):
            return _np.sum(a, axis=axis)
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


def test_ile_status_json_records_backend_and_sampler_backend():
    """Issue #229 point 4: integrator_status.json must record both likelihood
    backend and sampler backend accurately."""
    drv = CODE_ROOT / "bin" / "integrate_likelihood_extrinsic_batchmode"
    text = drv.read_text(encoding="utf-8")
    assert '"backend": _ile_array_backend' in text
    assert '"sampler_backend": "cupy" if getattr(sampler, "xpy", numpy) is not numpy else "numpy"' in text
    assert "not opts.zero_likelihood" in text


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

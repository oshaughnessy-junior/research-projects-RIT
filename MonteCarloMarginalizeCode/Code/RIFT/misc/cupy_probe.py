"""Representative CuPy / CUDA availability probe (Issue #229).

A bare ``except:`` around ``cupy.array(5)`` cannot distinguish an absent CuPy
package from a broken CUDA/CuPy runtime, and it is non-predictive in both
directions:

1. Under an NVRTC / CUDA header mismatch (e.g. ``CUDA_PATH`` pointing at a
   different toolkit than CuPy's bundled NVRTC), a trivial fill compiles while
   NVRTC reduction kernels fail; a bare ``except:`` prints ``no cupy (...)``
   and silently degrades ``--gpu`` runs to NumPy.
2. Under a CuPy / driver ABI mismatch (e.g. CUDA 11.2 wheel on a 13.x driver),
   a trivial allocation succeeds at import and the run dies mid-integration
   inside cuBLAS (``CUBLAS_STATUS_NOT_INITIALIZED``).

``probe_cupy(caller)`` distinguishes absent ``cupy`` (``ModuleNotFoundError``
with ``exc.name == "cupy"``), missing CUDA device (``status == "no_device"``),
and broken CUDA/CuPy stacks (``status == "error"``), executing a strided
NVRTC reduction plus a 2-D cuBLAS matrix product when ``cupy`` imports.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from typing import Any, Callable, Optional

import numpy as np


_UNSET: Any = object()
# Single-slot cache keyed by (pid, cupy_mod_ref, cuda_visible_devices,
# cuda_path, device_id) -> (status, error_repr) where status is "ok",
# "no_device", or "error".  Avoids re-compiling probe kernels across all ~13
# RIFT modules at import time while invalidating across fork(), Device(d).use(),
# CUDA_VISIBLE_DEVICES / CUDA_PATH changes, or mocked cupy swaps.
_DEVICE_PROBE_CACHE: Optional[
    tuple[int, Any, Optional[str], Optional[str], Optional[int], str, Optional[str]]
] = None


def reset_probe_cache() -> None:
    """Clear the cached device-probe outcome (for tests or device changes)."""
    global _DEVICE_PROBE_CACHE
    _DEVICE_PROBE_CACHE = None


def _current_device_id(cupy_mod: Any) -> Optional[int]:
    try:
        return int(cupy_mod.cuda.runtime.getDevice())
    except Exception:
        return None


def _is_no_device_error(exc: BaseException) -> bool:
    if getattr(exc, "status", None) == 100:  # cudaErrorNoDevice
        return True
    text = f"{type(exc).__name__}: {exc}"
    return "cudaErrorNoDevice" in text or "no CUDA-capable device" in text


def mark_probe_failed(cupy_mod: Any, error: str, status: str = "error") -> None:
    """Record a post-probe failure (e.g. ``Device().mem_info``) in the cache
    so downstream RIFT modules imported later agree with the driver fallback."""
    global _DEVICE_PROBE_CACHE
    _DEVICE_PROBE_CACHE = (
        os.getpid(),
        cupy_mod,
        os.environ.get("CUDA_VISIBLE_DEVICES"),
        os.environ.get("CUDA_PATH"),
        _current_device_id(cupy_mod),
        status,
        error,
    )


def _identity(x: Any) -> Any:
    return x


@dataclass(frozen=True)
class CupyProbeResult:
    """Outcome of probing CuPy and its active CUDA runtime."""

    ok: bool
    status: str  # "ok", "not_installed", "no_device", or "error"
    error: Optional[str]
    cupy: Any
    xpy: Any
    xpy_special: Any
    identity_convert: Callable[[Any], Any]
    identity_convert_togpu: Callable[[Any], Any]


def check_cupy_device(cupy_mod: Any) -> None:
    """Execute a strided NVRTC reduction and 2-D cuBLAS GEMM on ``cupy_mod``.

    Raises on any CUDA runtime, NVRTC compilation, cuBLAS initialization, or
    wrong-value failure.
    """
    # 0. Device count pre-check (if exposed) + asarray smoke check.
    cuda_rt = getattr(getattr(cupy_mod, "cuda", None), "runtime", None)
    if cuda_rt is not None and hasattr(cuda_rt, "getDeviceCount"):
        if int(cuda_rt.getDeviceCount()) == 0:
            raise RuntimeError("cudaErrorNoDevice: no CUDA-capable device is detected")

    _ = cupy_mod.asarray([1.0], dtype=np.float64)

    # 1. Strided 2-D axis=0 reduction (cannot use precompiled 1-D CUB
    #    device_reduce, so CuPy must compile an NVRTC ReductionKernel --
    #    catches Side 1 header/NVRTC mismatches like cuda_fp8.hpp).
    red_arr = cupy_mod.arange(6, dtype=np.float64).reshape((2, 3))
    red_out = np.asarray(
        cupy_mod.asnumpy(cupy_mod.sum(red_arr, axis=0)), dtype=np.float64
    )
    if (
        red_out.shape != (3,)
        or not np.all(np.isfinite(red_out))
        or not np.allclose(red_out, [3.0, 5.0, 7.0], atol=1e-12, rtol=0.0)
    ):
        raise RuntimeError(
            f"cupy reduction probe returned {red_out!r}, expected [3.0, 5.0, 7.0]"
        )

    # Also explicitly compile/run a tiny ReductionKernel when available,
    # guaranteeing NVRTC compilation regardless of CuPy accelerator settings.
    red_kernel_cls = getattr(cupy_mod, "ReductionKernel", None)
    if red_kernel_cls is not None:
        rk = red_kernel_cls(
            "float64 x",
            "float64 y",
            "x",
            "a + b",
            "y = a",
            "0",
            "rift_cupy_probe_sum",
        )
        rk_val = float(cupy_mod.asnumpy(rk(cupy_mod.arange(4, dtype=np.float64))))
        if not np.isfinite(rk_val) or abs(rk_val - 6.0) > 1e-12:
            raise RuntimeError(
                f"cupy ReductionKernel probe returned {rk_val!r}, expected 6.0"
            )

    # 2. 2-D cuBLAS GEMM + handle initialization (catches Side 2 driver/wheel
    #    ABI mismatches such as CUBLAS_STATUS_NOT_INITIALIZED at startup; 2-D
    #    dot always dispatches to cuBLAS dgemm rather than a reduction kernel).
    mat = cupy_mod.ones((2, 2), dtype=np.float64)
    prod = cupy_mod.asnumpy(cupy_mod.dot(mat, mat))
    prod_arr = np.asarray(prod, dtype=np.float64)
    if (
        prod_arr.shape != (2, 2)
        or not np.all(np.isfinite(prod_arr))
        or not np.allclose(prod_arr, 2.0, atol=1e-12, rtol=0.0)
    ):
        raise RuntimeError(
            f"cupy cuBLAS dot probe returned {prod!r}, expected 2x2 matrix of 2.0"
        )


def _cached_device_check(cupy_mod: Any) -> tuple[str, Optional[str]]:
    global _DEVICE_PROBE_CACHE
    pid = os.getpid()
    cuda_vis = os.environ.get("CUDA_VISIBLE_DEVICES")
    cuda_path = os.environ.get("CUDA_PATH")
    dev_id = _current_device_id(cupy_mod)
    cached = _DEVICE_PROBE_CACHE
    if (
        cached is not None
        and cached[0] == pid
        and cached[1] is cupy_mod
        and cached[2] == cuda_vis
        and cached[3] == cuda_path
        and cached[4] == dev_id
    ):
        return cached[5], cached[6]
    try:
        check_cupy_device(cupy_mod)
    except Exception as exc:
        status = "no_device" if _is_no_device_error(exc) else "error"
        err = repr(exc)
        _DEVICE_PROBE_CACHE = (pid, cupy_mod, cuda_vis, cuda_path, dev_id, status, err)
        return status, err
    # Re-query device id after successful CUDA init in case getDevice() returned
    # None before context creation.
    dev_id_after = _current_device_id(cupy_mod)
    _DEVICE_PROBE_CACHE = (pid, cupy_mod, cuda_vis, cuda_path, dev_id_after, "ok", None)
    return "ok", None


def probe_cupy(
    caller: str = "",
    *,
    need_special: bool = False,
    special_fallback: Any = _UNSET,
    require_special_import: bool = False,
    require_special_logsumexp: bool = True,
    quiet: bool = False,
    special_label: Optional[str] = None,
) -> CupyProbeResult:
    """Probe whether ``cupy`` is installed and can run reductions + cuBLAS.

    Parameters
    ----------
    caller : str, optional
        Short module label included in diagnostic messages (e.g.
        ``"mcsamplerGPU"``). Empty string prints without parentheses.
    need_special : bool, optional
        If True, also attempt to import ``cupyx.scipy.special``, falling back
        to ``special_fallback`` (defaulting to ``scipy.special`` when omitted)
        on failure unless ``require_special_import=True``.
    special_fallback : module or None, optional
        Fallback value for ``xpy_special`` when CuPy or
        ``cupyx.scipy.special.logsumexp`` is unavailable. Explicitly passing
        ``None`` preserves ``None`` instead of importing ``scipy.special``.
    require_special_import : bool, optional
        If True (with ``need_special=True``), an import failure of
        ``cupyx.scipy.special`` triggers a full fallback to NumPy
        (``ok=False, status="error"``) instead of returning ``ok=True`` with a
        host/``None`` ``xpy_special``.
    require_special_logsumexp : bool, optional
        If True (default), verify ``hasattr(cupyx.scipy.special, "logsumexp")``
        and fall back ``xpy_special`` to ``special_fallback`` if absent. Set
        False for modules (e.g. GMM/Ensemble) that implement their own
        ``logsumexp`` fallback for older CUDA 10.2 builds.
    quiet : bool, optional
        If True, suppress diagnostics for absent CuPy (``not_installed``) and
        no-GPU hosts (``no_device``). Runtime/CUDA stack errors
        (``status="error"``) are still printed so broken stacks are never
        hidden silently.
    special_label : str, optional
        Prefix used in ``cupyx.scipy.special`` fallback diagnostics; defaults
        to ``caller``.
    """
    if special_fallback is _UNSET:
        if need_special:
            from scipy import special as special_fallback  # pragma: no cover
        else:
            special_fallback = None

    def _fallback(status: str, err: Optional[str]) -> CupyProbeResult:
        return CupyProbeResult(
            ok=False,
            status=status,
            error=err,
            cupy=None,
            xpy=np,
            xpy_special=special_fallback,
            identity_convert=_identity,
            identity_convert_togpu=_identity,
        )

    suffix = f" ({caller})" if caller else ""

    try:
        import cupy  # type: ignore[import-not-found]
    except ModuleNotFoundError as exc:
        if exc.name == "cupy":
            if not quiet:
                print(f" no cupy{suffix}")
            return _fallback("not_installed", repr(exc))
        print(f" cupy unavailable{suffix}: {exc!r} (falling back to numpy)")
        return _fallback("error", repr(exc))
    except Exception as exc:
        # Includes ImportError from broken CUDA shared libraries (e.g. missing
        # libnvrtc.so / libcudart.so), which must never be mislabeled "no cupy".
        print(f" cupy unavailable{suffix}: {exc!r} (falling back to numpy)")
        return _fallback("error", repr(exc))

    dev_status, dev_err = _cached_device_check(cupy)
    if dev_status == "no_device":
        if not quiet:
            print(f" no CUDA device{suffix}: {dev_err} (falling back to numpy)")
        return _fallback("no_device", dev_err)
    if dev_status != "ok":
        print(f" cupy unavailable{suffix}: {dev_err} (falling back to numpy)")
        return _fallback("error", dev_err)

    xpy_special = special_fallback
    if need_special:
        s_label = special_label if special_label is not None else (caller or "cupy_probe")
        try:
            import cupyx.scipy.special as cupyx_special  # type: ignore[import-not-found]
        except Exception as exc:
            if require_special_import:
                print(
                    f" cupy unavailable{suffix}: cupyx.scipy.special import failed: {exc!r} (falling back to numpy)"
                )
                return _fallback("error", repr(exc))
            if not quiet:
                print(f" {s_label}: no cupyx.scipy.special ({exc!r}), fallback mode ...")
            xpy_special = special_fallback
        else:
            if require_special_logsumexp and not hasattr(cupyx_special, "logsumexp"):
                if not quiet:
                    print(f" {s_label}: no cupyx.scipy.special.logsumexp, fallback mode ...")
                xpy_special = special_fallback
            else:
                xpy_special = cupyx_special

    return CupyProbeResult(
        ok=True,
        status="ok",
        error=None,
        cupy=cupy,
        xpy=cupy,
        xpy_special=xpy_special,
        identity_convert=cupy.asnumpy,
        identity_convert_togpu=cupy.asarray,
    )

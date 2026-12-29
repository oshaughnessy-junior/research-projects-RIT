"""Representative CuPy / CUDA availability probe (Issue #229).

A bare ``except:`` around ``cupy.array(5)`` cannot distinguish an absent CuPy
package from a broken CUDA/CuPy runtime, and it is non-predictive in both
directions:

1. Under an NVRTC / CUDA header mismatch (e.g. ``CUDA_PATH`` pointing at a
   different toolkit than CuPy's bundled NVRTC), a trivial fill compiles while
   every reduction kernel fails; a bare ``except:`` prints ``no cupy (...)``
   and silently degrades ``--gpu`` runs to NumPy.
2. Under a CuPy / driver ABI mismatch (e.g. CUDA 11.2 wheel on a 13.x driver),
   a trivial allocation succeeds at import and the run dies mid-integration
   inside cuBLAS (``CUBLAS_STATUS_NOT_INITIALIZED``).

``probe_cupy(caller)`` catches ``ImportError`` narrowly for the absent-package
case, runs a small reduction plus a cuBLAS dot product when ``cupy`` imports,
and prints the actual exception ``repr`` on runtime failures instead of
misreporting a broken CUDA stack as ``no cupy``.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from typing import Any, Callable, Optional

import numpy as np


_UNSET: Any = object()
# Single-slot cache: (cupy_mod_ref, cuda_visible_devices, ok, error_repr).
# Avoids re-running kernel compilation and cuBLAS init across all ~11 RIFT
# modules at import time while still re-probing if sys.modules["cupy"] or
# CUDA_VISIBLE_DEVICES changes.
_DEVICE_PROBE_CACHE: Optional[tuple[Any, Optional[str], bool, Optional[str]]] = None


def reset_probe_cache() -> None:
    """Clear the cached device-probe outcome (for tests or device changes)."""
    global _DEVICE_PROBE_CACHE
    _DEVICE_PROBE_CACHE = None


def _identity(x: Any) -> Any:
    return x


@dataclass(frozen=True)
class CupyProbeResult:
    """Outcome of probing CuPy and its active CUDA runtime."""

    ok: bool
    status: str  # "ok", "not_installed", or "error"
    error: Optional[str]
    cupy: Any
    xpy: Any
    xpy_special: Any
    identity_convert: Callable[[Any], Any]
    identity_convert_togpu: Callable[[Any], Any]


def check_cupy_device(cupy_mod: Any) -> None:
    """Execute a tiny reduction and 2-D cuBLAS matrix product on ``cupy_mod``.

    Raises on any CUDA runtime, NVRTC compilation, cuBLAS initialization, or
    wrong-value failure.
    """
    # 1. Reduction kernel compile + sync (catches NVRTC/header mismatch where
    #    a trivial cupy.array(5) fill succeeds but reductions fail to compile).
    red_val = float(cupy_mod.sum(cupy_mod.arange(4, dtype=np.float64)))
    if not np.isfinite(red_val) or abs(red_val - 6.0) > 1e-12:
        raise RuntimeError(
            f"cupy reduction probe returned {red_val!r}, expected 6.0"
        )

    # 2. 2-D cuBLAS GEMM + handle initialization (catches driver/wheel ABI
    #    mismatches such as CUBLAS_STATUS_NOT_INITIALIZED at startup; 2-D dot
    #    always dispatches to cuBLAS dgemm rather than a reduction kernel).
    mat = cupy_mod.ones((2, 2), dtype=np.float64)
    prod = cupy_mod.asnumpy(cupy_mod.dot(mat, mat))
    prod_arr = np.asarray(prod, dtype=np.float64)
    if prod_arr.shape != (2, 2) or not np.all(np.isfinite(prod_arr)) or not np.allclose(prod_arr, 2.0, atol=1e-12, rtol=0.0):
        raise RuntimeError(
            f"cupy cuBLAS dot probe returned {prod!r}, expected 2x2 matrix of 2.0"
        )


def _cached_device_check(cupy_mod: Any) -> tuple[bool, Optional[str]]:
    global _DEVICE_PROBE_CACHE
    cuda_vis = os.environ.get("CUDA_VISIBLE_DEVICES")
    cached = _DEVICE_PROBE_CACHE
    if cached is not None and cached[0] is cupy_mod and cached[1] == cuda_vis:
        return cached[2], cached[3]
    try:
        check_cupy_device(cupy_mod)
    except Exception as exc:
        err = repr(exc)
        _DEVICE_PROBE_CACHE = (cupy_mod, cuda_vis, False, err)
        return False, err
    _DEVICE_PROBE_CACHE = (cupy_mod, cuda_vis, True, None)
    return True, None


def probe_cupy(
    caller: str = "",
    *,
    need_special: bool = False,
    special_fallback: Any = _UNSET,
    quiet: bool = False,
    special_label: Optional[str] = None,
) -> CupyProbeResult:
    """Probe whether ``cupy`` is installed and can run reductions + cuBLAS.

    Parameters
    ----------
    caller : str, optional
        Short module label included in diagnostic messages (e.g.
        ``"mcsamplerGPU"``). Empty string prints ``" no cupy"`` /
        ``" cupy unavailable: ..."`` without parentheses.
    need_special : bool, optional
        If True, also attempt to import ``cupyx.scipy.special`` (requiring
        ``logsumexp``), falling back to ``special_fallback`` (defaulting to
        ``scipy.special`` when omitted) on failure.
    special_fallback : module or None, optional
        Fallback value for ``xpy_special`` when CuPy or
        ``cupyx.scipy.special.logsumexp`` is unavailable. Explicitly passing
        ``None`` preserves ``None`` instead of importing ``scipy.special``.
    quiet : bool, optional
        If True, suppress the ``" no cupy"`` message for absent packages.
        Runtime/CUDA probe failures are still printed so broken stacks are
        never hidden silently.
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

    dev_ok, dev_err = _cached_device_check(cupy)
    if not dev_ok:
        print(f" cupy unavailable{suffix}: {dev_err} (falling back to numpy)")
        return _fallback("error", dev_err)

    xpy_special = special_fallback
    if need_special:
        s_label = special_label if special_label is not None else (caller or "cupy_probe")
        try:
            import cupyx.scipy.special as cupyx_special  # type: ignore[import-not-found]
            if hasattr(cupyx_special, "logsumexp"):
                xpy_special = cupyx_special
            else:
                print(f" {s_label}: no cupyx.scipy.special.logsumexp, fallback mode ...")
                xpy_special = special_fallback
        except Exception as exc:
            print(f" {s_label}: no cupyx.scipy.special ({exc!r}), fallback mode ...")
            xpy_special = special_fallback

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

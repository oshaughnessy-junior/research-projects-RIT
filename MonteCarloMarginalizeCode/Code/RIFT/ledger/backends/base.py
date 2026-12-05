"""Abstract interface and GPU-stack guard for resident ledger backends."""
from __future__ import annotations

from abc import ABC, abstractmethod
import sys


def assert_single_gpu_stack(allowed: str) -> None:
    """Enforce mutual exclusion between ``cupy`` and ``jax`` in ``sys.modules``.

    ``allowed`` names the GPU stack permitted in this process (``"cupy"``,
    ``"jax"``, or ``"none"`` / ``"cpu"``).  Raises ``RuntimeError`` if a
    disallowed stack is already loaded in ``sys.modules``, and ``ValueError``
    for unrecognized stack names.
    """
    norm = (allowed or "none").lower()
    if norm in ("none", "cpu", "fake"):
        forbidden = ("cupy", "jax")
    elif norm == "cupy":
        forbidden = ("jax",)
    elif norm == "jax":
        forbidden = ("cupy",)
    else:
        raise ValueError(f"Unknown GPU stack {allowed!r}; expected 'cupy', 'jax', or 'none'")

    present = [
        pkg for pkg in forbidden
        if any(
            (name == pkg or name.startswith(pkg + ".")) and mod is not None
            for name, mod in list(sys.modules.items())
        )
    ]
    if present:
        raise RuntimeError(
            f"GPU stack conflict: allowed={allowed!r} forbids {', '.join(present)} in sys.modules"
        )


class ResidentBackend(ABC):
    """Per-worker resident backend protocol for RIFT ledger execution."""

    @abstractmethod
    def initialize(self, ile_args: list[str], meta: dict, gpu: str | None = None) -> dict:
        """Load data/PSDs and compile any persistent state for the worker process."""

    def prepare_lease(self, lease_meta: dict) -> None:
        """Optional per-lease hook run before points in a lease are integrated."""
        return None

    @abstractmethod
    def integrate_point(
        self,
        point_row: list[float],
        key: tuple[int, int, int],
        key_seed: int,
        n_max_samples: int,
    ) -> dict:
        """Evaluate and integrate one intrinsic grid point deterministically."""

    def notify_cancel(self) -> None:
        """Non-blocking hook invoked from the IPC reader when a cancel arrives."""
        return None

    def on_cancel(self) -> None:
        """Optional hook invoked on the worker main thread before acknowledging cancel."""
        return None

    def close(self) -> None:
        """Release resources held by this backend before worker shutdown."""
        return None

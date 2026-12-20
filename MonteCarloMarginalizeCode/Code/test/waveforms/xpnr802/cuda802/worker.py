"""Persistent GPU SpinTaylor worker for the dense 8.0.2 probe."""

from pathlib import Path
import os
import select
import struct
import subprocess
import time
import numpy as np
import device


class Worker:
    """One client and one synchronous request at a time. No cached waveforms."""

    def __init__(self, *, shared=False, paired=False, compact=False, resident=False):
        self.resident = resident
        self.pointer = 0
        self.current = None
        self.grids = ()
        compact = compact or resident
        if sum((shared, paired, compact)) > 1:
            raise ValueError("choose one worker")
        name = "paired802" if paired else "shared802" if shared else "worker802"
        self.groups = 3 if compact else 9
        if compact:
            name = "ipc802" if resident else "angles802"
        self.child = subprocess.Popen(
            [str(Path(__file__).with_name(name))],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            bufsize=0,
        )

    def __enter__(self):
        return self

    def __exit__(self, exc, *_):
        self.current = None
        self.grids = ()
        try:
            if self.pointer:
                import cupy as cp

                try:
                    cp.cuda.runtime.deviceSynchronize()
                finally:
                    cp.cuda.runtime.ipcCloseMemHandle(self.pointer)
        finally:
            self.pointer = 0
            self._shutdown(exc)

    def _shutdown(self, exc):
        self.child.stdin.close()
        try:
            code = self.child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
            if not exc:
                raise
        else:
            if code and not exc:
                raise RuntimeError(f"worker exit {code}")
        finally:
            self.child.stdout.close()

    def _read(self, size, deadline):
        data = bytearray(size)
        view = memoryview(data)
        while view:
            remaining = deadline - time.monotonic()
            if (
                remaining <= 0
                or not select.select([self.child.stdout], [], [], remaining)[0]
            ):
                raise TimeoutError("XPNR worker stalled")
            n = self.child.stdout.readinto(view)
            if not n:
                raise RuntimeError("truncated XPNR response")
            view = view[n:]
        return data

    def prepare(self, points, *, verify=False):
        self.current = None
        self.grids = ()
        count = len(points)
        if not 1 <= count <= 32:
            raise ValueError("one to 32 binaries required")
        params = np.stack([device.parameters(*p) for p in points])
        deadline = time.monotonic() + 120
        if self.resident:
            import cupy as cp

            if verify:
                raise ValueError("compare resident outputs instead")
            if not self.pointer:
                cp.cuda.Device().use()
                handle = bytes(self._read(64, deadline))
                self.pointer = cp.cuda.runtime.ipcOpenMemHandle(handle, 1)
            cp.cuda.runtime.deviceSynchronize()
        request = struct.pack("=QQ", count, int(verify)) + params.tobytes()
        if self.child.stdin.write(request) != len(request):
            raise RuntimeError("short XPNR request")
        header = struct.unpack("=5Q", self._read(40, deadline))
        size, orbits, seeds, launches, peak = header
        if (
            size != count
            or peak != self.groups * count
            or orbits < peak
            or seeds != (5 if self.groups == 3 else 14) * count
            or not 0 < launches < orbits
        ):
            raise RuntimeError(f"unexpected CUDA counts {header}")
        packets = []
        for i in range(count):
            parts = []
            for j in range(self.groups):
                (n,) = struct.unpack("=Q", self._read(8, deadline))
                if n % 8 or not 0 < n <= 64 * 1024**2:
                    raise RuntimeError(f"invalid group size {n}")
                parts.append(self._read(n, deadline))
            packets.append(np.frombuffer(b"".join(parts), dtype=np.float64))
        self.stats = header
        if self.resident:
            self.grids = tuple(params[:, 11])
            self.current = tuple(packets)
        return packets

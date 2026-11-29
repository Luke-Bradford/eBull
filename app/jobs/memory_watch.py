"""Memory ceiling for the jobs worker (#3979).

On 2026-11-29 the worker had been up 22 days and held 59 GB, almost all of it
compressed or swapped, and macOS swap filled the disk at about 0.9 GB a
minute. This is the backstop: the main supervision tick reads the process's
memory, and a worker over its ceiling stops itself the same way SIGTERM stops
it. The process exits with ``MEMORY_CEILING_EXIT_CODE`` and its launcher starts
a fresh one (``dev_reload`` respawns on that code; launchd's ``KeepAlive``
restarts on any exit).

The reading is the footprint ``top`` reports, NOT RSS. A heap that has been
compressed or swapped out drops out of RSS, so an RSS ceiling would never have
fired on the night it was needed.

Every ``DIAGNOSTIC_PERIOD_S`` the watch logs what the heap holds (thread count
and the commonest object types), so a growth names its cause in the daemon log.
The object census walks the whole heap on the supervision tick, so it runs only
while the heap is under ``CENSUS_MAX_BYTES``; the log line at the ceiling
carries memory and threads only.
"""

from __future__ import annotations

import ctypes
import ctypes.util
import gc
import logging
import os
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable
from typing import Final

logger = logging.getLogger(__name__)

#: Exit code of a worker that stopped itself at the ceiling. ``2`` is the
#: singleton-fence FATAL; this must differ so the supervisor can respawn on it.
MEMORY_CEILING_EXIT_CODE: Final[int] = 3

#: How often the watch logs what the heap holds while under the ceiling.
DIAGNOSTIC_PERIOD_S: Final[float] = 3600.0

_TOP_TYPES: Final[int] = 12
_MB: Final[int] = 1024 * 1024

#: Above this the census is skipped: walking a heap this size stalls the tick.
CENSUS_MAX_BYTES: Final[int] = 2048 * _MB


class _RusageInfoV0(ctypes.Structure):
    """``struct rusage_info_v0`` from ``<sys/resource.h>``."""

    _fields_ = [
        ("ri_uuid", ctypes.c_uint8 * 16),
        ("ri_user_time", ctypes.c_uint64),
        ("ri_system_time", ctypes.c_uint64),
        ("ri_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_interrupt_wkups", ctypes.c_uint64),
        ("ri_pageins", ctypes.c_uint64),
        ("ri_wired_size", ctypes.c_uint64),
        ("ri_resident_size", ctypes.c_uint64),
        ("ri_phys_footprint", ctypes.c_uint64),
        ("ri_proc_start_abstime", ctypes.c_uint64),
        ("ri_proc_exit_abstime", ctypes.c_uint64),
    ]


_RUSAGE_INFO_V0: Final[int] = 0
_libproc: ctypes.CDLL | None = None


def _darwin_footprint() -> int | None:
    global _libproc
    if _libproc is None:
        _libproc = ctypes.CDLL(ctypes.util.find_library("proc") or "/usr/lib/libproc.dylib", use_errno=True)
    info = _RusageInfoV0()
    if _libproc.proc_pid_rusage(os.getpid(), _RUSAGE_INFO_V0, ctypes.byref(info)) != 0:
        return None
    return int(info.ri_phys_footprint)


def _linux_footprint() -> int | None:
    total = 0
    found = False
    with open("/proc/self/status", encoding="ascii") as status:
        for line in status:
            if line.startswith(("VmRSS:", "VmSwap:")):
                total += int(line.split()[1]) * 1024
                found = True
    return total if found else None


def process_memory_bytes() -> int | None:
    """This process's memory as ``top`` counts it: resident plus compressed and swapped.

    ``None`` where it cannot be read, which turns the ceiling off rather than
    stopping the worker on a guess.
    """
    try:
        if sys.platform == "darwin":
            return _darwin_footprint()
        if sys.platform.startswith("linux"):
            return _linux_footprint()
    except Exception:
        logger.debug("memory watch: footprint unreadable", exc_info=True)
    return None


def memory_diagnostic(memory_bytes: int | None, *, census: bool = True) -> str:
    """One log line: memory, live threads and, with ``census``, the object types the heap holds most of."""
    memory = "unreadable" if memory_bytes is None else f"{memory_bytes // _MB} MB"
    line = f"memory {memory}, {threading.active_count()} threads, {len(gc.garbage)} uncollectable"
    if not census:
        return line
    counts = Counter(type(obj).__qualname__ for obj in gc.get_objects())
    top = ", ".join(f"{name}={count}" for name, count in counts.most_common(_TOP_TYPES))
    return f"{line}; top objects: {top}"


class MemoryWatch:
    """Reads the worker's memory on each supervision tick and stops it over the ceiling."""

    def __init__(
        self,
        ceiling_bytes: int,
        stop_event: threading.Event,
        *,
        reader: Callable[[], int | None] = process_memory_bytes,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ceiling_bytes = ceiling_bytes
        self._stop_event = stop_event
        self._reader = reader
        self._clock = clock
        self._last_diagnostic = clock()
        self.tripped = False

    def tick(self) -> int | None:
        """Sample once. Returns the reading in MB for the heartbeat, or ``None``."""
        memory = self._reader()
        if memory is None:
            return None
        over = self._ceiling_bytes > 0 and memory > self._ceiling_bytes
        if over and not self.tripped and not self._stop_event.is_set():
            # A stop already asked for (SIGTERM) is not a trip: no restart.
            self.tripped = True
            logger.warning(
                "memory watch: %d MB is over the %d MB ceiling, stopping the worker for a restart; %s",
                memory // _MB,
                self._ceiling_bytes // _MB,
                memory_diagnostic(memory, census=False),
            )
            self._stop_event.set()
        elif self._clock() - self._last_diagnostic >= DIAGNOSTIC_PERIOD_S:
            self._last_diagnostic = self._clock()
            logger.info("memory watch: %s", memory_diagnostic(memory, census=memory <= CENSUS_MAX_BYTES))
        return memory // _MB

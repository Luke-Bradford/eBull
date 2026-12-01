"""Freeze a pinned input into a research artefact's ``inputs/`` without storing its bytes twice.

The artefact builders snapshot each pinned SEC archive into the new version's ``inputs/`` and
read only that copy. A byte copy stored ``submissions.zip`` (1.57 GB) once per build version.
``snapshot_file`` makes a copy-on-write clone instead: ``clonefile(2)`` on APFS (what ``cp -c``
does), the ``FICLONE`` ioctl on Linux reflink filesystems. A clone shares its source's blocks
until either side is written, so the frozen input stays byte-identical even if the source is
later rewritten in place. A filesystem that cannot clone (ext4, a second volume) gets a byte copy.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import os
import shutil
import sys
from pathlib import Path

#: ``FICLONE`` from ``linux/fs.h``: ``_IOW(0x94, 9, int)``.
_FICLONE = 0x40049409

#: errnos meaning "this filesystem or pair of paths cannot clone"; anything else is a real error.
_NO_CLONE = frozenset({errno.ENOTSUP, errno.EOPNOTSUPP, errno.EXDEV, errno.EINVAL, errno.ENOTTY, errno.ENOSYS})


def _darwin_clone(source: Path, destination: Path) -> bool:
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.clonefile(os.fsencode(source), os.fsencode(destination), 0) == 0:
        return True
    code = ctypes.get_errno()
    if code in _NO_CLONE:
        return False
    raise OSError(code, os.strerror(code), str(destination))


def _linux_clone(source: Path, destination: Path) -> bool:
    import fcntl

    with source.open("rb") as src:
        target = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            fcntl.ioctl(target, _FICLONE, src.fileno())
        except OSError as exc:
            os.close(target)
            destination.unlink()
            if exc.errno in _NO_CLONE:
                return False
            raise
        os.close(target)
    return True


def clone_file(source: Path, destination: Path) -> bool:
    """Clone ``source`` to the new path ``destination``; False, creating nothing, where the filesystem cannot.

    Raises ``FileExistsError`` when ``destination`` exists."""
    if os.path.lexists(destination):
        raise FileExistsError(errno.EEXIST, "snapshot destination exists", str(destination))
    if sys.platform == "darwin":
        return _darwin_clone(source, destination)
    if sys.platform.startswith("linux"):
        return _linux_clone(source, destination)
    return False


def snapshot_file(source: Path, destination: Path) -> str:
    """Freeze ``source`` at the new path ``destination`` (clone, else copy), fsync it, return its sha256.

    The digest is read from ``destination``, the only copy the build reads afterwards."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not clone_file(source, destination):
        with source.open("rb") as src, destination.open("xb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
    with destination.open("rb") as handle:
        os.fsync(handle.fileno())
        return hashlib.file_digest(handle, "sha256").hexdigest()

"""Copy-on-write file clones, so a research artefact's pinned inputs are not stored twice.

``clone_file`` uses ``clonefile(2)`` on APFS (what ``cp -c`` does) and the ``FICLONE`` ioctl on
Linux reflink filesystems. A clone shares its source's blocks until either side is written, so
each file still holds its own bytes. A filesystem that cannot clone (ext4, a second volume)
reports False and creates nothing.
"""

from __future__ import annotations

import ctypes
import errno
import os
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

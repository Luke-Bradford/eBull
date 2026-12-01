"""Replace byte-identical research-artefact inputs with copy-on-write clones.

The PIT fundamentals, security linkage and factor panel builders freeze each pinned input into
the new version's ``inputs/`` with a byte copy, so each rebuild stores the SEC archives again
(``submissions.zip`` 1.57 GB, ``companyfacts.zip`` 1.41 GB). The builders are pinned code: their
bytes are in the bundles' policy hash and the step-2 construction hash, so an edit to them
would stop every pinned bundle loading. This script frees the space after a build instead.

It walks every ``--root``, groups regular files of at least ``--min-bytes`` by device, size and
sha256, and in each group of two or more keeps the first path as the source. Every other file
that sits under an ``inputs/`` directory is replaced by a clone of the source (APFS
``clonefile``, what ``cp -c`` does): cloned to a temporary name beside it, its sha256 checked,
the old file's mode and times copied onto it, then renamed over the old file. A clone shares the
source's blocks until either side is written, so each artefact still holds its own bytes.
Files outside ``inputs/`` (the SEC bulk downloads, ``research-artifacts/sha256/``) can be a
source but are never replaced; hard-linked files and symlinks are left alone.

Without ``--apply`` it only reports. Run it after each artefact build::

    PYTHONPATH=. uv run python scripts/dedupe_artefact_inputs.py \\
        --root ~/Library/Application\\ Support/eBull --root var --apply
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import sys
from collections import defaultdict
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.services.artefact_snapshot import clone_file

INPUTS_DIRNAME = "inputs"
DEFAULT_MIN_BYTES = 1 << 20
#: Temporary clones are named ``.<name>.dedupe-<hex>``; one left by a crashed run is never a source or target.
TEMP_MARKER = ".dedupe-"


def _sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _fingerprint(path: Path) -> tuple[int, int, int]:
    info = path.lstat()
    return info.st_ino, info.st_size, info.st_mtime_ns


def _candidates(roots: Iterable[Path], min_bytes: int) -> dict[tuple[int, int], list[Path]]:
    by_size: dict[tuple[int, int], list[Path]] = defaultdict(list)
    seen: set[Path] = set()
    for root in roots:
        for directory, _, names in os.walk(root):
            for name in names:
                if name.startswith(".") and TEMP_MARKER in name:
                    continue
                path = Path(directory) / name
                try:
                    info = path.lstat()
                except OSError:  # vanished mid-walk
                    continue
                if not stat.S_ISREG(info.st_mode) or info.st_nlink > 1 or info.st_size < min_bytes:
                    continue
                if (resolved := path.resolve()) not in seen:
                    seen.add(resolved)
                    by_size[(info.st_dev, info.st_size)].append(path)
    return by_size


def _replace_with_clone(source: Path, target: Path, digest: str, expected: tuple[int, int, int]) -> str:
    """Clone ``source`` over ``target``; returns ``replaced``, ``changed`` (target moved since hashed, left as
    it was) or ``replaced_owner_kept_clone`` (replaced, but this user cannot hand ownership back)."""
    temporary = target.with_name(f".{target.name}.dedupe-{uuid4().hex}")
    try:
        if not clone_file(source, temporary):
            raise RuntimeError(f"this filesystem cannot clone {source} to {target.parent}; nothing replaced")
        if _sha256(temporary) != digest:
            raise RuntimeError(f"clone of {source} does not match its digest; {target} left as it was")
        info = target.lstat()
        if (info.st_ino, info.st_size, info.st_mtime_ns) != expected:
            return "changed"
        shutil.copystat(target, temporary)
        outcome = "replaced"
        try:
            os.chown(temporary, info.st_uid, info.st_gid)
        except PermissionError:  # not the owner: keep the clone's own ownership, and say so
            outcome = "replaced_owner_kept_clone"
        os.replace(temporary, target)
        return outcome
    finally:
        temporary.unlink(missing_ok=True)


def dedupe(roots: Sequence[Path], *, min_bytes: int = DEFAULT_MIN_BYTES, apply: bool = False) -> dict[str, Any]:
    """Find (and with ``apply``, clone over) duplicate ``inputs/`` files under ``roots``; returns the report.

    A file whose inode, size or mtime moved since it was hashed is skipped and counted, not replaced."""
    groups: list[dict[str, Any]] = []
    prints: dict[Path, tuple[int, int, int]] = {}
    for (_, size), paths in sorted(_candidates(roots, min_bytes).items()):
        if len(paths) < 2:
            continue
        by_digest: dict[str, list[Path]] = defaultdict(list)
        for path in paths:
            try:
                before = _fingerprint(path)
                digest = _sha256(path)
                if _fingerprint(path) != before:
                    continue
            except OSError:  # vanished or unreadable
                continue
            prints[path] = before
            by_digest[digest].append(path)
        for digest, same in sorted(by_digest.items()):
            source, *rest = sorted(same)
            targets = [path for path in rest if INPUTS_DIRNAME in path.parent.parts]
            if targets:
                groups.append({"sha256": digest, "size": size, "source": source, "targets": targets})

    replaced = changed = owner_kept = 0
    if apply:
        for group in groups:
            for target in group["targets"]:
                try:
                    unchanged = _fingerprint(group["source"]) == prints[group["source"]] and (
                        _fingerprint(target) == prints[target]
                    )
                except OSError:
                    unchanged = False
                if not unchanged:
                    changed += 1
                    continue
                outcome = _replace_with_clone(group["source"], target, group["sha256"], prints[target])
                if outcome == "changed":
                    changed += 1
                    continue
                replaced += 1
                owner_kept += outcome == "replaced_owner_kept_clone"
    return {
        "duplicates": sum(len(g["targets"]) for g in groups),
        "duplicate_bytes": sum(g["size"] * len(g["targets"]) for g in groups),
        "replaced": replaced,
        "skipped_changed": changed,
        "replaced_owner_changed": owner_kept,
        "groups": [{**g, "source": str(g["source"]), "targets": [str(path) for path in g["targets"]]} for g in groups],
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, action="append", required=True, help="a directory to walk; repeatable")
    parser.add_argument("--min-bytes", type=int, default=DEFAULT_MIN_BYTES)
    parser.add_argument("--apply", action="store_true", help="replace the duplicates; without it, only report")
    args = parser.parse_args(argv)
    json.dump(dedupe(args.root, min_bytes=args.min_bytes, apply=args.apply), sys.stdout, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

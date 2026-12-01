"""Storage follow-up item 1: a rebuilt research artefact must not store its pinned inputs twice.

The PIT fundamentals, security linkage and factor panel builders freeze each SEC input into the
new version's ``inputs/`` with a byte copy, so every rebuild stored the 1.5 GB archives again.
Those builders are pinned code, so they stay as they are; ``scripts/dedupe_artefact_inputs.py``
replaces each byte-identical ``inputs/`` file with a copy-on-write clone after a build.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import zipfile
from pathlib import Path

import pytest

from app.services.artefact_snapshot import clone_file
from scripts import build_3360_pit_fundamentals
from scripts.dedupe_artefact_inputs import dedupe
from tests.test_3360_pit_fundamentals import FILLER, A, _facts, _row, _subs

#: The padding member's size: large enough that free-space noise cannot hide a full copy.
PADDING = 128 * 1024 * 1024
STAMP = (2020, 1, 1, 0, 0, 0)


def _can_clone(directory: Path) -> bool:
    probe = directory / "clone-probe"
    probe.write_bytes(b"probe")
    try:
        return clone_file(probe, directory / "clone-probe-copy")
    finally:
        probe.unlink()
        (directory / "clone-probe-copy").unlink(missing_ok=True)


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _inputs_file(root: Path, version: str, data: bytes, name: str = "companyfacts.zip") -> Path:
    path = root / version / "inputs" / name
    path.parent.mkdir(parents=True)
    path.write_bytes(data)
    return path


# ------------------------------------------------------------------ clone helper


def test_clone_matches_and_keeps_its_own_bytes_when_the_source_is_rewritten(tmp_path: Path) -> None:
    if not _can_clone(tmp_path):
        pytest.skip("this filesystem cannot clone files (e.g. ext4 on CI)")
    source = tmp_path / "source.bin"
    original = os.urandom(8192)
    source.write_bytes(original)
    destination = tmp_path / "copy.bin"
    assert clone_file(source, destination)
    assert destination.read_bytes() == original
    with source.open("r+b") as handle:
        handle.write(b"\0" * 8192)
    assert destination.read_bytes() == original


def test_clone_refuses_an_existing_destination(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"new")
    destination = tmp_path / "copy.bin"
    destination.write_bytes(b"old")
    with pytest.raises(FileExistsError):
        clone_file(source, destination)
    assert destination.read_bytes() == b"old"


# ------------------------------------------------------------------ dedupe


def test_dry_run_reports_and_changes_nothing(tmp_path: Path) -> None:
    data = os.urandom(4096)
    one = _inputs_file(tmp_path, "v1", data)
    two = _inputs_file(tmp_path, "v2", data)
    inode = two.stat().st_ino
    report = dedupe([tmp_path], min_bytes=1, apply=False)
    assert report["duplicates"] == 1
    assert report["duplicate_bytes"] == len(data)
    assert report["replaced"] == 0
    assert two.stat().st_ino == inode
    assert one.read_bytes() == two.read_bytes() == data


def test_apply_replaces_a_duplicate_with_an_identical_independent_file(tmp_path: Path) -> None:
    if not _can_clone(tmp_path):
        pytest.skip("this filesystem cannot clone files (e.g. ext4 on CI)")
    data = os.urandom(8192)
    one = _inputs_file(tmp_path, "v1", data)
    two = _inputs_file(tmp_path, "v2", data)
    os.utime(two, (1_600_000_000, 1_600_000_000))
    report = dedupe([tmp_path], min_bytes=1, apply=True)
    assert report["replaced"] == 1
    assert one.read_bytes() == two.read_bytes() == data
    assert two.stat().st_mtime == 1_600_000_000  # the replaced file keeps its own metadata
    with one.open("r+b") as handle:  # clones are independent: a write to one never shows in the other
        handle.write(b"\0" * 8192)
    assert two.read_bytes() == data
    assert sorted(p.name for p in two.parent.iterdir()) == ["companyfacts.zip"]  # no temp left behind


def test_replacement_path_runs_without_a_cloning_filesystem(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """CI's filesystem cannot clone, so a copy stands in for the clone to exercise the replace logic."""
    import scripts.dedupe_artefact_inputs as module

    def fake_clone(source: Path, destination: Path) -> bool:
        shutil.copyfile(source, destination)
        return True

    monkeypatch.setattr(module, "clone_file", fake_clone)
    data = os.urandom(4096)
    one = _inputs_file(tmp_path, "v1", data)
    two = _inputs_file(tmp_path, "v2", data)
    inode = two.stat().st_ino
    report = dedupe([tmp_path], min_bytes=1, apply=True)
    assert report["replaced"] == 1
    assert two.stat().st_ino != inode
    assert one.read_bytes() == two.read_bytes() == data
    assert sorted(p.name for p in two.parent.iterdir()) == ["companyfacts.zip"]


def test_a_leftover_temporary_clone_is_never_a_candidate(tmp_path: Path) -> None:
    data = os.urandom(4096)
    one = _inputs_file(tmp_path, "v1", data)
    (one.parent / ".companyfacts.zip.dedupe-abc123").write_bytes(data)
    assert dedupe([tmp_path], min_bytes=1, apply=False)["duplicates"] == 0


def test_a_file_rewritten_after_hashing_is_skipped_not_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import scripts.dedupe_artefact_inputs as module

    data = os.urandom(4096)
    _inputs_file(tmp_path, "v1", data)
    two = _inputs_file(tmp_path, "v2", data)
    real = module._sha256

    def rewrite_after_hash(path: Path) -> str:
        digest = real(path)
        if path == two:  # a writer lands between the hash and the replace
            two.write_bytes(os.urandom(4096))
        return digest

    monkeypatch.setattr(module, "_sha256", rewrite_after_hash)
    report = dedupe([tmp_path], min_bytes=1, apply=True)
    assert report["replaced"] == 0
    assert report["duplicates"] == 0  # the fingerprint moved during hashing, so it never became a duplicate


def test_only_files_under_an_inputs_directory_are_replaced(tmp_path: Path) -> None:
    data = os.urandom(4096)
    (tmp_path / "bulk").mkdir()
    (tmp_path / "bulk" / "companyfacts.zip").write_bytes(data)
    _inputs_file(tmp_path, "v1", data)
    report = dedupe([tmp_path], min_bytes=1, apply=False)
    # The bulk file can be the clone source, but it is never a target.
    assert report["duplicates"] == 1
    assert [g["targets"] for g in report["groups"]] == [[str(tmp_path / "v1" / "inputs" / "companyfacts.zip")]]


def test_different_bytes_and_small_files_are_left_alone(tmp_path: Path) -> None:
    _inputs_file(tmp_path, "v1", b"a" * 4096)
    _inputs_file(tmp_path, "v2", b"b" * 4096)
    _inputs_file(tmp_path, "v3", b"c" * 10, "small.json")
    _inputs_file(tmp_path, "v4", b"c" * 10, "small.json")
    assert dedupe([tmp_path], min_bytes=1024, apply=False)["duplicates"] == 0


def test_hard_linked_and_symlinked_files_are_skipped(tmp_path: Path) -> None:
    data = os.urandom(4096)
    one = _inputs_file(tmp_path, "v1", data)
    (tmp_path / "v2" / "inputs").mkdir(parents=True)
    os.link(one, tmp_path / "v2" / "inputs" / "companyfacts.zip")
    (tmp_path / "v3" / "inputs").mkdir(parents=True)
    (tmp_path / "v3" / "inputs" / "companyfacts.zip").symlink_to(one)
    assert dedupe([tmp_path], min_bytes=1, apply=False)["duplicates"] == 0


def test_apply_without_clone_support_refuses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import scripts.dedupe_artefact_inputs as module

    monkeypatch.setattr(module, "clone_file", lambda source, destination: False)
    data = os.urandom(4096)
    _inputs_file(tmp_path, "v1", data)
    two = _inputs_file(tmp_path, "v2", data)
    inode = two.stat().st_ino
    with pytest.raises(RuntimeError, match="cannot clone"):
        dedupe([tmp_path], min_bytes=1, apply=True)
    assert two.stat().st_ino == inode
    assert sorted(p.name for p in two.parent.iterdir()) == ["companyfacts.zip"]


def test_second_build_does_not_grow_the_disk_by_the_input_size(tmp_path: Path) -> None:
    """Two real PIT fundamentals builds from a 128 MiB companyfacts zip, then the dedupe."""
    if not _can_clone(tmp_path):
        pytest.skip("this filesystem cannot clone files (e.g. ext4 on CI)")
    src = tmp_path / "src"
    src.mkdir()
    facts = src / "companyfacts.zip"
    with zipfile.ZipFile(facts, "w", compression=zipfile.ZIP_STORED) as archive:
        body = _facts({A: [_row(1, "f1", form="10-K")]}, FILLER)
        archive.writestr(zipfile.ZipInfo(f"CIK{FILLER}.json", date_time=STAMP), json.dumps(body))
        # Not a CIK member, so the build ignores it. Random bytes so nothing can compress it.
        with archive.open(zipfile.ZipInfo("padding.bin", date_time=STAMP), "w") as pad:
            for _ in range(PADDING >> 20):
                pad.write(os.urandom(1 << 20))
    subs = src / "submissions.zip"
    with zipfile.ZipFile(subs, "w") as archive:
        body = _subs([("f1", "2030-01-02T15:00:00.000Z", "10-K")], FILLER)
        archive.writestr(zipfile.ZipInfo(f"CIK{FILLER}.json", date_time=STAMP), json.dumps(body))
    versions = tmp_path / "research"

    build_3360_pit_fundamentals.build(facts, subs, versions / "one")
    dedupe([versions], min_bytes=1 << 20, apply=True)
    os.sync()
    before = shutil.disk_usage(tmp_path).free
    build_3360_pit_fundamentals.build(facts, subs, versions / "two")
    report = dedupe([versions], min_bytes=1 << 20, apply=True)
    os.sync()
    grown = before - shutil.disk_usage(tmp_path).free

    assert report["replaced"] == 1
    assert _sha(versions / "two" / "inputs" / "companyfacts.zip") == _sha(facts)
    assert grown < PADDING // 2, f"the second build kept {grown >> 20} MiB for a {PADDING >> 20} MiB input"


def test_a_target_written_during_the_clone_is_left_as_it_is(tmp_path: Path) -> None:
    from scripts.dedupe_artefact_inputs import _fingerprint, _replace_with_clone

    data = os.urandom(8192)
    source = _inputs_file(tmp_path, "v1", data)
    target = _inputs_file(tmp_path, "v2", data)
    if not _can_clone(tmp_path):
        pytest.skip("this filesystem cannot clone files (e.g. ext4 on CI)")
    stale = _fingerprint(target)
    target.write_bytes(data + b"late write")
    assert _replace_with_clone(source, target, _sha(source), stale) == "changed"
    assert target.read_bytes() == data + b"late write"
    assert sorted(p.name for p in target.parent.iterdir()) == ["companyfacts.zip"]

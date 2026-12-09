"""Shrink a PR diff so the review prompt fits the model's context window (#3791).

A research PR that commits its measurement output beside code (#3715: ~660k lines of JSON) sent 7.9M tokens and the
API refused it with a raw HTTP 400. This replaces the hunk of a large generated data file with its path, added line
count and sha256, so the review runs on the code. If the diff is still too large, it fails with a message that says to
split the PR rather than a 400.

Usage: ``python3 scripts/review_diff_condense.py pr.diff incremental.diff`` rewrites each file in place; the
size limit applies to all of them together, since the prompt carries both. Standard library only: the
review job runs it without installing dependencies.
"""

from __future__ import annotations

import hashlib
import re
import sys

#: Extensions of generated data; code, docs and config are never summarised.
DATA_EXTENSIONS = (".json", ".jsonl", ".ndjson", ".csv", ".tsv")
#: A data file with more added or removed lines than this is summarised.
MAX_DATA_LINES = 2000
#: A data file whose changed lines total more characters than this is summarised too (catches minified one-line JSON).
MAX_DATA_CHARS = 100_000
#: ~3 chars per token; the API limit is 1M tokens and the system prompt, comments and description need room.
MAX_CHARS = 2_400_000

# git quotes a path holding spaces-adjacent specials, tabs, quotes or non-ASCII bytes: diff --git "a/..." "b/..."
_FILE_START = re.compile(r'^diff --git (?:"a/(.*)" "b/(.*)"|a/(.*) b/(.*))$')


# Unquoted, same path both sides (everything but a rename): the back-reference settles a path that itself holds " b/".
_SAME_PATH = re.compile(r"^diff --git a/(.+) b/\1$")


def _new_path(header: str) -> str | None:
    """The b-side path of a ``diff --git`` header line, or None when the line is not one."""
    same = _SAME_PATH.match(header)
    if same is not None:
        return same.group(1)
    m = _FILE_START.match(header)
    if m is None:
        return None
    return m.group(2) if m.group(2) is not None else m.group(4)


def _split_lines(text: str) -> list[str]:
    """Lines keeping their "\n"; unlike str.splitlines this does not also split on \r, \x0b, \x1c and the like."""
    pieces = text.split("\n")
    lines = [p + "\n" for p in pieces[:-1]]
    if pieces[-1]:
        lines.append(pieces[-1])
    return lines


class DiffTooLarge(Exception):
    pass


def _blocks(diff: str) -> list[str]:
    blocks: list[list[str]] = [[]]
    for line in _split_lines(diff):
        if _new_path(line.rstrip("\n")) is not None and blocks[-1]:
            blocks.append([])
        blocks[-1].append(line)
    return ["".join(b) for b in blocks if b]


def _summarise(block: str, max_data_lines: int, max_data_chars: int) -> str:
    lines = [ln.rstrip("\n") for ln in _split_lines(block)]
    path = _new_path(lines[0])
    if path is None or not path.lower().endswith(DATA_EXTENSIONS):
        return block
    # Only the file header precedes the first hunk; inside hunks a changed line may itself start with "++" or "--".
    body = next((i for i, ln in enumerate(lines) if ln.startswith("@@")), len(lines))
    added = [ln[1:] for ln in lines[body:] if ln.startswith("+")]
    removed = [ln[1:] for ln in lines[body:] if ln.startswith("-")]
    chars = sum(len(ln) for ln in added) + sum(len(ln) for ln in removed)
    if max(len(added), len(removed)) <= max_data_lines and chars <= max_data_chars:
        return block
    # A pure deletion has no added lines to hash, so hash what was removed.
    which, hashed = ("added", added) if added else ("removed", removed)
    sha = hashlib.sha256(("\n".join(hashed) + "\n").encode()).hexdigest()
    return (
        f"{lines[0]}\n"
        f"[generated data file omitted from review: {path}, {len(added)} lines added, "
        f"{len(removed)} lines removed, {len(lines)} diff lines, sha256 of {which} lines {sha}]\n"
    )


def condense_diff(
    diff: str,
    max_data_lines: int = MAX_DATA_LINES,
    max_chars: int = MAX_CHARS,
    max_data_chars: int = MAX_DATA_CHARS,
) -> str:
    return condense_diffs([diff], max_data_lines, max_chars, max_data_chars)[0]


def condense_diffs(
    diffs: list[str],
    max_data_lines: int = MAX_DATA_LINES,
    max_chars: int = MAX_CHARS,
    max_data_chars: int = MAX_DATA_CHARS,
) -> list[str]:
    """Condense each diff; their combined size must fit, since the prompt carries all of them."""
    out = ["".join(_summarise(b, max_data_lines, max_data_chars) for b in _blocks(d)) for d in diffs]
    total = sum(len(d) for d in out)
    if total > max_chars:
        raise DiffTooLarge(
            f"diff is {total} chars after summarising data files (limit {max_chars}): split the PR into smaller "
            "PRs, e.g. code first and a doc-only PR for the outputs"
        )
    return out


def main(argv: list[str]) -> int:
    paths = argv[1:]
    if not paths:
        print("usage: review_diff_condense.py <diff file> [<diff file> ...]", file=sys.stderr)
        return 2
    diffs = []
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as f:
            diffs.append(f.read())
    try:
        out = condense_diffs(diffs)
    except DiffTooLarge as exc:
        print(f"::error::{exc}")
        return 1
    for path, before, after in zip(paths, diffs, out, strict=True):
        with open(path, "w", encoding="utf-8") as f:
            f.write(after)
        print(f"{path} condensed: {len(before)} -> {len(after)} chars")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

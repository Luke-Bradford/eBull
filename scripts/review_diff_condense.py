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

_FILE_START = re.compile(r"^diff --git a/(.*) b/(.*)$")


class DiffTooLarge(Exception):
    pass


def _blocks(diff: str) -> list[str]:
    blocks: list[list[str]] = [[]]
    for line in diff.splitlines(keepends=True):
        if _FILE_START.match(line.rstrip("\n")) and blocks[-1]:
            blocks.append([])
        blocks[-1].append(line)
    return ["".join(b) for b in blocks if b]


def _summarise(block: str, max_data_lines: int, max_data_chars: int) -> str:
    head = _FILE_START.match(block.splitlines()[0])
    if head is None or not head.group(2).lower().endswith(DATA_EXTENSIONS):
        return block
    lines = block.splitlines()
    added = [ln[1:] for ln in lines if ln.startswith("+") and not ln.startswith("+++")]
    removed = [ln[1:] for ln in lines if ln.startswith("-") and not ln.startswith("---")]
    chars = sum(len(ln) for ln in added) + sum(len(ln) for ln in removed)
    if max(len(added), len(removed)) <= max_data_lines and chars <= max_data_chars:
        return block
    sha = hashlib.sha256(("\n".join(added) + "\n").encode()).hexdigest()
    return (
        f"diff --git a/{head.group(1)} b/{head.group(2)}\n"
        f"[generated data file omitted from review: {head.group(2)}, {len(added)} lines added, "
        f"{len(removed)} lines removed, {len(lines)} diff lines, sha256 of added lines {sha}]\n"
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

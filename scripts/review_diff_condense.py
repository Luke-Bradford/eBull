"""Shrink a PR diff so the review prompt fits the model's context window (#3791).

A research PR that commits its measurement output beside code (#3715: ~660k lines of JSON) sent 7.9M tokens and the
API refused it with a raw HTTP 400. This replaces the hunk of a large generated data file with its path, added line
count and sha256, so the review runs on the code. If the diff is still too large, it fails with a message that says to
split the PR rather than a 400.

Usage: ``python3 scripts/review_diff_condense.py pr.diff`` rewrites the file in place. Standard library only: the
review job runs it without installing dependencies.
"""

from __future__ import annotations

import hashlib
import re
import sys

#: Extensions of generated data; code, docs and config are never summarised.
DATA_EXTENSIONS = (".json", ".jsonl", ".ndjson", ".csv", ".tsv")
#: A data file with more added lines than this is summarised.
MAX_DATA_LINES = 2000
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


def _summarise(block: str, max_data_lines: int) -> str:
    head = _FILE_START.match(block.splitlines()[0])
    if head is None or not head.group(2).lower().endswith(DATA_EXTENSIONS):
        return block
    added = [ln[1:] for ln in block.splitlines() if ln.startswith("+") and not ln.startswith("+++")]
    if len(added) <= max_data_lines:
        return block
    sha = hashlib.sha256(("\n".join(added) + "\n").encode()).hexdigest()
    return (
        f"diff --git a/{head.group(1)} b/{head.group(2)}\n"
        f"[generated data file omitted from review: {head.group(2)}, {len(added)} lines added, "
        f"{len(block.splitlines())} diff lines, sha256 of added lines {sha}]\n"
    )


def condense_diff(diff: str, max_data_lines: int = MAX_DATA_LINES, max_chars: int = MAX_CHARS) -> str:
    out = "".join(_summarise(b, max_data_lines) for b in _blocks(diff))
    if len(out) > max_chars:
        raise DiffTooLarge(
            f"diff is {len(out)} chars after summarising data files (limit {max_chars}): split the PR into smaller "
            "PRs, e.g. code first and a doc-only PR for the outputs"
        )
    return out


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: review_diff_condense.py <diff file>", file=sys.stderr)
        return 2
    with open(argv[1], encoding="utf-8", errors="replace") as f:
        diff = f.read()
    try:
        out = condense_diff(diff)
    except DiffTooLarge as exc:
        print(f"::error::{exc}")
        return 1
    with open(argv[1], "w", encoding="utf-8") as f:
        f.write(out)
    print(f"Diff condensed: {len(diff)} -> {len(out)} chars")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

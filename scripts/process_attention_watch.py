#!/usr/bin/env python3
"""Proactive push when a process genuinely needs attention (#1515, umbrella #1508).

The Processes page now gives one trustworthy verdict per row, but the operator
still has to open it to learn of a problem. This closes that gap: each pass
reads the same snapshot the page renders (``_gather_snapshot`` +
``verdict_for_row``, the single verdict choke point) and pushes when a row reads
``attention``. ``self_healing`` / ``current`` / ``working`` / ``paused`` /
``stale_manual`` never fire: a row that is recovering by itself, halted by the
kill switch, or aged-out history needs no one.

Debounce, so a transient never pages:

* a row must read attention on every pass for ``--min-age-s`` (default 15 min,
  three passes of the 5-min LaunchAgent) before it is notified;
* one notice per episode, repeated every ``--renotify-s`` (default 6 h) while it
  is still attention; a row that leaves attention is forgotten, so its next
  episode debounces afresh;
* one batched notice per pass, however many rows are due;
* a ``partial`` snapshot (an adapter failed) forgets nothing: a row missing
  from it is unknown, not recovered. An unreadable snapshot skips the pass.

A row is recorded as notified only once the notice is delivered (ntfy 2xx, or
the macOS banner when push is off), so an undelivered notice is retried.

Runs as a contained pass of ``scripts/jobs_dead_man.py`` (same LaunchAgent), or
alone: ``uv run python -m scripts.process_attention_watch --dry-run``.
Runbook: ``docs/operator/runbooks/jobs-dead-man.md``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path

from app.services.processes import HealthVerdict
from app.system.push_channel import Priority, config_from_env, local_notify, send_push

_DEFAULT_STATUS_FILE = Path.home() / ".cache" / "ebull" / "process_attention_watch_status.json"
_MIN_AGE_S = 900.0
_RENOTIFY_S = 21600.0
_MAX_LISTED = 8
_PRIORITY: Priority = 4
_ATTENTION: HealthVerdict = "attention"


@dataclass(frozen=True)
class AttentionRow:
    process_id: str
    display_name: str
    reason: str


@dataclass(frozen=True)
class WatchState:
    """Carried between one-shot runs in the status file."""

    first_seen: dict[str, float] = field(default_factory=dict)  # process_id -> start of its attention streak
    notified: dict[str, float] = field(default_factory=dict)  # process_id -> last delivered notice


@dataclass(frozen=True)
class Notice:
    title: str
    message: str
    priority: Priority
    tag: str
    process_ids: tuple[str, ...]


def is_needs_attention(verdict: HealthVerdict) -> bool:
    """The only verdict that pushes. Everything else is, by definition, not the operator's job."""
    return verdict == _ATTENTION


def plan(
    prior: WatchState,
    rows: Sequence[AttentionRow],
    *,
    partial: bool,
    now: float,
    min_age_s: float = _MIN_AGE_S,
    renotify_s: float = _RENOTIFY_S,
) -> tuple[WatchState, Notice | None]:
    """Pure policy: fold one snapshot into the state and pick the notice, if any.

    The returned state does NOT mark anything notified; ``settle`` does that once
    delivery is known.
    """
    current = {r.process_id for r in rows}
    first_seen = {pid: ts for pid, ts in prior.first_seen.items() if pid in current}
    notified = {pid: ts for pid, ts in prior.notified.items() if pid in current}
    if partial:
        # Absent from a partial snapshot means unknown, not recovered.
        first_seen.update({pid: ts for pid, ts in prior.first_seen.items() if pid not in current})
        notified.update({pid: ts for pid, ts in prior.notified.items() if pid not in current})
    for r in rows:
        first_seen.setdefault(r.process_id, now)

    due = [
        r
        for r in rows
        if now - first_seen[r.process_id] >= min_age_s
        and (r.process_id not in notified or now - notified[r.process_id] >= renotify_s)
    ]
    state = replace(prior, first_seen=first_seen, notified=notified)
    if not due:
        return state, None
    return state, _notice(due)


def _notice(due: Sequence[AttentionRow]) -> Notice:
    lines = [f"{r.display_name}: {r.reason}" if r.reason else r.display_name for r in due[:_MAX_LISTED]]
    if len(due) > _MAX_LISTED:
        lines.append(f"and {len(due) - _MAX_LISTED} more")
    title = "eBull: 1 process needs attention" if len(due) == 1 else f"eBull: {len(due)} processes need attention"
    return Notice(
        title=title,
        message="\n".join(lines),
        priority=_PRIORITY,
        tag="warning",
        process_ids=tuple(r.process_id for r in due),
    )


def settle(state: WatchState, notice: Notice | None, *, delivered: bool, now: float) -> WatchState:
    """Record a notice as sent only if it was delivered, so an undelivered one is retried."""
    if notice is None or not delivered:
        return state
    return replace(state, notified={**state.notified, **{pid: now for pid in notice.process_ids}})


# ──────────────────────────── IO shell ────────────────────────────────


def read_attention_rows() -> tuple[list[AttentionRow], bool]:
    """``(rows whose verdict is attention, snapshot_was_partial)``. Raises if unreadable."""
    import psycopg

    from app.api.processes import _gather_snapshot
    from app.config import Settings
    from app.services.processes.health_verdict import verdict_for_row

    with psycopg.connect(Settings().database_url, connect_timeout=5) as conn:
        conn.execute("SET statement_timeout = '30s'")
        snapshot = _gather_snapshot(conn)
    now = datetime.now(UTC)
    rows: list[AttentionRow] = []
    for row in snapshot.rows:
        verdict, _self_healing, reason = verdict_for_row(row, now=now)
        if is_needs_attention(verdict):
            rows.append(AttentionRow(process_id=row.process_id, display_name=row.display_name, reason=reason))
    return rows, snapshot.partial


def load_state(path: Path) -> WatchState:
    try:
        raw = json.loads(path.read_text())
        out: dict[str, dict[str, float]] = {}
        for key in ("first_seen", "notified"):
            val = raw[key]
            if not isinstance(val, dict):
                return WatchState()
            out[key] = {str(k): float(v) for k, v in val.items()}
        return WatchState(**out)
    except OSError, ValueError, TypeError, KeyError, AttributeError:
        return WatchState()


def save_state(path: Path, state: WatchState) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps({**{k: getattr(state, k) for k in ("first_seen", "notified")}, "written_at": time.time()})
        )
    except OSError as exc:
        print(f"[process-attention-watch] status file write failed: {exc!r}", file=sys.stderr, flush=True)
        return False
    return True


def run(
    *,
    status_file: Path = _DEFAULT_STATUS_FILE,
    dry_run: bool = False,
    min_age_s: float = _MIN_AGE_S,
    renotify_s: float = _RENOTIFY_S,
) -> int:
    """One pass. Returns the number of notices that could not be delivered (0 or 1)."""
    try:
        rows, partial = read_attention_rows()
    except Exception as exc:  # noqa: BLE001 — an unreadable snapshot skips the pass, state untouched
        print(f"[process-attention-watch] snapshot read failed: {type(exc).__name__}", file=sys.stderr, flush=True)
        return 0
    now = time.time()
    state, notice = plan(
        load_state(status_file), rows, partial=partial, now=now, min_age_s=min_age_s, renotify_s=renotify_s
    )
    if dry_run:
        if notice is not None:
            print(
                f"[process-attention-watch] would send: {notice.title}: {notice.message}", file=sys.stderr, flush=True
            )
        return 0
    delivered = True
    if notice is not None:
        # Probe the status file first: unwritable means every pass re-sends, so say so.
        note = "" if save_state(status_file, state) else "\n[status file unwritable: not de-duplicated]"
        push_on = config_from_env() is not None
        pushed = send_push(
            title=notice.title, message=notice.message + note, priority=notice.priority, tags=(notice.tag,)
        )
        shown = local_notify(notice.title, notice.message + note)
        delivered = pushed or (not push_on and shown)
        print(f"[process-attention-watch] {notice.title} (push sent: {pushed})", file=sys.stderr, flush=True)
    save_state(status_file, settle(state, notice, delivered=delivered, now=now))
    return 0 if delivered else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--status-file", type=Path, default=_DEFAULT_STATUS_FILE)
    p.add_argument("--min-age-s", type=float, default=_MIN_AGE_S)
    p.add_argument("--renotify-s", type=float, default=_RENOTIFY_S)
    p.add_argument("--dry-run", action="store_true", help="print the notice without sending or saving")
    args = p.parse_args(argv)
    return run(status_file=args.status_file, dry_run=args.dry_run, min_age_s=args.min_age_s, renotify_s=args.renotify_s)


if __name__ == "__main__":
    raise SystemExit(main())

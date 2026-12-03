#!/usr/bin/env bash
# Audit the autonomy loop against the 2026-09-21 discipline rules (PR #3276).
#
# Answers three questions the loop prompt asserts are auditable, so the assertion
# is a command rather than a claim (review bot WARNING on #3276):
#
#   1. BACK-OFF: did an iteration report a blocked queue and then open a
#      board-fallback PR anyway? (P0) The blocked claim is read from the run's
#      verdict; the PR is looked up by API as one CREATED inside the run's own
#      window, so a prose mention of an older PR is not a violation (#3277).
#      Still a prompt to read the two artefacts, not proof: do not gate CI on it.
#   2. RUNG: does every merged PR declare the review rung it worked at? (P2)
#   3. WAKE: was one blocked note posted verbatim on several issues? (P1, #3296)
#
# Read-only. Exit 1 if any violation is found, so it can gate a weekly check.
#
# Usage: scripts/audit_loop_discipline.sh [days]   (default 7)

set -uo pipefail

DAYS="${1:-7}"
# The rung-declaration rule lands with PR #3276; PRs merged before it cannot
# have obeyed it, so auditing them reports noise instead of violations.
# 09-22 is the first FULL day under the rule; PRs merged on 09-21 predate its merge.
RULE_EFFECTIVE="${LOOP_RUNG_RULE_EFFECTIVE:-2026-09-22}"
# No hardcoded operator path: prefer the env the loop itself sets, then the
# sibling autonomy worktree, then this repo. Fail loudly rather than auditing a
# directory that does not exist and reporting "clean".
if [ -n "${TA_LOOP_STATE:-}" ]; then
  STATE_DIR="$TA_LOOP_STATE"
else
  _repo_root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
  # ⚠ A directory that EXISTS but holds no iteration logs is the WRONG directory:
  # accepting it would make the audit report "clean" about nothing at all.
  for _cand in "$(dirname "$_repo_root")/.ebull-autonomy/var/autonomy" "$_repo_root/var/autonomy"; do
    if [ -d "$_cand" ] && compgen -G "$_cand/iteration-*.log" > /dev/null; then
      STATE_DIR="$_cand"; break
    fi
  done
fi
if [ -z "${STATE_DIR:-}" ] || [ ! -d "$STATE_DIR" ] || ! compgen -G "$STATE_DIR/iteration-*.log" > /dev/null; then
  echo "FATAL: no loop state dir holding iteration-*.log; set TA_LOOP_STATE explicitly" >&2
  exit 2
fi
SINCE=$(date -u -v-"${DAYS}"d +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "${DAYS} days ago" +%Y-%m-%dT%H:%M:%SZ)
violations=0
skipped=0

# YYYYMMDDTHHMMSSZ <-> epoch, BSD (macOS) and GNU date.
_ts_to_epoch() {
  date -u -j -f '%Y%m%dT%H%M%SZ' "$1" +%s 2>/dev/null \
    || date -u -d "$(printf '%s' "$1" | sed 's/^\(....\)\(..\)\(..\)T\(..\)\(..\)\(..\)Z$/\1-\2-\3T\4:\5:\6Z/')" +%s 2>/dev/null
}
_epoch_to_ts() {
  date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ
}
_mtime_epoch() {
  # GNU first: `stat -f` on GNU means filesystem status and can exit 0 with junk,
  # while `stat -c` is an error on BSD and falls through to `-f %m`.
  stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null
}

echo "== loop discipline audit, since $SINCE"

# ---- P2: every merged PR declares its rung -------------------------------
echo
echo "-- rung declarations (P2)"
missing=0
skipped=0
while read -r num merged title; do
  [ -z "$num" ] && continue
  [ "${merged%%T*}" \< "$RULE_EFFECTIVE" ] && continue
  # ⚠ A `gh` failure is NOT a missing declaration: counting it as one inflates
  # the violation count on a transient API error, which is the fastest way to
  # teach a reader to ignore this script.
  if ! body=$(gh pr view "$num" --json body --jq .body 2>/dev/null); then
    printf '  SKIPPED (gh lookup failed): #%s\n' "$num"
    skipped=$((skipped + 1))
    continue
  fi
  if printf '%s' "$body" | grep -qiE '^[^a-z]*rung:'; then
    :
  else
    printf '  MISSING rung declaration: #%s %s\n' "$num" "${title:0:60}"
    missing=$((missing + 1))
  fi
done < <(gh pr list --state merged --search "merged:>=${SINCE%%T*}" --limit 60 \
           --json number,mergedAt,title --jq '.[] | "\(.number) \(.mergedAt) \(.title)"' 2>/dev/null)
# ⚠ Unchecked is NOT clean: an outage that skips every PR must not read as a
# pass, or the audit becomes decorative exactly when it is needed.
if [ "$skipped" -gt 0 ]; then
  echo "  ⚠ $skipped PR(s) UNCHECKED (gh failure) — re-run before treating this as a pass"
fi
if [ "$missing" -gt 0 ]; then
  echo "  → $missing merged PR(s) without a declared rung"
  violations=$((violations + missing))
else
  echo "  all merged PRs since $RULE_EFFECTIVE declare a rung"
fi

# ---- P0: blocked-queue runs must not open board-fallback PRs -------------
echo
echo "-- back-off discipline (P0)"
blocked_runs=0
for t in "$STATE_DIR"/iteration-*.log; do
  case "$t" in *.err) continue ;; esac
  [ -e "$t" ] || continue
  # only iterations inside the window
  # Both sides are YYYYMMDDTHHMMSSZ (16 chars) once SINCE loses its ':' and '-',
  # so the lexical compare below is well defined. Verified 2026-09-21:
  # filename 20260921T092211Z vs SINCE 20260918T093334Z.
  ts=$(basename "$t" | sed -n 's/iteration-\([0-9TZ]*\)-.*/\1/p')
  [ "$ts" \< "$(printf '%s' "$SINCE" | tr -d ':-')" ] && continue
  # the run's own verdict text is the last result event
  verdict=$(grep '"type":"result"' "$t" 2>/dev/null | tail -1)
  [ -z "$verdict" ] && continue
  if printf '%s' "$verdict" | grep -qiE 'queue (is )?(fully )?blocked|no eligible (queue )?ticket|backed off'; then
    blocked_runs=$((blocked_runs + 1))
    # PR activity comes from the API, never the prose (#3277): a PR CREATED inside
    # the run's own window. Window = filename start .. start + duration_ms, else
    # the log's mtime.
    start_epoch=$(_ts_to_epoch "$ts")
    dur_ms=$(printf '%s' "$verdict" | jq -r '.duration_ms // empty' 2>/dev/null)
    # $verdict is the whole result event line, so .duration_ms is readable here;
    # a non-integer value falls back to mtime rather than aborting the arithmetic.
    if [ -n "$start_epoch" ] && printf '%s' "$dur_ms" | grep -qE '^[0-9]+$'; then
      end_epoch=$((start_epoch + dur_ms / 1000))
    else
      end_epoch=$(_mtime_epoch "$t")
    fi
    if [ -z "$start_epoch" ] || [ -z "$end_epoch" ]; then
      printf '  UNCHECKED (cannot compute run window): %s\n' "$(basename "$t")"
      skipped=$((skipped + 1))
      continue
    fi
    # ⚠ A gh failure is UNCHECKED, never "no PR": it must not read as a pass.
    if ! prs=$(gh pr list --state all --author "@me" \
        --search "created:$(_epoch_to_ts "$start_epoch")..$(_epoch_to_ts "$end_epoch")" \
        --json number --jq '.[].number' 2>/dev/null); then
      printf '  UNCHECKED (gh lookup failed): %s\n' "$(basename "$t")"
      skipped=$((skipped + 1))
    elif [ -n "$prs" ]; then
      printf '  CONTRADICTION: %s reports a blocked queue AND created PR #%s inside its own window\n' \
        "$(basename "$t")" "$(printf '%s' "$prs" | tr '\n' ' ' | sed 's/ *$//; s/ / #/g')"
      violations=$((violations + 1))
    fi
  fi
done
echo "  $blocked_runs iteration(s) reported a blocked queue in window"

# ---- P1: a wake condition is per-ticket, never copied (#3296) ------------
# 2026-09-22 00:25Z: one 703-byte blocked note was posted verbatim on six issues
# and hid buildable work on most of them for 17h. A byte-identical wake note on
# more than one issue is the mechanical fingerprint of a copied condition.
# Population = human-posted BLOCKED notes carrying a wake condition, CREATED in
# the window (the API's `since` filters on last UPDATE). Known limits: a copy of
# a note older than the window, or the same condition inside otherwise different
# bodies, is not caught — this is a fingerprint, not a proof of per-ticket-ness.
echo
echo "-- copied wake conditions (P1)"
if ! copies=$(gh api --paginate --slurp "repos/{owner}/{repo}/issues/comments?since=${SINCE}&per_page=100" \
    | jq -r --arg since "$SINCE" '[.[][]
              | select(.user.type == "User" and .created_at >= $since)
              | select((.body | test("BLOCKED")) and (.body | test("wake condition"; "i")))
              | {i: (.issue_url | split("/") | last), b: .body, t: .created_at, u: .html_url}]
             | group_by(.b) | map(select((map(.i) | unique | length) > 1))
             | .[] | "\(.[0].t) #\(map(.i) | unique | join(" #")) \(.[0].u)"'); then
  echo "  ⚠ UNCHECKED (gh/jq failure) — re-run before treating this as a pass"
  skipped=$((skipped + 1))
elif [ -n "$copies" ]; then
  while read -r line; do
    printf '  COPIED wake note, byte-identical across issues: %s\n' "$line"
    violations=$((violations + 1))
  done <<< "$copies"
else
  echo "  no wake note is shared verbatim across issues"
fi

echo
if [ "$violations" -gt 0 ]; then
  echo "RESULT: $violations violation(s)"
  exit 1
fi
# UNCHECKED runs (gh failed for a flagged iteration) bump $skipped; with no
# violations that is exit 3, never a pass. Asserted by
# test_gh_failure_on_a_flagged_run_is_unchecked_not_clean.
if [ "$skipped" -gt 0 ]; then
  echo "RESULT: INCONCLUSIVE — $skipped check(s) could not be completed"
  exit 3
fi
echo "RESULT: clean"

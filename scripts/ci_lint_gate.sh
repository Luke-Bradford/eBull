#!/usr/bin/env bash
#
# #4077 — every step of CI's `lint` job (.github/workflows/ci.yml) that needs
# no database, in CI's order. One list for three callers: .githooks/pre-push
# (which then adds the DB tier and smoke), a crew push (the hub runs this
# script as a check, because a crew checkout sets no core.hooksPath and so
# never runs the hook), and a human before pushing.
#
# Why: the crew's push gate used to run only ruff, pyright and smoke. CI's
# lint job also runs the chokepoint lints and the fast pytest tier, so a crew
# branch could pass the gate and still fail `lint` on GitHub (6 Dec: the
# .env.example settings test failed on two crew pushes).
#
# The `bash scripts/check_*.sh` lines below are compared with ci.yml by
# scripts/check_ci_mirrors_prepush.sh; add a lint here and in ci.yml together.
#
# Pytest uses -n 2, not the repo default -n 4, to stay kind to a laptop that
# is also running a dev stack. Override with CI_LINT_GATE_PYTEST_WORKERS.
#
# Exit 0 = every step passed. The first failing step stops the run.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PYTEST_WORKERS="${CI_LINT_GATE_PYTEST_WORKERS:-2}"

echo "==> ci_lint_gate: ruff check"
uv run ruff check .

echo "==> ci_lint_gate: ruff format --check"
uv run ruff format --check .

echo "==> ci_lint_gate: pyright"
uv run pyright

echo "==> ci_lint_gate: shellcheck scripts (#1257)"
bash scripts/check_shellcheck.sh

echo "==> ci_lint_gate: caller-owned-tx (FINRA ingest)"
bash scripts/check_caller_owned_tx.sh

echo "==> ci_lint_gate: get_ownership_rollup snapshot_read"
bash scripts/check_ownership_rollup_snapshot.sh

echo "==> ci_lint_gate: pooled-conn-across-HTTP"
bash scripts/check_pooled_conn_across_http.sh

echo "==> ci_lint_gate: ETL source-to-sink spec docs"
bash scripts/check_etl_source_docs.sh

echo "==> ci_lint_gate: instruments inserts carry is_tradable"
bash scripts/check_instruments_inserts.sh

echo "==> ci_lint_gate: external_identifiers inserts carry is_primary (#1173)"
bash scripts/check_external_identifiers_inserts.sh

echo "==> ci_lint_gate: Form 4 retention cap"
bash scripts/check_form4_retention.sh

echo "==> ci_lint_gate: filing_events retention cap"
bash scripts/check_filing_events_retention.sh

echo "==> ci_lint_gate: DEF 14A latest-N cap"
bash scripts/check_def14a_cap.sh

echo "==> ci_lint_gate: 13F-HR 8-quarter retention cap"
bash scripts/check_13f_hr_retention.sh

echo "==> ci_lint_gate: N-PORT 8-quarter retention cap"
bash scripts/check_nport_retention.sh

echo "==> ci_lint_gate: N-CSR 730d retention cap"
bash scripts/check_n_csr_retention.sh

echo "==> ci_lint_gate: N-CEN latest-only invariant"
bash scripts/check_ncen_latest_only.sh

echo "==> ci_lint_gate: business_summary latest-only invariant"
bash scripts/check_business_summary_latest_only.sh

echo "==> ci_lint_gate: bulk-ingest COPY pattern"
bash scripts/check_bulk_ingest_copy_pattern.sh

echo "==> ci_lint_gate: Form 5 retention cap"
bash scripts/check_form5_retention.sh

echo "==> ci_lint_gate: Form 3 latest-per-pair invariant"
bash scripts/check_form3_latest_per_pair.sh

echo "==> ci_lint_gate: 13D/G retention cap invariant"
bash scripts/check_13dg_retention.sh

echo "==> ci_lint_gate: ownership_*_current MERGE writer invariant"
bash scripts/check_ownership_refresh_writer_pattern.sh

echo "==> ci_lint_gate: jit=off in ownership refresh helpers (#1346)"
bash scripts/check_jit_off_in_refresh_helpers.sh

echo "==> ci_lint_gate: manifest-parser archive-URL agent-CIK guard"
bash scripts/check_archive_url_agent_guard.sh

echo "==> ci_lint_gate: bounded Anthropic client construction (#1479)"
bash scripts/check_anthropic_timeout.sh

echo "==> ci_lint_gate: LLM completion chokepoint (#1919)"
bash scripts/check_llm_chokepoint.sh

echo "==> ci_lint_gate: frontend skip-test accumulation (#990)"
bash scripts/check_frontend_skip_count.sh

echo "==> ci_lint_gate: revert-probe anchors (#2695)"
bash scripts/check_probe_anchors.sh

# CI measures the PR merge commit (HEAD^1..HEAD); here the checked-out branch
# is measured against `git merge-base origin/main HEAD`. A stale origin/main
# over-counts, which fails safe.
echo "==> ci_lint_gate: money-path size cap (#3613)"
bash scripts/check_money_path_size.sh

echo "==> ci_lint_gate: pre-push <-> ci.yml lint parity (#1329)"
bash scripts/check_ci_mirrors_prepush.sh

echo "==> ci_lint_gate: pre-push hook is executable"
hook_mode="$(git ls-files -s .githooks/pre-push | awk '{print $1}')"
if [ "$hook_mode" != "100755" ]; then
  echo "==> FAIL: .githooks/pre-push is mode $hook_mode, expected 100755" >&2
  echo "==>       Fix: git update-index --chmod=+x .githooks/pre-push" >&2
  exit 1
fi

# CI has no test database, so a dead port here makes test_db_available() False
# and the run sees what CI sees. With a live local DB a test could pass here and
# fail on GitHub, or error on a sibling worktree's template.
echo "==> ci_lint_gate: fast-tier pytest (#3613)"
export EBULL_TEST_DATABASE_URL="postgresql://postgres:x@127.0.0.1:1/ebull_test"
uv run pytest -m "not db" -n "${PYTEST_WORKERS}" --tb=short -q

echo "==> ci_lint_gate: all steps passed"

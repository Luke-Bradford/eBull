"""#3740 step 3's planning file is pinned: the committed plan is the one register r30 cites, it carries no return
statistic, and its evaluated sets are the searches the register counts. File hashes only; the plan is not rerun."""

from __future__ import annotations

import hashlib
import json
import re

from app.services.trial_register import TRIAL_REGISTER, DeclaredTrial
from scripts.run_3740_step3_planning import FORBIDDEN_KEYS, PLAN_PATH

TRIAL_ID = "3740-step3-planning-2026-12-08"


def _trial() -> DeclaredTrial:
    (trial,) = [t for t in TRIAL_REGISTER.trials if t.trial_id == TRIAL_ID]
    return trial


def test_the_committed_plan_is_the_one_the_register_pins() -> None:
    (sha,) = re.findall(r"3740-step3-plan\.json sha256=([0-9a-f]{64})", _trial().evidence)
    assert hashlib.sha256(PLAN_PATH.read_bytes()).hexdigest() == sha


def test_the_register_counts_every_evaluated_set_as_a_search() -> None:
    plan = json.loads(PLAN_PATH.read_bytes())
    assert _trial().searches == len(plan["evaluated"])


def test_the_plan_holds_no_return_statistic() -> None:
    def keys(obj: object) -> set[str]:
        if isinstance(obj, dict):
            return set(obj) | {k for v in obj.values() for k in keys(v)}
        if isinstance(obj, list):
            return {k for v in obj for k in keys(v)}
        return set()

    assert not keys(json.loads(PLAN_PATH.read_bytes())) & FORBIDDEN_KEYS

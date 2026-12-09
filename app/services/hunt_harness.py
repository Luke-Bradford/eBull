"""The pattern-hunt harness: trial identity, registration before the number, and refusals.

#3385, spec ``docs/proposals/ta/2026-09-26-3385-hunt-harness.md`` (v5). This module is
slice 2a: ``TrialSpec`` and its two hashes, the identity binding, the programme lock,
``evaluate``'s registration order for DISCOVERY, the refusals that cost no search, the
budget and closure constants, and recording a look taken outside the harness.

What is NOT here yet, and how it fails meanwhile:

- **The computation** (slice 3). ``evaluate`` takes it as ``compute``; the frozen one is
  :func:`compute_trial`, always (``evaluate`` takes no computation argument):
  ``hunt_panel`` loads the prices (only this module may import it) and runs
  ``hunt_compute.compute_panel`` over
  ``hunt_evaluator`` and ``hunt_inference``. Their code, the shared statistics they call
  and the reader rule sets are hashed into ``HUNT_HARNESS_MODEL_ID``. A hunt with no
  ``HUNT_BUDGETS`` entry refuses registration; hunt 1 has one discovery row (#3387), and
  only ``real_stock_long_x1`` is priced (``HUNT_TARIFF``, re-fetched 2026-09-26).
- **The audited door.** Validation (slice 2b-i): ``hunt_door`` freezes a hunt's batch
  declaration; ``evaluate`` passes ``result_ledger``'s door with a membership check
  (a spec the frozen declaration did not pin refuses ``spec_not_in_declaration``,
  audited through ``sql/340``, and registers nothing), commits the access row with the
  registration before any price read, and re-verifies its provenance before storing
  the outcome. Holdout (slice 2b-iii) goes through the same door against the frozen
  ``hunt-<n>-holdout`` declaration, computes to the end session it pins, and returns
  NO number: ``evaluate`` answers :class:`HoldoutRecorded` (the release barrier), fresh
  or cached, and ``hunt_door.holdout_readout`` is the only sanctioned route to a verdict.

⚠⚠ THE LOG COMES BEFORE THE NUMBER. A discovery search is committed to ``hunt_trials``
before ``compute`` reads a single price, so a crash, a refusal or an abandoned run is
still counted in M. A statistical refusal is an outcome; an exception is not (it
propagates, writes no outcome, is recorded in ``hunt_trial_retries``, and the registration
is reused on retry; :func:`abandon_trial` closes a trial whose error keeps recurring).

⚠ The programme lock is a SESSION advisory lock, non-re-entrant by a ContextVar: a nested
acquire on one session silently double-counts (prevention log, #2964), and a nested
acquire on a second connection in the same context would wait on itself forever.
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import json
import logging
import math
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final, Literal, cast, get_args

import psycopg
from psycopg.pq import TransactionStatus

from app.services import (
    deflated_sharpe,
    hunt_books,
    hunt_compute,
    hunt_evaluator,
    hunt_gate,
    hunt_inference,
    hunt_panel,
    hunt_store,
    hunt_view,
    market_calendar,
    market_regime,
    r6_monthly_trial,
)
from app.services.cost_model import COST_MODEL_ID, cost_price_basis
from app.services.hunt_inference import StatRefused
from app.services.indicator_series import Universe
from app.services.market_regime_provider import RULE_SET_VERSION as BENCHMARK_SOURCE_RULE_VERSION
from app.services.price_quarantine import RULE_SET_VERSION as QUARANTINE_RULE_SET_VERSION
from app.services.r6_exclusion_trial import PROGRAMME_POLICIES, termination_identity
from app.services.research_split_corrected_reader import SPLIT_CORRECTED_READER_RULE_VERSION
from app.services.result_ledger import (
    FrozenPreregistration,
    HoldoutAccess,
    PreregDeclarationRefused,
    require_outcome_access_with_declaration,
    verify_outcome_access_provenance,
)
from app.services.series_termination import TERMINATION_RULE_VERSION
from app.services.strategies.validated_universe import load_validated_universe
from app.services.strategy_result import HOLDOUT_BOUNDARY
from app.services.universe_selection import (
    INTRADER_CAPTURE_DATE,
    UNIVERSE_SELECTION_RULE_VERSION,
    load_universe_selection,
    vendor_for,
)

_LOG = logging.getLogger(__name__)

Split = Literal["discovery", "validation", "holdout"]
Point = Literal["open", "close"]
Lane = Literal["real_stock_long_x1", "stock_cfd_long_x1", "stock_cfd_short_x1", "index_cfd_hedge"]
SurvivorBias = Literal["favours_arm", "favours_control", "unknown"]
Purpose = Literal["evaluate", "recorded_after"]
RefusalReason = Literal[
    "identity_mismatch",
    "unpriced_lane",
    "refused_timeline",
    "split_burned",
    "hunt_closed",
    "discovery_closed",
    "spec_not_in_declaration",
    "door_refused",
    "no_budget",
    "budget_exhausted",
    "candidate_owned_by_other_hunt",
    "hunt_terminal",
    "lineage_closed",
]

SPLITS: Final[tuple[Split, ...]] = get_args(Split)
POINTS: Final[tuple[Point, ...]] = get_args(Point)
LANES: Final[tuple[Lane, ...]] = get_args(Lane)
SURVIVOR_BIAS: Final[tuple[SurvivorBias, ...]] = get_args(SurvivorBias)

# ---------------------------------------------------------------------------
# Model constants — every one enters HUNT_HARNESS_MODEL_ID
# ---------------------------------------------------------------------------

#: Split first sessions and last sessions. Holdout's end is frozen in its declaration.
SPLIT_BOUNDS: Final[Mapping[Split, tuple[date, date | None]]] = MappingProxyType(
    {
        "discovery": (date(1990, 1, 2), date(2008, 12, 31)),
        "validation": (date(2009, 1, 2), date(2021, 6, 28)),
        "holdout": (HOLDOUT_BOUNDARY, None),
    }
)
#: lag + h − 1 ≤ 63, so every label sits inside the 63-session embargo.
HORIZON_CAP_SESSIONS: Final = 63
EMBARGO_SESSIONS: Final = 63
MAX_SELECTION_FRACTION: Final = 0.5
#: #3384 Finding 1: every series trading before this date survives to at least it.
SURVIVOR_CONDITIONING_DATE: Final = date(2013, 6, 21)
#: The only lane v1 can price, and only once ``HUNT_TARIFF`` pins the re-fetched fees page.
PRICEABLE_LANE: Final[Lane] = "real_stock_long_x1"
HUNT_COST_MODEL_PREFIX: Final = "hunt-cost-v1"

_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_HUNT_ID = re.compile(r"^hunt-[1-9][0-9]*$")
HUNT_ID_PATTERN: Final = _HUNT_ID
_FAMILY = re.compile(r"^[a-z][a-z0-9_]*$")
#: ``<module>:<callable>`` inside ``app/services/hunt_signals``.
_SIGNAL_ID = re.compile(r"^([a-z][a-z0-9_]*):([a-z_][a-z0-9_]*)$")
_FLOAT_TAG: Final = "__float__"


#: Modules whose CODE is part of the model: editing one is a new model id (spec job 3).
#: The shared statistics the inference calls are included, so a change to them cannot
#: return a cached outcome under an unchanged identity (Codex ckpt-2).
MODEL_CODE_MODULES: Final = (
    hunt_compute,
    hunt_panel,
    hunt_store,
    hunt_books,
    hunt_evaluator,
    hunt_inference,
    hunt_view,
    deflated_sharpe,
    market_regime,
    r6_monthly_trial,
)
#: What the panel loader reads through: each decides values the computation sees.
MODEL_INPUT_RULE_SETS: Final[Mapping[str, str]] = MappingProxyType(
    {
        "price_quarantine": QUARANTINE_RULE_SET_VERSION,
        "split_corrected_reader": SPLIT_CORRECTED_READER_RULE_VERSION,
        "series_termination": TERMINATION_RULE_VERSION,
        "benchmark_source": BENCHMARK_SOURCE_RULE_VERSION,
        # Also the spec's ``calendar_identity``; here too because ``hunt_panel`` builds the grid from it.
        "market_calendar": market_calendar.RULE_SET_VERSION,
    }
)


def _module_code_sha256(module: Any) -> str:
    return hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()


def _model_constants() -> dict[str, Any]:
    return {
        "model_code_sha256": {module.__name__: _module_code_sha256(module) for module in MODEL_CODE_MODULES},
        "input_rule_sets": dict(MODEL_INPUT_RULE_SETS),
        "splits": {
            split: [start.isoformat(), end.isoformat() if end else None] for split, (start, end) in SPLIT_BOUNDS.items()
        },
        "horizon_cap_sessions": HORIZON_CAP_SESSIONS,
        "embargo_sessions": EMBARGO_SESSIONS,
        "max_selection_fraction": MAX_SELECTION_FRACTION,
        "survivor_conditioning_date": SURVIVOR_CONDITIONING_DATE.isoformat(),
        "points": list(POINTS),
        "weighting": ["equal"],
        "lanes": list(LANES),
        "priceable_lane": PRICEABLE_LANE,
    }


# ---------------------------------------------------------------------------
# Canonical JSON
# ---------------------------------------------------------------------------


def canonical_form(value: Any) -> Any:
    """``value`` as a JSON-able structure whose serialisation is unambiguous.

    Floats become ``{"__float__": repr}`` so a float never collides with a string or an
    integer, and ``repr`` is the shortest round-trip form. Non-finite floats, non-string
    keys and a mapping that itself uses ``__float__`` as a key are refused.
    """
    if value is None or isinstance(value, bool | str):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"non-finite float {value!r} has no canonical form")
        return {_FLOAT_TAG: repr(value)}
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"canonical mapping keys must be str, got {type(key).__name__}")
            if key == _FLOAT_TAG:
                raise ValueError(f"the key {_FLOAT_TAG!r} is reserved for tagged floats")
            out[key] = canonical_form(item)
        return out
    if isinstance(value, tuple | list):
        return [canonical_form(item) for item in value]
    raise TypeError(f"{type(value).__name__} has no canonical form")


def decode_form(form: Any) -> Any:
    """Inverse of :func:`canonical_form` for a stored value (lists stay lists)."""
    if isinstance(form, Mapping):
        if set(form) == {_FLOAT_TAG}:
            return float(form[_FLOAT_TAG])
        return {key: decode_form(item) for key, item in form.items()}
    if isinstance(form, list):
        return [decode_form(item) for item in form]
    return form


def dumps_form(form: Any) -> str:
    """Serialise an ALREADY canonical form: sorted keys, compact separators."""
    return json.dumps(form, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def sha256_form(form: Any) -> str:
    return hashlib.sha256(dumps_form(form).encode("utf-8")).hexdigest()


HUNT_HARNESS_MODEL_ID: Final = f"hunt-harness-v1+{sha256_form(canonical_form(_model_constants()))[:16]}"


# ---------------------------------------------------------------------------
# Operational constants — reviewed-PR changes only, and never in any hash
# ---------------------------------------------------------------------------

#: Discovery rows per hunt, both purposes. Set once by the #3387 PR that opens the hunt;
#: raising it is a new hunt. A hunt with no entry refuses registration.
#: hunt-1 = 1: the one frozen trial of spec ``2026-09-26-3387-hunt-1-route-a-spec.md`` (#3387).
#: hunt-2 = 1: the one frozen trial of spec ``2026-09-27-3448-hunt-2-declaration.md`` (#3448).
#: hunt-3 = 0: it registers no discovery row; it inherits hunt 2's (``HUNT_INHERITED_DISCOVERY``,
#: spec ``2026-09-28-3454-hunt-3-spec.md``, #3454).
HUNT_BUDGETS: Final[Mapping[str, int]] = MappingProxyType({"hunt-1": 1, "hunt-2": 1, "hunt-3": 0})
#: hunt → terminal readout. Adding a hunt here IS the closing event.
HUNT_CLOSED: Final[Mapping[str, str]] = MappingProxyType(
    {
        # #3387 discovery readout 2026-09-27 (hunt_trial_id 1). Verdict pinned against the stored
        # figures in tests/test_run_hunt_1_discovery.py; ``--readout`` re-derives them from the store.
        "hunt-1": (
            "no demonstrated edge: discovery closed with no candidate declared (hunt_trial_id 1: BY flag met, "
            "arm beats control, below the operator bar (point estimate), arm per-trade net 0.325% vs 1.22%; #3387)"
        ),
        # #3448 discovery readout 2026-09-28 (hunt_trial_id 2). Pinned against the stored figures in
        # tests/test_run_hunt_2_discovery.py; ``--readout`` re-derives them from the store.
        "hunt-2": (
            "no demonstrated edge: discovery closed with no candidate declared (hunt_trial_id 2: BY flag met, "
            "arm beats control, below the corrected bar (point estimate): excess over SPY +17.5%/yr at base but "
            "-26.8%/yr in the binding stress cell; underpowered at the bar, excess-series MDE80 0.210 vs 0.08; #3448)"
        ),
        # #3454 validation readout 2026-09-28 (hunt_trial_id 3, declaration 13). The immutable
        # record is docs/hunts/hunt-3-validation-readout.json; tests/test_hunt_gate.py pins this
        # verdict against it. Later reads of hunt 3's verdict read the record, not the code.
        "hunt-3": (
            "no demonstrated edge: the one validation look (hunt_trial_id 3) failed promotion: verdict "
            "UNDETERMINED (arm vs control t 0.16-0.40), excess over SPY -33.1% to -39.0%/yr in every base cell "
            "against the 0.08 bar, canonical excess NW t -6.94; M_val -0.470, so the capital route closes; #3454"
        ),
    }
)


@dataclass(frozen=True)
class InheritedDiscovery:
    """A CLOSED hunt's discovery outcome that a successor hunt takes as its own (#3454).

    The successor re-registers the identical candidate, which cannot hold a second
    discovery evaluate row (``sql/427``: one per candidate and split), so the door reads
    this row as the successor's discovery population (pin, V[SR], holdout pins). BY is
    programme-wide and counts the row once, as it already does. ``hunt_door`` enforces
    the contract; a mismatch refuses ``inherited_discovery_invalid:<reason>``.
    """

    source_hunt_id: str
    hunt_trial_id: int
    outcome_sha256: str


#: successor hunt → the discovery outcome it inherits. Reviewed-PR changes only.
#: hunt-3: hunt 2's one discovery row, re-registered with two post-look gate changes disclosed
#: (spec ``2026-09-28-3454-hunt-3-spec.md``, "Hunt 3's identity: inherit, do not recompute").
HUNT_INHERITED_DISCOVERY: Final[Mapping[str, InheritedDiscovery]] = MappingProxyType(
    {
        "hunt-3": InheritedDiscovery(
            source_hunt_id="hunt-2",
            hunt_trial_id=2,
            outcome_sha256="151c3c6a603c442dd44b9dbd8d7d344a501319fd8a79be19c144b96966648f7d",
        ),
    }
)

#: family → the signal code sha256s of a lineage whose FIRST validation-split row is its LAST
#: historical look (#3454, spec "Lineage closure (terminal invariant)"). Once any
#: validation-split ``hunt_trials`` row exists for the lineage, ``evaluate`` refuses
#: ``lineage_closed`` for every other spec with that family or signal hash, under any hunt,
#: entry point, lag, h, floor or cost variant. Keyed on DATABASE state, so a crashed or
#: abandoned look closes it too. Reviewed-PR changes only; never in any hash.
#: extreme_move_illiquid: hunts 1-3's signal module ``extreme_move_illiquid:score``.
LAST_LOOK_LINEAGES: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {"extreme_move_illiquid": frozenset({"4bb3e87efbc38fcf80f2d665537a2d17a4b6f33f59e70720ffcd5beb640dd172"})}
)


#: lineage → its terminal readout: the reviewed record of a state ``lineage_closed`` already
#: enforces from the database (#3454 spec, "Lineage closure"). Refused here too, so the closure
#: does not depend on the validation row surviving.
CLOSED_LINEAGES: Final[Mapping[str, str]] = MappingProxyType(
    {"extreme_move_illiquid": f"hunt 3's validation look was the lineage's last: {HUNT_CLOSED['hunt-3']}"}
)


def lineage_of(family: str, signal_code_sha256: str | None) -> str | None:
    """The ``LAST_LOOK_LINEAGES`` lineage a spec belongs to by family OR signal hash."""
    for lineage, hashes in LAST_LOOK_LINEAGES.items():
        if family == lineage or signal_code_sha256 in hashes:
            return lineage
    return None


@dataclass(frozen=True)
class HuntTariff:
    """The re-fetched eToro fees page that prices ``real_stock_long_x1`` (slice 3 pins it).

    Only proportional charges can be priced on a return series; a fixed, minimum,
    capped or currency-denominated fee leaves the lane unpriced (spec "Lanes").
    """

    url: str
    fetched_on: date
    text_sha256: str
    #: eToro's stock commission is set per country of residence (and exchange).
    residence_country: str
    account_currency: str
    proportional_commission_per_side: float

    def __post_init__(self) -> None:
        if not _HEX64.match(self.text_sha256):
            raise ValueError("text_sha256 must be a sha256 hex digest")
        c = self.proportional_commission_per_side
        if not (type(c) is float and math.isfinite(c) and 0.0 <= c < 1.0):
            raise ValueError(f"proportional_commission_per_side must be a float in [0, 1), got {c!r}")

    def cost_model_id(self, *, spread_model_id: str = COST_MODEL_ID) -> str:
        """The tariff's cost identity over ``spread_model_id``'s band table.

        ``spread_model_id`` defaults to the live ``COST_MODEL_ID``; #1822 route F names
        ``cost_model.V4_COST_MODEL_ID``, the table its declaration froze under (#3545).
        """
        form = canonical_form(
            {
                "url": self.url,
                "fetched_on": self.fetched_on.isoformat(),
                "text_sha256": self.text_sha256,
                "residence_country": self.residence_country,
                "account_currency": self.account_currency,
                "proportional_commission_per_side": self.proportional_commission_per_side,
                "cost_model_id": spread_model_id,
            }
        )
        return f"{HUNT_COST_MODEL_PREFIX}+{sha256_form(form)[:16]}"


#: The fees page's "Stocks" section as rendered on 2026-09-26, captured in the browser with
#: the country selector's SELECTED option written first, then the Germany row from the same
#: fetch as a control (the selector was live, not a default). Edits to the rendered text:
#: the selector's own heading and option list removed, and U+00A0 no-break spaces written
#: as plain spaces. ``HUNT_TARIFF.text_sha256`` is its sha256, computed in the browser on
#: exactly this string; a test recomputes it here and checks the selected country is the
#: tariff's residence. The page's "0.15% of trade value" commission belongs to Stock Margin
#: (leverage), not this lane.
HUNT_TARIFF_EVIDENCE: Final = (
    "Selected country: United Kingdom\n"
    "Stocks\n\nA commission fee of $1 or $2 may apply when opening and closing a stock position, depending on "
    "your country of residence and the stock exchange on which the asset is traded.\n\nPositions opened before "
    "the fee implementation date in your country will not incur a fee when closing.\n\nStock commission fees in "
    "USD\n\nStock Exchange\nAustralia, Hong Kong, Dubai, Abu Dhabi, Tokyo exchanges\tAll other exchanges\n$0\t$0"
    "\n\nPlease note that commission fees:\n– Are calculated in USD, regardless of the base currency of the stock "
    "being traded\n– Do not apply to CFD positions\n– Do not apply to ETFs\n– Do not apply to Copy trading or "
    "Smart Portfolios\n– Do not apply to Recurring investment plans on opening a position (may apply on closing "
    "position)\n\n"
    "Control capture, same fetch:\nSelected country: Germany\n"
    "Stock Exchange\nAustralia, Hong Kong, Dubai, Abu Dhabi, Tokyo exchanges\tAll other exchanges\t"
    "Implementation date\n$2\t$1\t2/3/2025\n"
)

#: Re-fetched 2026-09-26 in a browser (the etoro-api skill's protocol: the portal blocks
#: curl). For a UK-resident account a US-listed stock pays $0 commission per side, so the
#: lane's only charge is the frozen half-spread band: proportional, and priceable. The
#: residence is the operator's (the eToro (UK) Ltd account; the tax ledger is HMRC's); the
#: USD account is ``cost_model.FX_EVIDENCE``'s measurement. ⚠ A $1/$2 fixed fee applies in
#: most other countries: a change of residence or of the page is a new cost identity, and
#: a fixed fee cannot be priced on a return series (spec "Lanes").
HUNT_TARIFF: HuntTariff | None = HuntTariff(
    url="https://www.etoro.com/trading/fees/",
    fetched_on=date(2026, 9, 26),
    text_sha256="2ca786e878ebb635386c305f06d6d1bd1928dc11710fdcf9221305ef364a218e",
    residence_country="United Kingdom",
    account_currency="USD",
    proportional_commission_per_side=0.0,
)


def running_cost_model_id(lane: Lane) -> str | None:
    """The live cost identity for ``lane``, or ``None`` when the lane is unpriced."""
    tariff = HUNT_TARIFF
    if lane != PRICEABLE_LANE or tariff is None or tariff.account_currency != "USD":
        return None
    return tariff.cost_model_id()


# ---------------------------------------------------------------------------
# The trial
# ---------------------------------------------------------------------------


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, list | tuple):
        return tuple(_freeze(item) for item in value)
    return value


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_text(value: object) -> bool:
    return isinstance(value, str) and value.strip() != ""


@dataclass(frozen=True)
class UniverseIdentity:
    """What the admitted population is, read from metadata only (no prices)."""

    universe: Universe
    selection_rule_version: str
    validated_ids_sha256: str
    archive_sha256: str
    termination_identity_sha256: str

    def __post_init__(self) -> None:
        _require(self.universe in get_args(Universe), f"unknown universe {self.universe!r}")
        _require(_is_text(self.selection_rule_version), "selection_rule_version must be non-empty text")
        for name in ("validated_ids_sha256", "archive_sha256", "termination_identity_sha256"):
            value = getattr(self, name)
            _require(isinstance(value, str) and bool(_HEX64.match(value)), f"{name} must be a sha256 hex digest")

    def form(self) -> dict[str, Any]:
        return {
            "universe": self.universe,
            "selection_rule_version": self.selection_rule_version,
            "validated_ids_sha256": self.validated_ids_sha256,
            "archive_sha256": self.archive_sha256,
            "termination_identity_sha256": self.termination_identity_sha256,
        }


#: What defines the hypothesis and its data. Relabelling (hunt, family, split, prose)
#: cannot make a candidate new.
CANDIDATE_FIELDS: Final = (
    "signal_id",
    "signal_code_sha256",
    "sign",
    "selection",
    "lag",
    "h",
    "entry_point",
    "exit_point",
    "constants",
    "weighting",
    "lane",
    "universe_identity",
    "calendar_identity",
    "cost_model_id",
    "harness_model_id",
)
SPEC_FIELDS: Final = (*CANDIDATE_FIELDS, "hunt_id", "family", "split")


@dataclass(frozen=True)
class TrialSpec:
    """One search. Validated on construction; nested values are frozen."""

    hunt_id: str
    family: str
    split: Split
    signal_id: str
    signal_code_sha256: str
    sign: int
    selection: float
    lag: int
    h: int
    entry_point: Point
    exit_point: Point
    constants: Mapping[str, Any]
    weighting: str
    lane: Lane
    universe_identity: UniverseIdentity
    calendar_identity: str
    cost_model_id: str
    harness_model_id: str
    survivor_bias_direction: SurvivorBias
    survivor_bias_reason: str
    mechanism: str
    competing_explanation: str
    #: The canonical form, serialised: every accessor decodes a fresh copy, so no caller
    #: can mutate what the hashes were computed from.
    _form_json: str = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        _require(isinstance(self.hunt_id, str) and bool(_HUNT_ID.match(self.hunt_id)), f"bad hunt_id {self.hunt_id!r}")
        _require(isinstance(self.family, str) and bool(_FAMILY.match(self.family)), f"bad family {self.family!r}")
        _require(self.split in SPLITS, f"bad split {self.split!r}")
        _require(
            isinstance(self.signal_id, str) and bool(_SIGNAL_ID.match(self.signal_id)),
            f"bad signal_id {self.signal_id!r}",
        )
        _require(
            isinstance(self.signal_code_sha256, str) and bool(_HEX64.match(self.signal_code_sha256)),
            "signal_code_sha256 must be a sha256 hex digest",
        )
        _require(_is_int(self.sign) and self.sign in (1, -1), f"sign must be the int +1 or -1, got {self.sign!r}")
        _require(
            type(self.selection) is float
            and math.isfinite(self.selection)
            and 0.0 < self.selection <= MAX_SELECTION_FRACTION,
            f"selection must be a float in (0, {MAX_SELECTION_FRACTION}], got {self.selection!r}",
        )
        _require(_is_int(self.lag) and self.lag >= 1, f"lag must be an int >= 1, got {self.lag!r}")
        _require(_is_int(self.h) and self.h >= 1, f"h must be an int >= 1, got {self.h!r}")
        _require(self.entry_point in POINTS, f"bad entry_point {self.entry_point!r}")
        _require(self.exit_point in POINTS, f"bad exit_point {self.exit_point!r}")
        _require(isinstance(self.constants, Mapping), "constants must be a mapping")
        _require(self.weighting == "equal", f"weighting must be 'equal' in v1, got {self.weighting!r}")
        _require(self.lane in LANES, f"bad lane {self.lane!r}")
        _require(isinstance(self.universe_identity, UniverseIdentity), "universe_identity must be a UniverseIdentity")
        for name in ("calendar_identity", "cost_model_id", "harness_model_id"):
            _require(_is_text(getattr(self, name)), f"{name} must be non-empty text")
        _require(
            self.survivor_bias_direction in SURVIVOR_BIAS,
            f"bad survivor_bias_direction {self.survivor_bias_direction!r}",
        )
        for name in ("survivor_bias_reason", "mechanism", "competing_explanation"):
            _require(_is_text(getattr(self, name)), f"{name} must be non-empty text")
        object.__setattr__(self, "constants", _freeze(self.constants))
        # Computing the form here validates the constants (types, finiteness, reserved key).
        object.__setattr__(self, "_form_json", dumps_form(self._build_form()))

    def _build_form(self) -> dict[str, Any]:
        return canonical_form(
            {
                "hunt_id": self.hunt_id,
                "family": self.family,
                "split": self.split,
                "signal_id": self.signal_id,
                "signal_code_sha256": self.signal_code_sha256,
                "sign": self.sign,
                "selection": self.selection,
                "lag": self.lag,
                "h": self.h,
                "entry_point": self.entry_point,
                "exit_point": self.exit_point,
                "constants": self.constants,
                "weighting": self.weighting,
                "lane": self.lane,
                "universe_identity": self.universe_identity.form(),
                "calendar_identity": self.calendar_identity,
                "cost_model_id": self.cost_model_id,
                "harness_model_id": self.harness_model_id,
                "survivor_bias_direction": self.survivor_bias_direction,
                "survivor_bias_reason": self.survivor_bias_reason,
                "mechanism": self.mechanism,
                "competing_explanation": self.competing_explanation,
            }
        )

    def form(self) -> dict[str, Any]:
        """The canonical form stored as ``hunt_trials.spec`` (a detached copy)."""
        return json.loads(self._form_json)

    @classmethod
    def from_form(cls, form: Mapping[str, Any]) -> TrialSpec:
        """Rebuild a spec from its canonical form (a declaration's pin); the round trip must
        reproduce the form exactly, so a pin cannot carry a field the spec would drop."""
        fields_ = dict(decode_form(dict(form)))
        universe = fields_.pop("universe_identity")
        if not isinstance(universe, Mapping):
            raise ValueError("universe_identity must be a mapping")
        spec = cls(universe_identity=UniverseIdentity(**universe), **fields_)
        if spec.form() != dict(form):
            raise ValueError("the form does not round-trip through TrialSpec")
        return spec

    @property
    def candidate_sha256(self) -> str:
        return candidate_sha256_of(self.form())

    @property
    def spec_sha256(self) -> str:
        return spec_sha256_of(self.form())


def candidate_sha256_of(form: Mapping[str, Any]) -> str:
    return sha256_form({name: form[name] for name in CANDIDATE_FIELDS})


def spec_sha256_of(form: Mapping[str, Any]) -> str:
    return sha256_form({name: form[name] for name in SPEC_FIELDS})


def timeline_refusal(spec: TrialSpec) -> str | None:
    """Why the spec's timeline cannot be evaluated, or ``None``.

    The hold must have positive duration (with h = 1 only open → close), and
    lag + h − 1 ≤ 63 keeps every label inside the embargo.
    """
    if spec.lag + spec.h - 1 > HORIZON_CAP_SESSIONS:
        return f"lag + h - 1 = {spec.lag + spec.h - 1} exceeds the {HORIZON_CAP_SESSIONS}-session horizon cap"
    if spec.h == 1 and (spec.entry_point, spec.exit_point) != ("open", "close"):
        return f"h = 1 needs a positive-duration hold (open -> close), got {spec.entry_point} -> {spec.exit_point}"
    return None


# ---------------------------------------------------------------------------
# Identity readers
# ---------------------------------------------------------------------------

#: Signals live here, one module per family (spec "Signals").
SIGNAL_PACKAGE_DIR: Path = Path(__file__).resolve().parent / "hunt_signals"


def signal_code_sha256(signal_id: str) -> str | None:
    """sha256 of the signal's module file, or ``None`` if it or the callable is missing."""
    match = _SIGNAL_ID.match(signal_id)
    if match is None:
        return None
    path = SIGNAL_PACKAGE_DIR / f"{match.group(1)}.py"
    if not path.is_file():
        return None
    source = path.read_bytes()
    tree = ast.parse(source)
    defined = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
    if match.group(2) not in defined:
        return None
    return hashlib.sha256(source).hexdigest()


def calendar_identity() -> str:
    return market_calendar.RULE_SET_VERSION


#: Series metadata the archive identity covers. ⚠ Reads the dividend and split COLUMNS
#: only to count non-trivial rows; no price column is selected. The live bar count and
#: date range per series come from the same scan, so an ingest that has committed some
#: bar batches but not yet rewritten the series row still moves the identity (Codex
#: ckpt-2). ⚠ Residual: a rewrite that keeps every series' count and range unchanged is
#: not detected; archive re-ingests are attended corpus events, not scheduled jobs.
_ARCHIVE_METADATA_SQL = """
    SELECT s.series_id, s.vendor, s.vendor_symbol, s.adjustment_basis, s.first_bar, s.last_bar,
           s.bar_count, s.updated_at, s.corporate_action_stamps, s.delisting_source,
           s.delisting_provision, coalesce(d.dividend_rows, 0), coalesce(d.split_rows, 0),
           coalesce(d.bar_rows, 0), d.first_bar_date, d.last_bar_date
    FROM research_price_series s
    LEFT JOIN (
        SELECT series_id,
               count(*) AS bar_rows, min(bar_date) AS first_bar_date, max(bar_date) AS last_bar_date,
               count(*) FILTER (WHERE dividend IS NOT NULL AND dividend <> 0) AS dividend_rows,
               count(*) FILTER (WHERE split_factor IS NOT NULL AND split_factor <> 1) AS split_rows
        FROM research_price_daily
        WHERE series_id = ANY(%(ids)s)
        GROUP BY series_id
    ) d USING (series_id)
    WHERE s.series_id = ANY(%(ids)s)
    ORDER BY s.series_id
"""


def _jsonable_row(row: tuple[Any, ...]) -> list[Any]:
    return [value.isoformat() if hasattr(value, "isoformat") else value for value in row]


def read_universe_identity(conn: psycopg.Connection[Any], universe: Universe) -> UniverseIdentity:
    """The admitted population's identity, from metadata (spec "Contract decisions" 73, 77–78)."""
    validated = load_validated_universe(conn)
    selection = load_universe_selection(conn, universe=universe, validated_ids=frozenset(validated))
    admitted = sorted(series.series_id for series in selection.admitted)
    rows = conn.execute(_ARCHIVE_METADATA_SQL, {"ids": admitted}).fetchall()
    archive = [_jsonable_row(tuple(row)) for row in rows]
    termination = termination_identity(PROGRAMME_POLICIES, None)
    return UniverseIdentity(
        universe=universe,
        selection_rule_version=UNIVERSE_SELECTION_RULE_VERSION,
        validated_ids_sha256=sha256_form(list(validated)),
        archive_sha256=sha256_form(canonical_form(archive)),
        termination_identity_sha256=sha256_form(canonical_form(termination)),
    )


_ARCHIVE_BASES_SQL = """
    SELECT DISTINCT adjustment_basis FROM research_price_series WHERE vendor = %(vendor)s AND bar_count IS NOT NULL
"""


def _archive_bases_without_nominal_prices(conn: psycopg.Connection[Any], universe: Universe) -> list[str | None]:
    """Stored bases on which ``cost_price_basis`` is not ``as_traded`` (metadata only; spec "Lanes")."""
    rows = conn.execute(_ARCHIVE_BASES_SQL, {"vendor": vendor_for(universe)}).fetchall()
    return sorted((row[0] for row in rows if cost_price_basis(row[0]) != "as_traded"), key=str)


# ---------------------------------------------------------------------------
# The computation
# ---------------------------------------------------------------------------


def load_signal(signal_id: str) -> hunt_compute.Signal:
    """The ``<module>:<callable>`` signal from ``app/services/hunt_signals``."""
    match = _SIGNAL_ID.match(signal_id)
    if match is None:
        raise ValueError(f"bad signal_id {signal_id!r}")
    module = importlib.import_module(f"app.services.hunt_signals.{match.group(1)}")
    signal = getattr(module, match.group(2))
    if not callable(signal):
        raise TypeError(f"{signal_id} is not callable")
    return cast(hunt_compute.Signal, signal)


def compute_trial(conn: psycopg.Connection[Any], spec: TrialSpec, *, end: date | None = None) -> ComputedOutcome:
    """The frozen computation ``evaluate`` runs after the search is registered.

    ``end`` is the holdout's end session, frozen in its declaration and passed ONLY for
    holdout (spec contract decision 79); the other splits' ends are fixed.

    ⚠ Not a parameter of ``evaluate``: a caller-supplied computation could store any
    statistics under this spec and model id (Codex ckpt-2). Everything that decides a
    number lives in ``hunt_panel`` / ``hunt_compute``, which the model id hashes.
    """
    tariff = HUNT_TARIFF
    if tariff is None:
        # Unreachable through ``evaluate``: an unpriced lane refuses ``unpriced_lane`` before registering.
        raise HuntHarnessError("no tariff prices the lane")
    start, fixed_end = SPLIT_BOUNDS[spec.split]
    if (fixed_end is None) != (end is not None):
        raise HuntHarnessError(f"{spec.split} takes {'its frozen' if fixed_end is None else 'no'} end session")
    end = fixed_end if fixed_end is not None else end
    outcome = hunt_panel.compute_trial(
        conn,
        split=spec.split,
        split_start=start,
        split_end=end,
        embargo_sessions=EMBARGO_SESSIONS,
        universe=spec.universe_identity.universe,
        lag=spec.lag,
        h=spec.h,
        entry_point=spec.entry_point,
        exit_point=spec.exit_point,
        sign=spec.sign,
        selection=spec.selection,
        constants=spec.constants,
        commission=tariff.proportional_commission_per_side,
        signal=load_signal(spec.signal_id),
        universe_identity=spec.universe_identity.form(),
        model_id=HUNT_HARNESS_MODEL_ID,
        read_universe_identity=lambda: read_universe_identity(conn, spec.universe_identity.universe).form(),
    )
    return ComputedOutcome(outcome.status, outcome.statistics, outcome.active_series)


def split_sessions(split: Split, *, end: date | None = None) -> tuple[date, ...]:
    """The split's NYSE sessions (calendar only). ``end`` is the holdout's frozen end."""
    start, split_end = SPLIT_BOUNDS[split]
    last = split_end if split_end is not None else end
    if last is None:
        raise ValueError("the holdout end session is frozen in its declaration")
    return hunt_panel.nyse_sessions(start, last)


def archive_last_complete_session(universe: Universe) -> date | None:
    """The latest session a holdout end may take (spec "The audited door": the end session
    is ≤ the archive's last complete session, else refused). ``None`` when the universe's
    archive declares no capture date, which refuses the holdout.

    ``survivorship_free``: the Intrader capture date, which ``load_universe_selection``
    ASSERTS equals ``max(last_bar)`` on every load. That session is complete, not a
    mid-session scrape — measured 2026-09-26 over the 9,946 series whose last bar is the
    capture date, median volume per session: 2024-09-25 77,549 / 2024-09-26 87,540 /
    2024-09-27 81,561 (``SELECT bar_date, count(*), percentile_cont(0.5) WITHIN GROUP
    (ORDER BY volume) FROM research_price_daily d JOIN research_price_series s USING
    (series_id) WHERE s.vendor = 'icyDenev/Intrader' AND s.last_bar = DATE '2024-09-27'
    AND bar_date >= DATE '2024-09-25' GROUP BY 1``). ``survivor_only`` declares no capture.
    """
    return INTRADER_CAPTURE_DATE if universe == "survivorship_free" else None


def split_grid(split: Split, *, lag: int, h: int, end: date | None = None) -> hunt_evaluator.Grid | StatRefused:
    """A split's fixed grid from the calendar alone (no price is read): what ``compute_trial``
    builds, with the same embargo rule (0 for discovery). Ordinals index :func:`split_sessions`."""
    sessions = split_sessions(split, end=end)
    return hunt_evaluator.formation_grid(
        sessions,
        start=sessions[0],
        end=sessions[-1],
        lag=lag,
        h=h,
        embargo=0 if split == "discovery" else EMBARGO_SESSIONS,
    )


# ---------------------------------------------------------------------------
# Hunt declarations (the pins a door look is checked against)
# ---------------------------------------------------------------------------

HUNT_DECLARATION_KIND: Final = "hunt-declaration-v1"
#: A validation batch is one declaration; a holdout is ``v1`` only.
HUNT_DECLARATION_VERSION: Final = "v1"


def declaration_strategy_id(hunt_id: str, split: Split) -> str:
    """The #2599 trial identity of a hunt's validation or holdout declaration."""
    return f"{hunt_id}-{split}"


def declaration_contract_version(doc_sha256: str) -> str:
    """The #2599 row's ``contract_version``: its digest then covers the document's hash (``sql/428``)."""
    return f"{HUNT_DECLARATION_KIND}:{doc_sha256}"


@dataclass(frozen=True)
class HuntDeclaration:
    """A frozen hunt declaration as ``sql/428`` stores it, digest re-verified on read."""

    declaration_id: int
    hunt_id: str
    split: Split
    doc_path: str
    doc: Mapping[str, Any]
    doc_sha256: str

    @property
    def pinned_spec_sha256(self) -> frozenset[str]:
        return frozenset(str(pin["spec_sha256"]) for pin in self.doc["pins"])


_SELECT_HUNT_DECLARATION = """
    SELECT declaration_id, hunt_id, split, doc_path, doc, doc_sha256
    FROM hunt_declarations
    WHERE declaration_id = %(declaration_id)s
"""


def hunt_declaration_from_row(row: tuple[Any, ...]) -> HuntDeclaration:
    declaration_id, hunt_id, split, doc_path, doc_form, stored_sha256 = row
    if sha256_form(doc_form) != stored_sha256:
        raise HuntHarnessError(f"hunt declaration {declaration_id}'s document does not match its doc_sha256")
    return HuntDeclaration(
        declaration_id=int(declaration_id),
        hunt_id=str(hunt_id),
        split=cast(Split, split),
        doc_path=str(doc_path),
        doc=doc_form,
        doc_sha256=str(stored_sha256),
    )


def load_hunt_declaration(conn: psycopg.Connection[Any], declaration_id: int) -> HuntDeclaration | None:
    row = conn.execute(_SELECT_HUNT_DECLARATION, {"declaration_id": declaration_id}).fetchone()
    return None if row is None else hunt_declaration_from_row(row)


def load_chain_hunt_declaration(conn: psycopg.Connection[Any], frozen: FrozenPreregistration) -> HuntDeclaration | None:
    """The document of a #2599 declaration chain. It is stored against the ROOT revision; a
    #2634 supersession adds a successor row with identical terms (hence the same
    ``contract_version``) and no document of its own (Codex ckpt-2)."""
    for declaration_id in frozen.chain_declaration_ids or (frozen.declaration_id,):
        declaration = load_hunt_declaration(conn, declaration_id)
        if declaration is not None:
            return declaration
    return None


def _membership_codes(conn: psycopg.Connection[Any], frozen: FrozenPreregistration, spec: TrialSpec) -> tuple[str, ...]:
    """Obligation 91: run by ``result_ledger``'s door under its trial lock, against the
    declaration that door loaded."""
    declaration = load_chain_hunt_declaration(conn, frozen)
    if declaration is None:
        return ("hunt_declaration_missing",)
    if frozen.declaration.contract_version != declaration_contract_version(declaration.doc_sha256):
        return ("hunt_declaration_contract_mismatch",)
    if spec.spec_sha256 not in declaration.pinned_spec_sha256:
        return ("spec_not_in_declaration",)
    if declaration.hunt_id in hunt_gate.GATED_HUNTS and declaration.split == "validation":
        # #3454: the frozen gate binds from the freeze through the readout.
        return tuple(hunt_gate.look_codes(declaration.doc, harness_model_id=HUNT_HARNESS_MODEL_ID))
    return ()


@dataclass(frozen=True)
class _DoorPass:
    access_id: int
    declaration_id: int
    declaration_sha256: str
    #: The holdout declaration's frozen end session; ``None`` for validation.
    end_session: date | None


def _pass_door(
    conn: psycopg.Connection[Any], spec: TrialSpec, *, registered_by: str, purpose: str | None = None
) -> _DoorPass | HuntRefused:
    """``result_ledger``'s audited door for ``spec``'s split, with the membership check.

    The access row is written in the caller's transaction and commits with the
    registration, before any price read. A refusal is recorded through ``sql/340`` by the
    door itself and rolls back this transaction: nothing is registered.
    """
    access = HoldoutAccess(
        strategy_id=declaration_strategy_id(spec.hunt_id, spec.split),
        strategy_version=HUNT_DECLARATION_VERSION,
        access_kind="read",
        accessed_by=registered_by,
        purpose=purpose or f"#3385 hunt {spec.split} evaluate of spec {spec.spec_sha256}",
    )
    try:
        access_id, frozen = require_outcome_access_with_declaration(
            cast(psycopg.Connection[tuple], conn),
            access,
            membership=lambda declaration: _membership_codes(conn, declaration, spec),
        )
    except PreregDeclarationRefused as refused:
        conn.rollback()
        gate = [code for code in refused.refusals if code.startswith(hunt_gate.SUBSTANTIVE_PREFIX)]
        if gate:
            write_terminal(
                conn,
                hunt_id=spec.hunt_id,
                lineage=lineage_of(spec.family, spec.signal_code_sha256),
                reason=f"{spec.split} look refused: {', '.join(gate)}",
            )
        reason: RefusalReason = (
            "spec_not_in_declaration" if refused.refusals == ("spec_not_in_declaration",) else "door_refused"
        )
        return HuntRefused(reason, ", ".join(refused.refusals))
    end_session = None
    if spec.split == "holdout":
        declaration = load_chain_hunt_declaration(conn, frozen)
        if declaration is None:
            # The membership check under the door's lock already required it.
            raise HuntHarnessError(f"{spec.hunt_id}'s holdout declaration vanished after the door")
        end_session = date.fromisoformat(str(declaration.doc["end_session"]))
    return _DoorPass(access_id, frozen.declaration_id, frozen.declaration_sha256, end_session)


def _verify_door(conn: psycopg.Connection[Any], spec: TrialSpec, door: _DoorPass) -> None:
    """#2614's re-check before an outcome is stored or returned. A failure is not a result:
    it raises (no outcome; the registration is retried)."""
    verify_outcome_access_provenance(
        cast(psycopg.Connection[tuple], conn),
        strategy_id=declaration_strategy_id(spec.hunt_id, spec.split),
        strategy_version=HUNT_DECLARATION_VERSION,
        declaration_id=door.declaration_id,
        access_id=door.access_id,
    )


# ---------------------------------------------------------------------------
# The programme lock
# ---------------------------------------------------------------------------

#: (ticket, 1), the repo's two-int advisory key convention.
HUNT_PROGRAMME_LOCK: Final = (3385, 1)
_PROGRAMME_LOCK_HELD: ContextVar[bool] = ContextVar("_hunt_programme_lock_held", default=False)


class HuntHarnessError(RuntimeError):
    """A misuse or an infrastructure fault. Never an outcome."""


def _require_idle(conn: psycopg.Connection[Any], caller: str) -> None:
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise HuntHarnessError(f"{caller} owns its commits and refuses a connection with an open transaction")


def _release_programme_lock(conn: psycopg.Connection[Any], *, raise_on_loss: bool) -> None:
    if conn.info.transaction_status != TransactionStatus.IDLE:
        conn.rollback()
    released = conn.execute("SELECT pg_advisory_unlock(%s, %s)", HUNT_PROGRAMME_LOCK).fetchone()
    conn.commit()
    if released == (True,):
        return
    message = "hunt programme lock ownership was lost"
    if raise_on_loss:
        raise HuntHarnessError(message)
    _LOG.error("%s while another exception was propagating", message)


@contextmanager
def hunt_programme_lock(conn: psycopg.Connection[Any]) -> Iterator[None]:
    """Serialise the whole hunt programme: evaluate, recording, freezes and readouts."""
    _require_idle(conn, "the hunt programme lock")
    if _PROGRAMME_LOCK_HELD.get():
        raise HuntHarnessError("the hunt programme lock is already held in this context; it is not re-entrant")
    conn.execute("SELECT pg_advisory_lock(%s, %s)", HUNT_PROGRAMME_LOCK)
    conn.commit()
    token = _PROGRAMME_LOCK_HELD.set(True)
    try:
        yield
    except BaseException:
        # The body's exception wins; a failed release on a dead connection has already
        # released the lock server-side.
        try:
            _release_programme_lock(conn, raise_on_loss=False)
        except Exception:
            _LOG.exception("releasing the hunt programme lock failed")
        raise
    else:
        _release_programme_lock(conn, raise_on_loss=True)
    finally:
        _PROGRAMME_LOCK_HELD.reset(token)


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class HuntRefused:
    """Refused before registration: no search was made and none is counted."""

    reason: RefusalReason
    detail: str


@dataclass(frozen=True)
class ComputedOutcome:
    """What ``compute`` returns. ``refused`` = the base canonical cell refused."""

    status: Literal["computed", "refused"]
    statistics: Mapping[str, Any]
    active_series: tuple[float, ...] | None


@dataclass(frozen=True)
class HoldoutRecorded:
    """A holdout ``evaluate``'s whole answer: the outcome is stored, and NO number, status
    or refusal reason comes back, fresh or cached (the release barrier; spec "The audited
    door"). ``hunt_door.holdout_readout`` releases the verdicts once every pin has one."""

    hunt_trial_id: int
    cached: bool


@dataclass(frozen=True)
class HuntOutcome:
    hunt_trial_id: int
    status: Literal["computed", "refused", "abandoned"]
    statistics: Mapping[str, Any]
    active_series: tuple[float, ...] | None
    outcome_sha256: str
    #: True when an earlier evaluation's stored outcome was returned.
    cached: bool
    #: The registered spec and the door access the outcome is bound to (``None`` for discovery).
    spec_sha256: str | None = None
    access_id: int | None = None
    declaration_sha256: str | None = None


def outcome_sha256_of(
    *,
    spec_sha256: str,
    statistics_form: Any,
    active_series_form: Any,
    access_id: int | None,
    declaration_sha256: str | None,
) -> str:
    return sha256_form(
        {
            "spec_sha256": spec_sha256,
            "statistics": statistics_form,
            "active_series": active_series_form,
            "access_id": access_id,
            "declaration_sha256": declaration_sha256,
        }
    )


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

_SELECT_EVALUATE_ROW = """
    SELECT t.hunt_trial_id, t.hunt_id, o.hunt_trial_id IS NOT NULL, t.spec_sha256
    FROM hunt_trials t
    LEFT JOIN hunt_trial_outcomes o USING (hunt_trial_id)
    WHERE t.candidate_sha256 = %(candidate)s AND t.split = %(split)s AND t.purpose = 'evaluate'
"""

#: A recording burns its candidate in its split; one whose candidate cannot be
#: reconstructed (``spec IS NULL``) burns the whole (hunt, split) it names.
_SELECT_BURN = """
    SELECT note
    FROM hunt_trials
    WHERE purpose = 'recorded_after' AND split = %(split)s
      AND (candidate_sha256 = %(candidate)s OR (spec IS NULL AND hunt_id = %(hunt)s))
    ORDER BY hunt_trial_id
    LIMIT 1
"""

_SELECT_VALIDATION_FROZEN = """
    SELECT 1 FROM strategy_preregistration_declarations WHERE strategy_id = %(strategy_id)s LIMIT 1
"""

_COUNT_DISCOVERY_ROWS = "SELECT count(*) FROM hunt_trials WHERE hunt_id = %(hunt)s AND split = 'discovery'"

_SELECT_TERMINAL = """
    SELECT hunt_id, reason
    FROM hunt_terminal
    WHERE hunt_id = %(hunt)s OR (%(lineage)s::text IS NOT NULL AND lineage = %(lineage)s::text)
    ORDER BY hunt_terminal_id
    LIMIT 1
"""

_INSERT_TERMINAL = """
    INSERT INTO hunt_terminal (hunt_id, lineage, reason) VALUES (%(hunt)s, %(lineage)s, %(reason)s)
"""

#: Any validation-split row of the lineage, of either purpose, other than THIS candidate's own
#: validation row (a retry or cached read of the one look is the same look, not a new one).
_SELECT_LINEAGE_LOOK = """
    SELECT hunt_trial_id, hunt_id
    FROM hunt_trials
    WHERE split = 'validation'
      AND (family = %(lineage)s OR spec ->> 'signal_code_sha256' = ANY(%(hashes)s))
      AND NOT (%(split)s = 'validation' AND candidate_sha256 IS NOT DISTINCT FROM %(candidate)s)
    ORDER BY hunt_trial_id
    LIMIT 1
"""

_INSERT_TRIAL = """
    INSERT INTO hunt_trials (
        hunt_id, family, split, candidate_sha256, spec_sha256, spec, harness_model_id,
        registered_by, purpose, floor, note
    ) VALUES (
        %(hunt_id)s, %(family)s, %(split)s, %(candidate)s, %(spec_sha256)s, %(spec)s::jsonb,
        %(harness_model_id)s, %(registered_by)s, %(purpose)s, %(floor)s, %(note)s
    )
    ON CONFLICT DO NOTHING
    RETURNING hunt_trial_id
"""

_INSERT_OUTCOME = """
    INSERT INTO hunt_trial_outcomes (
        hunt_trial_id, status, statistics, active_series, access_id, declaration_sha256, outcome_sha256
    ) VALUES (
        %(trial)s, %(status)s, %(statistics)s::jsonb, %(active_series)s::jsonb, %(access_id)s,
        %(declaration_sha256)s, %(outcome)s
    )
"""

_SELECT_OUTCOME = """
    SELECT o.status, o.statistics, o.active_series, o.access_id, o.declaration_sha256, o.outcome_sha256,
           t.spec_sha256
    FROM hunt_trial_outcomes o
    JOIN hunt_trials t USING (hunt_trial_id)
    WHERE o.hunt_trial_id = %(trial)s
"""

_SELECT_RECORDING = """
    SELECT hunt_trial_id, hunt_id, split, candidate_sha256, floor
    FROM hunt_trials
    WHERE purpose = 'recorded_after' AND note = %(note)s
"""


# ---------------------------------------------------------------------------
# evaluate
# ---------------------------------------------------------------------------


def _identity_mismatches(conn: psycopg.Connection[Any], spec: TrialSpec) -> list[str]:
    """Every bound identity that differs from the running one. The universe scan runs last."""
    mismatches: list[str] = []
    if spec.harness_model_id != HUNT_HARNESS_MODEL_ID:
        mismatches.append(f"harness_model_id {spec.harness_model_id} != running {HUNT_HARNESS_MODEL_ID}")
    running_cost = running_cost_model_id(spec.lane)
    if spec.cost_model_id != running_cost:
        mismatches.append(f"cost_model_id {spec.cost_model_id} != running {running_cost}")
    running_calendar = calendar_identity()
    if spec.calendar_identity != running_calendar:
        mismatches.append(f"calendar_identity {spec.calendar_identity} != running {running_calendar}")
    running_signal = signal_code_sha256(spec.signal_id)
    if spec.signal_code_sha256 != running_signal:
        mismatches.append(f"signal {spec.signal_id} code sha256 != running {running_signal}")
    if mismatches:
        return mismatches
    running_universe = read_universe_identity(conn, spec.universe_identity.universe)
    if running_universe != spec.universe_identity:
        mismatches.append(f"universe_identity {spec.universe_identity.form()} != running {running_universe.form()}")
    return mismatches


def refusal_before_registration(conn: psycopg.Connection[Any], spec: TrialSpec) -> HuntRefused | None:
    """Step 2: every reason to refuse that makes no search. Cheap checks first.

    Also read by ``hunt_door.holdout_readout``: a pinned holdout spec with no registration
    shows the refusal ``evaluate`` would give it (spec "The audited door").
    """
    if running_cost_model_id(spec.lane) is None:
        return HuntRefused("unpriced_lane", f"lane {spec.lane} has no priced tariff in {HUNT_COST_MODEL_PREFIX}")
    unpriced = _archive_bases_without_nominal_prices(conn, spec.universe_identity.universe)
    if unpriced:
        return HuntRefused(
            "unpriced_lane", f"archive bases {unpriced} are not as-traded, so no nominal cost band applies"
        )
    timeline = timeline_refusal(spec)
    if timeline is not None:
        return HuntRefused("refused_timeline", timeline)
    if spec.hunt_id in HUNT_CLOSED:
        return HuntRefused("hunt_closed", f"{spec.hunt_id} closed: {HUNT_CLOSED[spec.hunt_id]}")
    if spec.hunt_id not in HUNT_BUDGETS:
        return HuntRefused("no_budget", f"{spec.hunt_id} has no HUNT_BUDGETS entry; the #3387 PR opening it sets one")
    lineage = lineage_of(spec.family, spec.signal_code_sha256)
    terminal = terminal_refusal(conn, hunt_id=spec.hunt_id, lineage=lineage)
    if terminal is not None:
        return HuntRefused("hunt_terminal", terminal)
    if lineage is not None and lineage in CLOSED_LINEAGES:
        return HuntRefused("lineage_closed", f"lineage {lineage} closed: {CLOSED_LINEAGES[lineage]}")
    if lineage is not None:
        look = conn.execute(
            _SELECT_LINEAGE_LOOK,
            {
                "lineage": lineage,
                "hashes": sorted(LAST_LOOK_LINEAGES[lineage]),
                "split": spec.split,
                "candidate": spec.candidate_sha256,
            },
        ).fetchone()
        if look is not None:
            return HuntRefused(
                "lineage_closed", f"lineage {lineage} closed by validation row {look[0]} ({look[1]}); #3454"
            )
    burn = burning_look(conn, split=spec.split, candidate_sha256=spec.candidate_sha256, hunt_id=spec.hunt_id)
    if burn is not None:
        return HuntRefused("split_burned", f"{spec.split} burned by the recorded look {burn!r}")
    if spec.split == "discovery":
        frozen = conn.execute(
            _SELECT_VALIDATION_FROZEN, {"strategy_id": declaration_strategy_id(spec.hunt_id, "validation")}
        ).fetchone()
        if frozen is not None:
            return HuntRefused("discovery_closed", f"{spec.hunt_id}'s validation declaration has frozen")
    mismatches = _identity_mismatches(conn, spec)
    if mismatches:
        return HuntRefused("identity_mismatch", "; ".join(mismatches))
    return None


def terminal_refusal(conn: psycopg.Connection[Any], *, hunt_id: str, lineage: str | None) -> str | None:
    """The terminal row closing ``hunt_id``, or its lineage, as ``"<hunt>: <reason>"``; else ``None``."""
    row = conn.execute(_SELECT_TERMINAL, {"hunt": hunt_id, "lineage": lineage}).fetchone()
    return None if row is None else f"{row[0]}: {row[1]}"


def write_terminal(conn: psycopg.Connection[Any], *, hunt_id: str, lineage: str | None, reason: str) -> None:
    """Persist a gated hunt's substantive refusal AS IT HAPPENS (#3454 "Lineage closure").

    Called under the programme lock after the refused transaction rolled back; commits its own
    row, so the refusal survives whatever the caller raises next.
    """
    if not _PROGRAMME_LOCK_HELD.get():
        raise HuntHarnessError("a terminal row is written only under the hunt programme lock")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        conn.rollback()
    conn.execute(_INSERT_TERMINAL, {"hunt": hunt_id, "lineage": lineage, "reason": reason})
    conn.commit()
    _LOG.warning("hunt %s is terminal (lineage %s): %s", hunt_id, lineage, reason)


def burning_look(conn: psycopg.Connection[Any], *, split: Split, candidate_sha256: str, hunt_id: str) -> str | None:
    """The note of the recorded look that burned ``candidate_sha256`` in ``split``, or ``None``.

    Also read by the validation freeze: pinning a burned candidate would freeze an immutable
    declaration that ``evaluate`` can never open (Codex ckpt-2).
    """
    row = conn.execute(_SELECT_BURN, {"split": split, "candidate": candidate_sha256, "hunt": hunt_id}).fetchone()
    return None if row is None else str(row[0])


def read_outcome(conn: psycopg.Connection[Any], trial_id: int) -> HuntOutcome:
    """A stored outcome, its hash re-verified. Read-only; opens no access."""
    row = conn.execute(_SELECT_OUTCOME, {"trial": trial_id}).fetchone()
    if row is None:
        raise HuntHarnessError(f"hunt trial {trial_id} has no outcome")
    status, statistics_form, series_form, access_id, declaration_sha256, stored_sha256, spec_sha256 = row
    recomputed = outcome_sha256_of(
        spec_sha256=spec_sha256,
        statistics_form=statistics_form,
        active_series_form=series_form,
        access_id=access_id,
        declaration_sha256=declaration_sha256,
    )
    if recomputed != stored_sha256:
        raise HuntHarnessError(f"hunt trial {trial_id}'s stored outcome does not match its outcome_sha256")
    return HuntOutcome(
        hunt_trial_id=trial_id,
        status=status,
        statistics=decode_form(statistics_form),
        active_series=None if series_form is None else tuple(decode_form(series_form)),
        outcome_sha256=stored_sha256,
        cached=True,
        spec_sha256=spec_sha256,
        access_id=access_id,
        declaration_sha256=declaration_sha256,
    )


_INSERT_RETRY = """
    INSERT INTO hunt_trial_retries (hunt_trial_id, error_class, error_text, recorded_by)
    VALUES (%(trial)s, %(error_class)s, %(error_text)s, %(recorded_by)s)
"""

#: Error text is kept for the reviewer, bounded so a pathological message cannot bloat the log.
_ERROR_TEXT_LIMIT: Final = 2000


def error_class_of(error: BaseException) -> str:
    return f"{type(error).__module__}.{type(error).__qualname__}"


def _record_failure(
    conn: psycopg.Connection[Any], trial_id: int, error: Exception, *, recorded_by: str, dsn: str, password: str | None
) -> None:
    """Record the failure on ``conn``; if that connection is what broke, on a fresh one to
    the same database (Codex ckpt-2: a recurring connection failure must still reach
    abandonment). Best effort: recording never masks the error being recorded."""
    params = {
        "trial": trial_id,
        "error_class": error_class_of(error),
        "error_text": str(error)[:_ERROR_TEXT_LIMIT],
        "recorded_by": recorded_by,
    }
    try:
        if conn.info.transaction_status != TransactionStatus.IDLE:
            conn.rollback()
        conn.execute(_INSERT_RETRY, params)
        conn.commit()
        return
    except Exception:
        _LOG.warning("recording the failure of hunt trial %s on its own connection failed; retrying fresh", trial_id)
    try:
        with psycopg.connect(dsn, password=password) as fresh:
            fresh.execute(_INSERT_RETRY, params)
    except Exception:
        _LOG.exception("recording the failure of hunt trial %s failed", trial_id)


def _insert_trial(conn: psycopg.Connection[Any], params: dict[str, Any]) -> int | None:
    row = conn.execute(_INSERT_TRIAL, params).fetchone()
    return None if row is None else int(row[0])


def _stale_gated_look(spec: TrialSpec, refusal: HuntRefused) -> bool:
    return (
        refusal.reason == "identity_mismatch"
        and spec.hunt_id in hunt_gate.GATED_HUNTS
        and spec.split == "validation"
        and spec.harness_model_id != HUNT_HARNESS_MODEL_ID
    )


def evaluate(
    conn: psycopg.Connection[Any], spec: TrialSpec, *, registered_by: str
) -> HuntOutcome | HoldoutRecorded | HuntRefused:
    """Register ``spec`` (committed) before :func:`compute_trial` reads a price, then store its outcome.

    Order (spec "Registration"): programme lock → refusals that make no search →
    ownership / cached outcome → reuse a registration without an outcome, else the
    budget check (discovery) and insert → for validation, the audited door, whose
    membership refusal registers nothing → registration (and access row) COMMITTED →
    compute → re-check the universe identity → re-verify the door's provenance →
    outcome committed → lock released.

    A cached validation outcome is returned only after re-passing the door and its
    provenance check: every look at a validation number is an audited access. Holdout
    returns :class:`HoldoutRecorded` and no number, fresh or cached; a cached holdout
    opens no access, because nothing is read.
    """
    if not _is_text(registered_by):
        raise ValueError("registered_by must be non-empty text")
    with hunt_programme_lock(conn):
        refusal = refusal_before_registration(conn, spec)
        if refusal is not None:
            if _stale_gated_look(spec, refusal):
                # #3454: a model move closes a gated hunt "undetermined"; it is not re-run.
                write_terminal(
                    conn,
                    hunt_id=spec.hunt_id,
                    lineage=lineage_of(spec.family, spec.signal_code_sha256),
                    reason=f"{spec.split} look refused: stale harness model: {refusal.detail}",
                )
            conn.commit()
            return refusal

        existing = conn.execute(
            _SELECT_EVALUATE_ROW, {"candidate": spec.candidate_sha256, "split": spec.split}
        ).fetchone()
        if existing is not None:
            trial_id, owner, has_outcome = int(existing[0]), existing[1], bool(existing[2])
            # ⚠ A retry may carry a relabelled family; the outcome binds to the REGISTERED
            # spec, whose hash is the stored one (Codex ckpt-2).
            registered_spec_sha256 = str(existing[3])
            if owner != spec.hunt_id:
                conn.commit()
                return HuntRefused(
                    "candidate_owned_by_other_hunt", f"candidate {spec.candidate_sha256} is {owner}'s in {spec.split}"
                )
            if has_outcome:
                if spec.split == "holdout":
                    # The registered spec passed the door, so it is pinned. A relabelled spec
                    # (same candidate, other ``spec_sha256``) re-passes it, which refuses and
                    # audits it as unpinned; nothing is read either way (Codex ckpt-2).
                    if spec.spec_sha256 != registered_spec_sha256:
                        look = _pass_door(conn, spec, registered_by=registered_by)
                        if isinstance(look, HuntRefused):
                            return look
                    conn.commit()
                    return HoldoutRecorded(trial_id, cached=True)
                if spec.split != "discovery":
                    look = _pass_door(conn, spec, registered_by=registered_by)
                    if isinstance(look, HuntRefused):
                        return look
                    conn.commit()
                    _verify_door(conn, spec, look)
                outcome = read_outcome(conn, trial_id)
                conn.commit()
                return outcome
        elif spec.split == "discovery":
            budget = HUNT_BUDGETS[spec.hunt_id]
            used = conn.execute(_COUNT_DISCOVERY_ROWS, {"hunt": spec.hunt_id}).fetchone()
            if used is not None and int(used[0]) >= budget:
                conn.commit()
                return HuntRefused("budget_exhausted", f"{spec.hunt_id} has used {used[0]} of {budget} discovery rows")
        door: _DoorPass | None = None
        if spec.split != "discovery":
            # ⚠ Before the insert: a spec the declaration did not pin registers nothing.
            passed = _pass_door(conn, spec, registered_by=registered_by)
            if isinstance(passed, HuntRefused):
                return passed
            door = passed
        if existing is None:
            inserted = _insert_trial(
                conn,
                {
                    "hunt_id": spec.hunt_id,
                    "family": spec.family,
                    "split": spec.split,
                    "candidate": spec.candidate_sha256,
                    "spec_sha256": spec.spec_sha256,
                    "spec": dumps_form(spec.form()),
                    "harness_model_id": spec.harness_model_id,
                    "registered_by": registered_by,
                    "purpose": "evaluate",
                    "floor": False,
                    "note": None,
                },
            )
            if inserted is None:
                raise HuntHarnessError(f"registration of {spec.candidate_sha256} conflicted under the programme lock")
            trial_id = inserted
            registered_spec_sha256 = spec.spec_sha256
        else:
            trial_id, registered_spec_sha256 = int(existing[0]), str(existing[3])
        # ⚠ The search (and a door look's access row) is durable BEFORE any price is read.
        conn.commit()
        # Captured while the connection is healthy, for recording a failure that breaks it.
        dsn, password = conn.info.dsn, conn.info.password

        try:
            return _compute_and_store(
                conn, spec, trial_id=trial_id, registered_spec_sha256=registered_spec_sha256, door=door
            )
        except Exception as error:
            # An infrastructure error: no outcome, the registration is retried. Recorded so
            # abandonment can see it recurred (obligation 131); the error still propagates.
            _record_failure(conn, trial_id, error, recorded_by=registered_by, dsn=dsn, password=password)
            raise


def _compute_and_store(
    conn: psycopg.Connection[Any],
    spec: TrialSpec,
    *,
    trial_id: int,
    registered_spec_sha256: str,
    door: _DoorPass | None,
) -> HuntOutcome | HoldoutRecorded:
    """``evaluate`` steps 6-7, after the registration (and any access row) committed."""
    computed = compute_trial(conn, spec, end=None if door is None else door.end_session)
    if computed.status not in ("computed", "refused"):
        raise HuntHarnessError(f"compute returned status {computed.status!r}")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        conn.commit()
    after = read_universe_identity(conn, spec.universe_identity.universe)
    if after != spec.universe_identity:
        raise HuntHarnessError("the universe identity changed during the computation; retry the registered trial")
    if door is not None:
        _verify_door(conn, spec, door)

    statistics_form = canonical_form(computed.statistics)
    series_form = None if computed.active_series is None else canonical_form(computed.active_series)
    outcome_sha256 = outcome_sha256_of(
        spec_sha256=registered_spec_sha256,
        statistics_form=statistics_form,
        active_series_form=series_form,
        access_id=None if door is None else door.access_id,
        declaration_sha256=None if door is None else door.declaration_sha256,
    )
    conn.execute(
        _INSERT_OUTCOME,
        {
            "trial": trial_id,
            "status": computed.status,
            "statistics": dumps_form(statistics_form),
            "active_series": None if series_form is None else dumps_form(series_form),
            "access_id": None if door is None else door.access_id,
            "declaration_sha256": None if door is None else door.declaration_sha256,
            "outcome": outcome_sha256,
        },
    )
    conn.commit()
    if spec.split == "holdout":
        return HoldoutRecorded(trial_id, cached=False)
    return HuntOutcome(
        hunt_trial_id=trial_id,
        status=computed.status,
        statistics=decode_form(statistics_form),
        active_series=None if series_form is None else tuple(decode_form(series_form)),
        outcome_sha256=outcome_sha256,
        cached=False,
        spec_sha256=registered_spec_sha256,
        access_id=None if door is None else door.access_id,
        declaration_sha256=None if door is None else door.declaration_sha256,
    )


# ---------------------------------------------------------------------------
# A look taken outside the harness
# ---------------------------------------------------------------------------


def record_outside_look(
    conn: psycopg.Connection[Any],
    *,
    note: str,
    registered_by: str,
    spec: TrialSpec | None = None,
    hunt_id: str | None = None,
    family: str | None = None,
    split: Split | None = None,
    floor: bool = False,
) -> int:
    """Record one variant looked at outside the harness; idempotent on ``note``.

    Pass the reconstructed ``spec``, or — when the candidate cannot be reconstructed —
    the ``hunt_id``, ``family`` and ``split`` the recorder names; that row burns the
    whole (hunt, split). Use ``floor=True`` when the number of variants looked at is
    unknown. A recording is never refused: it counts in M and in the budget even past
    the budget or after closure, because the look already happened.
    """
    if not _is_text(note):
        raise ValueError("note must be non-empty text: it names the look and its variant ordinal")
    if not _is_text(registered_by):
        raise ValueError("registered_by must be non-empty text")
    if spec is not None:
        if (hunt_id, family, split) != (None, None, None):
            raise ValueError("pass either a reconstructed spec or hunt_id/family/split, not both")
        hunt, fam, spl = spec.hunt_id, spec.family, spec.split
        candidate, spec_sha256, spec_json, model = (
            spec.candidate_sha256,
            spec.spec_sha256,
            dumps_form(spec.form()),
            spec.harness_model_id,
        )
    else:
        if hunt_id is None or family is None or split is None:
            raise ValueError("an unreconstructed look needs hunt_id, family and split")
        if not _HUNT_ID.match(hunt_id) or not _FAMILY.match(family) or split not in SPLITS:
            raise ValueError(f"bad hunt/family/split {(hunt_id, family, split)!r}")
        hunt, fam, spl = hunt_id, family, split
        candidate = spec_sha256 = hashlib.sha256(note.encode("utf-8")).hexdigest()
        spec_json, model = None, HUNT_HARNESS_MODEL_ID
    with hunt_programme_lock(conn):
        inserted = _insert_trial(
            conn,
            {
                "hunt_id": hunt,
                "family": fam,
                "split": spl,
                "candidate": candidate,
                "spec_sha256": spec_sha256,
                "spec": spec_json,
                "harness_model_id": model,
                "registered_by": registered_by,
                "purpose": "recorded_after",
                "floor": floor,
                "note": note,
            },
        )
        if inserted is not None:
            conn.commit()
            return inserted
        existing = conn.execute(_SELECT_RECORDING, {"note": note}).fetchone()
        conn.commit()
    if existing is None:
        raise HuntHarnessError(f"recording {note!r} conflicted but no recording carries that note")
    if (existing[1], existing[2], existing[3], existing[4]) != (hunt, spl, candidate, floor):
        raise HuntHarnessError(f"note {note!r} already records a different look (trial {existing[0]})")
    return int(existing[0])


# ---------------------------------------------------------------------------
# Abandonment (obligation 131)
# ---------------------------------------------------------------------------

#: The first failure plus "three recorded retries" (spec "The audited door"), all with the
#: same error class: the error RECURRED. By construction; no published rule applies.
ABANDON_MIN_FAILURES: Final = 4

_SELECT_ABANDON_TRIAL = """
    SELECT t.purpose, t.spec, t.spec_sha256, o.hunt_trial_id IS NOT NULL
    FROM hunt_trials t
    LEFT JOIN hunt_trial_outcomes o USING (hunt_trial_id)
    WHERE t.hunt_trial_id = %(trial)s
"""

_SELECT_RETRIES = """
    SELECT retry_id, error_class FROM hunt_trial_retries WHERE hunt_trial_id = %(trial)s ORDER BY retry_id
"""


class AbandonmentRefused(RuntimeError):
    """``abandon_trial`` refused; nothing was written."""


def abandonment_refusal(error_classes: list[str]) -> str | None:
    """Why a trial with these recorded failures (oldest first) may not be abandoned, or ``None``."""
    if len(error_classes) < ABANDON_MIN_FAILURES:
        return f"{len(error_classes)} recorded failures; abandonment needs {ABANDON_MIN_FAILURES}"
    last = error_classes[-ABANDON_MIN_FAILURES:]
    if len(set(last)) != 1:
        return f"the last {ABANDON_MIN_FAILURES} failures are not one recurring error: {last}"
    return None


def abandon_trial(conn: psycopg.Connection[Any], trial_id: int, *, reason: str, abandoned_by: str) -> str:
    """Write an ``abandoned`` outcome for a registered trial whose infrastructure error has
    recurred (:data:`ABANDON_MIN_FAILURES` recorded failures of one class); return its
    ``outcome_sha256``. Only ``scripts/abandon_hunt_trial.py`` calls it, from a reviewed PR.

    ``abandoned`` counts as refused (``NOT_PASS_REFUSED``; BY p = 1) and completes the
    trial, so a freeze or a readout waiting on it can proceed. A validation or holdout
    abandonment passes the audited door like ``evaluate`` (``sql/427`` requires the access),
    reads no price, and releases nothing.
    """
    if not _is_text(reason) or not _is_text(abandoned_by):
        raise ValueError("reason and abandoned_by must be non-empty text")
    with hunt_programme_lock(conn):
        row = conn.execute(_SELECT_ABANDON_TRIAL, {"trial": trial_id}).fetchone()
        if row is None:
            raise AbandonmentRefused(f"hunt trial {trial_id} does not exist")
        purpose, spec_form, spec_sha256, has_outcome = row
        if purpose != "evaluate" or has_outcome:
            raise AbandonmentRefused(f"hunt trial {trial_id} is not an evaluate registration without an outcome")
        spec = TrialSpec.from_form(spec_form)
        if spec.hunt_id in HUNT_CLOSED:
            raise AbandonmentRefused(f"{spec.hunt_id} is closed")
        retries = conn.execute(_SELECT_RETRIES, {"trial": trial_id}).fetchall()
        refusal = abandonment_refusal([str(retry[1]) for retry in retries])
        if refusal is not None:
            raise AbandonmentRefused(f"hunt trial {trial_id}: {refusal}")
        door: _DoorPass | None = None
        if spec.split != "discovery":
            # ⚠ The audit row names what this access is: an abandonment, no read (Codex ckpt-2).
            passed = _pass_door(
                conn,
                spec,
                registered_by=abandoned_by,
                purpose=f"#3385 hunt {spec.split} abandonment of trial {trial_id}; no price read, nothing released",
            )
            if isinstance(passed, HuntRefused):
                raise AbandonmentRefused(f"hunt trial {trial_id}: the door refused: {passed.detail}")
            door = passed
            conn.commit()
            _verify_door(conn, spec, door)
        statistics_form = canonical_form(
            {
                "abandoned": {
                    "reason": reason,
                    "by": abandoned_by,
                    "retry_ids": [int(retry[0]) for retry in retries],
                    "error_class": str(retries[-1][1]),
                }
            }
        )
        outcome_sha256 = outcome_sha256_of(
            spec_sha256=str(spec_sha256),
            statistics_form=statistics_form,
            active_series_form=None,
            access_id=None if door is None else door.access_id,
            declaration_sha256=None if door is None else door.declaration_sha256,
        )
        conn.execute(
            _INSERT_OUTCOME,
            {
                "trial": trial_id,
                "status": "abandoned",
                "statistics": dumps_form(statistics_form),
                "active_series": None,
                "access_id": None if door is None else door.access_id,
                "declaration_sha256": None if door is None else door.declaration_sha256,
                "outcome": outcome_sha256,
            },
        )
        conn.commit()
    return outcome_sha256


# ---------------------------------------------------------------------------
# Obligation 83: a stored row agrees with its own spec
# ---------------------------------------------------------------------------


def verify_trial_row(
    *,
    hunt_id: str,
    family: str,
    split: str,
    candidate_sha256: str,
    spec_sha256: str,
    spec: Mapping[str, Any] | None,
    harness_model_id: str,
    note: str | None,
) -> list[str]:
    """Every disagreement between a ``hunt_trials`` row's columns and its stored spec.

    The migration's CHECK ties the scalar columns; this recomputes the two hashes,
    which the database cannot.
    """
    if spec is None:
        expected = hashlib.sha256((note or "").encode("utf-8")).hexdigest()
        problems = []
        if candidate_sha256 != expected or spec_sha256 != expected:
            problems.append("an unreconstructed recording's hashes must both be sha256(note)")
        return problems
    problems = []
    for name, column in (
        ("hunt_id", hunt_id),
        ("family", family),
        ("split", split),
        ("harness_model_id", harness_model_id),
    ):
        if spec.get(name) != column:
            problems.append(f"{name} column {column!r} != spec {spec.get(name)!r}")
    missing = [name for name in SPEC_FIELDS if name not in spec]
    if missing:
        problems.append(f"spec lacks {missing}")
        return problems
    if candidate_sha256_of(spec) != candidate_sha256:
        problems.append("candidate_sha256 does not match the stored spec")
    if spec_sha256_of(spec) != spec_sha256:
        problems.append("spec_sha256 does not match the stored spec")
    return problems


__all__ = [
    "ABANDON_MIN_FAILURES",
    "CANDIDATE_FIELDS",
    "EMBARGO_SESSIONS",
    "HORIZON_CAP_SESSIONS",
    "CLOSED_LINEAGES",
    "HUNT_BUDGETS",
    "HUNT_CLOSED",
    "HUNT_HARNESS_MODEL_ID",
    "HUNT_INHERITED_DISCOVERY",
    "LAST_LOOK_LINEAGES",
    "HUNT_PROGRAMME_LOCK",
    "HUNT_TARIFF",
    "LANES",
    "SPEC_FIELDS",
    "SPLIT_BOUNDS",
    "AbandonmentRefused",
    "ComputedOutcome",
    "HoldoutRecorded",
    "HuntHarnessError",
    "HuntOutcome",
    "HuntRefused",
    "HuntTariff",
    "InheritedDiscovery",
    "TrialSpec",
    "UniverseIdentity",
    "abandon_trial",
    "abandonment_refusal",
    "archive_last_complete_session",
    "calendar_identity",
    "canonical_form",
    "candidate_sha256_of",
    "decode_form",
    "error_class_of",
    "evaluate",
    "hunt_programme_lock",
    "lineage_of",
    "read_outcome",
    "read_universe_identity",
    "record_outside_look",
    "refusal_before_registration",
    "running_cost_model_id",
    "signal_code_sha256",
    "spec_sha256_of",
    "terminal_refusal",
    "timeline_refusal",
    "verify_trial_row",
    "write_terminal",
]

"""#3870: the PIT fundamentals bundle's clock is the header-verified snapshot, not ``submissions.zip``
``acceptanceDateTime`` (which moves ±4/5 h between captures, #3714), with a conservative ``filingDate`` fallback.

Spec of the rule: ``docs/research/2026-12-03-3870-pit-bundle-clock.md``.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from app.services import pit_fundamentals as pf
from app.services.pit_fundamentals import FactKey, ReadStatus
from tests.test_3360_pit_fundamentals import (
    CIK,
    FILLER,
    A,
    _facts,
    _row,
    _sha,
    _zip,
)

ASSETS = FactKey("us-gaap", "Assets", "USD", None, "2019-12-31")


def _block(filings: list[tuple[str, str, str, str | None]]) -> dict[str, list[Any]]:
    return {
        "accessionNumber": [f[0] for f in filings],
        "acceptanceDateTime": [f[1] for f in filings],
        "form": [f[2] for f in filings],
        "items": ["" for _ in filings],
        "filingDate": [f[3] for f in filings],
    }


def _subs(filings: list[tuple[str, str, str, str | None]], cik: str = CIK) -> dict[str, Any]:
    return {"cik": cik, "filings": {"recent": _block(filings), "files": []}}


def _clock_file(path: Path, acceptance: dict[str, str]) -> Path:
    path.write_bytes(pf.clock_snapshot_bytes(acceptance))
    return path


def _build(
    tmp_path: Path,
    rows: list[dict[str, Any]],
    filings: list[tuple[str, str, str, str | None]],
    clock: dict[str, str] | None,
    name: str = "bundle",
) -> tuple[pf.PitFundamentalsBundle, dict[str, Any]]:
    from scripts.build_3360_pit_fundamentals import build

    src = tmp_path / f"src-{name}"
    src.mkdir()
    for row in rows:
        row.setdefault("form", next(f[2] for f in filings if f[0] == row["accn"]))
    facts = {
        f"CIK{CIK}.json": _facts({A: rows}),
        f"CIK{FILLER}.json": _facts({A: [_row(1, "f1", form="10-K")]}, FILLER),
    }
    subs = {
        f"CIK{CIK}.json": _subs(filings),
        f"CIK{FILLER}.json": _subs([("f1", "2030-01-02T15:00:00.000Z", "10-K", "2030-01-02")], FILLER),
    }
    companyfacts = _zip(src / "companyfacts.zip", facts)
    submissions = _zip(src / "submissions.zip", subs)
    clock_path = _clock_file(src / "clock.json", {"f1": "2030-01-02T15:00:00.000Z", **(clock or {})})
    manifest = build(companyfacts, submissions, tmp_path / name, clock=clock_path if clock is not None else None)
    return pf.load_pit_fundamentals(tmp_path / name, expected_manifest_sha256=_sha(tmp_path / name)), manifest


def test_header_clock_replaces_the_drifting_json_acceptance(tmp_path: Path) -> None:
    # JSON says accepted 2020-02-10 16:00 NY; the header says 2020-02-12 10:00 NY. The header wins.
    bundle, manifest = _build(
        tmp_path,
        [_row(100, "a1")],
        [("a1", "2020-02-10T21:00:00.000Z", "10-K", "2020-02-10")],
        {"a1": "2020-02-12T15:00:00.000Z"},
    )
    assert bundle.value_as_of(CIK, ASSETS, date(2020, 2, 12)).status is ReadStatus.ABSENT
    assert bundle.value_as_of(CIK, ASSETS, date(2020, 2, 13)).values == ("100",)
    assert manifest["clock"]["mode"] == "header_snapshot"
    assert "clock" in manifest["input_sha256"]


def test_same_day_order_follows_the_header_not_the_json(tmp_path: Path) -> None:
    # JSON orders a1 before a2 on one day; the header orders them the other way round.
    bundle, _ = _build(
        tmp_path,
        [_row(100, "a1"), _row(110, "a2")],
        [
            ("a1", "2020-02-10T15:00:00.000Z", "10-K", "2020-02-10"),
            ("a2", "2020-02-10T21:00:00.000Z", "10-K/A", "2020-02-10"),
        ],
        {"a1": "2020-02-10T22:00:00.000Z", "a2": "2020-02-10T16:00:00.000Z"},
    )
    read = bundle.value_as_of(CIK, ASSETS, date(2020, 2, 11))
    assert (read.values, read.accns) == (("100",), ("a1",))


def test_filing_date_fallback_is_end_of_the_new_york_day_and_never_earlier_than_json(tmp_path: Path) -> None:
    # Not in the snapshot, JSON acceptance is early (2020-02-05): the fallback reads filingDate 2020-02-10
    # as the last instant of that NY day, so the filing is public from 2020-02-11 and not from 2020-02-06.
    bundle, manifest = _build(
        tmp_path,
        [_row(100, "a1")],
        [("a1", "2020-02-05T15:00:00.000Z", "10-K", "2020-02-10")],
        {},
    )
    assert bundle.value_as_of(CIK, ASSETS, date(2020, 2, 10)).status is ReadStatus.ABSENT
    assert bundle.value_as_of(CIK, ASSETS, date(2020, 2, 11)).values == ("100",)
    shard = json.loads((tmp_path / "bundle" / "shards" / f"CIK{CIK}.json").read_text())
    assert shard["accessions"] == [
        {"accn": "a1", "form": "10-K", "acceptance": "2020-02-11T04:59:59.999Z", "clock": "filing_date"}
    ]
    assert manifest["clock"]["fallback_accessions"] == 1


def test_no_snapshot_row_and_no_filing_date_is_no_acceptance(tmp_path: Path) -> None:
    bundle, manifest = _build(tmp_path, [_row(100, "a1")], [("a1", "2020-02-10T21:00:00.000Z", "10-K", None)], {})
    assert bundle.value_as_of(CIK, ASSETS, date(2020, 3, 1)).status is ReadStatus.ABSENT
    assert manifest["ledger"]["no_acceptance_by_cik"] == {CIK: 1}


def test_without_a_snapshot_the_clock_is_the_json_and_says_so(tmp_path: Path) -> None:
    _, manifest = _build(tmp_path, [_row(100, "a1")], [("a1", "2020-02-10T21:00:00.000Z", "10-K", "2020-02-10")], None)
    assert manifest["clock"] == {"mode": "submissions_json"}
    shard = json.loads((tmp_path / "bundle" / "shards" / f"CIK{CIK}.json").read_text())
    assert shard["accessions"][0]["clock"] == "submissions_json"


def test_clock_snapshot_round_trips_and_refuses_non_canonical_rows() -> None:
    good = {"a1": "2020-02-12T15:00:00.000Z"}
    assert pf.read_clock_snapshot(pf.clock_snapshot_bytes(good)) == good
    for bad in (
        {"a1": "2020-02-12T10:00:00-05:00"},  # not canonical UTC
        {"a1": "2020-02-12T15:00:00Z"},  # not millisecond width
        {"a1": 5},
    ):
        with pytest.raises(pf.PitFundamentalsError):
            pf.read_clock_snapshot(json.dumps({"schema": pf.CLOCK_SCHEMA, "acceptance": bad}).encode())
    with pytest.raises(pf.PitFundamentalsError):
        pf.read_clock_snapshot(json.dumps({"schema": "other", "acceptance": good}).encode())


def test_filing_date_clock_edges() -> None:
    # Winter (EST, UTC-5) and summer (EDT, UTC-4); a malformed or non-ISO value is no clock.
    assert pf.filing_date_clock("2020-02-10") == "2020-02-11T04:59:59.999Z"
    assert pf.filing_date_clock("2020-07-10") == "2020-07-11T03:59:59.999Z"
    assert pf.filing_date_clock("") is None
    assert pf.filing_date_clock(None) is None
    assert pf.filing_date_clock("10/02/2020") is None
    assert pf.acceptance_ny_date(pf.filing_date_clock("2020-02-10") or "") == date(2020, 2, 10)


def test_shard_refuses_a_fallback_accession_that_is_not_end_of_day() -> None:
    shard = {
        "schema": pf.SHARD_SCHEMA,
        "cik": CIK,
        "events": [],
        "rejections": [],
        "accessions": [
            {"accn": "a1", "form": "10-K", "acceptance": "2020-02-10T21:00:00.000Z", "clock": "filing_date"}
        ],
    }
    with pytest.raises(pf.PitFundamentalsError):
        pf.validate_shard(shard, cik10=CIK, expected_events=0)


@pytest.mark.parametrize(
    "accession",
    [
        "not-a-dict",
        {"accn": "a1", "acceptance": "2020-02-10T21:00:00.000Z", "clock": "filing_date"},
        {"accn": "a1", "form": "10-K", "acceptance": "2020-02-10T21:00:00.000Z"},
        {"accn": "a1", "form": "10-K", "acceptance": "2020-02-10T21:00:00.000Z", "clock": ["x"]},
        {"accn": "a1", "form": "10-K", "acceptance": None, "clock": "filing_date"},
        {"accn": "a1", "form": "10-K", "acceptance": "garbage", "clock": "filing_date"},
    ],
)
def test_shard_malformed_accession_is_a_domain_error(accession: object) -> None:
    shard = {"schema": pf.SHARD_SCHEMA, "cik": CIK, "events": [], "rejections": [], "accessions": [accession]}
    with pytest.raises(pf.PitFundamentalsError):
        pf.validate_shard(shard, cik10=CIK, expected_events=0)


def test_cli_reaches_the_legacy_mode_without_the_clock_flag() -> None:
    from scripts.build_3360_pit_fundamentals import build_parser

    args = build_parser().parse_args(["--companyfacts", "c.zip", "--submissions", "s.zip", "--out", "o"])
    assert args.clock is None

"""Companies House Streaming API configuration and event handling."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from app.config import Settings
from app.services import companies_house_stream
from app.services.companies_house_stream import consume_filing_stream, parse_stream_event


def test_streaming_credential_is_separate_from_rest_credential() -> None:
    settings = Settings(
        companies_house_api_key="rest-key",
        companies_house_stream_api_key="stream-key",
    )

    assert settings.companies_house_api_key == "rest-key"
    assert settings.companies_house_stream_api_key == "stream-key"


def test_parse_stream_event_extracts_company_filing_and_timepoint() -> None:
    fixture = Path(__file__).with_name("fixtures") / "companies_house_stream_filing_event.json"
    event = parse_stream_event(json.loads(fixture.read_text()))

    assert event.company_number == "00006400"
    assert event.timepoint == "123456"
    assert event.filing["transaction_id"] == "abc123"


def test_consumer_writes_filing_before_advancing_timepoint(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture = Path(__file__).with_name("fixtures") / "companies_house_stream_filing_event.json"
    payload = json.loads(fixture.read_text())
    calls: list[str] = []

    class _Transaction:
        def __enter__(self):
            return None

        def __exit__(self, *_args):
            return False

    conn = MagicMock()
    conn.transaction.return_value = _Transaction()
    conn.execute.return_value.fetchall.return_value = [("1",)]
    client = MagicMock()
    client.iter_events.return_value = iter([payload])

    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_args: None)
    monkeypatch.setattr(companies_house_stream, "_normalise_filings", lambda *_args: [MagicMock()])
    monkeypatch.setattr(companies_house_stream, "_upsert_filing", lambda *_args: calls.append("filing") or True)
    monkeypatch.setattr(companies_house_stream, "set_watermark", lambda *_args, **_kwargs: calls.append("watermark"))

    summary = consume_filing_stream(conn, client)

    assert summary.filings_upserted == 1
    assert calls == ["filing", "watermark"]


def test_consumer_reconnects_from_the_last_acknowledged_timepoint(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture = Path(__file__).with_name("fixtures") / "companies_house_stream_filing_event.json"
    payload = json.loads(fixture.read_text())

    class _Transaction:
        def __enter__(self):
            return None

        def __exit__(self, *_args):
            return False

    conn = MagicMock()
    conn.transaction.return_value = _Transaction()
    conn.execute.return_value.fetchall.return_value = []
    client = MagicMock()
    client.iter_events.side_effect = [httpx.ReadError("disconnect"), iter([payload])]
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_args: None)
    monkeypatch.setattr(companies_house_stream, "set_watermark", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(companies_house_stream.time, "sleep", lambda *_args: None)

    summary = consume_filing_stream(conn, client)

    assert summary.events_seen == 1
    assert client.iter_events.call_args_list == [((None,), {}), ((None,), {})]

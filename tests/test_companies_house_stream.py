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
    assert [c.args[0] for c in client.iter_events.call_args_list] == [None, None]


class _Tx:
    def __enter__(self):
        return None

    def __exit__(self, *_args):
        return False


def _conn() -> MagicMock:
    conn = MagicMock()
    conn.transaction.return_value = _Tx()
    conn.execute.return_value.fetchall.return_value = []
    return conn


def _status_error(code: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", companies_house_stream.STREAM_URL)
    return httpx.HTTPStatusError("x", request=request, response=httpx.Response(code, request=request))


def _good_payload() -> dict:
    fixture = Path(__file__).with_name("fixtures") / "companies_house_stream_filing_event.json"
    return json.loads(fixture.read_text())


def test_invalid_event_is_skipped_without_advancing_the_watermark(monkeypatch: pytest.MonkeyPatch) -> None:
    marks: list[str] = []
    client = MagicMock()
    client.iter_events.return_value = iter([{"bad": 1}, _good_payload()])
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream, "set_watermark", lambda *_a, **kw: marks.append(kw["watermark"]))

    summary = consume_filing_stream(_conn(), client)

    assert summary.events_seen == 1
    assert marks == ["123456"]


def test_only_invalid_events_never_set_the_watermark(monkeypatch: pytest.MonkeyPatch) -> None:
    marks: list[str] = []
    client = MagicMock()
    client.iter_events.return_value = iter([{"bad": 1}])
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream, "set_watermark", lambda *_a, **kw: marks.append(kw["watermark"]))

    consume_filing_stream(_conn(), client)

    assert marks == []


def test_auth_failure_is_fatal_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    client = MagicMock()
    client.iter_events.side_effect = _status_error(401)
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream.time, "sleep", lambda *_a: pytest.fail("must not retry"))

    with pytest.raises(companies_house_stream.StreamFatalError):
        consume_filing_stream(_conn(), client)
    assert client.iter_events.call_count == 1


def test_stale_timepoint_416_resumes_from_live(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.watermarks import Watermark

    client = MagicMock()
    client.iter_events.side_effect = [_status_error(416), iter([])]
    stored = MagicMock(spec=Watermark)
    stored.watermark = "old"
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: stored)

    cleared: list[object] = []
    monkeypatch.setattr(companies_house_stream, "reset_stream_cursor_after_gap", lambda c, *_a: cleared.append(c))
    conn = _conn()

    consume_filing_stream(conn, client)

    assert [c.args[0] for c in client.iter_events.call_args_list] == ["old", None]
    # The dropped gap sends every company back through the REST backfill.
    assert cleared == [conn]


def test_backfill_finder_excludes_instruments_with_a_terminal_marker() -> None:
    from app.services import companies_house_seed as seed

    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [("7",)]

    assert seed.find_instruments_needing_filing_backfill(conn) == ["7"]
    sql, params = conn.execute.call_args.args
    assert "external_data_watermarks" in sql
    assert params == (seed.BACKFILL_WATERMARK_SOURCE, 200)


def test_server_error_retries_with_growing_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    client = MagicMock()
    client.iter_events.side_effect = [_status_error(503), _status_error(503), iter([])]
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream.time, "sleep", sleeps.append)

    consume_filing_stream(_conn(), client)

    assert sleeps == [1.0, 2.0]


def test_deadline_is_passed_to_the_client_so_an_idle_stream_cannot_overshoot(monkeypatch: pytest.MonkeyPatch) -> None:
    client = MagicMock()
    client.iter_events.return_value = iter([])
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)

    consume_filing_stream(_conn(), client, max_seconds=5.0)

    deadline = client.iter_events.call_args.args[1]
    assert deadline is not None and deadline - companies_house_stream.time.monotonic() <= 5.0


def test_client_stops_at_the_deadline_despite_keepalives_and_skips_bad_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    lines = ["", "not json", "[1]", json.dumps(_good_payload()), "", ""]

    class _Resp:
        def raise_for_status(self) -> None:
            pass

        def iter_lines(self):
            yield from lines

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    class _Client:
        def __init__(self, **_kw) -> None:
            pass

        def stream(self, *_a, **_kw):
            return _Resp()

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    monkeypatch.setattr(companies_house_stream.httpx, "Client", _Client)
    client = companies_house_stream.CompaniesHouseStreamClient("k")

    live = list(client.iter_events(None, companies_house_stream.time.monotonic() + 60))
    expired = list(client.iter_events(None, companies_house_stream.time.monotonic() - 1))

    assert len(live) == 1
    assert expired == []


def test_read_timeout_past_the_deadline_closes_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Resp:
        def raise_for_status(self) -> None:
            pass

        def iter_lines(self):
            raise httpx.ReadTimeout("idle")
            yield ""  # pragma: no cover

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    class _Client:
        def __init__(self, **_kw) -> None:
            pass

        def stream(self, *_a, **_kw):
            return _Resp()

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    monkeypatch.setattr(companies_house_stream.httpx, "Client", _Client)
    client = companies_house_stream.CompaniesHouseStreamClient("k")
    past = companies_house_stream.time.monotonic() - 1
    assert list(client.iter_events(None, past)) == []
    with pytest.raises(httpx.ReadTimeout):
        list(client.iter_events(None, companies_house_stream.time.monotonic() + 100))


def test_failed_cursor_reset_fails_the_run_without_resuming(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg

    from app.services.watermarks import Watermark

    client = MagicMock()
    client.iter_events.side_effect = [_status_error(416), iter([])]
    stored = MagicMock(spec=Watermark)
    stored.watermark = "old"
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: stored)

    def _boom(*_a):
        raise psycopg.OperationalError("db down")

    monkeypatch.setattr(companies_house_stream, "reset_stream_cursor_after_gap", _boom)

    with pytest.raises(psycopg.OperationalError):
        consume_filing_stream(_conn(), client)

    assert [c.args[0] for c in client.iter_events.call_args_list] == ["old"]


def test_backoff_restarts_after_a_sustained_healthy_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream, "set_watermark", lambda *_a, **_kw: None)
    monkeypatch.setattr(companies_house_stream, "_normalise_filings", lambda *_a: [])
    monkeypatch.setattr(companies_house_stream.time, "sleep", sleeps.append)
    clock = [0.0]
    monkeypatch.setattr(companies_house_stream.time, "monotonic", lambda: clock[0])

    def _healthy_then_drop():
        yield _good_payload()
        clock[0] += 120.0
        raise httpx.ReadError("dropped")

    client = MagicMock()
    client.iter_events.side_effect = [
        _status_error(503),
        _status_error(503),
        _healthy_then_drop(),
        iter([]),
    ]

    consume_filing_stream(_conn(), client)

    assert sleeps == [1.0, 2.0, 1.0]


def test_416_at_the_live_edge_is_retried_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    client = MagicMock()
    client.iter_events.side_effect = [_status_error(416), iter([])]
    monkeypatch.setattr(companies_house_stream, "get_watermark", lambda *_a: None)
    monkeypatch.setattr(companies_house_stream.time, "sleep", sleeps.append)
    monkeypatch.setattr(
        companies_house_stream,
        "reset_stream_cursor_after_gap",
        lambda *_a: pytest.fail("no stale cursor to reset"),
    )

    consume_filing_stream(_conn(), client)

    assert sleeps == [1.0]
    assert [c.args[0] for c in client.iter_events.call_args_list] == [None, None]

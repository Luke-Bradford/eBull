"""Operator-supplied external identity (#1280): SEC contact email + OpenFIGI key.

Pure-logic tests (no DB): validation, user-agent construction, and the
push of the stored values into the process-wide ``settings`` object that
every SEC call site and ``OpenFigiResolver.from_env`` already reads.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from app.config import settings
from app.services import external_identity as ei


@pytest.fixture(autouse=True)
def _restore_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", settings.sec_user_agent)
    monkeypatch.setattr(settings, "openfigi_api_key", settings.openfigi_api_key)


@pytest.mark.parametrize(
    "email",
    [
        "dev@example.com",
        "x@example.org",
        "a@EXAMPLE.net",
        "nobody@localhost",
        "a@b.invalid",
        "foo@bar.example.com",
        "",
        "   ",
        "no-at-sign",
        "a@b",
    ],
)
def test_validate_rejects_placeholder_and_malformed(email: str) -> None:
    with pytest.raises(ei.InvalidSecEmail):
        ei.validate_sec_email(email)


def test_validate_accepts_real_email_and_strips() -> None:
    assert ei.validate_sec_email("  Jane.Doe@gmail.com ") == "Jane.Doe@gmail.com"


def test_build_user_agent_wraps_email() -> None:
    assert ei.build_sec_user_agent("jane@gmail.com") == "eBull jane@gmail.com"


def test_reserved_subdomain_ua_is_not_real() -> None:
    assert ei.is_real_sec_user_agent("eBull foo@bar.example.com") is False


def test_default_placeholder_ua_is_not_real() -> None:
    assert ei.is_real_sec_user_agent("eBull dev@example.com") is False
    assert ei.is_real_sec_user_agent("eBull jane@gmail.com") is True
    assert ei.is_real_sec_user_agent("eBull") is False


def test_assert_configured_raises_structured_error_on_placeholder(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull dev@example.com")
    with pytest.raises(ei.SecUserAgentNotConfigured) as exc:
        ei.assert_sec_user_agent_configured()
    detail = exc.value.detail()
    assert detail["error"] == "sec_user_agent_not_configured"
    assert "SEC" in detail["message"]
    assert detail["action"]


def test_assert_configured_passes_with_real_ua(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull jane@gmail.com")
    ei.assert_sec_user_agent_configured()


def _conn_returning(row: tuple[object, object] | None) -> MagicMock:
    conn = MagicMock()
    conn.execute.return_value.fetchone.return_value = row
    return conn


def test_apply_overrides_db_wins_over_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    ei.apply_runtime_overrides(_conn_returning(("db@corp.io", "db-key")))
    assert settings.sec_user_agent == "eBull db@corp.io"
    assert settings.openfigi_api_key == "db-key"


def test_apply_overrides_env_fallback_when_db_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    ei.apply_runtime_overrides(_conn_returning((None, None)))
    assert settings.sec_user_agent == "eBull env@corp.io"
    assert settings.openfigi_api_key == "env-key"


def test_apply_overrides_tolerates_missing_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    ei.apply_runtime_overrides(_conn_returning(None))
    assert settings.sec_user_agent == "eBull env@corp.io"


def test_resolver_from_env_picks_up_applied_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.openfigi_resolver import OpenFigiResolver

    monkeypatch.setattr(settings, "openfigi_api_key", None)
    ei.apply_runtime_overrides(_conn_returning((None, "wizard-key")))
    resolver = OpenFigiResolver.from_env()
    try:
        assert resolver.keyed is True
    finally:
        resolver.close()


def test_resolver_unkeyed_when_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.openfigi_resolver import OpenFigiResolver

    monkeypatch.setattr(settings, "openfigi_api_key", None)
    ei.apply_runtime_overrides(_conn_returning((None, None)))
    resolver = OpenFigiResolver.from_env()
    try:
        assert resolver.keyed is False
    finally:
        resolver.close()

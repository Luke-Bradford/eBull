"""Operator-supplied external identity (#1280): SEC contact email + OpenFIGI key.

Pure-logic tests (no DB): validation, user-agent construction, and the
push of the stored values into the process-wide ``settings`` object that
every SEC call site and ``OpenFigiResolver.from_env`` already reads.
"""

from __future__ import annotations

from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from app.config import settings
from app.security.secrets_crypto import MasterKeyNotLoadedError
from app.services import external_identity as ei
from app.services.operators import OperatorLookupError


@pytest.fixture(autouse=True)
def _restore_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", settings.sec_user_agent)
    monkeypatch.setattr(settings, "openfigi_api_key", settings.openfigi_api_key)
    monkeypatch.setattr(ei, "_applied_openfigi_credential_id", None)
    monkeypatch.setattr(ei, "_last_refresh_at", None)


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
    monkeypatch.setattr(ei, "_saved_sec_email", lambda _conn: None)
    with pytest.raises(ei.SecUserAgentNotConfigured) as exc:
        ei.assert_sec_user_agent_configured(MagicMock())
    detail = exc.value.detail()
    assert detail["error"] == "sec_user_agent_not_configured"
    assert "SEC" in detail["message"]
    assert detail["action"]


def test_assert_configured_passes_with_real_env_ua(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull jane@gmail.com")
    monkeypatch.setattr(ei, "_saved_sec_email", lambda _conn: None)
    ei.assert_sec_user_agent_configured(MagicMock())


def test_saved_email_beats_placeholder_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull dev@example.com")
    monkeypatch.setattr(ei, "_saved_sec_email", lambda _conn: "jane@gmail.com")
    assert ei.sec_user_agent_configured(MagicMock()) is True


OPERATOR = uuid4()


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    *,
    email: str | None,
    rows: list[tuple[UUID, bool]],
    key: str | None = None,
) -> MagicMock:
    """A fake store: runtime_config email row + OpenFIGI credential rows."""
    conn = MagicMock()
    conn.execute.return_value.fetchone.return_value = (email,) if email else (None,)
    monkeypatch.setattr(ei, "sole_operator_id", lambda _c: OPERATOR)
    monkeypatch.setattr(ei, "_openfigi_rows", lambda _c, _op: rows)
    loader = MagicMock(return_value=key)
    monkeypatch.setattr(ei, "load_credential_for_provider_use", loader)
    conn.loader = loader
    return conn


def test_apply_overrides_db_wins_over_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    conn = _wire(monkeypatch, email="db@corp.io", rows=[(uuid4(), True)], key="db-key")
    ei.apply_runtime_overrides(conn)
    assert settings.sec_user_agent == "eBull db@corp.io"
    assert settings.openfigi_api_key == "db-key"
    assert conn.loader.call_args.kwargs["provider"] == "openfigi"


def test_apply_overrides_env_fallback_when_nothing_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ei, "_ENV_SEC_USER_AGENT", "eBull env@corp.io")
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    ei.apply_runtime_overrides(_wire(monkeypatch, email=None, rows=[]))
    assert settings.sec_user_agent == "eBull env@corp.io"
    assert settings.openfigi_api_key == "env-key"


def test_cleared_key_survives_restart_instead_of_restoring_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """A revoked row (the wizard cleared the key) wins over the env var on the next boot."""
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")  # a fresh process starts with the env value
    ei.apply_runtime_overrides(_wire(monkeypatch, email=None, rows=[(uuid4(), False)]))
    assert settings.openfigi_api_key is None


def test_apply_overrides_tolerates_missing_runtime_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ei, "_ENV_SEC_USER_AGENT", "eBull env@corp.io")
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    conn = _wire(monkeypatch, email=None, rows=[])
    conn.execute.return_value.fetchone.return_value = None
    ei.apply_runtime_overrides(conn)
    assert settings.sec_user_agent == "eBull env@corp.io"


def test_apply_skips_openfigi_when_no_operator(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    conn = _wire(monkeypatch, email=None, rows=[(uuid4(), False)])

    def _none(_c: object) -> UUID:
        raise OperatorLookupError("none")

    monkeypatch.setattr(ei, "sole_operator_id", _none)
    ei.apply_runtime_overrides(conn)
    assert settings.openfigi_api_key == "env-key"


def test_apply_leaves_value_when_master_key_not_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "openfigi_api_key", "env-key")
    conn = _wire(monkeypatch, email=None, rows=[(uuid4(), True)])
    conn.loader.side_effect = MasterKeyNotLoadedError("no key")
    ei.apply_runtime_overrides(conn)
    assert settings.openfigi_api_key == "env-key"


def test_apply_decrypts_once_per_credential(monkeypatch: pytest.MonkeyPatch) -> None:
    cid = uuid4()
    conn = _wire(monkeypatch, email=None, rows=[(cid, True)], key="k-1234")
    ei.apply_runtime_overrides(conn)
    ei.apply_runtime_overrides(conn)
    assert conn.loader.call_count == 1


def test_jobs_side_refresh_sees_value_saved_after_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    """The jobs process started with the placeholder/no key; the per-job refresh picks up the wizard save."""
    monkeypatch.setattr(settings, "sec_user_agent", "eBull dev@example.com")
    monkeypatch.setattr(settings, "openfigi_api_key", None)
    conn = _wire(monkeypatch, email="jane@gmail.com", rows=[(uuid4(), True)], key="wizard-key")
    connect = MagicMock()
    connect.return_value.__enter__.return_value = conn
    monkeypatch.setattr(ei.psycopg, "connect", connect)
    ei.refresh_from_database()
    assert settings.sec_user_agent == "eBull jane@gmail.com"
    assert settings.openfigi_api_key == "wizard-key"


def test_null_email_resets_user_agent_to_env_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ei, "_ENV_SEC_USER_AGENT", "eBull env@corp.io")
    monkeypatch.setattr(settings, "sec_user_agent", "eBull stale@corp.io")
    ei.apply_runtime_overrides(_wire(monkeypatch, email=None, rows=[]))
    assert settings.sec_user_agent == "eBull env@corp.io"


def test_refresh_skipped_within_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = MagicMock(side_effect=RuntimeError("db down"))
    monkeypatch.setattr(ei.psycopg, "connect", connect)
    ei.refresh_from_database()
    ei.refresh_from_database()
    assert connect.call_count == 1
    ei.refresh_from_database(force=True)
    assert connect.call_count == 2


def test_refresh_swallows_database_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull env@corp.io")
    monkeypatch.setattr(ei.psycopg, "connect", MagicMock(side_effect=RuntimeError("db down")))
    ei.refresh_from_database()
    assert settings.sec_user_agent == "eBull env@corp.io"


def test_set_openfigi_key_revokes_old_stores_new_and_audits_without_value(monkeypatch: pytest.MonkeyPatch) -> None:
    old = uuid4()
    conn = MagicMock()
    monkeypatch.setattr(ei, "sole_operator_id", lambda _c: OPERATOR)
    monkeypatch.setattr(ei, "_openfigi_rows", lambda _c, _op: [(old, True)])
    revoke, store, audit = MagicMock(), MagicMock(), MagicMock()
    monkeypatch.setattr(ei, "revoke_credential", revoke)
    monkeypatch.setattr(ei, "store_credential", store)
    monkeypatch.setattr(ei, "insert_runtime_config_audit_row", audit)
    assert ei.set_openfigi_key(conn, " new-secret-key ", changed_by="operator:x") is True
    assert revoke.call_args.kwargs["credential_id"] == old
    assert store.call_args.kwargs["plaintext"] == "new-secret-key"
    assert store.call_args.kwargs["provider"] == "openfigi"
    assert settings.openfigi_api_key == "new-secret-key"
    assert "new-secret-key" not in repr(audit.call_args)
    assert audit.call_args.kwargs["new_value"] == "set"


def test_set_openfigi_key_blank_revokes_and_clears(monkeypatch: pytest.MonkeyPatch) -> None:
    old = uuid4()
    monkeypatch.setattr(settings, "openfigi_api_key", "k-1234")
    monkeypatch.setattr(ei, "sole_operator_id", lambda _c: OPERATOR)
    monkeypatch.setattr(ei, "_openfigi_rows", lambda _c, _op: [(old, True)])
    revoke, store = MagicMock(), MagicMock()
    monkeypatch.setattr(ei, "revoke_credential", revoke)
    monkeypatch.setattr(ei, "store_credential", store)
    monkeypatch.setattr(ei, "insert_runtime_config_audit_row", MagicMock())
    assert ei.set_openfigi_key(MagicMock(), "  ", changed_by="operator:x") is False
    revoke.assert_called_once()
    store.assert_not_called()
    assert settings.openfigi_api_key is None


def test_resolver_from_env_picks_up_applied_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.openfigi_resolver import OpenFigiResolver

    monkeypatch.setattr(settings, "openfigi_api_key", None)
    ei.apply_runtime_overrides(_wire(monkeypatch, email=None, rows=[(uuid4(), True)], key="wizard-key"))
    resolver = OpenFigiResolver.from_env()
    try:
        assert resolver.keyed is True
    finally:
        resolver.close()


def test_resolver_unkeyed_when_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.openfigi_resolver import OpenFigiResolver

    monkeypatch.setattr(settings, "openfigi_api_key", None)
    ei.apply_runtime_overrides(_wire(monkeypatch, email=None, rows=[]))
    resolver = OpenFigiResolver.from_env()
    try:
        assert resolver.keyed is False
    finally:
        resolver.close()

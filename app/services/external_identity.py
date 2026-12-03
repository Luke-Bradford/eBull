"""Operator-supplied external identity: SEC contact email + OpenFIGI key (#1280).

SEC's fair-use policy (https://www.sec.gov/os/accessing-edgar-data) requires
a real contact email in every request's User-Agent; ``Settings`` ships the
placeholder ``"eBull dev@example.com"``. The setup wizard stores the real
email (and an optional OpenFIGI key) on the ``runtime_config`` singleton.

Rather than touch the ~100 call sites that read ``settings.sec_user_agent``
and the OpenFIGI resolver's ``settings.openfigi_api_key``, the stored values
are pushed into the process-wide ``settings`` object by
:func:`apply_runtime_overrides`. DB wins; the env value stays as the
headless fallback when the DB column is NULL. The push runs at API/jobs
startup, on every save, and at bootstrap-orchestrator start (the jobs
process can predate the wizard save).

The OpenFIGI key is a secret: it is stored through the encrypted
``broker_credentials`` store (provider ``openfigi``), the audit table records
``set`` / ``cleared`` only, and no reader returns the value. A cleared key
leaves a revoked row, so a clear survives a restart (the env fallback applies
only when the operator never stored a key).

The jobs process re-reads both values at the start of every tracked job run
(:func:`refresh_from_database`), so a wizard save reaches it without a restart.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any
from uuid import UUID

import psycopg

from app.config import settings
from app.security.secrets_crypto import CredentialCryptoConfigError, CredentialDecryptError
from app.services.broker_credentials import (
    load_credential_for_provider_use,
    revoke_credential,
    store_credential,
)
from app.services.operators import OperatorLookupError, sole_operator_id
from app.services.runtime_config import _utcnow, insert_runtime_config_audit_row

logger = logging.getLogger(__name__)

# The SEC user agent this process started with (env / Settings default). A NULL
# stored email resets ``settings.sec_user_agent`` to it, so the env fallback is
# what applies when no email is saved.
_ENV_SEC_USER_AGENT: str = settings.sec_user_agent

# Minimum gap between per-job refreshes (a wizard save is rare; a connection
# per job would not be).
REFRESH_MIN_INTERVAL_S = 60.0
_last_refresh_at: float | None = None

OPENFIGI_PROVIDER = "openfigi"
OPENFIGI_LABEL = "openfigi_key"
OPENFIGI_ENVIRONMENT = "real"
_OPENFIGI_CALLER = "external_identity.apply"

# Credential id whose plaintext is currently in ``settings.openfigi_api_key``;
# lets the per-job refresh skip a decrypt (and its access-log row) when the
# stored key has not changed.
_applied_openfigi_credential_id: UUID | None = None

SEC_USER_AGENT_PREFIX = "eBull"

# Domains reserved for documentation / local use (RFC 2606 / 6761): a contact
# address on one of these can never reach a person, so SEC cannot use it.
_PLACEHOLDER_DOMAINS: frozenset[str] = frozenset({"example.com", "example.org", "example.net", "localhost"})
_PLACEHOLDER_TLDS: frozenset[str] = frozenset({"invalid", "test", "example", "localhost"})

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-']+@([A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)+)")
_EMAIL_FULL_RE = re.compile(r"[A-Za-z0-9._%+\-']+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)+")


class InvalidSecEmail(ValueError):
    """The supplied SEC contact email is malformed or a placeholder."""


class SecUserAgentNotConfigured(RuntimeError):
    """The resolved SEC user agent is still the placeholder."""

    def detail(self) -> dict[str, str]:
        return {
            "error": "sec_user_agent_not_configured",
            "message": (
                "SEC EDGAR requires a real contact email in every request's User-Agent "
                "(https://www.sec.gov/os/accessing-edgar-data); the placeholder address is not accepted."
            ),
            "action": (
                "Enter your contact email in the setup wizard (/setup/data-sources), "
                "or set SEC_USER_AGENT='eBull you@yourdomain.com' in .env and restart."
            ),
        }


def _is_placeholder_domain(domain: str) -> bool:
    d = domain.lower()
    return (
        d in _PLACEHOLDER_DOMAINS
        or d.rsplit(".", 1)[-1] in _PLACEHOLDER_TLDS
        or any(d.endswith("." + reserved) for reserved in _PLACEHOLDER_DOMAINS)
    )


def validate_sec_email(raw: str) -> str:
    email = (raw or "").strip()
    if not _EMAIL_FULL_RE.fullmatch(email):
        raise InvalidSecEmail("Enter a valid email address.")
    if _is_placeholder_domain(email.rsplit("@", 1)[1]):
        raise InvalidSecEmail("Enter a real contact email; example/placeholder domains are not accepted by SEC.")
    return email


def build_sec_user_agent(email: str) -> str:
    return f"{SEC_USER_AGENT_PREFIX} {email}"


def is_real_sec_user_agent(user_agent: str) -> bool:
    m = _EMAIL_RE.search(user_agent or "")
    return m is not None and not _is_placeholder_domain(m.group(1))


def assert_sec_user_agent_configured(conn: psycopg.Connection[Any]) -> None:
    """Raise :class:`SecUserAgentNotConfigured` unless the saved (DB) or env SEC user agent is real."""
    if not sec_user_agent_configured(conn):
        raise SecUserAgentNotConfigured()


def _openfigi_rows(conn: psycopg.Connection[Any], operator_id: UUID) -> list[tuple[UUID, bool]]:
    """(id, is_active) for this operator's OpenFIGI rows, newest first."""
    rows = conn.execute(
        """
        SELECT id, revoked_at IS NULL
          FROM broker_credentials
         WHERE operator_id = %(op)s AND provider = %(prov)s
           AND label = %(label)s AND environment = %(env)s
         ORDER BY created_at DESC
        """,
        {"op": operator_id, "prov": OPENFIGI_PROVIDER, "label": OPENFIGI_LABEL, "env": OPENFIGI_ENVIRONMENT},
    ).fetchall()
    return [(r[0], bool(r[1])) for r in rows]


def _apply_openfigi_key(conn: psycopg.Connection[Any]) -> None:
    """Push the stored OpenFIGI key into ``settings``.

    Active row -> decrypted key. Only revoked rows (the operator cleared it)
    -> ``None``, NOT the env value. No row ever -> the env value stays.
    """
    global _applied_openfigi_credential_id
    try:
        operator_id = sole_operator_id(conn)
    except OperatorLookupError:
        return  # no operator yet (fresh install): nothing stored
    rows = _openfigi_rows(conn, operator_id)
    if not rows:
        return
    active = next((cid for cid, is_active in rows if is_active), None)
    if active is None:
        settings.openfigi_api_key = None
        _applied_openfigi_credential_id = None
        return
    if active == _applied_openfigi_credential_id and settings.openfigi_api_key:
        return
    try:
        key = load_credential_for_provider_use(
            conn,
            operator_id=operator_id,
            provider=OPENFIGI_PROVIDER,
            label=OPENFIGI_LABEL,
            environment=OPENFIGI_ENVIRONMENT,
            caller=_OPENFIGI_CALLER,
        )
    except CredentialCryptoConfigError, CredentialDecryptError:
        # Master key not loaded yet (startup ordering) or key mismatch: leave
        # the current value; the next refresh retries.
        logger.warning("external_identity: stored OpenFIGI key could not be decrypted; leaving settings unchanged")
        return
    settings.openfigi_api_key = key
    _applied_openfigi_credential_id = active


def apply_runtime_overrides(conn: psycopg.Connection[Any]) -> None:
    """Push stored email / key into ``settings``; unset values leave the env value in place."""
    email = _saved_sec_email(conn)
    settings.sec_user_agent = build_sec_user_agent(email) if email else _ENV_SEC_USER_AGENT
    _apply_openfigi_key(conn)


def refresh_from_database(*, force: bool = False) -> None:
    """Best-effort :func:`apply_runtime_overrides` on a fresh connection.

    Called at the start of each tracked job so the long-running jobs process
    sees a wizard save without a restart; skipped when the last refresh was
    under ``REFRESH_MIN_INTERVAL_S`` ago (``force`` bypasses). Never raises: a
    DB blip must not fail the job; the previous values stay in place.
    """
    global _last_refresh_at
    now = time.monotonic()
    if not force and _last_refresh_at is not None and now - _last_refresh_at < REFRESH_MIN_INTERVAL_S:
        return
    _last_refresh_at = now
    try:
        with psycopg.connect(settings.database_url, autocommit=True) as conn:
            apply_runtime_overrides(conn)
    except Exception:
        logger.warning("external_identity: refresh from database failed; keeping current values", exc_info=True)


def _saved_sec_email(conn: psycopg.Connection[Any]) -> str | None:
    row = conn.execute("SELECT sec_user_agent_email FROM runtime_config").fetchone()
    return str(row[0]) if row is not None and row[0] else None


def sec_user_agent_configured(conn: psycopg.Connection[Any]) -> bool:
    """True when the SAVED SEC email (DB) is real, else when the env value is.

    Reads the database, not this process's ``settings``, so a save made through
    another process is seen.
    """
    email = _saved_sec_email(conn)
    if email:
        return is_real_sec_user_agent(build_sec_user_agent(email))
    return is_real_sec_user_agent(settings.sec_user_agent)


def set_sec_email(conn: psycopg.Connection[Any], email: str, *, changed_by: str) -> str:
    """Validate + store the SEC email, audit it, apply it. Returns the stored email."""
    clean = validate_sec_email(email)
    with conn.transaction():
        old = conn.execute("SELECT sec_user_agent_email FROM runtime_config FOR UPDATE").fetchone()
        conn.execute(
            "UPDATE runtime_config SET sec_user_agent_email = %(v)s, updated_at = %(at)s, updated_by = %(by)s",
            {"v": clean, "at": _utcnow(), "by": changed_by},
        )
        insert_runtime_config_audit_row(
            conn,
            changed_at=_utcnow(),
            changed_by=changed_by,
            reason="setup wizard: SEC contact email",
            field="sec_user_agent_email",
            old_value=old[0] if old else None,
            new_value=clean,
        )
    settings.sec_user_agent = build_sec_user_agent(clean)
    return clean


def set_openfigi_key(conn: psycopg.Connection[Any], key: str | None, *, changed_by: str) -> bool:
    """Store (or clear, when blank) the OpenFIGI key in the encrypted credential store.

    Returns whether a key is now stored. Raises the broker-credentials
    validation error for a too-short key and the crypto-config error when the
    master key is not loaded; the audit row never carries the value.
    """
    global _applied_openfigi_credential_id
    clean = (key or "").strip() or None
    operator_id = sole_operator_id(conn)
    with conn.transaction():
        # Serialise concurrent saves on the runtime_config singleton so two
        # saves cannot both see "no active row" and leave two active rows.
        conn.execute("SELECT 1 FROM runtime_config FOR UPDATE")
        rows = _openfigi_rows(conn, operator_id)
        had_active = False
        for credential_id, is_active in rows:
            if is_active:
                had_active = True
                revoke_credential(conn, credential_id=credential_id, operator_id=operator_id)
        if clean:
            store_credential(
                conn,
                operator_id=operator_id,
                provider=OPENFIGI_PROVIDER,
                label=OPENFIGI_LABEL,
                environment=OPENFIGI_ENVIRONMENT,
                plaintext=clean,
            )
        insert_runtime_config_audit_row(
            conn,
            changed_at=_utcnow(),
            changed_by=changed_by,
            reason="setup wizard: OpenFIGI key",
            field="openfigi_api_key",
            old_value="set" if had_active else None,
            new_value="set" if clean else "cleared",
        )
    settings.openfigi_api_key = clean
    _applied_openfigi_credential_id = None
    return clean is not None

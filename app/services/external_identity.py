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

The OpenFIGI key is a secret: the audit table records ``set`` / ``cleared``
only, and no reader returns the value.
"""

from __future__ import annotations

import re
from typing import Any

import psycopg

from app.config import settings
from app.services.runtime_config import _utcnow, insert_runtime_config_audit_row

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


def assert_sec_user_agent_configured() -> None:
    """Raise :class:`SecUserAgentNotConfigured` unless ``settings.sec_user_agent`` is real."""
    if not is_real_sec_user_agent(settings.sec_user_agent):
        raise SecUserAgentNotConfigured()


def apply_runtime_overrides(conn: psycopg.Connection[Any]) -> None:
    """Push stored email / key into ``settings``; NULL columns leave the env value in place."""
    row = conn.execute("SELECT sec_user_agent_email, openfigi_api_key FROM runtime_config").fetchone()
    if row is None:
        return
    email, key = row
    if email:
        settings.sec_user_agent = build_sec_user_agent(str(email))
    if key:
        settings.openfigi_api_key = str(key)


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
    """Store (or clear, when blank) the OpenFIGI key. Returns whether a key is now stored."""
    clean = (key or "").strip() or None
    with conn.transaction():
        old = conn.execute("SELECT openfigi_api_key FROM runtime_config FOR UPDATE").fetchone()
        conn.execute(
            "UPDATE runtime_config SET openfigi_api_key = %(v)s, updated_at = %(at)s, updated_by = %(by)s",
            {"v": clean, "at": _utcnow(), "by": changed_by},
        )
        insert_runtime_config_audit_row(
            conn,
            changed_at=_utcnow(),
            changed_by=changed_by,
            reason="setup wizard: OpenFIGI key",
            field="openfigi_api_key",
            old_value="set" if old and old[0] else None,
            new_value="set" if clean else "cleared",
        )
    settings.openfigi_api_key = clean
    return clean is not None

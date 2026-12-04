"""PUT /system/setup/* — SEC contact email + OpenFIGI key (#1280), plus the
bootstrap-run refusal while the SEC user agent is still the placeholder."""

from __future__ import annotations

from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.main import app
from app.services import external_identity


@pytest.fixture(autouse=True)
def _wiring(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    from app.db import get_conn

    conn = MagicMock()
    app.dependency_overrides[get_conn] = lambda: conn
    monkeypatch.setattr(external_identity, "_saved_sec_email", lambda _conn: None)
    monkeypatch.setattr(settings, "sec_user_agent", settings.sec_user_agent)
    monkeypatch.setattr(settings, "openfigi_api_key", settings.openfigi_api_key)
    yield
    app.dependency_overrides.pop(get_conn, None)


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def test_bootstrap_run_refused_with_structured_error_on_placeholder(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull dev@example.com")
    with patch("app.api.bootstrap.start_run") as start_mock:
        resp = client.post("/system/bootstrap/run")
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["error"] == "sec_user_agent_not_configured"
    assert detail["action"]
    start_mock.assert_not_called()


def test_bootstrap_run_accepted_when_email_saved_by_another_process(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gate reads the saved DB value, not this process's stale settings."""
    monkeypatch.setattr(settings, "sec_user_agent", "eBull dev@example.com")
    monkeypatch.setattr(external_identity, "_saved_sec_email", lambda _conn: "jane@gmail.com")
    with (
        patch("app.api.bootstrap.start_run", return_value=1),
        patch("app.api.bootstrap.publish_manual_job_request_with_conn", return_value=2),
    ):
        resp = client.post("/system/bootstrap/run")
    assert resp.status_code == 202


def test_bootstrap_run_accepted_with_real_user_agent(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sec_user_agent", "eBull jane@gmail.com")
    with (
        patch("app.api.bootstrap.start_run", return_value=1),
        patch("app.api.bootstrap.publish_manual_job_request_with_conn", return_value=2),
    ):
        resp = client.post("/system/bootstrap/run")
    assert resp.status_code == 202


def test_put_sec_email_stores_and_applies(client: TestClient) -> None:
    with patch("app.api.setup_external_identity.set_sec_email", return_value="jane@gmail.com") as m:
        resp = client.put("/system/setup/sec-user-agent", json={"email": "jane@gmail.com"})
    assert resp.status_code == 200
    assert resp.json() == {"sec_user_agent_configured": True}
    assert m.call_args.args[1] == "jane@gmail.com"


@pytest.mark.parametrize("email", ["dev@example.com", "nope", ""])
def test_put_sec_email_rejects_placeholder_and_malformed(client: TestClient, email: str) -> None:
    resp = client.put("/system/setup/sec-user-agent", json={"email": email})
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "invalid_sec_email"


def test_put_openfigi_key_never_echoes_secret(client: TestClient) -> None:
    with patch("app.api.setup_external_identity.set_openfigi_key", return_value=True) as m:
        resp = client.put("/system/setup/openfigi-key", json={"api_key": "super-secret-key"})
    assert resp.status_code == 200
    assert resp.json() == {"openfigi_key_present": True}
    assert "super-secret-key" not in resp.text
    assert m.call_args.args[1] == "super-secret-key"


def test_put_openfigi_key_blank_clears(client: TestClient) -> None:
    with patch("app.api.setup_external_identity.set_openfigi_key", return_value=False):
        resp = client.put("/system/setup/openfigi-key", json={"api_key": ""})
    assert resp.status_code == 200
    assert resp.json() == {"openfigi_key_present": False}


def test_put_openfigi_key_too_short_is_422(client: TestClient) -> None:
    from app.services.broker_credentials import CredentialValidationError

    with patch(
        "app.api.setup_external_identity.set_openfigi_key",
        side_effect=CredentialValidationError("secret must be at least 4 characters"),
    ):
        resp = client.put("/system/setup/openfigi-key", json={"api_key": "ab"})
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "invalid_openfigi_key"


def test_put_openfigi_key_503_when_master_key_not_loaded(client: TestClient) -> None:
    from app.security.secrets_crypto import MasterKeyNotLoadedError

    with patch("app.api.setup_external_identity.set_openfigi_key", side_effect=MasterKeyNotLoadedError("no key")):
        resp = client.put("/system/setup/openfigi-key", json={"api_key": "super-secret-key"})
    assert resp.status_code == 503
    assert "super-secret-key" not in resp.text


def test_put_openfigi_key_without_operator_is_409_not_500(client: TestClient) -> None:
    from app.services.operators import NoOperatorError

    with patch("app.api.setup_external_identity.set_openfigi_key", side_effect=NoOperatorError("no operator")):
        resp = client.put("/system/setup/openfigi-key", json={"api_key": "super-secret-key"})
    assert resp.status_code == 409
    assert resp.json()["detail"]["error"] == "operator_not_resolved"

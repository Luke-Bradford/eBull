"""Setup-wizard writes for the SEC contact email and OpenFIGI key (#1280).

  PUT /system/setup/sec-user-agent  -- {"email"}   mandatory wizard step
  PUT /system/setup/openfigi-key    -- {"api_key"} optional step; blank clears

The SEC email lands on the ``runtime_config`` singleton; the OpenFIGI key goes
through the encrypted credential store. Both are pushed into the
process-wide ``settings`` (``app.services.external_identity``). The OpenFIGI
key is never returned or audited in the clear.
"""

from __future__ import annotations

from typing import Any

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel

from app.api.auth import require_session_or_service_token
from app.db import get_conn
from app.security.secrets_crypto import CredentialCryptoConfigError
from app.services.broker_credentials import CredentialValidationError
from app.services.external_identity import (
    InvalidSecEmail,
    set_openfigi_key,
    set_sec_email,
)
from app.services.operators import OperatorLookupError

router = APIRouter(
    prefix="/system/setup",
    tags=["system", "setup"],
    dependencies=[Depends(require_session_or_service_token)],
)


class SecUserAgentRequest(BaseModel):
    email: str


class SecUserAgentResponse(BaseModel):
    sec_user_agent_configured: bool


class OpenFigiKeyRequest(BaseModel):
    api_key: str = ""


class OpenFigiKeyResponse(BaseModel):
    openfigi_key_present: bool


def _changed_by(request: Request) -> str:
    op = getattr(request.state, "operator_id", None)
    return f"operator:{op}" if op else "operator:anonymous"


# Reader: frontend/src/pages/DataSourcesSetupPage.tsx#DataSourcesSetupPage (wizard step b)
@router.put("/sec-user-agent", response_model=SecUserAgentResponse)
def put_sec_user_agent(
    body: SecUserAgentRequest,
    request: Request,
    conn: psycopg.Connection[Any] = Depends(get_conn),
) -> SecUserAgentResponse:
    try:
        set_sec_email(conn, body.email, changed_by=_changed_by(request))
    except InvalidSecEmail as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error": "invalid_sec_email", "message": str(exc)},
        ) from exc
    return SecUserAgentResponse(sec_user_agent_configured=True)


# Reader: frontend/src/pages/DataSourcesSetupPage.tsx#DataSourcesSetupPage (wizard step c)
@router.put("/openfigi-key", response_model=OpenFigiKeyResponse)
def put_openfigi_key(
    body: OpenFigiKeyRequest,
    request: Request,
    conn: psycopg.Connection[Any] = Depends(get_conn),
) -> OpenFigiKeyResponse:
    try:
        present = set_openfigi_key(conn, body.api_key, changed_by=_changed_by(request))
    except CredentialValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error": "invalid_openfigi_key", "message": str(exc)},
        ) from exc
    except OperatorLookupError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "operator_not_resolved", "message": str(exc)},
        ) from exc
    except CredentialCryptoConfigError as exc:
        # The key is stored encrypted; without the master key nothing is written.
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="master key not loaded") from exc
    return OpenFigiKeyResponse(openfigi_key_present=present)

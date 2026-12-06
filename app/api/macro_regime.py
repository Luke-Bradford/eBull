"""Read-only current macro-regime endpoint."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

import psycopg
from fastapi import APIRouter, Depends
from pydantic import BaseModel

from app.api.auth import require_session_or_service_token
from app.db import get_conn
from app.services.macro_regime import read_current_macro_regime

router = APIRouter(
    prefix="/macro-regime", tags=["macro-regime"], dependencies=[Depends(require_session_or_service_token)]
)


class MacroRegimeAvailableResponse(BaseModel):
    """An auditable regime derived from one complete FRED snapshot set."""

    available: Literal[True] = True
    as_of_date: date
    regime: str
    rule_set_version: str
    source_snapshot_ids: dict[str, int]
    created_at: datetime


class MacroRegimeUnavailableResponse(BaseModel):
    """No complete set of macro evidence has been classified yet."""

    available: Literal[False] = False


MacroRegimeResponse = MacroRegimeAvailableResponse | MacroRegimeUnavailableResponse


@router.get("", response_model=MacroRegimeResponse)
def get_current_macro_regime(conn: psycopg.Connection[object] = Depends(get_conn)) -> MacroRegimeResponse:
    """Return the latest auditable macro regime or its explicit unavailable state."""
    row = read_current_macro_regime(conn)
    if row is None:
        return MacroRegimeUnavailableResponse()
    return MacroRegimeAvailableResponse.model_validate({"available": True, **dict(row)})

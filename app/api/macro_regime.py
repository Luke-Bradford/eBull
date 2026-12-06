"""Read-only current macro-regime endpoint."""

from __future__ import annotations

import psycopg
from fastapi import APIRouter, Depends

from app.api.auth import require_session_or_service_token
from app.db import get_conn
from app.services.macro_regime import read_current_macro_regime

router = APIRouter(
    prefix="/macro-regime", tags=["macro-regime"], dependencies=[Depends(require_session_or_service_token)]
)


@router.get("")
def get_current_macro_regime(conn: psycopg.Connection[object] = Depends(get_conn)) -> dict[str, object] | None:
    """Return the latest auditable macro regime, or null when evidence is incomplete."""
    row = read_current_macro_regime(conn)
    return dict(row) if row is not None else None

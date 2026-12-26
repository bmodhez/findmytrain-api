"""Serverless-safe cell-tower crowdsourcing, lookup, and station resolution endpoints."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query

from models.cell_tower import CellTowerLocation, CellTowerReport
from services import celltower_store
from services.sync_broker import sync_broker

router = APIRouter(prefix="/api/celltower", tags=["Cell Tower"])


@router.post("/upload")
async def upload_cell_towers(reports: List[CellTowerReport]) -> Dict[str, Any]:
    """Store crowdsourced cell-tower observations (Supabase REST / Postgres / RAM)."""
    if not reports:
        return {"status": "ok", "inserted": 0, "storage": celltower_store.backend_mode()}

    payload = [r.model_dump() for r in reports]
    inserted, storage = await celltower_store.upload_reports(payload)
    if inserted > 0:
        sync_broker.bump("celltower")
    return {"status": "ok", "inserted": inserted, "storage": storage}


@router.get("/lookup", response_model=CellTowerLocation)
async def lookup_cell_tower(
    mcc: int = Query(...),
    mnc: int = Query(...),
    lac: int = Query(...),
    cell_id: int = Query(...),
    radio_type: Optional[str] = Query(
        None,
        description="Optional radio type from modem: LTE, GSM, WCDMA, NR",
    ),
) -> Dict[str, Any]:
    """Resolve averaged lat/lon and nearest railway station for a known cell tower."""
    loc = await celltower_store.lookup_tower(
        mcc,
        mnc,
        lac,
        cell_id,
        radio_type=radio_type,
    )
    if loc is None:
        raise HTTPException(status_code=404, detail="Cell tower not found")
    return loc


@router.get("/stats")
async def cell_tower_stats() -> Dict[str, Any]:
    """Report active storage backend, Supabase table status, and counts."""
    return await celltower_store.get_diagnostics()

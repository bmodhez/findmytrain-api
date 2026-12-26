"""Community platform verification & correction endpoints."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field, field_validator

from services import platform_store

router = APIRouter(prefix="/api/platforms", tags=["Platforms"])


class PlatformContributionRequest(BaseModel):
    trainNo: str = Field(..., min_length=1, max_length=16)
    stationCode: str = Field(..., min_length=1, max_length=16)
    userId: Optional[str] = Field(None, min_length=1, max_length=64)
    deviceId: Optional[str] = Field(None, min_length=1, max_length=64)
    direction: Optional[str] = Field(None, max_length=32)
    vote: str = Field(..., description="'confirm' or 'correct'")
    suggestedPlatform: str = Field(..., min_length=1, max_length=2)
    basePlatform: Optional[str] = Field(None, max_length=8)
    previousPlatform: Optional[str] = Field(None, max_length=8)
    exitSide: Optional[str] = Field(None, max_length=16)

    @field_validator("suggestedPlatform")
    @classmethod
    def _validate_suggested_platform(cls, value: str) -> str:
        return platform_store.validate_platform_value(value)


class PlatformNotificationAckRequest(BaseModel):
    userId: Optional[str] = Field(None, min_length=1, max_length=64)
    deviceId: Optional[str] = Field(None, min_length=1, max_length=64)
    notificationIds: List[int] = Field(..., min_length=1, max_length=50)


@router.post("/contribute")
async def contribute_platform(
    body: PlatformContributionRequest,
    response: Response,
) -> Dict[str, Any]:
    """Submit a platform confirmation or correction with anti-spam & majority consensus."""
    response.headers["Cache-Control"] = "no-store"
    try:
        return await platform_store.submit_contribution(
            train_no=body.trainNo,
            station_code=body.stationCode,
            user_id=body.userId,
            device_id=body.deviceId,
            direction=body.direction,
            vote=body.vote,
            suggested_platform=body.suggestedPlatform,
            base_platform=body.basePlatform,
            previous_platform=body.previousPlatform,
            exit_side=body.exitSide,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/notifications/ack")
async def acknowledge_platform_notifications(
    body: PlatformNotificationAckRequest,
    response: Response,
) -> Dict[str, Any]:
    """Mark APPROVED/REJECTED platform status notifications as acknowledged."""
    response.headers["Cache-Control"] = "no-store"
    uid = (body.userId or body.deviceId or "").strip()
    if not uid:
        raise HTTPException(status_code=400, detail="userId or deviceId is required")
    return await platform_store.acknowledge_notifications(
        user_id=uid,
        notification_ids=body.notificationIds,
    )


@router.get("/exits/map")
async def get_verified_exit_map(
    response: Response,
    direction: Optional[str] = Query(None, max_length=32),
) -> Dict[str, Any]:
    """Fetch global verified `(STATION_CODE|PF) -> left|right` map across stations."""
    response.headers["Cache-Control"] = "public, max-age=60, s-maxage=120"
    entries = await platform_store.get_station_exit_map(direction=direction)
    return {"count": len(entries), "entries": entries}


@router.get("/history/{train_no}/{station_code}")
async def get_platform_correction_history(
    train_no: str,
    station_code: str,
    response: Response,
    direction: Optional[str] = Query(None, max_length=32),
) -> Dict[str, Any]:
    """Fetch complete correction history ledger for a train & station."""
    response.headers["Cache-Control"] = "no-store"
    items = await platform_store.get_correction_history(
        train_no,
        station_code,
        direction=direction,
    )
    return {
        "trainNo": train_no.strip().upper(),
        "stationCode": station_code.strip().upper(),
        "count": len(items),
        "history": items,
    }


@router.get("/{train_no}")
async def get_verified_platforms(
    train_no: str,
    response: Response,
    userId: Optional[str] = Query(None, max_length=64),
    deviceId: Optional[str] = Query(None, max_length=64),
    direction: Optional[str] = Query(None, max_length=32),
) -> Dict[str, Any]:
    """Fetch verified community platforms plus caller's own pending & notifications."""
    response.headers["Cache-Control"] = "no-store"
    uid = (userId or deviceId or "").strip() or None
    return await platform_store.get_train_platforms(
        train_no,
        user_id=uid,
        direction=direction,
    )

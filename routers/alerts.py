"""Dynamic Railway News & Service Alerts API router."""

from __future__ import annotations

from typing import Any, Dict, Optional

from fastapi import APIRouter, Query, Response

from services.alerts_store import get_cancelled_trains_feed, get_railway_alerts

router = APIRouter(prefix="/api", tags=["alerts"])


@router.get("/alerts")
async def list_alerts(
    response: Response,
    include_outdated: bool = Query(default=False),
    limit: int = Query(default=25, ge=1, le=50),
    force_refresh: bool = Query(default=False),
) -> Dict[str, Any]:
    """Return active railway blocks, diversions, and service announcements."""
    response.headers["Cache-Control"] = "public, max-age=300, s-maxage=300, stale-while-revalidate=600"
    response.headers["CDN-Cache-Control"] = "public, s-maxage=300, stale-while-revalidate=600"
    return await get_railway_alerts(
        include_outdated=include_outdated,
        limit=limit,
        force_refresh=force_refresh,
    )


@router.get("/alerts/cancelled-trains")
async def list_cancelled_trains(
    response: Response,
    trains: Optional[str] = Query(
        default=None,
        description="Optional comma-separated watched train numbers",
    ),
    limit: int = Query(default=20, ge=1, le=50),
) -> Dict[str, Any]:
    """Return today's cancelled and partially cancelled train alerts for OS notifications."""
    response.headers["Cache-Control"] = "public, max-age=180, s-maxage=180, stale-while-revalidate=300"
    response.headers["CDN-Cache-Control"] = "public, s-maxage=180, stale-while-revalidate=300"
    return await get_cancelled_trains_feed(trains_csv=trains, limit=limit)

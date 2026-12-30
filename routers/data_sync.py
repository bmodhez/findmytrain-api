"""Real-time data synchronization: ETag delta sync, SSE stream, and schedule updates."""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from services.live_cache import live_cache
from services.store import store
from services.sync_broker import sync_broker

router = APIRouter(prefix="/api/data", tags=["Data Sync"])

DATA_DOWNLOAD_URL = os.getenv(
    "DATA_DOWNLOAD_URL",
    "https://github.com/findmytrain/data/releases/latest/download/data_bundle.zip",
)


class ScheduleStopPatch(BaseModel):
    code: str = Field(..., min_length=1, max_length=12)
    arrival: Optional[str] = None
    departure: Optional[str] = None


class ScheduleUpdateRequest(BaseModel):
    trainNo: str = Field(..., min_length=1, max_length=16)
    trainName: Optional[str] = Field(None, max_length=120)
    stops: List[ScheduleStopPatch] = Field(..., min_length=2)
    version: Optional[str] = Field(None, max_length=32)


@router.get("/sync", response_model=None)
async def check_data_sync(
    response: Response,
    version: str = Query("1.0.0", description="Current client bundled/synced data version"),
    last_seq: int = Query(0, ge=0, description="Last seen monotonic sync sequence"),
    if_none_match: Optional[str] = Header(default=None, alias="If-None-Match"),
) -> Any:
    """Check delta/version changes across schedules, alerts, platforms & stations."""
    sync_broker.check_disk_changes()
    if sync_broker.check_daily_rollover():
        live_cache.clear()
        try:
            from routers.stations import _BOARD_CACHE

            _BOARD_CACHE.clear()
        except Exception:
            pass
    current_etag = sync_broker.etag()
    snap = sync_broker.snapshot(client_version=version)

    sync_cache_headers = {
        "ETag": current_etag,
        "Cache-Control": "public, max-age=30, s-maxage=45, stale-while-revalidate=60",
        "CDN-Cache-Control": "public, s-maxage=45, stale-while-revalidate=60",
        "Vary": "If-None-Match",
    }

    if (
        if_none_match
        and if_none_match.strip() == current_etag
        and last_seq >= snap["seq"]
        and not snap["update"]
    ):
        return Response(
            status_code=304,
            headers=sync_cache_headers,
        )

    for k, v in sync_cache_headers.items():
        response.headers[k] = v
    snap["url"] = DATA_DOWNLOAD_URL if snap["update"] else ""
    return snap


@router.get("/stream")
async def stream_sync_events(
    request: Request,
    last_seq: int = Query(0, ge=0, description="Last processed sync sequence"),
    version: str = Query("1.0.0", description="Client synced schedule version"),
    max_seconds: float = Query(20.0, ge=0.2, le=55.0),
    last_event_id: Optional[str] = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """Server-Sent Events stream pushing backend revisions to active clients."""
    try:
        parsed_header_seq = int(last_event_id) if last_event_id else 0
    except ValueError:
        parsed_header_seq = 0
    client_seq = max(last_seq, parsed_header_seq)

    async def _event_generator() -> AsyncIterator[str]:
        sync_broker.check_disk_changes()
        initial_snap = sync_broker.snapshot(client_version=version)
        cur_seq = initial_snap["seq"]
        yield f"event: sync_snapshot\nid: {cur_seq}\ndata: {json.dumps(initial_snap)}\n\n"

        deadline = time.monotonic() + max_seconds
        sent_seq = max(cur_seq, client_seq)
        while time.monotonic() < deadline:
            if await request.is_disconnected():
                break
            remaining = max(0.05, deadline - time.monotonic())
            wait_window = min(10.0, remaining)
            changed = await sync_broker.wait_for_update(sent_seq, timeout=wait_window)
            if changed:
                next_snap = sync_broker.snapshot(client_version=version)
                sent_seq = next_snap["seq"]
                yield f"event: sync_update\nid: {sent_seq}\ndata: {json.dumps(next_snap)}\n\n"
            else:
                yield f": ping {int(time.time())}\n\n"
                await asyncio.sleep(0)

    return StreamingResponse(
        _event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/changed-schedules")
async def get_changed_schedules(response: Response) -> Dict[str, Any]:
    """Return compact updated timetable payloads for recently changed trains."""
    store.ensure_loaded()
    response.headers["Cache-Control"] = "no-cache"
    schedules: Dict[str, Any] = {}
    for tn in sync_broker.changed_trains:
        sched = store.build_static_status(tn)
        if sched is not None:
            schedules[tn] = sched
    return {
        "seq": sync_broker.seq,
        "schedules_version": sync_broker.schedules_version,
        "trains": schedules,
    }


def _set_ota_cache_headers(response: Response, versioned: bool = False) -> None:
    if versioned:
        response.headers["Cache-Control"] = (
            "public, max-age=3600, s-maxage=21600, stale-while-revalidate=3600"
        )
        response.headers["CDN-Cache-Control"] = (
            "public, s-maxage=21600, stale-while-revalidate=3600"
        )
    else:
        response.headers["Cache-Control"] = (
            "public, max-age=600, s-maxage=3600, stale-while-revalidate=7200"
        )
        response.headers["CDN-Cache-Control"] = (
            "public, s-maxage=3600, stale-while-revalidate=7200"
        )


def _read_data_json(filename: str) -> Any:
    from pathlib import Path
    import json

    target = Path(__file__).resolve().parent.parent / "data" / filename
    if not target.is_file():
        return None
    with target.open("r", encoding="utf-8") as fh:
        return json.load(fh)


@router.get("/local-timetable")
async def get_local_timetable(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest suburban/local timetable JSON list for OTA SQLite sync."""
    sync_broker.check_disk_changes()
    parsed = _read_data_json("local_timetable.json")
    trains = parsed if isinstance(parsed, list) else []
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.local_timetable_hash,
        "count": len(trains),
        "trains": trains,
    }


@router.get("/local-fares")
async def get_local_fares(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest Mumbai Suburban fare & pass chart JSON for OTA sync."""
    sync_broker.check_disk_changes()
    parsed = _read_data_json("local_fares.json")
    fares_data = parsed if isinstance(parsed, dict) else {}
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.local_fares_hash,
        "data": fares_data,
    }


@router.get("/metro-fares")
async def get_metro_fares(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest all-India Metro fare rules JSON for OTA sync."""
    sync_broker.check_disk_changes()
    parsed = _read_data_json("metro_fares.json")
    fares_data = parsed if isinstance(parsed, dict) else {}
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.metro_fares_hash,
        "data": fares_data,
    }


@router.get("/metro-networks")
async def get_metro_networks(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest all-city Metro stations & graph edges bundle for OTA SQLite sync."""
    from pathlib import Path
    import json

    sync_broker.check_disk_changes()
    data_dir = Path(__file__).resolve().parent.parent / "data"
    cities: List[Dict[str, Any]] = []
    for p in sorted(data_dir.glob("metro_*.json")):
        if p.name == "metro_fares.json":
            continue
        with p.open("r", encoding="utf-8") as fh:
            parsed = json.load(fh)
            if isinstance(parsed, dict):
                cities.append(parsed)
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.metro_networks_hash,
        "count": len(cities),
        "cities": cities,
    }


@router.get("/bus-bundle")
async def get_bus_bundle(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest Mumbai BEST/Metro feeder bus stops & routes JSON for OTA sync."""
    sync_broker.check_disk_changes()
    parsed_stops = _read_data_json("bus_stops.json")
    parsed_routes = _read_data_json("bus_routes.json")
    stops = parsed_stops if isinstance(parsed_stops, dict) else {}
    routes = parsed_routes if isinstance(parsed_routes, list) else []
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.bus_bundle_hash,
        "stops_count": len(stops),
        "routes_count": len(routes),
        "stops": stops,
        "routes": routes,
    }


@router.get("/stations-bundle")
async def get_stations_bundle(
    response: Response,
    v: Optional[str] = Query(None, description="Optional expected hash for CDN cache-busting"),
) -> Dict[str, Any]:
    """Return latest all-India railway station master list & curated popular trains."""
    sync_broker.check_disk_changes()
    parsed_stations = _read_data_json("station_codes.json")
    parsed_popular = _read_data_json("popular_trains.json")
    stations = parsed_stations if isinstance(parsed_stations, list) else []
    popular = parsed_popular if isinstance(parsed_popular, list) else []
    _set_ota_cache_headers(response, versioned=bool(v and v.strip()))
    return {
        "hash": sync_broker.stations_bundle_hash,
        "stations_count": len(stations),
        "popular_count": len(popular),
        "stations": stations,
        "popular_trains": popular,
    }


@router.post("/schedule-update")
async def publish_schedule_update(
    body: ScheduleUpdateRequest,
    response: Response,
) -> Dict[str, Any]:
    """Apply an updated timetable in backend RAM and broadcast a live sync event."""
    clean_no = body.trainNo.strip().upper()
    if not clean_no:
        raise HTTPException(status_code=400, detail="trainNo is required")
    rows = [
        [s.code.strip().upper(), s.arrival, s.departure, 1]
        for s in body.stops
        if s.code.strip()
    ]
    if len(rows) < 2:
        raise HTTPException(status_code=400, detail="At least 2 stops are required")

    store.apply_schedule_update(
        clean_no,
        rows,
        train_name=body.trainName,
    )
    live_cache.clear()
    new_seq = sync_broker.bump(
        "schedules",
        train_no=clean_no,
        schedule_version=body.version,
    )
    response.headers["Cache-Control"] = "no-store"
    return {
        "status": "ok",
        "trainNo": clean_no,
        "seq": new_seq,
        "schedules_version": sync_broker.schedules_version,
    }


@router.api_route("/daily-refresh", methods=["GET", "POST"])
async def run_daily_midnight_refresh(response: Response) -> Dict[str, Any]:
    """Automatic 12:00 AM IST rollover: flush stale caches & pre-warm daily alerts."""
    from services.alerts_store import (
        _CANCELLED_FEED_CACHE,
        get_cancelled_trains_feed,
        get_railway_alerts,
    )

    store.ensure_loaded()
    live_cache.clear()
    _CANCELLED_FEED_CACHE.clear()
    try:
        from routers.express import _COACH_CACHE
        from routers.stations import _BOARD_CACHE

        _COACH_CACHE.clear()
        _BOARD_CACHE.clear()
    except Exception:
        pass

    sync_broker.check_disk_changes()
    if not sync_broker.check_daily_rollover():
        sync_broker.bump("alerts")

    alerts_count = 0
    cancelled_count = 0
    try:
        alerts_res = await asyncio.wait_for(
            get_railway_alerts(force_refresh=True, limit=25),
            timeout=5.0,
        )
        alerts_count = len(alerts_res.get("alerts") or [])
    except Exception:
        pass

    try:
        cancel_res = await asyncio.wait_for(
            get_cancelled_trains_feed(limit=30),
            timeout=5.0,
        )
        cancelled_count = len(cancel_res.get("events") or [])
    except Exception:
        pass

    response.headers["Cache-Control"] = "no-store"
    return {
        "status": "ok",
        "active_date": sync_broker.active_date,
        "seq": sync_broker.seq,
        "schedules_version": sync_broker.schedules_version,
        "alerts_count": alerts_count,
        "cancelled_count": cancelled_count,
    }

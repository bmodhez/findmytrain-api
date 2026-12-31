"""Serverless-ready FastAPI application entry point for Find My Train."""

from __future__ import annotations

import asyncio
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict

from fastapi import FastAPI, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

try:
    from fastapi.responses import ORJSONResponse as DefaultResponseClass
except ImportError:
    from fastapi.responses import JSONResponse as DefaultResponseClass  # type: ignore

from routers import admin, alerts, bus, celltower, data_sync, debug, express, feedback, legal, platforms, pnr, stations
from services.http_pool import close_http_client
from services.store import store

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# Eagerly index JSON datasets at module import so serverless cold invocations stay fast.
store.ensure_loaded()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Ensure RAM indexes are warm on startup and isolate DNS default executor."""
    loop = asyncio.get_running_loop()
    loop.set_default_executor(
        ThreadPoolExecutor(max_workers=64, thread_name_prefix="fmt_dns")
    )
    store.ensure_loaded()
    yield
    await close_http_client()


app = FastAPI(
    title="Find My Train API",
    description="High-throughput serverless backend for Indian Railways live status & <5ms search.",
    version="2.0.0",
    default_response_class=DefaultResponseClass,
    lifespan=lifespan,
)

# Gzip compression + permissive CORS for mobile & Cloudflare edge
app.add_middleware(GZipMiddleware, minimum_size=500)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Routers
app.include_router(alerts.router)
app.include_router(bus.router)
app.include_router(express.router)
app.include_router(stations.router)
app.include_router(data_sync.router)
app.include_router(celltower.router)
app.include_router(platforms.router)
app.include_router(pnr.router)
app.include_router(feedback.router)
app.include_router(admin.router)
app.include_router(legal.router)
app.include_router(debug.router)


@app.get("/", response_model=None)
async def root(accept: str = Header(default="")) -> Any:
    """Serve landing site HTML to browsers and service metadata JSON to API callers."""
    if "text/html" in (accept or "").lower():
        return await legal.site_home()
    return JSONResponse(
        {
            "service": "find-my-train-api",
            "version": "2.0.0",
            "trains_indexed": len(store.trains_by_no),
            "stations_indexed": len(store.stations_by_code),
        }
    )


_PRIVACY_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Find My Train – Privacy Policy &amp; Attributions</title>
  <style>
    :root { color-scheme: light dark; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      max-width: 780px;
      margin: 0 auto;
      padding: 24px 18px 48px;
      line-height: 1.6;
      color: #202124;
      background: #f8f9fa;
    }
    @media (prefers-color-scheme: dark) {
      body { color: #e8eaed; background: #12161c; }
      .card { background: #1c222b !important; border-color: #2d3748 !important; }
      h1, h2 { color: #64b5f6 !important; }
    }
    h1 { color: #155799; font-size: 1.65rem; margin-bottom: 4px; }
    h2 { color: #155799; font-size: 1.12rem; margin-top: 22px; }
    .card {
      background: #ffffff;
      border: 1px solid #dadce0;
      border-radius: 10px;
      padding: 18px 20px;
      margin-top: 14px;
    }
    .muted { color: #5f6368; font-size: 0.92rem; }
    ul { padding-left: 20px; }
    li { margin: 6px 0; }
  </style>
</head>
<body>
  <h1>Find My Train – Privacy Policy &amp; Attribution</h1>
  <p class="muted">Effective Date: December 2026 &bull; Package: com.findmytrain.find_my_train</p>

  <div class="card">
    <h2>Non-Affiliation Disclaimer</h2>
    <p>
      <strong>Find My Train</strong> is an independent railway schedule and utility application.
      It is <strong>not affiliated with, endorsed by, or officially connected to Indian Railways, IRCTC, or CRIS</strong>.
      Timetables, platform assignments, and live running indicators are provided for informational convenience;
      always verify official announcements at the station.
    </p>
  </div>

  <div class="card">
    <h2>Permissions &amp; Data Usage</h2>
    <ul>
      <li>
        <strong>Location (<code>ACCESS_FINE_LOCATION</code> &amp; <code>ACCESS_COARSE_LOCATION</code>):</strong>
        Used only when you enable <em>Inside this train?</em> GPS tracking, speedometer mode, nearby station lookup,
        or location-based destination alarms. Coordinates are processed to match your train corridor and trigger arrival alerts.
      </li>
      <li>
        <strong>Telephony / Network Cell Info (<code>READ_PHONE_STATE</code>):</strong>
        Used optionally for anonymous cell-tower mapping (MCC, MNC, LAC, Cell ID) along railway corridors to improve
        offline positioning when GPS signals are weak. No phone numbers, call logs, contacts, or personal identities are collected.
      </li>
      <li>
        <strong>Notifications (<code>POST_NOTIFICATIONS</code>):</strong>
        Used to display active station destination alarm status notifications, arrival alerts, and offline timetable update notices.
      </li>
      <li>
        <strong>Advertising ID (Google AdMob):</strong>
        Banner advertisements on the Home screens (Express, Locals, and Metro) are served using the Google Mobile Ads SDK,
        which may use the device Advertising ID in accordance with Google Play policies and user ad preferences.
      </li>
    </ul>
  </div>

  <div class="card">
    <h2>Offline Storage &amp; User Contributions</h2>
    <p>
      Train timetables, metro graphs, recent searches, and station alarms are stored locally on your device.
      Community platform reports and feedback submissions store only the submitted station/platform update,
      optional contact text if voluntarily provided, and an anonymous device identifier to prevent duplicate voting.
    </p>
  </div>

  <div class="card">
    <h2>Open Data Attributions</h2>
    <ul>
      <li><strong>OpenStreetMap:</strong> Map tiles and geographic station/corridor references (&copy; OpenStreetMap contributors, ODbL).</li>
      <li><strong>OpenCelliD:</strong> Cell tower geolocation reference data licensed under <strong>CC BY-SA 4.0</strong>.</li>
      <li><strong>BeaconDB:</strong> Wireless/cell beacon positioning dataset attribution.</li>
    </ul>
  </div>
</body>
</html>
"""


@app.get("/privacy", response_class=HTMLResponse)
async def privacy_policy() -> HTMLResponse:
    """Serve the public Play Store Privacy Policy & Attribution page."""
    return HTMLResponse(content=_PRIVACY_HTML, status_code=200)


_DEFAULT_APP_ADS_TXT_PATH = os.path.join(os.path.dirname(__file__), "app-ads.txt")
_DEFAULT_APP_ADS_TXT = "google.com, pub-4273069133834149, DIRECT, f08c47fec0942fa0"


@app.get("/app-ads.txt", response_class=PlainTextResponse)
async def app_ads_txt() -> PlainTextResponse:
    """Serve AdMob app-ads.txt from ADMOB_APP_ADS_TXT env var or backend/app-ads.txt."""
    configured = os.environ.get("ADMOB_APP_ADS_TXT", "").strip()
    if configured:
        body = configured + "\n"
    elif os.path.isfile(_DEFAULT_APP_ADS_TXT_PATH):
        with open(_DEFAULT_APP_ADS_TXT_PATH, "r", encoding="utf-8") as fh:
            file_text = fh.read().strip()
        body = (file_text or _DEFAULT_APP_ADS_TXT) + "\n"
    else:
        body = _DEFAULT_APP_ADS_TXT + "\n"
    return PlainTextResponse(content=body, status_code=200)


@app.get("/health")
async def health_check() -> Dict[str, Any]:
    """Health check endpoint with RAM index counts."""
    store.ensure_loaded()
    return {
        "status": "ok",
        "service": "find-my-train-api",
        "loaded": store.loaded,
        "trains": len(store.trains_by_no),
        "stations": len(store.stations_by_code),
        "schedules": len(store.schedules),
    }


# ---------------------------------------------------------------------------
# Line-wise Train Community Chat (MongoDB + 7-day retention + 15-spam auto-delete)
# ---------------------------------------------------------------------------
from typing import Optional  # noqa: E402
from pydantic import BaseModel  # noqa: E402
from chat_store import VALID_LINES as _CHAT_VALID_LINES, chat_store  # noqa: E402


class _ChatCreateBody(BaseModel):
    sender_id: str
    sender_name: str
    message_text: str
    sent_from_station: Optional[str] = None
    train_number: Optional[str] = None
    train_type: Optional[str] = None
    journey_time: Optional[str] = None
    from_station: Optional[str] = None
    to_station: Optional[str] = None
    reply_to_message_id: Optional[str] = None


class _ChatUserBody(BaseModel):
    user_id: str
    reason: Optional[str] = "spam"


_ChatCreateBody.model_rebuild()
_ChatUserBody.model_rebuild()


@app.get("/api/chat/{line_id}/messages")
async def get_line_chat_messages(
    line_id: str,
    before: Optional[str] = None,
    limit: int = 30,
    viewer_id: str = "",
    train_number: Optional[str] = None,
) -> Dict[str, Any]:
    if line_id not in _CHAT_VALID_LINES:
        raise HTTPException(status_code=404, detail="Unknown train line")
    messages = chat_store.list_messages(
        line_id,
        before=before,
        limit=limit,
        viewer_id=viewer_id,
        train_number=train_number,
    )
    return {"line_id": line_id, "messages": messages}


@app.post("/api/chat/{line_id}/messages")
async def post_line_chat_message(
    line_id: str,
    body: _ChatCreateBody,
) -> Dict[str, Any]:
    if line_id not in _CHAT_VALID_LINES:
        raise HTTPException(status_code=404, detail="Unknown train line")
    try:
        msg = chat_store.create_message(
            line_id=line_id,
            sender_id=body.sender_id,
            sender_name=body.sender_name,
            message_text=body.message_text,
            sent_from_station=body.sent_from_station,
            train_number=body.train_number,
            train_type=body.train_type,
            journey_time=body.journey_time,
            from_station=body.from_station,
            to_station=body.to_station,
            reply_to_message_id=body.reply_to_message_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}") from exc
    return {"message": msg}


@app.post("/api/chat/{line_id}/messages/{message_id}/like")
async def like_line_chat_message(
    line_id: str,
    message_id: str,
    body: _ChatUserBody,
) -> Dict[str, Any]:
    if line_id not in _CHAT_VALID_LINES:
        raise HTTPException(status_code=404, detail="Unknown train line")
    updated = chat_store.toggle_like(line_id, message_id, body.user_id)
    if updated is None:
        raise HTTPException(status_code=404, detail="Message not found")
    return {"message": updated}


@app.post("/api/chat/{line_id}/messages/{message_id}/spam")
async def report_line_chat_spam(
    line_id: str,
    message_id: str,
    body: _ChatUserBody,
) -> Dict[str, Any]:
    if line_id not in _CHAT_VALID_LINES:
        raise HTTPException(status_code=404, detail="Unknown train line")
    res = chat_store.report_spam(
        line_id, message_id, body.user_id, body.reason or "spam"
    )
    if not res.get("found"):
        raise HTTPException(status_code=404, detail="Message not found")
    return res


@app.delete("/api/chat/{line_id}/messages/{message_id}")
async def delete_line_chat_message(
    line_id: str,
    message_id: str,
    sender_id: str,
) -> Dict[str, Any]:
    if line_id not in _CHAT_VALID_LINES:
        raise HTTPException(status_code=404, detail="Unknown train line")
    res = chat_store.delete_own_message(line_id, message_id, sender_id)
    if not res.get("found"):
        raise HTTPException(status_code=404, detail="Message not found")
    if res.get("forbidden"):
        raise HTTPException(status_code=403, detail="Can only delete your own message")
    return res


# ---------------------------------------------------------------------------
# Crowd-Sourced Live Tracking (Bus & Metro, MongoDB + 10-min TTL)
# ---------------------------------------------------------------------------
from crowd_live_store import (  # noqa: E402
    VALID_CROWD_MODES as _CROWD_VALID_MODES,
    crowd_live_store,
)


class _CrowdLiveReportBody(BaseModel):
    user_id: str
    stop_name: str
    stop_index: int = 0
    next_stop_name: Optional[str] = None
    distance_meters: Optional[int] = None
    lat: Optional[float] = None
    lng: Optional[float] = None
    trip_id: Optional[str] = None
    speed_kmph: Optional[float] = None


_CrowdLiveReportBody.model_rebuild()


@app.post("/api/live/crowd/{mode}/{route_id:path}")
async def report_crowd_live_position(
    mode: str,
    route_id: str,
    body: _CrowdLiveReportBody,
) -> Dict[str, Any]:
    if mode not in _CROWD_VALID_MODES:
        raise HTTPException(status_code=404, detail="Unsupported crowd live mode")
    try:
        return crowd_live_store.report_position(
            mode=mode,
            route_id=route_id,
            user_id=body.user_id,
            stop_name=body.stop_name,
            stop_index=body.stop_index,
            next_stop_name=body.next_stop_name,
            distance_meters=body.distance_meters,
            lat=body.lat,
            lng=body.lng,
            trip_id=body.trip_id,
            speed_kmph=body.speed_kmph,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}") from exc


@app.get("/api/live/crowd/{mode}/{route_id:path}")
async def get_crowd_live_position(
    mode: str,
    route_id: str,
) -> Dict[str, Any]:
    if mode not in _CROWD_VALID_MODES:
        raise HTTPException(status_code=404, detail="Unsupported crowd live mode")
    return crowd_live_store.get_live(mode=mode, route_id=route_id)

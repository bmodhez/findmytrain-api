"""Express train live status, sub-5ms search, and between-station endpoints."""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from cachetools import TTLCache
from fastapi import APIRouter, Body, HTTPException, Query, Response

from scrapers.sources import (
    apply_unavailable_schedule_status,
    fetch_live_raced,
    fetch_railradar_between_stations,
    fetch_railradar_coach_composition,
    fetch_railradar_search_trains,
    resolve_journey_date,
)
from services import celltower_store
from services.crowd_train_bridge import build_crowd_live_train_status
from services.executors import run_in_mongo_executor
from services.live_cache import (
    LIVE_CACHE_HEADERS,
    LOCAL_LIVE_CACHE_HEADERS,
    STATIC_CACHE_HEADERS,
    _extract_progress_rank,
    is_completed_journey,
    live_cache,
)
from services.popularity_store import (
    get_live_running_trains,
    get_popular_trains,
    record_search_event,
)
from services.store import store

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/express", tags=["Express Trains"])
_IST = timezone(timedelta(hours=5, minutes=30))
_CONTINUING_MEMU_PAIRS: Dict[str, str] = {"61001": "61003"}
_COACH_CACHE: TTLCache[str, Dict[str, Any]] = TTLCache(maxsize=2048, ttl=86400)
_COACH_INFLIGHT: Dict[str, asyncio.Future[Optional[Dict[str, Any]]]] = {}


async def _maybe_chain_continuing_memu(
    clean_no: str,
    primary_live: Dict[str, Any],
    journey_dt: datetime,
) -> Dict[str, Any]:
    """Chain split MEMU numbers (e.g. 61001 Boisar-Vasai -> 61003 Vasai-Diva) seamlessly."""
    cont_no = _CONTINUING_MEMU_PAIRS.get(clean_no)
    if not cont_no or not primary_live.get("journeyCompleted"):
        return primary_live
    try:
        cont_live = await asyncio.wait_for(
            fetch_live_raced(cont_no, journey_dt),
            timeout=3.5,
        )
    except Exception:
        cont_live = None
    if not isinstance(cont_live, dict) or not cont_live.get("liveAvailable"):
        return primary_live

    base = store.build_static_status(clean_no)
    base_stops = [dict(s) for s in ((base or {}).get("stops") or []) if isinstance(s, dict)]
    first_by_code = {
        str(s.get("s") or "").strip().upper(): s
        for s in (primary_live.get("stops") or [])
        if isinstance(s, dict) and s.get("s")
    }
    cont_by_code = {
        str(s.get("s") or "").strip().upper(): s
        for s in (cont_live.get("stops") or [])
        if isinstance(s, dict) and s.get("s")
    }

    merged_stops: List[Dict[str, Any]] = []
    for st in base_stops:
        code = str(st.get("s") or "").strip().upper()
        if code in cont_by_code:
            src = cont_by_code[code]
            st["aa"] = src.get("aa") or first_by_code.get(code, {}).get("aa")
            st["ad"] = src.get("ad")
            st["p"] = "departed" if not cont_live.get("journeyCompleted") and code == "BSR" and str(src.get("p") or "") != "upcoming" else src.get("p", st.get("p"))
            if src.get("pf"):
                st["pf"] = src["pf"]
        elif code in first_by_code:
            src = first_by_code[code]
            st["aa"] = src.get("aa")
            st["ad"] = src.get("ad")
            st["p"] = "departed"
            if src.get("pf"):
                st["pf"] = src["pf"]
        merged_stops.append(st)

    merged = dict(cont_live)
    merged["tn"] = clean_no
    if base and base.get("nm"):
        merged["nm"] = base["nm"]
    if merged_stops:
        merged["stops"] = merged_stops
    return merged


def _apply_headers(response: Response, headers: Dict[str, str]) -> None:
    for k, v in headers.items():
        response.headers[k] = v


def _is_official_live_stale(
    live: Optional[Dict[str, Any]],
    max_age_seconds: int = 300,
) -> bool:
    """Return True if an official live payload is lagging > max_age_seconds."""
    if not isinstance(live, dict) or not live.get("liveAvailable"):
        return False
    reason = str(live.get("liveStatusReason") or "").strip().lower()
    if live.get("journeyCompleted") or reason in (
        "cancelled",
        "not_running_on_date",
        "destination_reached",
    ):
        return False
    stale_mins = live.get("_stale_minutes")
    if isinstance(stale_mins, (int, float)) and stale_mins * 60.0 > max_age_seconds:
        return True
    upd_sec = live.get("updatedSecondsAgo")
    if isinstance(upd_sec, (int, float)) and upd_sec > max_age_seconds:
        return True
    lu = str(live.get("lu") or "").strip()
    if not lu:
        return False
    lu_low = lu.lower()
    m_ago = re.search(r"(\d+)\s*(hr|hrs|hour|hours|min|mins|minute|minutes)\b", lu_low)
    if m_ago:
        val = int(m_ago.group(1))
        unit = m_ago.group(2)
        age_sec = val * 3600 if unit.startswith("h") else val * 60
        return age_sec > max_age_seconds
    lu_dt = celltower_store._parse_iso_ts(lu)
    if lu_dt is not None:
        return (datetime.now(timezone.utc) - lu_dt).total_seconds() > max_age_seconds
    return False


async def _try_crowd_relay_fallback(
    clean_no: str,
    date_key: str,
) -> Optional[Dict[str, Any]]:
    """Fetch a fresh passenger ping from Supabase/RAM and build TrainStatus payload."""
    try:
        ping = await asyncio.wait_for(
            celltower_store.get_fresh_train_ping(clean_no, max_age_seconds=300),
            timeout=1.2,
        )
    except Exception:
        ping = None
    if not isinstance(ping, dict):
        return None
    return celltower_store.build_crowd_relay_train_status(clean_no, date_key, ping)


def _is_crowd_relay_ahead_of_official(
    official: Optional[Dict[str, Any]],
    relay: Optional[Dict[str, Any]],
    *,
    max_ping_age_seconds: int = 120,
) -> bool:
    """Return True when a fresh passenger ping shows the train ahead of official NTES/RailRadar."""
    if not isinstance(official, dict) or not official.get("liveAvailable"):
        return False
    if not isinstance(relay, dict) or not relay.get("liveAvailable"):
        return False
    if relay.get("source") != "crowd_relay":
        return False
    if official.get("journeyCompleted") or str(official.get("liveStatusReason") or "").strip().lower() in (
        "cancelled",
        "not_running_on_date",
        "destination_reached",
    ):
        return False
    upd_sec = relay.get("updatedSecondsAgo")
    if not isinstance(upd_sec, (int, float)) or upd_sec > max_ping_age_seconds:
        return False

    stops = official.get("stops")
    if not isinstance(stops, list) or len(stops) < 2:
        return False
    off_rank = _extract_progress_rank(official, ref_stops=stops)
    if off_rank is None:
        return False
    off_idx, off_phase, _ = off_rank

    relay_cs = str(relay.get("cs") or "").strip().upper()
    relay_idx = -1
    if relay_cs:
        for i, st in enumerate(stops):
            if isinstance(st, dict) and str(st.get("s") or "").strip().upper() == relay_cs:
                relay_idx = i
                break
    if relay_idx < 0:
        return False

    relay_phase = 1 if relay.get("isAtStation") else 2
    if relay_idx > off_idx:
        return True
    if relay_idx == off_idx and relay_phase > off_phase:
        return True
    return False


def _merge_ahead_crowd_relay(
    official: Dict[str, Any],
    relay: Dict[str, Any],
) -> Dict[str, Any]:
    """Promote fresh passenger telemetry while retaining official times/platforms up to that stop."""
    merged = dict(official)
    stops = [dict(s) for s in (official.get("stops") or []) if isinstance(s, dict)]
    relay_cs = str(relay.get("cs") or "").strip().upper()
    relay_idx = -1
    for i, st in enumerate(stops):
        if str(st.get("s") or "").strip().upper() == relay_cs:
            relay_idx = i
            break

    is_at = bool(relay.get("isAtStation", False))
    if relay_idx >= 0:
        for i, st in enumerate(stops):
            if i < relay_idx:
                if st.get("p") != "cancelled":
                    st["p"] = "departed"
            elif i == relay_idx:
                st["p"] = "arrived" if is_at else "departed"
            else:
                if st.get("p") in ("arrived", "departed", "passing"):
                    st["p"] = "upcoming"
                    st["aa"] = None
                    st["ad"] = None

    ago = int(relay.get("updatedSecondsAgo") or 0)
    next_code = relay.get("nextStationCode")
    dist_km = relay.get("distanceToNextKm")
    next_name = None
    if next_code:
        for st in stops:
            if str(st.get("s") or "").strip().upper() == str(next_code).strip().upper():
                next_name = str(st.get("n") or next_code).strip()
                break
    cur_name = str(relay.get("currentStationName") or "").strip()

    if not is_at and next_name and isinstance(dist_km, (int, float)) and dist_km >= 0.4:
        dist_label = (
            f"{round(float(dist_km), 1)} km"
            if float(dist_km) < 2.0
            else f"{int(round(float(dist_km)))} km"
        )
        pos_msg = f"{dist_label} to {next_name} • Verified by passenger inside ({ago}s ago)"
    elif not is_at and cur_name:
        pos_msg = f"Departed {cur_name} • Verified by passenger inside ({ago}s ago)"
    else:
        pos_msg = f"Verified by passenger inside • {ago}s ago"

    merged.update(
        {
            "cs": relay.get("cs") or official.get("cs"),
            "currentStationName": relay.get("currentStationName")
            or official.get("currentStationName"),
            "lu": relay.get("lu") or official.get("lu"),
            "lat": relay.get("lat") or official.get("lat"),
            "lng": relay.get("lng") or official.get("lng"),
            "liveAvailable": True,
            "liveStatusReason": None,
            "source": "crowd_relay",
            "isCrowdVerified": True,
            "updatedSecondsAgo": ago,
            "nextStationCode": next_code,
            "distanceToNextKm": dist_km,
            "isAtStation": is_at,
            "statusMessage": pos_msg,
            "stops": stops if stops else relay.get("stops"),
        }
    )
    if relay.get("speedKmph") is not None:
        merged["speedKmph"] = relay["speedKmph"]
    return merged


@router.get("/live/{train_no}")
async def get_live_status(
    train_no: str,
    response: Response,
    date: Optional[str] = Query(
        None,
        description="Journey start date: Today, Yesterday, Tomorrow, or YYYY-MM-DD",
    ),
    refresh: bool = Query(False, description="Bypass in-memory cache"),
    track_search: bool = Query(
        True,
        description="Record lookup into rolling popularity analytics",
    ),
) -> Dict[str, Any]:
    """Return live running status with 4-layer caching, singleflight lock, and static fallback."""
    store.ensure_loaded()
    clean_no = train_no.strip().upper()
    if not clean_no:
        raise HTTPException(status_code=400, detail="Train number is required")

    if track_search and not refresh:
        record_search_event(clean_no)

    journey_dt = resolve_journey_date(date)
    date_key = journey_dt.strftime("%Y-%m-%d")
    is_implicit_today = (
        date is None
        or not str(date).strip()
        or str(date).strip().lower() == "today"
    )
    cache_key = (clean_no, date_key)
    is_local_train = clean_no in store.local_trains_by_no or bool(
        re.match(r"^[69]\d{4}$", clean_no)
    )

    async def _fetch_live_or_fallback() -> Optional[Dict[str, Any]]:
        loop = asyncio.get_running_loop()
        budget_deadline = loop.time() + 7.5

        def _rem(cap: float) -> float:
            return max(0.0, min(cap, budget_deadline - loop.time()))

        runs_local_today, _, _ = store.check_local_running_day(
            clean_no, journey_dt.weekday()
        )
        if not runs_local_today:
            not_running = store.build_local_not_running_status(clean_no, journey_dt)
            if isinstance(not_running, dict):
                return not_running

        runs_today, _, _ = store.check_running_day(clean_no, journey_dt.weekday())
        crowd_task = (
            asyncio.create_task(_try_crowd_relay_fallback(clean_no, date_key))
            if is_local_train
            else None
        )
        try:
            live = await fetch_live_raced(clean_no, journey_dt)
        except Exception:
            if crowd_task is not None and not crowd_task.done():
                crowd_task.cancel()
            raise

        relay_prefetch: Optional[Dict[str, Any]] = None
        if crowd_task is not None:
            try:
                relay_prefetch = await asyncio.wait_for(crowd_task, timeout=0.4)
            except Exception:
                relay_prefetch = None

        if live is not None and live.get("liveAvailable"):
            if is_local_train and _rem(2.5) >= 0.4:
                live = await _maybe_chain_continuing_memu(clean_no, live, journey_dt)
            if _is_crowd_relay_ahead_of_official(live, relay_prefetch):
                return _merge_ahead_crowd_relay(live, relay_prefetch)  # type: ignore[arg-type]
            if _is_official_live_stale(live, max_age_seconds=180):
                relay = relay_prefetch
                if relay is None and _rem(0.8) >= 0.25:
                    relay = await _try_crowd_relay_fallback(clean_no, date_key)
                if isinstance(relay, dict) and relay.get("liveAvailable"):
                    return relay
            return live

        alt_no = store.resolve_live_parent_train_no(clean_no)
        if alt_no == clean_no:
            alt_no = next((k for k, v in (
                ("19016", "19216"),
                ("19015", "19215"),
                ("19217", "19017"),
                ("19218", "19018"),
            ) if v == clean_no), clean_no)
        if alt_no != clean_no and _rem(2.8) >= 0.5:
            try:
                alt_live = await asyncio.wait_for(
                    fetch_live_raced(alt_no, journey_dt),
                    timeout=_rem(2.8),
                )
            except Exception:
                alt_live = None
            if alt_live is not None and alt_live.get("liveAvailable"):
                alt_live["tn"] = clean_no
                if _is_crowd_relay_ahead_of_official(alt_live, relay_prefetch):
                    return _merge_ahead_crowd_relay(alt_live, relay_prefetch)  # type: ignore[arg-type]
                if _is_official_live_stale(alt_live, max_age_seconds=180):
                    relay = relay_prefetch
                    if relay is None and _rem(0.8) >= 0.25:
                        relay = await _try_crowd_relay_fallback(clean_no, date_key)
                    if isinstance(relay, dict) and relay.get("liveAvailable"):
                        return relay
                return alt_live
            if live is None and alt_live is not None:
                alt_live["tn"] = clean_no
                return alt_live

        static_payload = store.build_static_status(clean_no)
        live_reason = str((live or {}).get("liveStatusReason") or "").strip().lower()
        if (
            not is_local_train
            and is_implicit_today
            and live_reason not in (
                "cancelled",
                "discontinued_special_train",
                "invalid_train_number",
            )
            and _rem(3.5) >= 0.6
        ):
            yest_dt = journey_dt - timedelta(days=1)
            yest_runs, _, _ = store.check_running_day(clean_no, yest_dt.weekday())
            if yest_runs:
                try:
                    yest_live = await asyncio.wait_for(
                        fetch_live_raced(clean_no, yest_dt),
                        timeout=_rem(3.5),
                    )
                except Exception:
                    yest_live = None
                if (
                    isinstance(yest_live, dict)
                    and yest_live.get("liveAvailable")
                    and not yest_live.get("journeyCompleted")
                ):
                    yest_live.setdefault("journeyDate", yest_dt.strftime("%Y-%m-%d"))
                    return yest_live
        if not runs_today and live_reason not in (
            "cancelled",
            "discontinued_special_train",
        ):
            not_running = store.build_not_running_status(clean_no, journey_dt)
            if isinstance(not_running, dict):
                return not_running
        if live_reason not in ("cancelled", "not_running_on_date"):
            relay = relay_prefetch
            if relay is None and _rem(0.8) >= 0.25:
                relay = await _try_crowd_relay_fallback(clean_no, date_key)
            if isinstance(relay, dict) and relay.get("liveAvailable"):
                return relay
            if _rem(0.6) >= 0.25:
                try:
                    crowd_fb = await asyncio.wait_for(
                        run_in_mongo_executor(build_crowd_live_train_status, clean_no, date_key),
                        timeout=_rem(0.6),
                    )
                except Exception:
                    crowd_fb = None
                if isinstance(crowd_fb, dict) and crowd_fb.get("liveAvailable"):
                    return crowd_fb
        if live is not None:
            if static_payload is not None and live.get("liveStatusReason"):
                # Preserve exact full schedule while surfacing diagnosed unavailability reason
                if len(live.get("stops") or []) < len(static_payload.get("stops") or []):
                    static_payload["journeyDate"] = live.get("journeyDate") or date_key
                    static_payload["liveStatusReason"] = live.get("liveStatusReason")
                    if live.get("statusMessage"):
                        static_payload["statusMessage"] = live["statusMessage"]
                    return static_payload
            return live
        logger.warning(
            "All live sources unavailable for train=%s date=%s; serving static schedule",
            clean_no,
            date_key,
        )
        if static_payload is not None:
            static_payload["journeyDate"] = date_key
            if not static_payload.get("statusMessage"):
                static_payload["statusMessage"] = (
                    "Upstream live railway feeds unavailable • Showing scheduled route"
                )
        return static_payload

    data, cache_hit = await live_cache.get_or_fetch(
        cache_key,
        _fetch_live_or_fallback,
        bypass_cache=refresh,
    )

    if not data:
        raise HTTPException(status_code=404, detail=f"Train {clean_no} not found")

    if not is_completed_journey(data):
        apply_unavailable_schedule_status(data, journey_dt, date_key=date_key)

    _apply_headers(
        response,
        LOCAL_LIVE_CACHE_HEADERS if is_local_train else LIVE_CACHE_HEADERS,
    )
    if not data.get("liveAvailable") and data.get("liveStatusReason") not in (
        "not_running_on_date",
        "cancelled",
        "invalid_train_number",
        "discontinued_special_train",
    ):
        response.headers["CDN-Cache-Control"] = "no-store"
        response.headers["Cloudflare-CDN-Cache-Control"] = "no-store"
        response.headers["Vercel-CDN-Cache-Control"] = "no-store"
    response.headers["X-Cache"] = "HIT" if cache_hit else "MISS"
    return data


@router.get("/search")
async def search_trains(
    response: Response,
    q: str = Query(..., min_length=1, description="Train number or name query"),
    limit: int = Query(30, ge=1, le=100),
) -> Dict[str, Any]:
    """Sub-5ms offline train search with live RailRadar fallback for missing trains."""
    matches = store.search_trains(q, limit=limit)
    q_clean = q.strip()
    exact_missing = q_clean.isdigit() and len(q_clean) >= 4 and not any(
        str(m.get("tn") or "") == q_clean for m in matches
    )
    if exact_missing or len(matches) < min(limit, 8):
        try:
            live_hits, _ = await asyncio.wait_for(
                live_cache.get_or_fetch(
                    ("express_search", q_clean.lower()),
                    lambda: fetch_railradar_search_trains(q_clean, limit=limit),
                ),
                timeout=3.0,
            )
        except Exception:
            live_hits = []
        if isinstance(live_hits, list) and live_hits:
            seen = {str(m.get("tn") or "").strip() for m in matches}
            merged = list(matches)
            for item in live_hits:
                tn = str(item.get("tn") or "").strip()
                if tn and tn not in seen:
                    seen.add(tn)
                    merged.append(item)
                    if len(merged) >= limit:
                        break
            matches = merged
    _apply_headers(response, STATIC_CACHE_HEADERS)
    return {"trains": matches}


@router.get("/between")
async def trains_between_stations(
    response: Response,
    from_code: Optional[str] = Query(None, alias="from", description="Origin station code"),
    to_code: Optional[str] = Query(None, alias="to", description="Destination station code"),
    limit: int = Query(150, ge=1, le=250),
    live: bool = Query(True, description="Include live upstream route fallback"),
) -> Dict[str, Any]:
    """Sub-5ms between-station lookup merged with cached RailRadar active services."""
    matches = store.find_trains_between(from_code, to_code, limit=limit)
    routes: List[Dict[str, Any]] = []
    if live and from_code and to_code:
        fr_up = from_code.strip().upper()
        to_up = to_code.strip().upper()
        try:
            rr_payload, _ = await asyncio.wait_for(
                live_cache.get_or_fetch(
                    ("express_between", f"{fr_up}:{to_up}"),
                    lambda: fetch_railradar_between_stations(fr_up, to_up, limit=limit),
                ),
                timeout=3.8,
            )
        except Exception:
            rr_payload = None
        if isinstance(rr_payload, dict):
            rr_trains = rr_payload.get("trains") or []
            rr_routes = rr_payload.get("routes") or []
            seen = {str(m.get("tn") or "").strip() for m in matches}
            merged = list(matches)
            for item in rr_trains:
                tn = str(item.get("tn") or "").strip()
                if tn and tn not in seen:
                    seen.add(tn)
                    merged.append(item)
                    if len(merged) >= limit:
                        break
            matches = merged
            routes = [r for r in rr_routes if isinstance(r, dict)][:limit]
    response.headers["Cache-Control"] = (
        "public, max-age=3600, s-maxage=21600, stale-while-revalidate=3600"
    )
    response.headers["CDN-Cache-Control"] = (
        "public, s-maxage=21600, stale-while-revalidate=3600"
    )
    return {"trains": matches, "routes": routes}


@router.get("/coaches/{train_no}")
async def get_train_coaches(
    train_no: str,
    response: Response,
) -> Dict[str, Any]:
    """Return verified real Indian Railways rake composition for [train_no]."""
    clean_no = train_no.strip().upper()
    if not clean_no:
        raise HTTPException(status_code=400, detail="train_no is required")

    cached = _COACH_CACHE.get(clean_no)
    if isinstance(cached, dict) and cached.get("coaches"):
        _apply_headers(response, STATIC_CACHE_HEADERS)
        return cached

    inflight = _COACH_INFLIGHT.get(clean_no)
    if inflight is not None:
        data = await asyncio.shield(inflight)
    else:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Optional[Dict[str, Any]]] = loop.create_future()
        _COACH_INFLIGHT[clean_no] = fut
        try:
            data = await fetch_railradar_coach_composition(clean_no)
            if isinstance(data, dict) and data.get("coaches"):
                _COACH_CACHE[clean_no] = data
            if not fut.done():
                fut.set_result(data)
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
            raise
        finally:
            if _COACH_INFLIGHT.get(clean_no) is fut:
                _COACH_INFLIGHT.pop(clean_no, None)

    if isinstance(data, dict) and data.get("coaches"):
        _apply_headers(response, STATIC_CACHE_HEADERS)
        return data
    response.headers["Cache-Control"] = "public, max-age=120, s-maxage=300"
    return {
        "trainNo": clean_no,
        "coachAvailable": False,
        "coaches": [],
    }


@router.get("/schedule/{train_no}")
async def get_static_schedule(
    train_no: str,
    response: Response,
) -> Dict[str, Any]:
    """Return offline/static schedule timeline, or upstream route if train isn't bundled locally."""
    data = store.build_static_status(train_no)
    if data:
        _apply_headers(response, STATIC_CACHE_HEADERS)
        return data

    clean_no = train_no.strip().upper()
    now_ist = datetime.now(_IST)
    yest_ist = now_ist - timedelta(days=1)
    for dt in (now_ist, yest_ist):
        key = (clean_no, dt.strftime("%Y-%m-%d"))
        cached = live_cache.get_cached(key)
        if isinstance(cached, dict) and len(cached.get("stops") or []) >= 2:
            _apply_headers(response, STATIC_CACHE_HEADERS)
            return cached

    try:
        upstream = await asyncio.wait_for(
            fetch_live_raced(clean_no, now_ist),
            timeout=5.0,
        )
    except Exception:
        upstream = None
    if not isinstance(upstream, dict) or len(upstream.get("stops") or []) < 2:
        try:
            upstream = await asyncio.wait_for(
                fetch_live_raced(clean_no, yest_ist),
                timeout=4.5,
            )
        except Exception:
            upstream = None
    if isinstance(upstream, dict) and len(upstream.get("stops") or []) >= 2:
        _apply_headers(response, {"Cache-Control": "public, max-age=300, s-maxage=900"})
        return upstream

    raise HTTPException(status_code=404, detail=f"Train {clean_no} not found")


@router.post("/search-log")
async def log_train_search(
    payload: Dict[str, Any] = Body(default_factory=dict),
) -> Dict[str, Any]:
    """Record a validated Express train search event into rolling popularity analytics."""
    raw_tn = str(payload.get("train_no") or payload.get("trainNo") or "").strip()
    if not raw_tn:
        raise HTTPException(status_code=400, detail="train_no is required")
    recorded = record_search_event(raw_tn)
    return {"ok": True, "recorded": recorded, "train_no": raw_tn.upper()}


@router.get("/popular")
async def popular_trains_endpoint(
    response: Response,
    window_hours: int = Query(168, ge=1, le=720),
    limit: int = Query(8, ge=1, le=20),
    refresh: bool = Query(False, description="Bypass 10-min popularity cache"),
) -> Dict[str, Any]:
    """Return rolling-window popular Express trains ranked by search frequency + curated fallback."""
    data = await get_popular_trains(
        window_hours=window_hours,
        limit=limit,
        bypass_cache=refresh,
    )
    response.headers["Cache-Control"] = (
        "public, max-age=300, s-maxage=600, stale-while-revalidate=900"
    )
    response.headers["CDN-Cache-Control"] = (
        "public, max-age=600, stale-while-revalidate=900"
    )
    return data


@router.get("/live-running")
async def live_running_trains_endpoint(
    response: Response,
    limit: int = Query(6, ge=1, le=12),
    trains: Optional[str] = Query(
        None,
        description="Optional comma-separated candidate train numbers",
    ),
    refresh: bool = Query(False, description="Bypass 60s homepage live cache"),
) -> Dict[str, Any]:
    """Return strictly verified live running Express trains without fake locations/delays."""
    candidates: Optional[List[str]] = None
    if trains:
        candidates = [t.strip().upper() for t in trains.split(",") if t.strip()]
    data = await get_live_running_trains(
        limit=limit,
        candidate_trains=candidates,
        bypass_cache=refresh,
    )
    if data.get("liveAvailable"):
        _apply_headers(response, LIVE_CACHE_HEADERS)
    else:
        response.headers["Cache-Control"] = "no-store"
        response.headers["CDN-Cache-Control"] = "no-store"
        response.headers["Vercel-CDN-Cache-Control"] = "no-store"
    return data

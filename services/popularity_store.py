"""Rolling-window Express train search popularity & verified live-running feed."""

from __future__ import annotations

import asyncio
import copy
import logging
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

from cachetools import TTLCache

from scrapers.sources import fetch_live_raced
from services.celltower_store import _supabase_config, _supabase_headers
from services.http_pool import get_http_client
from services.live_cache import is_completed_journey, live_cache
from services.store import store

logger = logging.getLogger(__name__)

_IST = timezone(timedelta(hours=5, minutes=30))

# Curated genuinely high-demand Indian Railways Express services used only
# to pad/fallback when aggregated search activity has fewer than requested items.
# Never carries fabricated live delays or locations.
CURATED_POPULAR_TRAIN_NOS: Tuple[str, ...] = (
    "12951",  # Mumbai Central - New Delhi Tejas Rajdhani
    "12952",  # New Delhi - Mumbai Central Tejas Rajdhani
    "12301",  # Howrah - New Delhi Rajdhani
    "12002",  # New Delhi - Rani Kamalapati Shatabdi
    "22436",  # New Delhi - Varanasi Vande Bharat
    "12627",  # Karnataka Express
    "12621",  # Tamil Nadu Express
    "12123",  # Deccan Queen Express
    "12903",  # Golden Temple Mail
    "19015",  # Saurashtra Express
)

# 10-minute periodic cache for rolling-window popularity rankings
_POPULAR_CACHE: TTLCache[Tuple[int, int], Dict[str, Any]] = TTLCache(
    maxsize=16,
    ttl=600,
)
_POPULAR_INFLIGHT: Dict[Tuple[int, int], asyncio.Future[Dict[str, Any]]] = {}

# 60-second cache + singleflight for verified live-running homepage feed
_LIVE_RUNNING_CACHE: TTLCache[Tuple[int, Tuple[str, ...]], Dict[str, Any]] = TTLCache(
    maxsize=32,
    ttl=60,
)
_LIVE_RUNNING_INFLIGHT: Dict[
    Tuple[int, Tuple[str, ...]], asyncio.Future[Dict[str, Any]]
] = {}

# Bounded rolling buffer used when Supabase is unconfigured or unavailable
_MEM_SEARCH_EVENTS: Deque[Tuple[str, datetime]] = deque(maxlen=10000)


def reset_for_tests() -> None:
    """Clear in-memory popularity caches & recorded events (for unit tests)."""
    _POPULAR_CACHE.clear()
    _POPULAR_INFLIGHT.clear()
    _LIVE_RUNNING_CACHE.clear()
    _LIVE_RUNNING_INFLIGHT.clear()
    _MEM_SEARCH_EVENTS.clear()


def _resolve_valid_express_train_no(train_no: str) -> Optional[str]:
    store.ensure_loaded()
    clean = (train_no or "").strip().upper()
    if not clean:
        return None
    canonical = store.resolve_canonical_train_no(clean)
    if (
        clean in store.trains_by_no
        or clean in store.schedules
        or clean in store.popular_by_no
        or canonical in store.trains_by_no
        or canonical in store.schedules
    ):
        return clean
    return None


async def _persist_search_supabase(train_no: str, searched_at_iso: str) -> None:
    cfg = _supabase_config()
    if cfg is None:
        return
    url, key = cfg
    try:
        client = get_http_client()
        resp = await client.post(
            f"{url}/rest/v1/train_search_events",
            headers={**_supabase_headers(key), "Prefer": "return=minimal"},
            json={"train_no": train_no, "searched_at": searched_at_iso},
            timeout=3.0,
        )
        if resp.status_code not in (200, 201, 204):
            logger.debug(
                "Supabase train_search_events insert status=%s body=%s",
                resp.status_code,
                resp.text[:160],
            )
    except Exception as exc:
        logger.debug("Supabase train_search_events insert skipped: %s", exc)


def record_search_event(
    train_no: str,
    *,
    searched_at: Optional[datetime] = None,
    schedule_supabase: bool = True,
) -> bool:
    """Record a validated Express train search into rolling window analytics."""
    valid_no = _resolve_valid_express_train_no(train_no)
    if valid_no is None:
        return False
    now_utc = searched_at or datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    _MEM_SEARCH_EVENTS.append((valid_no, now_utc))

    if schedule_supabase and _supabase_config() is not None:
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(
                _persist_search_supabase(valid_no, now_utc.isoformat()),
            )
        except RuntimeError:
            pass
    return True


def _aggregate_memory_popular(
    window_hours: int,
    limit: int,
    *,
    now_utc: Optional[datetime] = None,
) -> List[Tuple[str, int]]:
    cutoff = (now_utc or datetime.now(timezone.utc)) - timedelta(hours=window_hours)
    counts: Dict[str, int] = {}
    latest_ts: Dict[str, datetime] = {}
    for tn, ts in list(_MEM_SEARCH_EVENTS):
        if ts < cutoff:
            continue
        counts[tn] = counts.get(tn, 0) + 1
        prev = latest_ts.get(tn)
        if prev is None or ts > prev:
            latest_ts[tn] = ts

    ranked = sorted(
        counts.items(),
        key=lambda item: (-item[1], -latest_ts[item[0]].timestamp(), item[0]),
    )
    return ranked[:limit]


async def _fetch_supabase_popular(
    window_hours: int,
    limit: int,
) -> Optional[List[Tuple[str, int]]]:
    cfg = _supabase_config()
    if cfg is None:
        return None
    url, key = cfg
    client = get_http_client()
    try:
        rpc_resp = await client.post(
            f"{url}/rest/v1/rpc/get_popular_trains_ranked",
            headers=_supabase_headers(key),
            json={"p_window_hours": window_hours, "p_limit": limit},
            timeout=4.0,
        )
        if rpc_resp.status_code == 200 and isinstance(rpc_resp.json(), list):
            rows = rpc_resp.json()
            out: List[Tuple[str, int]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                tn = str(row.get("train_no") or "").strip().upper()
                cnt = int(row.get("search_count") or 0)
                if tn and cnt > 0:
                    out.append((tn, cnt))
            return out
    except Exception as exc:
        logger.debug("Supabase popular RPC failed, trying REST scan: %s", exc)

    # Fallback: indexed timestamp-window scan aggregated in Python
    cutoff_iso = (
        datetime.now(timezone.utc) - timedelta(hours=window_hours)
    ).isoformat()
    try:
        rest_resp = await client.get(
            f"{url}/rest/v1/train_search_events",
            headers=_supabase_headers(key),
            params={
                "select": "train_no,searched_at",
                "searched_at": f"gte.{cutoff_iso}",
                "order": "searched_at.desc",
                "limit": "5000",
            },
            timeout=4.0,
        )
        if rest_resp.status_code == 200 and isinstance(rest_resp.json(), list):
            counts: Dict[str, int] = {}
            latest: Dict[str, str] = {}
            for row in rest_resp.json():
                if not isinstance(row, dict):
                    continue
                tn = str(row.get("train_no") or "").strip().upper()
                ts = str(row.get("searched_at") or "")
                if not tn:
                    continue
                counts[tn] = counts.get(tn, 0) + 1
                if ts > latest.get(tn, ""):
                    latest[tn] = ts
            ranked = sorted(
                counts.items(),
                key=lambda item: (-item[1], latest.get(item[0], "") == "", item[0]),
            )
            return ranked[:limit]
    except Exception as exc:
        logger.debug("Supabase train_search_events scan failed: %s", exc)

    return None


def _station_name_for_code(code: str) -> str:
    from services.station_resolver import resolve_station

    return resolve_station(code).display_name


def _build_popular_train_card(
    train_no: str,
    *,
    search_count: int,
    popularity_source: str,
) -> Optional[Dict[str, Any]]:
    """Build schedule/summary card strictly WITHOUT fake live station/delay."""
    store.ensure_loaded()
    clean_no = train_no.strip().upper()
    lookup_no = store.resolve_canonical_train_no(clean_no)

    meta = store.trains_by_no.get(clean_no) or store.trains_by_no.get(lookup_no)
    pop = store.popular_by_no.get(clean_no) or store.popular_by_no.get(lookup_no)
    raw_sched = store.schedules.get(clean_no) or store.schedules.get(lookup_no) or []

    src_code = ""
    src_name = ""
    dst_code = ""
    dst_name = ""
    dp: Optional[str] = None
    ar: Optional[str] = None
    km: Optional[int] = None

    if isinstance(raw_sched, list) and len(raw_sched) >= 2:
        first_row = raw_sched[0]
        last_row = raw_sched[-1]
        if isinstance(first_row, list) and first_row:
            src_code = str(first_row[0]).strip().upper()
            dp = first_row[2] if len(first_row) > 2 else None
        if isinstance(last_row, list) and last_row:
            dst_code = str(last_row[0]).strip().upper()
            ar = last_row[1] if len(last_row) > 1 else None
            if len(last_row) > 4 and isinstance(last_row[4], (int, float)):
                km = int(last_row[4])
    elif meta is not None:
        src_code = str(meta.get("fr") or "").strip().upper()
        dst_code = str(meta.get("to") or "").strip().upper()
        dp = meta.get("dp")
        ar = meta.get("ar")
        km = meta.get("km") if isinstance(meta.get("km"), int) else None
    elif pop is not None and isinstance(pop.get("stops"), list) and len(pop["stops"]) >= 2:
        first_s = pop["stops"][0]
        last_s = pop["stops"][-1]
        src_code = str(first_s.get("s") or "").strip().upper()
        src_name = str(first_s.get("n") or "").strip()
        dst_code = str(last_s.get("s") or "").strip().upper()
        dst_name = str(last_s.get("n") or "").strip()
        dp = first_s.get("sd")
        ar = last_s.get("sa")
        km = last_s.get("km") if isinstance(last_s.get("km"), int) else None
    else:
        return None

    train_name = (
        (meta.get("nm") if isinstance(meta, dict) else None)
        or (pop.get("nm") if isinstance(pop, dict) else None)
        or f"Express Train {clean_no}"
    )

    if not src_name:
        src_name = _station_name_for_code(src_code)
    if not dst_name:
        dst_name = _station_name_for_code(dst_code)

    stops: List[Dict[str, Any]] = []
    if src_code:
        stops.append({"s": src_code, "n": src_name or src_code, "sd": dp, "p": "upcoming"})
    if dst_code and dst_code != src_code:
        stops.append(
            {
                "s": dst_code,
                "n": dst_name or dst_code,
                "sa": ar,
                "km": km,
                "p": "upcoming",
            }
        )

    src_station = store.stations_by_code.get(src_code)
    lat = pop.get("lat") if isinstance(pop, dict) else None
    lng = pop.get("lng") if isinstance(pop, dict) else None
    if lat is None and isinstance(src_station, dict):
        lat = src_station.get("lat")
        lng = src_station.get("lng")

    return {
        "tn": clean_no,
        "nm": str(train_name),
        "dl": "Scheduled",
        "cs": None,
        "lu": None,
        "status": "scheduled",
        "liveAvailable": False,
        "searchCount": search_count,
        "popularitySource": popularity_source,
        "lat": lat,
        "lng": lng,
        "stops": stops,
    }


async def get_popular_trains(
    *,
    window_hours: int = 168,
    limit: int = 8,
    bypass_cache: bool = False,
) -> Dict[str, Any]:
    """Return rolling-window popular Express trains ranked by aggregated search frequency."""
    store.ensure_loaded()
    safe_window = max(1, min(720, int(window_hours)))
    safe_limit = max(1, min(20, int(limit)))
    cache_key = (safe_window, safe_limit)

    if not bypass_cache:
        cached = _POPULAR_CACHE.get(cache_key)
        if cached is not None:
            return copy.deepcopy(cached)
        inflight = _POPULAR_INFLIGHT.get(cache_key)
        if inflight is not None and not inflight.done():
            res = await asyncio.shield(inflight)
            return copy.deepcopy(res)

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[Dict[str, Any]] = loop.create_future()
    _POPULAR_INFLIGHT[cache_key] = fut

    try:
        ranked = await _fetch_supabase_popular(safe_window, safe_limit * 2)
        if ranked is None:
            ranked = _aggregate_memory_popular(safe_window, safe_limit * 2)

        seen: Set[str] = set()
        items: List[Dict[str, Any]] = []
        activity_count = 0

        for tn, cnt in ranked:
            clean = tn.strip().upper()
            if not clean or clean in seen:
                continue
            card = _build_popular_train_card(
                clean,
                search_count=cnt,
                popularity_source="search_activity",
            )
            if card is None:
                continue
            seen.add(clean)
            items.append(card)
            activity_count += 1
            if len(items) >= safe_limit:
                break

        fallback_count = 0
        if len(items) < safe_limit:
            for cur_tn in CURATED_POPULAR_TRAIN_NOS:
                if cur_tn in seen:
                    continue
                card = _build_popular_train_card(
                    cur_tn,
                    search_count=0,
                    popularity_source="curated_fallback",
                )
                if card is None:
                    continue
                seen.add(cur_tn)
                items.append(card)
                fallback_count += 1
                if len(items) >= safe_limit:
                    break

        if activity_count > 0 and fallback_count == 0:
            source = "search_activity"
        elif activity_count > 0:
            source = "mixed"
        else:
            source = "curated_fallback"

        payload: Dict[str, Any] = {
            "trains": items,
            "windowHours": safe_window,
            "source": source,
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "cacheTtlSeconds": 600,
        }
        _POPULAR_CACHE[cache_key] = copy.deepcopy(payload)
        if not fut.done():
            fut.set_result(payload)
        return payload
    except Exception as exc:
        if not fut.done():
            fut.set_exception(exc)
        raise
    finally:
        if _POPULAR_INFLIGHT.get(cache_key) is fut:
            _POPULAR_INFLIGHT.pop(cache_key, None)


def _is_verified_live_running(
    payload: Any,
    *,
    now_utc: Optional[datetime] = None,
) -> bool:
    """Strictly verify genuine, fresh, currently-running live status."""
    if not isinstance(payload, dict) or payload.get("liveAvailable") is not True:
        return False

    reason = str(payload.get("liveStatusReason") or "").strip().lower()
    if reason in (
        "not_started_yet",
        "destination_reached",
        "scheduled_arrival_passed",
        "provider_temporarily_unavailable",
        "awaiting_live_update",
    ):
        return False

    if is_completed_journey(payload):
        return False

    cs = str(payload.get("cs") or "").strip().upper()
    if not cs or cs in ("NA", "N/A", "--", "SCHEDULED"):
        return False

    dl = str(payload.get("dl") or "").strip()
    if not dl or dl.lower() in ("scheduled", "n/a", "--"):
        return False

    lu = str(payload.get("lu") or "").strip()
    if not lu or lu.lower() in ("scheduled", "scheduled timetable", "n/a", "--"):
        return False

    parsed_lu: Optional[datetime] = None
    try:
        parsed_lu = datetime.fromisoformat(lu.replace("Z", "+00:00"))
    except ValueError:
        parsed_lu = None

    if parsed_lu is not None:
        if parsed_lu.tzinfo is None:
            parsed_lu = parsed_lu.replace(tzinfo=_IST)
        ref = now_utc or datetime.now(timezone.utc)
        age_sec = (ref - parsed_lu.astimezone(timezone.utc)).total_seconds()
        # Reject future-skewed (>15m) or stale (>6h) feeds from homepage live section
        if age_sec < -900 or age_sec > 6 * 3600:
            return False

    stops = payload.get("stops")
    if not isinstance(stops, list) or len(stops) < 2:
        return False

    return True


def _enrich_live_running_item(payload: Dict[str, Any]) -> Dict[str, Any]:
    item = copy.deepcopy(payload)
    cs = str(item.get("cs") or "").strip().upper()
    cur_name = ""
    for st in item.get("stops") or []:
        if isinstance(st, dict) and str(st.get("s") or "").strip().upper() == cs:
            cur_name = str(st.get("n") or "").strip()
            break
    if not cur_name:
        cur_name = _station_name_for_code(cs)
    item["currentStationName"] = cur_name or cs
    return item


async def get_live_running_trains(
    *,
    limit: int = 6,
    candidate_trains: Optional[List[str]] = None,
    bypass_cache: bool = False,
) -> Dict[str, Any]:
    """Return strictly verified live running Express trains using live_cache + scraper pipeline."""
    store.ensure_loaded()
    safe_limit = max(1, min(12, int(limit)))

    supplied: List[str] = []
    for raw in candidate_trains or []:
        valid = _resolve_valid_express_train_no(raw)
        if valid and valid not in supplied:
            supplied.append(valid)
            if len(supplied) >= 4:
                break

    cache_key = (safe_limit, tuple(supplied))
    if not bypass_cache:
        cached = _LIVE_RUNNING_CACHE.get(cache_key)
        if cached is not None:
            return copy.deepcopy(cached)
        inflight = _LIVE_RUNNING_INFLIGHT.get(cache_key)
        if inflight is not None and not inflight.done():
            res = await asyncio.shield(inflight)
            return copy.deepcopy(res)

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[Dict[str, Any]] = loop.create_future()
    _LIVE_RUNNING_INFLIGHT[cache_key] = fut

    try:
        now_utc = datetime.now(timezone.utc)
        now_ist = now_utc.astimezone(_IST)
        date_key = now_ist.strftime("%Y-%m-%d")

        # 1. Start with already-verified running feeds warm in live_cache (0 extra network cost)
        verified_by_tn: Dict[str, Dict[str, Any]] = {}
        try:
            cached_entries = list(live_cache._cache.items())
        except Exception:
            cached_entries = []

        for (c_tn, c_date), c_payload in cached_entries:
            if c_date != date_key:
                continue
            if _is_verified_live_running(c_payload, now_utc=now_utc):
                verified_by_tn[c_tn] = _enrich_live_running_item(c_payload)

        # 2. If more needed, probe up to 6 unique candidate trains concurrently via singleflight
        candidates: List[str] = []
        for tn in supplied + list(CURATED_POPULAR_TRAIN_NOS):
            if tn not in verified_by_tn and tn not in candidates:
                candidates.append(tn)
            if len(candidates) >= 6:
                break

        if len(verified_by_tn) < safe_limit and candidates:
            sem = asyncio.Semaphore(3)

            async def _fetch_one(tn: str) -> None:
                async with sem:
                    try:
                        data, _ = await asyncio.wait_for(
                            live_cache.get_or_fetch(
                                (tn, date_key),
                                lambda t=tn: fetch_live_raced(t, now_ist),
                                bypass_cache=False,
                            ),
                            timeout=4.5,
                        )
                        if _is_verified_live_running(data, now_utc=now_utc):
                            verified_by_tn[tn] = _enrich_live_running_item(data)
                    except Exception:
                        pass

            await asyncio.gather(*(_fetch_one(tn) for tn in candidates))

        verified_list = list(verified_by_tn.values())[:safe_limit]
        result: Dict[str, Any] = {
            "trains": verified_list,
            "liveAvailable": len(verified_list) > 0,
            "unavailableReason": None if verified_list else "live_status_unavailable",
            "fetchedAt": now_utc.isoformat(),
        }
        _LIVE_RUNNING_CACHE[cache_key] = copy.deepcopy(result)
        if not fut.done():
            fut.set_result(result)
        return result
    except Exception as exc:
        if not fut.done():
            fut.set_exception(exc)
        raise
    finally:
        if _LIVE_RUNNING_INFLIGHT.get(cache_key) is fut:
            _LIVE_RUNNING_INFLIGHT.pop(cache_key, None)

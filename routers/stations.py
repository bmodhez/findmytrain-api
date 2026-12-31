"""Sub-5ms railway station autocomplete and local Station-Indicator endpoints."""

from __future__ import annotations

import asyncio
import re
import weakref
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from cachetools import TTLCache
from fastapi import APIRouter, Query, Response

from scrapers.sources import fetch_live_raced, is_railradar_rate_limited
from services import alerts_store, platform_store
from services.crowd_train_bridge import build_crowd_live_train_status
from services.executors import run_in_mongo_executor
from services.live_cache import STATIC_CACHE_HEADERS, live_cache
from services.source_health import source_health
from services.store import CODE_ALIASES, store
from services.sync_broker import sync_broker

router = APIRouter(prefix="/api/stations", tags=["Stations"])

_IST = timezone(timedelta(hours=5, minutes=30))
_BOARD_CACHE: TTLCache[Tuple[str, Tuple[str, ...], bool], Dict[str, Any]] = TTLCache(
    maxsize=256,
    ttl=12,
)
_BOARD_INFLIGHT: Dict[Tuple[str, Tuple[str, ...], bool], asyncio.Future[Dict[str, Any]]] = {}
_LINE_SNAPSHOT_CACHE: TTLCache[str, Dict[str, Any]] = TTLCache(
    maxsize=16,
    ttl=35,
)
_LINE_SNAPSHOT_STALE: Dict[str, Tuple[float, Dict[str, Any]]] = {}
_LINE_REFRESH_TASKS: Dict[str, asyncio.Task[None]] = {}
_LINE_LAST_WARMED_MONO: Dict[str, float] = {}
_BG_GLOBAL_SEMS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore]" = (
    weakref.WeakKeyDictionary()
)


def _get_bg_global_sem() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    sem = _BG_GLOBAL_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(1)
        _BG_GLOBAL_SEMS[loop] = sem
    return sem

_LOCAL_NAME_TO_CODES: Dict[str, List[str]] = {
    "virar": ["VR"],
    "dahanu road": ["DRD"],
    "vangaon": ["VGN"],
    "boisar": ["BOR"],
    "umroli": ["UOI"],
    "palghar": ["PLG"],
    "kelva road": ["KLV"],
    "saphale": ["SAH"],
    "vaitarna": ["VTN"],
    "nalla sopara": ["NSP"],
    "nalasopara": ["NSP"],
    "vasai road": ["BSR"],
    "naigaon": ["NIG"],
    "bhayandar": ["BYR"],
    "mira road": ["MIRA"],
    "dahisar": ["DIC"],
    "borivali": ["BVI"],
    "kandivali": ["KILE"],
    "malad": ["MDD"],
    "goregaon": ["GMN"],
    "ram mandir": ["RMAR"],
    "jogeshwari": ["JOS"],
    "andheri": ["ADH"],
    "vile parle": ["VLP"],
    "santacruz": ["STC"],
    "khar road": ["KHAR"],
    "bandra": ["BA"],
    "mahim": ["MM"],
    "matunga road": ["MRU"],
    "dadar": ["DDR", "DR"],
    "dadar western": ["DDR"],
    "dadar central": ["DR"],
    "prabhadevi": ["PBHD"],
    "lower parel": ["PL"],
    "mahalakshmi": ["MX"],
    "mumbai central": ["MMCT", "BCL", "BCT"],
    "grant road": ["GTR"],
    "charni road": ["CYR"],
    "marine lines": ["MEL"],
    "churchgate": ["CCG"],
    "mumbai csmt": ["CSMT", "CSTM"],
    "csmt": ["CSMT", "CSTM"],
    "byculla": ["BY"],
    "kurla": ["CLA"],
    "ghatkopar": ["GC"],
    "thane": ["TNA"],
    "dombivli": ["DI"],
    "kalyan": ["KYN"],
    "vadala road": ["VDLR"],
    "vashi": ["VSH"],
    "nerul": ["NEU"],
    "belapur cbd": ["BEPR"],
    "panvel": ["PNVL"],
}


def _norm_station_text(name: str) -> str:
    low = re.sub(r"\([^)]*\)", " ", str(name or "").lower())
    low = low.replace(".", " ").replace("-", " ")
    low = re.sub(r"\b(?:jn|junction|terminus|terminal|local)\b", " ", low)
    low = re.sub(r"\s+", " ", low).strip()
    return "nalla sopara" if low == "nalasopara" else low


def _resolve_station_codes(station: str) -> List[str]:
    clean = station.strip()
    if not clean:
        return []
    store.ensure_loaded()
    upper = clean.upper()
    if upper in store.stations_by_code or (len(upper) <= 5 and upper.isalpha() and clean == upper):
        return CODE_ALIASES.get(upper, [upper])

    norm = _norm_station_text(clean)
    cfg = store.get_station_platform_config(clean)
    cfg_code = str(cfg.get("code") or "").strip().upper()
    mapped = _LOCAL_NAME_TO_CODES.get(norm)
    if mapped:
        out = list(mapped)
        if cfg_code and cfg_code not in out:
            out.append(cfg_code)
        return out
    if cfg_code:
        return CODE_ALIASES.get(cfg_code, [cfg_code])

    codes: List[str] = []
    for hit in store.search_stations(clean, limit=6):
        c = str(hit.get("code") or "").strip().upper()
        n = _norm_station_text(str(hit.get("name") or ""))
        if c and (n == norm or norm in n) and c not in codes:
            codes.append(c)
    if not codes and len(upper) <= 6 and upper.isalnum():
        codes.append(upper)
    return codes


def _extract_delay_minutes(delay_text: Optional[str]) -> Optional[int]:
    if not delay_text:
        return None
    low = delay_text.strip().lower()
    if not low or "sched" in low or "unavail" in low:
        return None
    if "right time" in low or "on time" in low or "no delay" in low:
        return 0
    hrs_m = re.search(r"(\d+)\s*(?:hr|hrs|hour|hours)", low)
    mins_m = re.search(r"(\d+)\s*(?:min|mins|minute|minutes)", low)
    total = (int(hrs_m.group(1)) * 60 if hrs_m else 0) + (
        int(mins_m.group(1)) if mins_m else 0
    )
    if total <= 0:
        num = re.search(r"(\d+)", low)
        total = int(num.group(1)) if num else 0
    return total if total > 0 else None


def _static_platform_for_station(
    local_meta: Optional[Dict[str, Any]],
    norm_station: str,
) -> Optional[str]:
    if not isinstance(local_meta, dict):
        return None
    stop_pfs = local_meta.get("stop_platforms")
    if isinstance(stop_pfs, dict):
        for k, v in stop_pfs.items():
            if _norm_station_text(str(k)) == norm_station:
                pf = platform_store.sanitize_platform(v)
                if pf:
                    return pf
    from_norm = _norm_station_text(str(local_meta.get("from_station") or ""))
    if from_norm == norm_station:
        return platform_store.sanitize_platform(local_meta.get("platform"))
    return None


def _match_stop_for_station(
    stops: List[Dict[str, Any]],
    station_codes: List[str],
    norm_station: str,
) -> Optional[Dict[str, Any]]:
    code_candidates: set[str] = set()
    for c in station_codes:
        cu = c.upper()
        code_candidates.add(cu)
        for alias in CODE_ALIASES.get(cu, ()):
            code_candidates.add(alias.upper())

    for s in stops:
        sc = str(s.get("s") or "").strip().upper()
        if sc and sc in code_candidates:
            return s
    for s in stops:
        sn = _norm_station_text(str(s.get("n") or ""))
        if sn and (sn == norm_station or (norm_station == "dadar" and sn in ("dadar western", "dadar central"))):
            return s
    return None


def _clean_live_station_name(raw: Any) -> str:
    text = re.sub(r"\s+", " ", str(raw or "")).strip()
    if not text:
        return ""
    if text.startswith("(") and text.endswith(")") and len(text) > 2:
        text = text[1:-1].strip()
    low = text.lower()
    if "elphinstone" in low:
        return "Prabhadevi"
    if low in ("dadar western", "dadar central"):
        return "Dadar"
    if low == "nallasopara":
        return "Nalla Sopara"
    return text


def _extract_effective_delay(live: Optional[Dict[str, Any]], dl_raw: str) -> Optional[int]:
    """Extract delay minutes from `dl`, falling back to `N min late` in `statusMessage`."""
    delay_min = _extract_delay_minutes(dl_raw)
    if delay_min is not None and delay_min > 0:
        return delay_min
    if isinstance(live, dict):
        msg = str(live.get("statusMessage") or "")
        m = re.search(r"(\d+)\s*min(?:ute)?s?\s*late", msg, re.IGNORECASE)
        if m:
            try:
                val = int(m.group(1))
                if val > 0:
                    return val
            except Exception:
                pass
    return delay_min


def _build_local_live_location_text(
    live: Optional[Dict[str, Any]],
    stops: List[Dict[str, Any]],
    delay_min: Optional[int],
) -> Optional[str]:
    if not isinstance(live, dict) or not live.get("liveAvailable") or not stops:
        return None
    reason = str(live.get("liveStatusReason") or "").strip().lower()
    msg_low = str(live.get("statusMessage") or "").strip().lower()
    if "cancel" in str(live.get("dl") or "").lower() or msg_low.startswith("cancelled"):
        return None
    if reason == "not_started_yet" or msg_low.startswith(("yet to start", "not started")):
        eff_delay = delay_min
        if eff_delay is None or eff_delay <= 0:
            eff_delay = _extract_effective_delay(live, str(live.get("dl") or ""))
        if eff_delay is not None and eff_delay >= 3:
            origin_name = _clean_live_station_name(stops[0].get("n") or stops[0].get("s") or "")
            if origin_name:
                return f"Starts {origin_name} • {eff_delay} min Late"
            return f"Yet to start • {eff_delay} min Late"
        return None

    passed_states = {"departed", "arrived", "passing", "destination_reached"}
    last_passed_idx: Optional[int] = None
    for idx, st in enumerate(stops):
        state = str(st.get("p") or "").strip().lower()
        if state in passed_states:
            last_passed_idx = idx

    if last_passed_idx is None:
        cs_code = str(live.get("cs") or "").strip().upper()
        if cs_code:
            for idx, st in enumerate(stops):
                if str(st.get("s") or "").strip().upper() == cs_code:
                    last_passed_idx = idx
                    break
        if last_passed_idx is None:
            cs_name = _clean_live_station_name(live.get("currentStationName"))
            if cs_name:
                loc_part = f"At {cs_name}"
                if delay_min is not None and delay_min > 0:
                    return f"{loc_part}, {delay_min} min Late"
                return loc_part
            return None

    cur_stop = stops[last_passed_idx]
    cur_state = str(cur_stop.get("p") or "").strip().lower()
    cur_name = _clean_live_station_name(cur_stop.get("n") or cur_stop.get("s"))
    if not cur_name:
        return None

    if last_passed_idx >= len(stops) - 1 or cur_state in (
        "",
        "arrived",
        "passing",
        "destination_reached",
    ):
        loc_part = f"At {cur_name}"
    else:
        next_stop = stops[last_passed_idx + 1]
        next_name = _clean_live_station_name(next_stop.get("n") or next_stop.get("s"))
        if next_name and next_name.lower() != cur_name.lower():
            loc_part = f"Between {cur_name} - {next_name}"
        else:
            loc_part = f"At {cur_name}"

    if delay_min is not None and delay_min > 0:
        return f"{loc_part}, {delay_min} min Late"
    return loc_part


async def _fetch_live_for_board(train_no: str, today_ist: str) -> Optional[Dict[str, Any]]:
    async def _probe_with_crowd_fallback() -> Optional[Dict[str, Any]]:
        res = await fetch_live_raced(train_no, fast_board=True)
        if isinstance(res, dict):
            reason = str(res.get("liveStatusReason") or "").strip().lower()
            if res.get("liveAvailable") or reason in ("cancelled", "not_running_on_date"):
                return res
        try:
            crowd_fb = await asyncio.wait_for(
                run_in_mongo_executor(build_crowd_live_train_status, train_no, today_ist),
                timeout=0.8,
            )
            if isinstance(crowd_fb, dict) and crowd_fb.get("liveAvailable"):
                return crowd_fb
        except Exception:
            pass
        return res

    payload, _ = await live_cache.get_or_fetch(
        (train_no, today_ist),
        _probe_with_crowd_fallback,
        skip_l2=True,
    )
    return payload if isinstance(payload, dict) else None


@router.get("/search")
async def search_stations(
    response: Response,
    q: str = Query("", description="Station code or name query"),
    limit: int = Query(25, ge=1, le=100),
) -> Dict[str, Any]:
    """Return matching stations strictly from startup-loaded RAM index (< 5ms)."""
    matches = store.search_stations(q, limit=limit)
    for k, v in STATIC_CACHE_HEADERS.items():
        response.headers[k] = v
    return {"stations": matches}


@router.get("/platforms")
async def get_station_platforms(
    response: Response,
    station: str = Query(..., min_length=1, description="Station name or code, e.g. Virar or VR"),
) -> Dict[str, Any]:
    """Return actual platform count & ordered platform labels for a station."""
    store.ensure_loaded()
    clean_station = station.strip()
    codes = _resolve_station_codes(clean_station)
    cfg = store.get_station_platform_config(clean_station, codes)
    for k, v in STATIC_CACHE_HEADERS.items():
        response.headers[k] = v
    return {
        "station": cfg["name"] or clean_station,
        "stationCode": cfg["code"] or (codes[0] if codes else clean_station.upper()[:5]),
        "platformCount": cfg["platformCount"],
        "platforms": cfg["platforms"],
    }


@router.get("/local-board")
async def get_local_station_board(
    response: Response,
    station: str = Query(..., min_length=1, description="Station name or code, e.g. Virar or VR"),
    trains: str = Query("", description="Comma-separated train numbers to enrich"),
    include_live: bool = Query(True, description="Whether to probe live status & platforms"),
) -> Dict[str, Any]:
    """Return station platform config, verified consensus platforms & live departure status."""
    store.ensure_loaded()
    clean_station = station.strip()
    norm_station = _norm_station_text(clean_station)
    codes = _resolve_station_codes(clean_station)
    platform_cfg = store.get_station_platform_config(clean_station, codes)
    primary_code = (
        platform_cfg["code"]
        or (codes[0] if codes else clean_station.upper()[:5])
    )
    station_platforms: List[str] = list(platform_cfg.get("platforms") or [])
    platform_count: int = int(platform_cfg.get("platformCount") or len(station_platforms))

    raw_trains = [t.strip().upper() for t in trains.split(",") if t.strip()]
    if not raw_trains:
        local_list = store.local_trains_by_station_norm.get(
            store._norm_station_key(clean_station), []
        )
        raw_trains = [
            str(item.get("train_no") or "").strip().upper()
            for item in local_list
            if item.get("train_no")
        ]
    unique_trains = sorted(dict.fromkeys(raw_trains))[:24]

    snap = sync_broker.snapshot()
    cache_key = (norm_station, tuple(unique_trains), include_live)
    cached = _BOARD_CACHE.get(cache_key)
    if (
        cached is not None
        and cached.get("platformsRev") == snap.get("platforms_rev", 1)
        and cached.get("scheduleVersion") == snap.get("schedules_version", "1.0.0")
    ):
        response.headers["Cache-Control"] = "public, max-age=15, s-maxage=20, stale-while-revalidate=30"
        response.headers["CDN-Cache-Control"] = "public, s-maxage=20, stale-while-revalidate=30"
        return cached

    inflight = _BOARD_INFLIGHT.get(cache_key)
    if inflight is not None:
        result = await asyncio.shield(inflight)
        response.headers["Cache-Control"] = "public, max-age=15, s-maxage=20, stale-while-revalidate=30"
        response.headers["CDN-Cache-Control"] = "public, s-maxage=20, stale-while-revalidate=30"
        return result

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[Dict[str, Any]] = loop.create_future()
    _BOARD_INFLIGHT[cache_key] = fut

    try:
        consensus_task = asyncio.create_task(
            platform_store.get_station_board_platforms(codes, unique_trains)
        )

        today_dt = datetime.now(_IST)
        today_ist = today_dt.strftime("%Y-%m-%d")
        today_weekday = today_dt.weekday()
        cancelled_feed_map = await _get_known_cancelled_local_map()
        live_by_train: Dict[str, Dict[str, Any]] = {}
        had_probe_timeout = False

        if include_live and unique_trains:
            # First harvest already-warm live/completed cache entries with zero latency.
            to_probe: List[str] = []
            max_probe = 14 if trains.strip() else 12
            for tn in unique_trains:
                runs_today, _, _ = store.check_local_running_day(tn, today_weekday)
                if not runs_today:
                    continue
                if tn in cancelled_feed_map:
                    continue
                warm = live_cache.get_cached((tn, today_ist)) or live_cache.get_completed(
                    (tn, today_ist)
                )
                if isinstance(warm, dict):
                    live_by_train[tn] = warm
                elif len(to_probe) < max_probe:
                    to_probe.append(tn)

            if to_probe:
                sem = asyncio.Semaphore(6)

                async def _bounded_probe(tn: str) -> Tuple[str, Optional[Dict[str, Any]]]:
                    async with sem:
                        return tn, await _fetch_live_for_board(tn, today_ist)

                tasks = [asyncio.create_task(_bounded_probe(tn)) for tn in to_probe]
                done, pending = await asyncio.wait(tasks, timeout=5.5)
                for finished in done:
                    if finished.cancelled():
                        continue
                    try:
                        item = finished.result()
                        if isinstance(item, tuple) and item[1] is not None:
                            live_by_train[item[0]] = item[1]
                    except Exception:
                        pass
                if pending:
                    had_probe_timeout = True
                    for leftover in pending:
                        leftover.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)

            if live_by_train:
                _publish_live_to_line_snapshots(live_by_train)

        try:
            consensus_platforms = await asyncio.wait_for(consensus_task, timeout=1.5)
        except Exception:
            consensus_platforms = {}

        entries: Dict[str, Dict[str, Any]] = {}
        for tn in unique_trains:
            live = live_by_train.get(tn)
            local_meta = store.local_trains_by_no.get(tn)
            consensus_pf = platform_store.sanitize_platform(consensus_platforms.get(tn))
            static_pf = _static_platform_for_station(local_meta, norm_station)
            verified_pf_fallback = consensus_pf or static_pf

            runs_today, not_on_label, not_run_msg = store.check_local_running_day(
                tn, today_weekday
            )
            if not runs_today:
                entries[tn] = {
                    "trainNo": tn,
                    "platform": verified_pf_fallback,
                    "origin": (local_meta or {}).get("from_station") or None,
                    "destination": (local_meta or {}).get("to_station") or None,
                    "departure": None,
                    "scheduledDeparture": None,
                    "delayMinutes": None,
                    "status": "cancelled",
                    "delayText": not_on_label or "Not Running Today",
                    "liveLocationText": (
                        f"{not_on_label} • Cancelled today"
                        if not_on_label
                        else (not_run_msg or "Does not run today")
                    ),
                    "liveAvailable": False,
                }
                continue
            raw_stops = (
                live.get("stops")
                if isinstance(live, dict) and isinstance(live.get("stops"), list)
                else []
            )
            matched_stop = (
                _match_stop_for_station(raw_stops, codes, norm_station)
                if raw_stops
                else None
            )

            # Reject stale/mismatched upstream routes that do not even pass through
            # the queried station (e.g. legacy 2017 numbering without Virar).
            valid_route_match = bool(raw_stops) and matched_stop is not None
            stops = raw_stops if valid_route_match else []

            live_pf = (
                platform_store.sanitize_platform(matched_stop.get("pf"))
                if valid_route_match and matched_stop is not None
                else None
            )
            verified_pf = live_pf or consensus_pf or static_pf

            is_live = bool(valid_route_match and live and live.get("liveAvailable"))
            feed_cancel = cancelled_feed_map.get(tn)
            dl_raw = str(live.get("dl") or "").strip() if isinstance(live, dict) else ""
            reason_raw = (
                str(live.get("liveStatusReason") or "").strip().lower()
                if isinstance(live, dict)
                else ""
            )
            status_raw = (
                str(live.get("status") or "").strip().lower()
                if isinstance(live, dict)
                else ""
            )
            is_cancelled = bool(
                feed_cancel is not None
                or (
                    valid_route_match
                    and live
                    and (
                        reason_raw == "cancelled"
                        or status_raw == "cancelled"
                        or "cancel" in dl_raw.lower()
                    )
                )
            )
            if is_cancelled:
                is_live = False
            delay_min = _extract_effective_delay(live, dl_raw) if is_live else None
            stop_state = (
                str(matched_stop.get("p") or "").lower()
                if valid_route_match and matched_stop
                else ""
            )

            if not is_live and not is_cancelled and verified_pf is None and not valid_route_match:
                continue

            if is_cancelled:
                status = "cancelled"
                delay_text = "Cancelled"
            elif stop_state in ("departed", "destination_reached"):
                status = "departed"
                delay_text = f"{delay_min} min late" if delay_min and delay_min > 0 else "Departed"
            elif is_live and delay_min is not None and delay_min > 0:
                status = "delayed"
                delay_text = f"{delay_min} min late"
            elif is_live:
                status = "on_time"
                delay_text = "On time"
            else:
                status = "scheduled"
                delay_text = "Scheduled"

            origin: Optional[str] = None
            dest: Optional[str] = None
            if stops:
                cand_origin = str(stops[0].get("n") or "").strip()
                cand_dest = str(stops[-1].get("n") or "").strip()
                if isinstance(local_meta, dict) and cand_origin:
                    meta_stops_norm = [
                        store._norm_station_key(str(s))
                        for s in (local_meta.get("stops") or [])
                    ]
                    cand_origin_norm = store._norm_station_key(cand_origin)
                    matched_idx = (
                        meta_stops_norm.index(cand_origin_norm)
                        if cand_origin_norm in meta_stops_norm
                        else -1
                    )
                    if matched_idx > 0:
                        origin = str(local_meta.get("from_station") or "").strip() or cand_origin
                    else:
                        origin = cand_origin
                else:
                    origin = cand_origin or None
                dest = cand_dest or None

            dep_hhmm = None
            sched_hhmm = None
            if valid_route_match and matched_stop is not None:
                sched_hhmm = matched_stop.get("sd") or matched_stop.get("sa")
                dep_hhmm = matched_stop.get("ad") or matched_stop.get("aa") or sched_hhmm

            live_location_text = (
                str((feed_cancel or {}).get("message") or "Train service cancelled").strip()
                if is_cancelled
                else (
                    _build_local_live_location_text(live, stops, delay_min)
                    if is_live
                    else None
                )
            )

            entries[tn] = {
                "trainNo": tn,
                "platform": verified_pf,
                "origin": origin or None,
                "destination": dest or None,
                "departure": dep_hhmm,
                "scheduledDeparture": sched_hhmm,
                "delayMinutes": delay_min,
                "status": status,
                "delayText": delay_text,
                "liveLocationText": live_location_text,
                "liveAvailable": is_live,
            }

        snap = sync_broker.snapshot()
        payload: Dict[str, Any] = {
            "station": platform_cfg["name"] or clean_station,
            "stationCode": primary_code,
            "platformCount": platform_count,
            "platforms": station_platforms,
            "updatedAt": datetime.now(_IST).isoformat(),
            "platformsRev": snap.get("platforms_rev", 1),
            "scheduleVersion": snap.get("schedules_version", "1.0.0"),
            "entries": entries,
        }
        had_transient_failure = any(
            isinstance(live_by_train.get(tn), dict)
            and not live_by_train[tn].get("liveAvailable")
            and str(live_by_train[tn].get("liveStatusReason") or "").lower()
            in (
                "provider_temporarily_unavailable",
                "rate_limited",
                "timeout",
                "network_error",
            )
            for tn in unique_trains
        ) or any(
            tn not in live_by_train
            and store.check_local_running_day(tn, today_weekday)[0]
            for tn in unique_trains
        )
        if not had_probe_timeout and not had_transient_failure:
            _BOARD_CACHE[cache_key] = payload
            response.headers["Cache-Control"] = "public, max-age=15, s-maxage=20, stale-while-revalidate=30"
            response.headers["CDN-Cache-Control"] = "public, s-maxage=20, stale-while-revalidate=30"
        else:
            response.headers["Cache-Control"] = "no-store"
            response.headers["CDN-Cache-Control"] = "no-store"
        if not fut.done():
            fut.set_result(payload)
        return payload
    except BaseException as exc:
        if not fut.done():
            fut.set_exception(exc)
        raise
    finally:
        if _BOARD_INFLIGHT.get(cache_key) is fut:
            _BOARD_INFLIGHT.pop(cache_key, None)


def _normalize_line_slug(raw: str) -> str:
    low = (raw or "").strip().lower()
    if low in ("w", "wr", "western"):
        return "western"
    if low in ("c", "cr", "central"):
        return "central"
    if low in ("h", "hr", "harbour", "th", "trans_harbour", "trans-harbour", "uran"):
        return "harbour"
    return "all"


def _hhmm_mins(raw: Any) -> Optional[int]:
    text = str(raw or "").strip()
    if ":" not in text:
        return None
    try:
        parts = text.split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except Exception:
        return None


def _collect_active_line_trains(
    line_slug: str,
    today_dt: datetime,
) -> Tuple[List[str], List[str]]:
    """Return `(active_train_nos, inactive_today_nos)` sorted by proximity to current IST time."""
    cur_min = today_dt.hour * 60 + today_dt.minute
    weekday = today_dt.weekday()
    active_ranked: List[Tuple[int, str]] = []
    inactive_today: List[str] = []

    for tn, item in store.local_trains_by_no.items():
        t_line = str(item.get("line") or "").strip().lower()
        if line_slug != "all" and t_line != line_slug:
            continue
        runs_today, _, _ = store.check_local_running_day(tn, weekday)
        if not runs_today:
            inactive_today.append(tn)
            continue
        dep = _hhmm_mins(item.get("departure"))
        arr = _hhmm_mins(item.get("arrival"))
        if dep is None or arr is None:
            continue
        if arr < dep:
            arr += 1440
        adj_cur = cur_min + 1440 if (cur_min < 240 and dep >= 1200) else cur_min
        if (dep - 45) <= adj_cur <= (arr + 35):
            # Rank actively running trains by closeness to start, midpoint, or arrival
            # so long Virar/Dahanu fast locals stay visible through Bandra/Dadar, while
            # trains departing from origin within 20 min also get warmed early.
            mid = (dep + arr) // 2
            if dep <= adj_cur <= arr:
                dist = min(abs(adj_cur - dep), abs(adj_cur - mid), abs(adj_cur - arr))
            elif (dep - 20) <= adj_cur < dep:
                dist = 500 + (dep - adj_cur)
            elif adj_cur > arr:
                dist = 5000 + (adj_cur - arr)
            else:
                dist = 10000 + (dep - adj_cur)
            active_ranked.append((dist, tn))

    active_ranked.sort()
    return [tn for _, tn in active_ranked], inactive_today


async def _get_known_cancelled_local_map() -> Dict[str, Dict[str, Any]]:
    """Return currently known cancelled local train events without stalling requests."""
    cancelled_map: Dict[str, Dict[str, Any]] = {}
    try:
        feed = await asyncio.wait_for(
            alerts_store.get_cancelled_trains_feed(limit=60),
            timeout=0.6,
        )
        for ev in (feed or {}).get("events") or []:
            if not isinstance(ev, dict):
                continue
            if str(ev.get("cancellationType") or "").lower() != "cancelled":
                continue
            tn = str(ev.get("trainNo") or "").strip().upper()
            if tn and tn in store.local_trains_by_no:
                cancelled_map[tn] = ev
    except Exception:
        pass
    return cancelled_map


def _build_snapshot_entry(
    tn: str,
    live: Optional[Dict[str, Any]],
    feed_cancel: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Build a compact snapshot entry for a single live or cancelled local train."""
    if not isinstance(live, dict) and feed_cancel is None:
        return None
    stops = (
        live.get("stops")
        if isinstance(live, dict) and isinstance(live.get("stops"), list)
        else []
    )
    is_live = bool(isinstance(live, dict) and live.get("liveAvailable")) and bool(stops)
    dl_raw = str(live.get("dl") or "").strip() if isinstance(live, dict) else ""
    reason_raw = (
        str(live.get("liveStatusReason") or "").strip().lower()
        if isinstance(live, dict)
        else ""
    )
    status_raw = (
        str(live.get("status") or "").strip().lower()
        if isinstance(live, dict)
        else ""
    )
    is_cancelled = (
        feed_cancel is not None
        or reason_raw == "cancelled"
        or status_raw == "cancelled"
        or "cancel" in dl_raw.lower()
    )
    if is_cancelled:
        is_live = False
    delay_min = _extract_effective_delay(live, dl_raw) if is_live else None
    if not is_live and not is_cancelled:
        return None

    local_meta = store.local_trains_by_no.get(tn) or {}
    stop_platforms: Dict[str, str] = {}
    for st in stops:
        if not isinstance(st, dict):
            continue
        sc = str(st.get("s") or "").strip().upper()
        pf = platform_store.sanitize_platform(st.get("pf"))
        if sc and pf:
            stop_platforms[sc] = pf

    status = "cancelled" if is_cancelled else (
        "delayed" if (delay_min is not None and delay_min > 0) else "on_time"
    )
    delay_text = (
        "Cancelled"
        if is_cancelled
        else (f"{delay_min} min late" if delay_min and delay_min > 0 else "On time")
    )
    return {
        "trainNo": tn,
        "platform": None,
        "stopPlatforms": stop_platforms,
        "origin": (
            (str(stops[0].get("n") or "").strip() if stops else None)
            or local_meta.get("from_station")
        ),
        "destination": (
            (str(stops[-1].get("n") or "").strip() if stops else None)
            or local_meta.get("to_station")
        ),
        "delayMinutes": delay_min,
        "status": status,
        "delayText": delay_text,
        "liveLocationText": (
            str((feed_cancel or {}).get("message") or "Train service cancelled").strip()
            if is_cancelled
            else _build_local_live_location_text(live, stops, delay_min)
        ),
        "liveAvailable": is_live,
    }


def _publish_live_to_line_snapshots(live_by_train: Dict[str, Dict[str, Any]]) -> None:
    """Propagate newly probed board trains into in-memory line snapshots immediately."""
    for tn, live in live_by_train.items():
        if not isinstance(live, dict):
            continue
        meta = store.local_trains_by_no.get(tn)
        if not isinstance(meta, dict):
            continue
        t_line = str(meta.get("line") or "").strip().lower()
        if not t_line:
            continue
        entry = _build_snapshot_entry(tn, live)
        if entry is None:
            continue
        for slug in (t_line, "all"):
            cached = _LINE_SNAPSHOT_CACHE.get(slug)
            if isinstance(cached, dict) and isinstance(cached.get("entries"), dict):
                cached["entries"][tn] = entry
                cached["liveCount"] = len(cached["entries"])
            stale = _LINE_SNAPSHOT_STALE.get(slug)
            if stale is not None and isinstance(stale[1], dict) and isinstance(stale[1].get("entries"), dict):
                stale[1]["entries"][tn] = entry
                stale[1]["liveCount"] = len(stale[1]["entries"])


def _merge_live_cache_into_snapshot(
    payload: Dict[str, Any],
    active_trains: List[str],
    today_ist: str,
) -> Dict[str, Any]:
    """Overlay newly warmed `live_cache` entries onto a cached snapshot in <0.5ms RAM."""
    raw_entries = payload.get("entries")
    entries = dict(raw_entries) if isinstance(raw_entries, dict) else {}
    added = False
    for tn in active_trains:
        existing = entries.get(tn)
        if isinstance(existing, dict) and (existing.get("liveAvailable") or existing.get("status") == "cancelled"):
            continue
        warm = live_cache.get_cached((tn, today_ist)) or live_cache.get_completed((tn, today_ist))
        if not isinstance(warm, dict):
            continue
        merged_entry = _build_snapshot_entry(tn, warm)
        if merged_entry is not None:
            entries[tn] = merged_entry
            added = True
    if not added:
        return payload
    updated = dict(payload)
    updated["entries"] = entries
    updated["liveCount"] = len(entries)
    updated["activeCount"] = len(active_trains)
    return updated


def _build_line_snapshot_payload(
    line_slug: str,
    today_dt: datetime,
    active_trains: List[str],
    inactive_today: List[str],
    live_by_train: Dict[str, Dict[str, Any]],
    cancelled_feed_map: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    entries: Dict[str, Dict[str, Any]] = {}
    cancelled_feed_map = cancelled_feed_map or {}
    for tn in active_trains:
        entry = _build_snapshot_entry(tn, live_by_train.get(tn), cancelled_feed_map.get(tn))
        if entry is not None:
            entries[tn] = entry

    snap = sync_broker.snapshot()
    return {
        "line": line_slug,
        "updatedAt": today_dt.isoformat(),
        "scheduleVersion": snap.get("schedules_version", "1.0.0"),
        "activeCount": len(active_trains),
        "liveCount": len(entries),
        "inactiveToday": inactive_today,
        "entries": entries,
    }


async def _refresh_line_snapshot_bg(
    line_slug: str,
    today_ist: str,
    train_nos: List[str],
) -> None:
    """Background paced refresh keeping line live cache rich without tripping 429 limits."""
    import time

    sem = _get_bg_global_sem()
    refreshed: Dict[str, Dict[str, Any]] = {}

    async def _probe_one(tn: str) -> None:
        if _both_local_sources_down() or is_railradar_rate_limited():
            return
        async with sem:
            if _both_local_sources_down() or is_railradar_rate_limited():
                return
            try:
                val = await _fetch_live_for_board(tn, today_ist)
                if isinstance(val, dict):
                    refreshed[tn] = val
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(0.38)

    try:
        for tn in train_nos[:60]:
            if _both_local_sources_down() or is_railradar_rate_limited():
                break
            await _probe_one(tn)
        today_dt = datetime.now(_IST)
        active_trains, inactive_today = _collect_active_line_trains(line_slug, today_dt)
        cancelled_feed_map = await _get_known_cancelled_local_map()
        merged: Dict[str, Dict[str, Any]] = {}
        for tn in active_trains:
            val = (
                refreshed.get(tn)
                or live_cache.get_cached((tn, today_ist))
                or live_cache.get_completed((tn, today_ist))
            )
            if isinstance(val, dict):
                merged[tn] = val
        payload = _build_line_snapshot_payload(
            line_slug,
            today_dt,
            active_trains,
            inactive_today,
            merged,
            cancelled_feed_map=cancelled_feed_map,
        )
        if payload.get("entries"):
            _LINE_SNAPSHOT_CACHE[line_slug] = payload
            _LINE_SNAPSHOT_STALE[line_slug] = (time.monotonic(), payload)
    except asyncio.CancelledError:
        pass
    except Exception:
        pass
    finally:
        _LINE_REFRESH_TASKS.pop(line_slug, None)


def _both_local_sources_down() -> bool:
    return (
        source_health.get_status("railradar", category="local") == "down"
        and source_health.get_status("railyatri", category="local") == "down"
    )


@router.get("/line-snapshot/{line}")
async def get_local_line_snapshot(
    line: str,
    response: Response,
) -> Dict[str, Any]:
    """Return shared line-wide live overlay snapshot for high-hit Cloudflare Edge caching."""
    import time

    store.ensure_loaded()
    line_slug = _normalize_line_slug(line)
    now_mono = time.monotonic()

    def _schedule_bg_refresh(active_list: List[str], uncached_list: List[str]) -> None:
        last_warm = _LINE_LAST_WARMED_MONO.get(line_slug, 0.0)
        if (
            (now_mono - last_warm) >= 60.0
        ) and line_slug not in _LINE_REFRESH_TASKS:
            _LINE_LAST_WARMED_MONO[line_slug] = now_mono
            base_list = uncached_list if uncached_list else active_list
            # Probe only 2 canary trains while upstream feeds are down/rate-limited to prevent 429 storms.
            throttled = _both_local_sources_down() or is_railradar_rate_limited()
            to_warm = base_list[:2] if throttled else base_list[:55]
            _LINE_REFRESH_TASKS[line_slug] = asyncio.create_task(
                _refresh_line_snapshot_bg(line_slug, datetime.now(_IST).strftime("%Y-%m-%d"), to_warm)
            )

    cached = _LINE_SNAPSHOT_CACHE.get(line_slug)
    if cached is not None:
        today_dt = datetime.now(_IST)
        today_ist = today_dt.strftime("%Y-%m-%d")
        active_trains, _ = _collect_active_line_trains(line_slug, today_dt)
        merged_cached = _merge_live_cache_into_snapshot(cached, active_trains, today_ist)
        if merged_cached is not cached:
            _LINE_SNAPSHOT_CACHE[line_slug] = merged_cached
            _LINE_SNAPSHOT_STALE[line_slug] = (now_mono, merged_cached)
            cached = merged_cached
        uncached_check = [
            tn for tn in active_trains[:55]
            if live_cache.get_cached((tn, today_ist)) is None
            and live_cache.get_completed((tn, today_ist)) is None
        ]
        if (now_mono - _LINE_LAST_WARMED_MONO.get(line_slug, 0.0)) >= 60.0:
            _schedule_bg_refresh(active_trains, uncached_check or active_trains[:55])
        response.headers["Cache-Control"] = "public, max-age=15, s-maxage=15, stale-while-revalidate=20"
        response.headers["CDN-Cache-Control"] = "public, s-maxage=15, stale-while-revalidate=20"
        return cached

    # Serve rich stale snapshot (<150s old) immediately while refreshing in background,
    # avoiding collapsing back down to a sparse cold seed.
    stale_entry = _LINE_SNAPSHOT_STALE.get(line_slug)
    if stale_entry is not None:
        stale_ts, stale_payload = stale_entry
        if (now_mono - stale_ts) <= 150.0 and (stale_payload.get("liveCount") or 0) > 8:
            today_dt = datetime.now(_IST)
            today_ist = today_dt.strftime("%Y-%m-%d")
            active_trains, _ = _collect_active_line_trains(line_slug, today_dt)
            merged_stale = _merge_live_cache_into_snapshot(stale_payload, active_trains, today_ist)
            _schedule_bg_refresh(active_trains, active_trains[:55])
            response.headers["Cache-Control"] = "public, max-age=15, s-maxage=15, stale-while-revalidate=20"
            response.headers["CDN-Cache-Control"] = "public, s-maxage=15, stale-while-revalidate=20"
            return merged_stale

    today_dt = datetime.now(_IST)
    today_ist = today_dt.strftime("%Y-%m-%d")
    active_trains, inactive_today = _collect_active_line_trains(line_slug, today_dt)
    cancelled_feed_map = await _get_known_cancelled_local_map()

    live_by_train: Dict[str, Dict[str, Any]] = {}
    uncached: List[str] = []
    for tn in active_trains:
        if tn in cancelled_feed_map:
            continue
        warm = live_cache.get_cached((tn, today_ist)) or live_cache.get_completed(
            (tn, today_ist)
        )
        if isinstance(warm, dict):
            live_by_train[tn] = warm
        else:
            uncached.append(tn)

    had_warm_cache = bool(live_by_train)

    # Cold-start seed: probe up to 8 nearest running/upcoming trains with low concurrency;
    # if RailRadar is temporarily rate-limited, RailYatri still rescues via _fetch_live_for_board.
    if not live_by_train and uncached and not _both_local_sources_down():
        seed_batch = uncached[:8]
        uncached = uncached[8:]
        sem = asyncio.Semaphore(2)

        async def _seed_probe(tn: str) -> Tuple[str, Optional[Dict[str, Any]]]:
            async with sem:
                return tn, await _fetch_live_for_board(tn, today_ist)

        tasks = [asyncio.create_task(_seed_probe(tn)) for tn in seed_batch]
        done, pending = await asyncio.wait(tasks, timeout=5.0)
        for finished in done:
            if finished.cancelled():
                continue
            try:
                tn, val = finished.result()
                if isinstance(val, dict):
                    live_by_train[tn] = val
            except Exception:
                pass
        for leftover in pending:
            leftover.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    _schedule_bg_refresh(active_trains, uncached)
    payload = _build_line_snapshot_payload(
        line_slug,
        today_dt,
        active_trains,
        inactive_today,
        live_by_train,
        cancelled_feed_map=cancelled_feed_map,
    )
    live_count = len(payload.get("entries") or {})
    sparse_cold_seed = (not had_warm_cache) and len(active_trains) >= 8 and live_count < 6
    if payload.get("entries") and not sparse_cold_seed:
        _LINE_SNAPSHOT_CACHE[line_slug] = payload
        _LINE_SNAPSHOT_STALE[line_slug] = (now_mono, payload)
        response.headers["Cache-Control"] = "public, max-age=15, s-maxage=15, stale-while-revalidate=20"
        response.headers["CDN-Cache-Control"] = "public, s-maxage=15, stale-while-revalidate=20"
    else:
        response.headers["Cache-Control"] = "no-store"
        response.headers["CDN-Cache-Control"] = "no-store"
    return payload

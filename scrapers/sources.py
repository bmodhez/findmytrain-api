"""Multi-source HTTP/2 parallel-raced live train status adapters."""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import re
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

import httpx
from bs4 import BeautifulSoup

from services.executors import run_in_parse_executor
from services.http_pool import (
    build_browser_headers,
    get_http_client,
    record_client_timeout,
    schedule_http_pool_reset,
)
from services.source_health import source_health
from services.station_resolver import (
    resolve_station,
    rewrite_message_station_names,
)
from services.store import store

logger = logging.getLogger(__name__)

_IST = timezone(timedelta(hours=5, minutes=30))
PER_SOURCE_TIMEOUT_SEC = 4.2
CROSS_VERIFY_WINDOW_SEC = 0.65
_RUNNINGSTATUS_BLOCKED_UNTIL = 0.0
_RAILRADAR_BLOCKED_UNTIL = 0.0
_FAST_BOARD_CTX: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_FAST_BOARD_CTX", default=False
)

try:
    import lxml  # noqa: F401

    _BS_PARSER = "lxml"
except ImportError:
    _BS_PARSER = "html.parser"


@dataclass
class SourceProbeResult:
    """Telemetry returned for each upstream source by debug & racing runners."""

    source: str
    ok: bool
    status_code: Optional[int]
    latency_ms: float
    stops_count: int = 0
    live_detected: bool = False
    current_station: Optional[str] = None
    delay: Optional[str] = None
    error: Optional[str] = None
    authoritative: bool = False
    payload: Optional[Dict[str, Any]] = None

    def to_debug_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d.pop("payload", None)
        return d


def resolve_journey_date(date_param: Optional[str] = None) -> datetime:
    """Resolve `Today`, `Yesterday`, `Tomorrow`, or YYYY-MM-DD / DD-MM-YYYY to IST datetime."""
    now_ist = datetime.now(_IST)
    if not date_param:
        return now_ist
    raw = date_param.strip().lower()
    if raw in ("today", ""):
        return now_ist
    if raw == "yesterday":
        return now_ist - timedelta(days=1)
    if raw in ("day before yesterday", "day_before_yesterday"):
        return now_ist - timedelta(days=2)
    if raw == "tomorrow":
        return now_ist + timedelta(days=1)
    for fmt in ("%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(date_param.strip(), fmt).replace(tzinfo=_IST)
        except ValueError:
            continue
    return now_ist


def has_scheduled_arrival_passed(
    payload_or_stops: Any,
    journey_dt: datetime,
    now_ist: Optional[datetime] = None,
) -> bool:
    """Return True if the final destination's scheduled arrival on `journey_dt` has passed.

    This NEVER implies confirmed arrival; it only lets unavailable feeds distinguish
    future runs from already-elapsed schedules when upstream confirmation is absent.
    """
    stops = (
        payload_or_stops.get("stops")
        if isinstance(payload_or_stops, dict)
        else payload_or_stops
    )
    if not isinstance(stops, list) or len(stops) < 2:
        return False

    base_midnight = journey_dt.astimezone(_IST).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    day_offset = 0
    prev_mins: Optional[int] = None
    dest_dt: Optional[datetime] = None

    for idx, stop in enumerate(stops):
        if not isinstance(stop, dict):
            continue
        raw_arr = _extract_time(str(stop.get("sa") or ""))
        raw_dep = _extract_time(str(stop.get("sd") or ""))
        chosen = raw_arr or raw_dep if idx > 0 else (raw_dep or raw_arr)
        mins = _hhmm_to_mins(chosen)
        if mins is None:
            continue
        if prev_mins is not None and mins < prev_mins - 60:
            day_offset += 1
        prev_mins = mins
        if idx == len(stops) - 1:
            dest_dt = base_midnight + timedelta(days=day_offset, minutes=mins)

    if dest_dt is None:
        return False
    ref_now = (now_ist or datetime.now(_IST)).astimezone(_IST)
    return ref_now > dest_dt


def apply_unavailable_schedule_status(
    payload: Dict[str, Any],
    journey_dt: datetime,
    date_key: Optional[str] = None,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Attach service-date metadata and honest elapsed-schedule status when unconfirmed."""
    if date_key and not payload.get("journeyDate"):
        payload["journeyDate"] = date_key
    if payload.get("liveAvailable"):
        return payload
    reason = str(payload.get("liveStatusReason") or "").strip()
    if reason in ("", "provider_temporarily_unavailable", "awaiting_live_update"):
        if has_scheduled_arrival_passed(payload, journey_dt, now_ist=now_ist):
            payload["liveStatusReason"] = "scheduled_arrival_passed"
            payload["statusMessage"] = (
                "Scheduled arrival time passed • Live confirmation unavailable"
            )
    return payload


def _clean_cell(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    v = re.sub(r"\s+", " ", value).strip()
    if not v or v in ("--", "---", "-", "NA", "N/A", "Source", "Destination", "Start", "End"):
        return None
    return v


_INVALID_PF_TOKENS = {
    "-",
    "--",
    "---",
    "?",
    "NA",
    "N/A",
    "NONE",
    "NIL",
    "NULL",
    "UNDEFINED",
    "NAN",
    "UNKNOWN",
}


def _sanitize_platform(raw: Any) -> Optional[str]:
    if raw is None or isinstance(raw, bool):
        return None
    clean = str(raw).strip().upper()
    if not clean or clean in _INVALID_PF_TOKENS:
        return None
    if clean.startswith("-"):
        return None
    if re.fullmatch(r"\d+", clean):
        num = int(clean)
        return str(num) if num > 0 else None
    if not re.fullmatch(r"[1-9]\d{0,2}[A-Z]?", clean):
        return None
    return clean


_VERIFIED_STATION_NAMES: Dict[str, str] = {
    "CCG": "Churchgate",
    "MEL": "Marine Lines",
    "CYR": "Charni Road",
    "GTR": "Grant Road",
    "BCL": "Mumbai Central",
    "BCT": "Mumbai Central",
    "MMCT": "Mumbai Central",
    "MX": "Mahalakshmi",
    "PL": "Lower Parel",
    "PBHD": "Prabhadevi",
    "EPR": "Elphinstone Road",
    "DDR": "Dadar Western",
    "DR": "Dadar Central",
    "MRU": "Matunga Road",
    "MM": "Mahim Jn",
    "BA": "Bandra",
    "KHAR": "Khar Road",
    "STC": "Santacruz",
    "VLP": "Vile Parle",
    "ADH": "Andheri",
    "JOS": "Jogeshwari",
    "RMAR": "Ram Mandir",
    "GMN": "Goregaon",
    "MDD": "Malad",
    "KILE": "Kandivali",
    "BVI": "Borivali",
    "DIC": "Dahisar",
    "MIRA": "Mira Road",
    "BYR": "Bhayandar",
    "NIG": "Naigaon",
    "BSR": "Vasai Road",
    "NSP": "Nalla Sopara",
    "VR": "Virar",
    "CSMT": "Mumbai CSMT",
    "CSTM": "Mumbai CSMT",
    "MSD": "Masjid",
    "SNRD": "Sandhurst Road",
    "BY": "Byculla",
    "CHG": "Chinchpokli",
    "CRD": "Currey Road",
    "PR": "Parel",
    "MTN": "Matunga",
    "SIN": "Sion",
    "CLA": "Kurla Jn",
    "RKMP": "Rani Kamalapati",
    "DOZ": "Daurai",
    "AYC": "Ayodhya Cantt",
    "PYGS": "Prayagraj Sangam",
    "BNRS": "Banaras",
    "VGLJ": "V Lakshmibai Jhansi",
    "DDU": "Pt. Deen Dayal Upadhyaya Jn",
    "PRYJ": "Prayagraj Jn",
}


def _clean_station_display_name(raw_name: Optional[str], code: str = "") -> str:
    return resolve_station(code=code, api_name=raw_name).display_name


def _extract_time(text: Optional[str]) -> Optional[str]:
    if not text:
        return None
    m = re.search(r"\b(\d{1,2}:\d{2})(?:\s*(AM|PM))?\b", text, re.I)
    if not m:
        return _clean_cell(text)
    hhmm = m.group(1)
    ampm = m.group(2)
    if not ampm:
        h, mins = hhmm.split(":")
        return f"{int(h):02d}:{mins}"
    h, mins = map(int, hhmm.split(":"))
    if ampm.upper() == "PM" and h < 12:
        h += 12
    elif ampm.upper() == "AM" and h == 12:
        h = 0
    return f"{h:02d}:{mins:02d}"


def _normalize_delay(delay_text: Optional[str]) -> Tuple[str, str]:
    """Normalize delay banner string + Flutter status bucket (`on_time`/`late`/`very_late`)."""
    if not delay_text:
        return "Right Time", "on_time"
    low = delay_text.lower()
    if "cancel" in low:
        return "Cancelled", "cancelled"
    if "right time" in low or "on time" in low or "no delay" in low:
        return "Right Time", "on_time"
    hrs_m = re.search(r"(\d+)\s*(?:hr|hrs|hour|hours)", low)
    mins_m = re.search(r"(\d+)\s*(?:min|mins|minute|minutes)", low)
    total_mins = (int(hrs_m.group(1)) * 60 if hrs_m else 0) + (
        int(mins_m.group(1)) if mins_m else 0
    )
    if total_mins <= 0:
        num = re.search(r"(\d+)", low)
        total_mins = int(num.group(1)) if num else 0
    if total_mins <= 0:
        return delay_text.strip(), "on_time"
    bucket = "late" if total_mins <= 15 else "very_late"
    return f"{total_mins} min late", bucket


def _normalize_stop_state(raw_status: Optional[str], has_actual: bool) -> str:
    if raw_status:
        low = raw_status.lower()
        if "dest" in low:
            return "destination_reached"
        if "arriv" in low or "at " in low or "halt" in low:
            return "arrived"
        if "depart" in low or "cross" in low or "pass" in low:
            return "departed"
        if "not" in low and "start" in low:
            return "not_departed"
    return "departed" if has_actual else "upcoming"


def _enrich_payload(
    *,
    train_no: str,
    train_name: str,
    delay_text: Optional[str],
    stops: List[Dict[str, Any]],
    current_station: Optional[str],
    source_name: str,
    live_available: bool = True,
    live_status_reason: Optional[str] = None,
    journey_date: Optional[str] = None,
    last_updated: Optional[str] = None,
    status_message: Optional[str] = None,
    partial_cancelled: bool = False,
    exception_message: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    if len(stops) < 2:
        return None

    store.ensure_loaded()
    canonical = store.resolve_canonical_train_no(train_no)
    meta = store.trains_by_no.get(train_no) or store.trains_by_no.get(canonical)
    resolved_name = train_name.strip() if train_name and train_name.strip() != train_no else (
        meta["nm"] if meta else f"Train {train_no}"
    )

    dl, status_bucket = _normalize_delay(delay_text)
    first_lat: Optional[float] = None
    first_lng: Optional[float] = None
    resolved_cs = current_station

    for s in stops:
        code_up = str(s.get("s") or "").strip().upper()
        st_info = store.stations_by_code.get(code_up)
        res = resolve_station(
            code=code_up,
            api_name=s.get("n"),
            station_type=s.get("stType") or (st_info.get("type") if st_info else None),
        )
        s["n"] = res.display_name
        if res.station_type != "station":
            s["stType"] = res.station_type
        s["pf"] = _sanitize_platform(s.get("pf"))
        if st_info:
            if first_lat is None and st_info.get("lat") is not None:
                first_lat = st_info["lat"]
                first_lng = st_info["lng"]
        if resolved_cs and code_up == resolved_cs.upper():
            if st_info and st_info.get("lat") is not None:
                first_lat = st_info["lat"]
                first_lng = st_info["lng"]

    if live_available and not resolved_cs:
        for s in reversed(stops):
            if s.get("p") in ("arrived", "departed", "destination_reached", "passing"):
                resolved_cs = s["s"]
                break

    if live_available and not resolved_cs:
        return None

    # Enforce state-machine invariant across all adapters:
    # mid-route stations (cur_idx > 0) or non-origin scheduled halts must NEVER emit not_started_yet.
    journey_completed = False
    if live_available and resolved_cs:
        cur_idx = next(
            (i for i, st in enumerate(stops) if str(st.get("s") or "").upper() == resolved_cs.upper()),
            -1,
        )
        if cur_idx > 0:
            for i in range(cur_idx):
                if stops[i].get("p") in ("upcoming", "not_departed", ""):
                    stops[i]["p"] = "departed"
            cur_stop = stops[cur_idx]
            if cur_stop.get("p") == "not_departed":
                cur_stop["p"] = "departed" if cur_stop.get("ad") else "arrived"
            if live_status_reason == "not_started_yet":
                live_status_reason = None
            if status_message and status_message.strip().lower().startswith(("yet to start", "not started")):
                cur_name = cur_stop.get("n") or resolved_cs
                cur_state = cur_stop.get("p")
                status_message = (
                    f"Passing {cur_name}"
                    if cur_state == "passing"
                    else (f"Departed {cur_name}" if cur_state == "departed" else f"Arrived {cur_name}")
                )
        last_idx = len(stops) - 1
        last_stop = stops[last_idx]
        last_state = str(last_stop.get("p") or "").lower()
        if last_state == "destination_reached" or (
            cur_idx == last_idx and last_state in ("arrived", "destination_reached")
        ):
            journey_completed = True
            last_stop["p"] = "destination_reached"
            if not live_status_reason:
                live_status_reason = "destination_reached"
            if not status_message or not status_message.strip().lower().startswith("arrived "):
                dest_name = last_stop.get("n") or last_stop.get("s") or resolved_cs
                status_message = f"Arrived {dest_name}"

    cur_resolved = (
        resolve_station(resolved_cs) if live_available and resolved_cs else None
    )
    payload: Dict[str, Any] = {
        "tn": train_no,
        "nm": resolved_name,
        "dl": dl if live_available else (delay_text or "Scheduled"),
        "cs": resolved_cs if live_available else None,
        "lu": (
            last_updated
            if last_updated is not None
            else (datetime.now(_IST).isoformat() if live_available else None)
        ),
        "status": status_bucket,
        "lat": first_lat,
        "lng": first_lng,
        "liveAvailable": live_available,
        "source": source_name,
        "stops": stops,
    }
    if cur_resolved is not None and cur_resolved.display_name:
        payload["currentStationName"] = cur_resolved.display_name
        if cur_resolved.station_type != "station":
            payload["currentStationType"] = cur_resolved.station_type
    if journey_completed:
        payload["journeyCompleted"] = True
    if live_status_reason:
        payload["liveStatusReason"] = live_status_reason
    if journey_date:
        payload["journeyDate"] = journey_date
    if status_message:
        payload["statusMessage"] = rewrite_message_station_names(status_message)
    if partial_cancelled:
        payload["partialCancelled"] = True
    if exception_message:
        payload["exceptionMessage"] = exception_message
    return payload


def _parse_stale_minutes(lu_text: Optional[str]) -> Optional[int]:
    """Parse RailYatri `'As of X hrs Y mins ago'` / `'Y mins ago'` into minutes."""
    if not lu_text:
        return None
    low = str(lu_text).strip().lower()
    if not low or "just now" in low or "right now" in low or "few sec" in low:
        return 0
    if "ago" not in low:
        return None
    hrs_m = re.search(r"(\d+)\s*(?:hr|hrs|hour|hours)", low)
    mins_m = re.search(r"(\d+)\s*(?:min|mins|minute|minutes)", low)
    if not hrs_m and not mins_m:
        return None
    return (int(hrs_m.group(1)) * 60 if hrs_m else 0) + (
        int(mins_m.group(1)) if mins_m else 0
    )


def _norm_local_cmp(name: str) -> str:
    low = re.sub(r"\([^)]*\)", " ", str(name or "").lower())
    low = low.replace(".", " ").replace("-", " ")
    low = re.sub(
        r"\b(?:jn|junction|terminus|terminal|local|west|western|central|mumbai)\b",
        " ",
        low,
    )
    low = re.sub(r"\s+", " ", low).strip()
    aliases = {
        "nalasopara": "nalla sopara",
        "nallasopara": "nalla sopara",
        "kandivli": "kandivali",
        "vileparle": "vile parle",
        "belapur cbd": "cbd belapur",
        "csmt": "cst",
        "cstm": "cst",
        "chhatrapati shivaji maharaj": "cst",
        "chhatrapati shivaji": "cst",
        "victoria": "cst",
        "bombay central": "mmct",
        "bct": "mmct",
        "mmct": "mmct",
    }
    return aliases.get(low, low)


def _canon_local_code(code: Any) -> str:
    c = str(code or "").strip().upper()
    return {
        "CSTM": "CSMT",
        "CST": "CSMT",
        "BCT": "MMCT",
        "BCL": "MMCT",
        "DR": "DDR",
        "KJRD": "KJMG",
    }.get(c, c)


def _same_local_endpoint(expected_name: str, cand_stop: Dict[str, Any]) -> bool:
    exp_name = _norm_local_cmp(expected_name)
    cand_name = _norm_local_cmp(str(cand_stop.get("n") or cand_stop.get("s") or ""))
    if exp_name and cand_name and (
        exp_name == cand_name or exp_name in cand_name or cand_name in exp_name
    ):
        return True

    cfg = store.get_station_platform_config(expected_name)
    exp_code = _canon_local_code(cfg.get("code"))
    cand_code = _canon_local_code(cand_stop.get("s"))
    if exp_code and cand_code and exp_code == cand_code:
        return True
    return False


def _is_valid_payload_for_train(train_no: str, payload: Optional[Dict[str, Any]]) -> bool:
    """Reject upstream responses whose stops, endpoints, or timings belong to a mismatched local schedule."""
    if not isinstance(payload, dict):
        return False
    stops = payload.get("stops")
    if not isinstance(stops, list) or len(stops) < 2:
        return False

    clean_no = train_no.strip().upper()
    store.ensure_loaded()
    local_meta = store.local_trains_by_no.get(clean_no)
    if isinstance(local_meta, dict) and len(local_meta.get("stops") or []) >= 2:
        meta_stops = [_norm_local_cmp(s) for s in (local_meta.get("stops") or [])]
        meta_set = {s for s in meta_stops if s}
        cand_norms = {_norm_local_cmp(str(st.get("n") or st.get("s") or "")) for st in stops}
        overlap = sum(
            1 for m in meta_set
            if any(m == c or m in c or c in m for c in cand_norms if c)
        )
        if overlap < min(2, len(meta_set)):
            return False

        # Reject mismatched local origins or termini (e.g. RailYatri returning Nallasopara -> Bandra
        # for train 90084 which runs Virar -> Andheri).
        meta_from = str(local_meta.get("from_station") or "").strip()
        meta_to = str(local_meta.get("to_station") or "").strip()
        if meta_from and not _same_local_endpoint(meta_from, stops[0]):
            return False
        if meta_to and not _same_local_endpoint(meta_to, stops[-1]):
            return False

        # Reject legacy EMU runs whose scheduled origin time disagrees by > 35 min
        loc_dep = _hhmm_to_mins(str(local_meta.get("departure") or ""))
        cand_dep = _hhmm_to_mins(str(stops[0].get("sd") or ""))
        if loc_dep is not None and cand_dep is not None:
            diff = abs(loc_dep - cand_dep)
            diff = min(diff, 1440 - diff)
            if diff > 35:
                return False
    return True


def _iso_to_hhmm(raw: Any) -> Optional[str]:
    if not raw:
        return None
    text = str(raw).strip()
    m = re.search(r"T(\d{2}:\d{2})", text)
    if m:
        return m.group(1)
    return _extract_time(text)


def is_railradar_rate_limited() -> bool:
    """Return True while RailRadar fast-board probes are cooling down after HTTP 429."""
    return time.monotonic() < _RAILRADAR_BLOCKED_UNTIL


def _parse_railradar_exceptions(
    exceptions: Any,
) -> Tuple[bool, bool, Optional[str]]:
    """Inspect RailRadar `exceptions` array -> `(full_cancel, partial_cancel, msg)`."""
    if not isinstance(exceptions, list):
        return False, False, None
    has_full_cancel = False
    has_partial_cancel = False
    exception_msg: Optional[str] = None

    for ex in exceptions:
        if not isinstance(ex, dict):
            continue
        ex_type = str(ex.get("type") or "").strip().upper()
        raw_msg = str(ex.get("message") or "").strip().strip("[]")
        if ex_type == "CANCELLED":
            has_full_cancel = True
            if exception_msg is None and raw_msg:
                exception_msg = raw_msg[:140]
        elif ex_type == "PARTIALLY_CANCELLED":
            has_partial_cancel = True
            span = re.search(
                r"from:\s*[^()]*\(([A-Z0-9]+)\)\s*to\s*[^()]*\(([A-Z0-9]+)\)",
                raw_msg,
                re.I,
            )
            if span:
                exception_msg = (
                    f"This train is partially cancelled between "
                    f"{span.group(1).upper()} and {span.group(2).upper()}."
                )
            elif isinstance(ex.get("partiallyCancelled"), dict):
                pc = ex["partiallyCancelled"]
                orig = (pc.get("originalStation") or {}).get("code") or ""
                new_s = (pc.get("newStation") or {}).get("code") or ""
                if orig and new_s:
                    exception_msg = (
                        f"This train is partially cancelled between {orig} and {new_s}."
                    )
            if not exception_msg and raw_msg:
                exception_msg = raw_msg[:140]
        elif ex_type in ("DIVERTED", "SHORT_TERMINATED", "SHORT_ORIGINATED") and raw_msg:
            if exception_msg is None:
                exception_msg = raw_msg[:140]

    return has_full_cancel, has_partial_cancel, exception_msg


def _parse_railradar_live(
    raw_text: str,
    train_no: str,
    expected_date_key: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Parse `railradar.in/api/v1/trains/{tn}/live` into normalized `TrainStatus`."""
    try:
        blob = json.loads(raw_text)
    except Exception:
        return None
    if not isinstance(blob, dict) or not blob.get("success"):
        return None
    data = blob.get("data")
    if not isinstance(data, dict):
        return None
    train_meta = data.get("train") if isinstance(data.get("train"), dict) else {}
    train_name = str(
        data.get("trainName") or train_meta.get("name") or train_no
    ).replace("~", "").strip()
    start_date = str(data.get("startDate") or "").strip() or None
    run_status = str(data.get("status") or "").strip().lower()
    tracking_mode = str(data.get("trackingMode") or "").strip().lower()
    is_live_flag = bool(data.get("isLive"))
    last_updated = str(data.get("lastUpdatedAt") or "").strip()
    has_cancelled_exc, is_partial_cancel, partial_cancel_msg = (
        _parse_railradar_exceptions(data.get("exceptions"))
    )
    route = data.get("route")
    if not isinstance(route, list) or len(route) < 2:
        if run_status in ("cancelled", "canceled") or has_cancelled_exc:
            static_fb = store.build_static_status(train_no)
            if isinstance(static_fb, dict) and len(static_fb.get("stops") or []) >= 2:
                for st in static_fb["stops"]:
                    if isinstance(st, dict):
                        st["p"] = "cancelled" if is_partial_cancel else "upcoming"
                        st["aa"] = None
                        st["ad"] = None
                static_fb["dl"] = "Cancelled"
                static_fb["status"] = "cancelled"
                static_fb["liveAvailable"] = False
                static_fb["liveStatusReason"] = "cancelled"
                static_fb["source"] = "railradar"
                static_fb["journeyDate"] = (
                    start_date or expected_date_key or static_fb.get("journeyDate")
                )
                static_fb["lu"] = last_updated or static_fb.get("lu") or ""
                static_fb["statusMessage"] = (
                    partial_cancel_msg
                    or "Train service cancelled by Indian Railways"
                )
                if not has_cancelled_exc and tracking_mode == "none":
                    static_fb["_unverified_cancel"] = True
                return static_fb
        return None

    stops: List[Dict[str, Any]] = []
    seq_to_idx: Dict[int, int] = {}
    observed_count = 0
    total = len(route)

    for idx, entry in enumerate(route):
        if not isinstance(entry, dict):
            continue
        code = str(entry.get("stationCode") or "").strip().upper()
        if not code:
            continue
        is_endpoint = idx == 0 or idx == total - 1
        is_halt = is_endpoint or bool(entry.get("isHalt", True))
        raw_state = str(entry.get("status") or "").strip().lower()
        prov = str(entry.get("provenance") or "").strip().lower()
        if prov == "observed":
            observed_count += 1

        sa = _iso_to_hhmm(entry.get("scheduledArrival")) if idx > 0 else None
        sd = _iso_to_hhmm(entry.get("scheduledDeparture")) if idx < total - 1 else None
        if not is_endpoint and sa is None:
            sa = sd
        if not is_endpoint and sd is None:
            sd = sa

        # Only expose observed/reached actuals — never freeze predicted ETAs on upcoming stops
        has_reached_stop = raw_state in ("departed", "at-station", "arrived", "completed")
        aa = _iso_to_hhmm(entry.get("actualArrival")) if (idx > 0 and has_reached_stop) else None
        ad = _iso_to_hhmm(entry.get("actualDeparture")) if (idx < total - 1 and has_reached_stop) else None

        pf = None if not is_halt else _sanitize_platform(entry.get("platform"))
        km_val: Optional[int] = None
        if isinstance(entry.get("distance"), (int, float)):
            km_val = int(round(float(entry["distance"])))

        state = "upcoming"
        if raw_state == "cancelled":
            state = "cancelled"
        elif raw_state == "departed":
            state = "departed"
        elif raw_state in ("at-station", "arrived"):
            state = "passing" if not is_halt else "arrived"
        elif raw_state == "completed":
            state = "destination_reached" if idx == total - 1 else "departed"

        stop_obj = {
            "s": code,
            "n": _clean_station_display_name(
                str(entry.get("stationName") or code),
                code,
            ),
            "sa": sa,
            "sd": sd,
            "aa": aa,
            "ad": ad,
            "km": km_val,
            "pf": pf,
            "p": state,
            "ns": not is_halt,
        }
        seq = entry.get("sequence")
        if isinstance(seq, int):
            seq_to_idx[seq] = len(stops)
        stops.append(stop_obj)

    if len(stops) < 2:
        return None

    # Enforce strict requested service date alignment
    if expected_date_key and start_date and start_date != expected_date_key:
        for st in stops:
            st["p"] = "upcoming"
            st["aa"] = None
            st["ad"] = None
        day_label = ""
        try:
            day_label = f" ({datetime.strptime(expected_date_key, '%Y-%m-%d').strftime('%a, %d %b')})"
        except ValueError:
            pass
        run_days = train_meta.get("runDays") if isinstance(train_meta, dict) else None
        runs_note = (
            f" • Runs {', '.join(str(d).title() for d in run_days[:7])}"
            if isinstance(run_days, list) and run_days
            else ""
        )
        res = _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text="Not Running Today",
            stops=stops,
            current_station=None,
            source_name="railradar",
            live_available=False,
            live_status_reason="not_running_on_date",
            journey_date=expected_date_key,
            last_updated="",
            status_message=f"Does not run on selected date{day_label}{runs_note}",
        )
        if res is not None:
            res["_shallow"] = True
        return res

    if run_status in ("cancelled", "canceled") or has_cancelled_exc:
        for st in stops:
            st["p"] = "upcoming"
            st["aa"] = None
            st["ad"] = None
        res = _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text="Cancelled",
            stops=stops,
            current_station=None,
            source_name="railradar",
            live_available=False,
            live_status_reason="cancelled",
            journey_date=start_date or expected_date_key,
            last_updated=last_updated,
            status_message=partial_cancel_msg or "Train service cancelled",
        )
        if (
            res is not None
            and not has_cancelled_exc
            and tracking_mode == "none"
            and observed_count == 0
        ):
            # Some extended/split Express variants carry stale route cancel flags while
            # other upstream feeds track the live train; never prematurely abort race.
            res["_unverified_cancel"] = True
        return res

    now_ist = datetime.now(_IST)
    today_key = now_ist.strftime("%Y-%m-%d")

    if run_status == "not-started":
        dep_mins = _hhmm_to_mins(stops[0].get("sd"))
        now_mins = now_ist.hour * 60 + now_ist.minute
        raw_delay_ns = data.get("delayMinutes")
        explicit_delay_ns = (
            int(round(float(raw_delay_ns)))
            if isinstance(raw_delay_ns, (int, float))
            else 0
        )
        has_explicit_delay_or_exp_dep = (
            explicit_delay_ns > 0 or bool(stops[0].get("ad"))
        )
        if (
            (not expected_date_key or expected_date_key == today_key)
            and tracking_mode == "none"
            and observed_count == 0
            and dep_mins is not None
            and now_mins > dep_mins + 10
            and not has_explicit_delay_or_exp_dep
        ):
            res = _enrich_payload(
                train_no=train_no,
                train_name=train_name,
                delay_text="Scheduled",
                stops=stops,
                current_station=None,
                source_name="railradar",
                live_available=False,
                live_status_reason="awaiting_live_update",
                journey_date=start_date or expected_date_key,
                last_updated="",
                status_message=f"Awaiting live update after {_format_hhmm_12h(stops[0].get('sd')) or stops[0].get('sd')} departure",
            )
            if res is not None:
                res["_shallow"] = True
            return res

        stops[0]["p"] = "not_departed"
        for i in range(1, len(stops)):
            stops[i]["p"] = "upcoming"
        ns_delay_mins = explicit_delay_ns
        sd_m = _hhmm_to_mins(stops[0].get("sd"))
        ad_m = _hhmm_to_mins(stops[0].get("ad"))
        if ns_delay_mins <= 0 and sd_m is not None and ad_m is not None:
            diff_m = (ad_m - sd_m) % 1440
            if 0 < diff_m <= 720:
                ns_delay_mins = diff_m
        if ns_delay_mins > 0:
            def _shift_hhmm(raw_hhmm: Optional[str], add_m: int) -> Optional[str]:
                m = _hhmm_to_mins(raw_hhmm)
                if m is None:
                    return None
                tot = (m + add_m) % 1440
                return f"{tot // 60:02d}:{tot % 60:02d}"

            for idx_u in range(1, len(stops)):
                st_u = stops[idx_u]
                if st_u.get("sa") and not st_u.get("aa"):
                    st_u["aa"] = _shift_hhmm(st_u.get("sa"), ns_delay_mins)
                if st_u.get("sd") and not st_u.get("ad"):
                    st_u["ad"] = _shift_hhmm(st_u.get("sd"), ns_delay_mins)
        dep_12h = _format_hhmm_12h(stops[0].get("sd"))
        ad_12h = _format_hhmm_12h(stops[0].get("ad"))
        if ns_delay_mins > 0 and ad_12h:
            src_msg = (
                f"Yet to start from {stops[0]['n']} • Exp Dep {ad_12h} "
                f"({ns_delay_mins} min late)"
            )
        elif ns_delay_mins > 0 and dep_12h:
            src_msg = (
                f"Yet to start from {stops[0]['n']} • Dep {dep_12h} "
                f"({ns_delay_mins} min late)"
            )
        else:
            src_msg = (
                f"Yet to start from {stops[0]['n']} • Dep {dep_12h}"
                if dep_12h
                else f"Yet to start from {stops[0]['n']}"
            )
        # Keep top-level dl='Right Time' for unstarted trains so existing app builds
        # do not flip origin 'not_departed' into 'Departed', while shifted aa/ad ETAs
        # still render exact delayed red times downstream.
        res = _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text="Right Time",
            stops=stops,
            current_station=stops[0]["s"],
            source_name="railradar",
            live_available=True,
            live_status_reason="not_started_yet",
            journey_date=start_date or expected_date_key,
            last_updated=now_ist.isoformat(),
            status_message=src_msg,
            partial_cancelled=is_partial_cancel,
            exception_message=partial_cancel_msg,
        )
        if res is not None and tracking_mode == "none":
            res["_shallow"] = True
        return res

    raw_delay = data.get("delayMinutes")
    delay_text = "Right Time"
    if isinstance(raw_delay, (int, float)):
        d_int = int(round(float(raw_delay)))
        if d_int > 0:
            delay_text = f"{d_int} min late"

    if run_status == "completed":
        for i in range(len(stops) - 1):
            stops[i]["p"] = "departed"
        stops[-1]["p"] = "destination_reached"
        dest_name = stops[-1]["n"]
        return _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text=delay_text,
            stops=stops,
            current_station=stops[-1]["s"],
            source_name="railradar",
            live_available=True,
            live_status_reason="destination_reached",
            journey_date=start_date or expected_date_key,
            last_updated=last_updated or now_ist.isoformat(),
            status_message=f"Arrived {dest_name}",
            partial_cancelled=is_partial_cancel,
            exception_message=partial_cancel_msg,
        )

    # Active running train: require real-time mode or observed telemetry to prevent fake locations
    has_real_telemetry = is_live_flag and (
        tracking_mode == "real-time" or observed_count >= 1
    )
    if not has_real_telemetry:
        return _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text="Scheduled",
            stops=stops,
            current_station=None,
            source_name="railradar",
            live_available=False,
            live_status_reason="awaiting_live_update",
            journey_date=start_date or expected_date_key,
            last_updated="",
            status_message="Awaiting verified live update",
            partial_cancelled=is_partial_cancel,
            exception_message=partial_cancel_msg,
        )

    cur_loc = data.get("currentLocation") if isinstance(data.get("currentLocation"), dict) else {}
    cur_seq = cur_loc.get("sequence")
    cur_code_raw = str(cur_loc.get("stationCode") or "").strip().upper()
    cur_loc_status = str(cur_loc.get("status") or "").strip().lower()

    cur_idx = -1
    if isinstance(cur_seq, int) and cur_seq in seq_to_idx:
        cur_idx = seq_to_idx[cur_seq]
    elif cur_code_raw:
        cur_idx = next(
            (i for i, st in enumerate(stops) if st["s"] == cur_code_raw),
            -1,
        )
    if cur_idx == -1:
        for i in range(len(stops) - 1, -1, -1):
            if stops[i]["p"] in ("departed", "arrived", "passing", "destination_reached"):
                cur_idx = i
                break

    if cur_idx < 0:
        return None

    for i in range(cur_idx):
        if stops[i].get("p") != "cancelled":
            stops[i]["p"] = "departed"

    cur_stop = stops[cur_idx]
    cur_code = cur_stop["s"]
    cur_name = cur_stop["n"]
    cur_is_pass = bool(cur_stop.get("ns"))
    if cur_idx == len(stops) - 1 and cur_loc_status in ("at-station", "arrived", "completed"):
        cur_stop["p"] = "destination_reached"
        status_msg = f"Arrived {cur_name}"
    elif cur_is_pass:
        cur_stop["p"] = "passing"
        status_msg = f"Passing {cur_name}"
    elif cur_loc_status == "at-station":
        cur_stop["p"] = "arrived"
        status_msg = f"Arrived {cur_name}"
    else:
        cur_stop["p"] = "departed"
        next_halt = data.get("nextHalt") if isinstance(data.get("nextHalt"), dict) else {}
        next_dist = next_halt.get("distance")
        cur_dist_origin = cur_loc.get("distanceFromOriginKm")
        next_code = str(next_halt.get("stationCode") or "").strip().upper()
        next_name_raw = str(next_halt.get("stationName") or "").strip()
        if (
            isinstance(next_dist, (int, float))
            and isinstance(cur_dist_origin, (int, float))
            and (next_code or next_name_raw)
        ):
            rem_float = float(next_dist) - float(cur_dist_origin)
            next_title = _clean_station_display_name(next_name_raw, next_code)
            if rem_float >= 1.0:
                rem_km = int(round(rem_float))
                status_msg = f"{rem_km} km to {next_title}"
            elif rem_float > 0.0:
                rem_m = max(100, int(round(rem_float * 10) * 100))
                status_msg = (
                    f"1 km to {next_title}"
                    if rem_m >= 1000
                    else f"{rem_m} m to {next_title}"
                )
            else:
                status_msg = f"Departed {cur_name}"
        else:
            status_msg = f"Departed {cur_name}"

    return _enrich_payload(
        train_no=train_no,
        train_name=train_name,
        delay_text=delay_text,
        stops=stops,
        current_station=cur_code,
        source_name="railradar",
        live_available=True,
        journey_date=start_date or expected_date_key,
        last_updated=now_ist.isoformat(),
        status_message=status_msg,
        partial_cancelled=is_partial_cancel,
        exception_message=partial_cancel_msg,
    )


def _parse_ntes_html(html: str, train_no: str) -> Optional[Dict[str, Any]]:
    soup = BeautifulSoup(html, _BS_PARSER)
    title_el = soup.find("span", class_="trainName") or soup.find("td", class_="trainName")
    train_name = title_el.get_text(" ", strip=True) if title_el else train_no

    delay_el = soup.find("span", class_="delay") or soup.find(
        "td", string=re.compile(r"(late|right time|on time|cancel)", re.I)
    )
    delay_text = delay_el.get_text(" ", strip=True) if delay_el else None

    table = (
        soup.find("table", id="psgnRunStsTable")
        or soup.find("table", class_="runningStsTable")
        or next((t for t in soup.find_all("table") if len(t.find_all("tr")) >= 3), None)
    )
    if not table:
        return None

    stops: List[Dict[str, Any]] = []
    current_station: Optional[str] = None
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 4:
            continue
        texts = [c.get_text(" ", strip=True) for c in tds]
        code_m = re.search(r"\b([A-Z]{2,5})\b", texts[0].upper())
        code = code_m.group(1) if code_m else (_clean_cell(texts[0]) or "")
        if not code:
            continue
        name = _clean_cell(texts[1]) or code
        sa = _extract_time(texts[2]) if len(texts) > 2 else None
        sd = _extract_time(texts[3]) if len(texts) > 3 else None
        aa = _extract_time(texts[4]) if len(texts) > 4 else None
        ad = _extract_time(texts[5]) if len(texts) > 5 else None
        km_m = re.search(r"\d+", texts[6]) if len(texts) > 6 else None
        pf = _clean_cell(texts[7]) if len(texts) > 7 else None
        raw_st = _clean_cell(texts[8]) if len(texts) > 8 else None
        st_state = _normalize_stop_state(raw_st, has_actual=bool(aa or ad))
        if st_state in ("arrived", "departed"):
            current_station = code

        stops.append({
            "s": code,
            "n": name,
            "sa": sa,
            "sd": sd,
            "aa": aa,
            "ad": ad,
            "km": int(km_m.group()) if km_m else None,
            "pf": pf,
            "p": st_state,
        })

    return _enrich_payload(
        train_no=train_no,
        train_name=train_name,
        delay_text=delay_text,
        stops=stops,
        current_station=current_station,
        source_name="ntes_direct",
    )


def _parse_runningstatus_html(html: str, train_no: str) -> Optional[Dict[str, Any]]:
    soup = BeautifulSoup(html, _BS_PARSER)
    train_name = train_no
    h1 = soup.find("h1")
    if h1:
        raw = h1.get_text(" ", strip=True)
        m = re.match(r"\d+\s*[-–]\s*(.+?)(?:\s+Running\s+Status.*)?$", raw, re.I)
        if m:
            train_name = m.group(1).strip()

    delay_el = soup.find(class_=re.compile(r"delay|status-banner", re.I))
    delay_text = delay_el.get_text(" ", strip=True) if delay_el else None

    table = soup.find("table")
    if not table:
        return None

    stops: List[Dict[str, Any]] = []
    current_station: Optional[str] = None
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 4:
            continue
        texts = [c.get_text(" ", strip=True) for c in tds]
        code_m = re.search(r"\b([A-Z]{2,5})\b", texts[0].upper())
        code = code_m.group(1) if code_m else (_clean_cell(texts[0]) or "")
        if not code or code.upper() in ("STN", "CODE", "STATION"):
            continue

        name = _clean_cell(texts[1]) or code
        sa = _extract_time(texts[2]) if len(texts) > 2 else None
        sd = _extract_time(texts[3]) if len(texts) > 3 else None
        aa = _extract_time(texts[4]) if len(texts) > 4 else None
        ad = _extract_time(texts[5]) if len(texts) > 5 else None
        km_m = re.search(r"\d+", texts[6]) if len(texts) > 6 else None
        pf = _clean_cell(texts[7]) if len(texts) > 7 else None
        raw_st = _clean_cell(texts[8]) if len(texts) > 8 else None
        row_cls = " ".join(tr.get("class") or []).lower()
        st_state = (
            "arrived"
            if "active" in row_cls or "current" in row_cls
            else _normalize_stop_state(raw_st, has_actual=bool(aa or ad))
        )
        if st_state in ("arrived", "departed"):
            current_station = code

        stops.append({
            "s": code,
            "n": name,
            "sa": sa,
            "sd": sd,
            "aa": aa,
            "ad": ad,
            "km": int(km_m.group()) if km_m else None,
            "pf": pf,
            "p": st_state,
        })

    return _enrich_payload(
        train_no=train_no,
        train_name=train_name,
        delay_text=delay_text,
        stops=stops,
        current_station=current_station,
        source_name="runningstatus_in",
    )


def _ry_hhmm(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s in ("--", "-", "00:00", ""):
        return None
    return _extract_time(s)


def _hhmm_to_mins(hhmm: Optional[str]) -> Optional[int]:
    if not hhmm:
        return None
    parts = hhmm.split(":")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        return None
    return int(parts[0]) * 60 + int(parts[1])


def _mins_to_hhmm(mins: int) -> str:
    wrapped = mins % 1440
    return f"{wrapped // 60:02d}:{wrapped % 60:02d}"


def _append_non_stops(
    stops: List[Dict[str, Any]],
    non_stops: Any,
    *,
    anchor_start_hhmm: Optional[str],
    anchor_end_hhmm: Optional[str],
    state: str,
    seen_codes: Optional[set[str]] = None,
) -> None:
    if not isinstance(non_stops, list) or not non_stops:
        return
    start_m = _hhmm_to_mins(anchor_start_hhmm)
    end_m = _hhmm_to_mins(anchor_end_hhmm)
    if start_m is not None and end_m is not None and end_m < start_m:
        end_m += 1440
    count = len(non_stops)
    for idx, ns in enumerate(non_stops):
        if not isinstance(ns, dict):
            continue
        code = str(ns.get("station_code") or "").strip().upper()
        if not code:
            continue
        if seen_codes is not None:
            if code in seen_codes:
                continue
            seen_codes.add(code)
        name = _clean_station_display_name(
            str(ns.get("station_name") or code),
            code,
        )
        dist = ns.get("distance_from_source")
        km_val = int(dist) if isinstance(dist, (int, float)) else None
        est_hhmm = _extract_time(str(ns.get("sta") or ns.get("std") or ""))
        if not est_hhmm and start_m is not None:
            if end_m is not None and end_m >= start_m:
                frac = (idx + 1) / (count + 1)
                est_hhmm = _mins_to_hhmm(round(start_m + (end_m - start_m) * frac))
            else:
                est_hhmm = _mins_to_hhmm(start_m + (idx + 1) * 3)
        stops.append({
            "s": code,
            "n": name,
            "sa": est_hhmm,
            "sd": est_hhmm,
            "aa": None,
            "ad": None,
            "km": km_val,
            "pf": None,
            "p": state,
            "ns": True,
        })


def _ry_stop_dict(raw: Dict[str, Any], *, state: str) -> Optional[Dict[str, Any]]:
    code = str(raw.get("station_code") or "").strip().upper()
    if not code:
        return None
    name = _clean_station_display_name(str(raw.get("station_name") or code), code)
    sa = _extract_time(str(raw.get("sta") or ""))
    sd = _extract_time(str(raw.get("std") or ""))
    aa = _extract_time(str(raw.get("eta") or ""))
    ad = _extract_time(str(raw.get("etd") or ""))
    pf = _sanitize_platform(raw.get("platform_number"))
    dist = raw.get("distance_from_source")
    km_val = int(dist) if isinstance(dist, (int, float)) else None
    return {
        "s": code,
        "n": name,
        "sa": sa or sd,
        "sd": sd or sa,
        "aa": aa if state in ("arrived", "departed", "destination_reached") else None,
        "ad": ad if state in ("departed", "destination_reached") else None,
        "km": km_val,
        "pf": pf,
        "p": state,
        "ns": False,
    }


_CTKT_STATION_ALIASES: Dict[str, str] = {
    "KSR BENGALURU": "SBC",
    "BANGALORE CITY": "SBC",
    "BENGALURU CANT": "BNC",
    "BENGALURU EAST": "BNCE",
    "LOKMANYATILAK T": "LTT",
    "LOKMANYA TILAK TERM": "LTT",
    "LOKMANYA TILAK TERMINUS": "LTT",
    "MGR CHENNAI CTRL": "MAS",
    "DR MGR CHENNAI CTRL": "MAS",
    "C SHIVAJI MAH T": "CSMT",
    "CHHATRAPATI SHIVAJI MAHARAJ TERMINUS": "CSMT",
    "MUMBAI CST": "CSMT",
    "RANI KAMALAPATI": "RKMP",
    "HABIBGANJ": "HBJ",
    "V LAKSHMIBAI JHANSI JHS": "VGLJ",
    "VEERANGANA LAKSHMIBAI": "VGLJ",
    "VIRANGANA LAKSHMIBAI": "VGLJ",
    "DD UPADHYAYA JN": "DDU",
    "PT DEEN DAYAL UPADHYAYA JN": "DDU",
    "PRAYAGRAJ JN": "PRYJ",
    "ALLAHABAD JN": "PRYJ",
    "AYODHYA CANTT": "AYC",
    "AHILYANAGAR": "ANG",
    "AHMADNAGAR": "ANG",
    "SAI P NILAYAM": "SSPN",
    "GANDHINAGAR JPR": "GADJ",
    "BANDRA TERMINUS": "BDTS",
    "H NIZAMUDDIN": "NZM",
    "HAZRAT NIZAMUDDIN": "NZM",
    "GWALIOR": "GWL",
    "BHOPAL JN": "BPL",
    "HOWRAH JN": "HWH",
    "NEW DELHI": "NDLS",
    "MUMBAI CENTRAL": "MMCT",
    "DADAR": "DDR",
    "DADAR WEST": "DDR",
    "DADAR CENTRAL": "DR",
    "BANARAS": "BNRS",
}

_CTKT_NAME_INDEX: Dict[str, str] = {}


def _norm_station_key(raw: str) -> str:
    s = re.sub(r"[^A-Z0-9\s]", " ", raw.upper())
    s = re.sub(r"\bJUNCTION\b", "JN", s)
    s = re.sub(r"\bCANTONMENT\b|\bCANTT\b|\bCANT\b", "CANT", s)
    s = re.sub(r"\bTERMINUS\b|\bTERM\b", "T", s)
    s = re.sub(r"\bCENTRAL\b|\bCTRL\b", "CTRL", s)
    return re.sub(r"\s+", " ", s).strip()


def _get_ctkt_name_index() -> Dict[str, str]:
    global _CTKT_NAME_INDEX
    if _CTKT_NAME_INDEX:
        return _CTKT_NAME_INDEX
    store.ensure_loaded()
    idx: Dict[str, str] = {}
    for code, info in store.stations_by_code.items():
        raw_name = str(info.get("name") or "").strip()
        if not raw_name:
            continue
        idx.setdefault(raw_name.upper(), code)
        idx.setdefault(_norm_station_key(raw_name), code)
        cleaned = _clean_station_display_name(raw_name, code)
        idx.setdefault(_norm_station_key(cleaned), code)
    for alias_name, code in _CTKT_STATION_ALIASES.items():
        idx[_norm_station_key(alias_name)] = code
    _CTKT_NAME_INDEX = idx
    return _CTKT_NAME_INDEX


def _resolve_confirmtkt_station_code(
    raw_name: str,
    sched_codes: List[str],
    sched_cursor: int,
) -> Tuple[str, int]:
    name_up = re.sub(r"\s+", " ", raw_name.strip().upper())
    name_norm = _norm_station_key(raw_name)
    idx = _get_ctkt_name_index()

    # 1. Prefer matching in remaining scheduled route so ambiguous corridor names resolve accurately
    best_code = ""
    best_pos = sched_cursor
    if sched_codes:
        name_tokens = {tok for tok in name_norm.split() if len(tok) >= 3}
        for pos in range(sched_cursor, min(len(sched_codes), sched_cursor + 35)):
            cand_code = sched_codes[pos]
            st_info = store.stations_by_code.get(cand_code)
            if not st_info:
                continue
            cand_raw = str(st_info.get("name") or "")
            cand_norm = _norm_station_key(cand_raw)
            cand_clean = _norm_station_key(_clean_station_display_name(cand_raw, cand_code))
            if (
                name_norm == cand_norm
                or name_norm == cand_clean
                or name_up == cand_raw.upper()
                or _CTKT_STATION_ALIASES.get(name_norm) == cand_code
                or _CTKT_STATION_ALIASES.get(name_up) == cand_code
            ):
                return cand_code, pos + 1
            if name_tokens and cand_norm:
                cand_tokens = {tok for tok in cand_norm.split() if len(tok) >= 3}
                if name_tokens <= cand_tokens or cand_tokens <= name_tokens:
                    best_code = cand_code
                    best_pos = pos + 1
                    break

    if best_code:
        return best_code, best_pos

    # 2. Global station index + alias lookup
    direct = (
        idx.get(name_up)
        or idx.get(name_norm)
        or _CTKT_STATION_ALIASES.get(name_up)
        or _CTKT_STATION_ALIASES.get(name_norm)
        or ""
    )
    return direct, sched_cursor


def _format_hhmm_12h(hhmm: Optional[str]) -> Optional[str]:
    if not hhmm:
        return None
    parts = hhmm.split(":")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        return hhmm
    h = int(parts[0]) % 24
    m = int(parts[1]) % 60
    suffix = "PM" if h >= 12 else "AM"
    h12 = h % 12 or 12
    return f"{h12}:{m:02d} {suffix}"


def _format_ry_journey_date(raw: Any) -> Optional[str]:
    if not raw:
        return None
    text = str(raw).strip()
    for fmt in ("%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def _build_stops_from_railyatri_timetable(
    page_props: Dict[str, Any],
    lts: Dict[str, Any],
) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """Build ordered full stops + lookup metadata from RailYatri `timeTableData`."""
    ttd = page_props.get("timeTableData")
    if not isinstance(ttd, list) or not ttd or not isinstance(ttd[0], dict):
        return [], {}
    route = ttd[0].get("route")
    if not isinstance(route, list) or len(route) < 2:
        return [], {}

    stops: List[Dict[str, Any]] = []
    meta_by_code: Dict[str, Dict[str, Any]] = {}
    total = len(route)

    for idx, entry in enumerate(route):
        if not isinstance(entry, dict):
            continue
        code = str(entry.get("station_code") or "").strip().upper()
        if not code:
            continue
        is_endpoint = idx == 0 or idx == total - 1
        is_stop = is_endpoint or bool(entry.get("stop", True))

        sta_min = entry.get("sta_min")
        std_min = entry.get("std_min")
        today_sta = entry.get("today_sta")

        sa: Optional[str] = None
        sd: Optional[str] = None
        if idx > 0 and isinstance(sta_min, (int, float)) and sta_min >= 0:
            sa = _mins_to_hhmm(int(sta_min))
        elif idx > 0 and isinstance(today_sta, (int, float)) and today_sta > 0:
            sa = _mins_to_hhmm(int(today_sta))
        if idx < total - 1 and isinstance(std_min, (int, float)) and std_min >= 0:
            sd = _mins_to_hhmm(int(std_min))
        if idx == 0 and sd is None and isinstance(today_sta, (int, float)) and today_sta > 0:
            sd = _mins_to_hhmm(int(today_sta))
        if sa is None and not is_endpoint:
            sa = sd
        if sd is None and not is_endpoint:
            sd = sa

        pf = None if not is_stop else _sanitize_platform(entry.get("platform_number"))
        if idx == 0 and pf is None:
            pf = _sanitize_platform(lts.get("platform_number"))

        raw_dist = entry.get("distance_from_source")
        km_val: Optional[int] = None
        if isinstance(raw_dist, (int, float)):
            km_val = int(round(raw_dist))
        elif isinstance(raw_dist, str):
            try:
                km_val = int(round(float(raw_dist)))
            except ValueError:
                km_val = None

        lat_val: Optional[float] = None
        lng_val: Optional[float] = None
        try:
            if entry.get("lat") not in (None, ""):
                lat_val = float(entry["lat"])
            if entry.get("lng") not in (None, ""):
                lng_val = float(entry["lng"])
        except (TypeError, ValueError):
            pass

        meta_by_code[code] = {
            "pf": pf,
            "lat": lat_val,
            "lng": lng_val,
            "km": km_val,
            "sa": sa,
            "sd": sd,
        }
        stops.append({
            "s": code,
            "n": _clean_station_display_name(str(entry.get("station_name") or code), code),
            "sa": sa,
            "sd": sd,
            "aa": None,
            "ad": None,
            "km": km_val,
            "pf": pf,
            "p": "upcoming",
            "ns": not is_stop,
        })

    return stops, meta_by_code


def _parse_railyatri_or_next_data(html: str, train_no: str) -> Optional[Dict[str, Any]]:
    """Parse RailYatri SSR `__NEXT_DATA__` `ltsData` + `timeTableData` into `TrainStatus`."""
    soup = BeautifulSoup(html, _BS_PARSER)
    next_script = soup.find("script", id="__NEXT_DATA__")
    if not next_script or not next_script.string:
        return None

    try:
        blob = json.loads(next_script.string)
        props = (blob.get("props") or {}).get("pageProps") or {}
        lts = props.get("ltsData")
        if not isinstance(lts, dict):
            return None

        prev_list = lts.get("previous_stations") or []
        up_list = lts.get("upcoming_stations") or []
        cur_code = str(lts.get("current_station_code") or "").strip().upper() or None
        journey_date = _format_ry_journey_date(
            lts.get("train_start_date") or props.get("trainStartDate")
        )
        ttd_stops, ttd_meta = _build_stops_from_railyatri_timetable(props, lts)

        raw_delay = lts.get("delay")
        delay_str: Optional[str] = None
        if isinstance(raw_delay, (int, float)):
            delay_str = "Right Time" if raw_delay <= 0 else f"{int(raw_delay)} min late"
        elif isinstance(raw_delay, str) and raw_delay.strip():
            delay_str = raw_delay.strip()

        train_name = str(lts.get("train_name") or train_no).replace("~", "").strip()

        # Handle explicit upstream states when previous/upcoming stations are empty
        if not prev_list and not up_list and not cur_code:
            msg_combo = f"{lts.get('message') or ''} {lts.get('new_message') or ''}".strip()
            msg_low = msg_combo.lower()
            if lts.get("is_cancelled") is True or "cancel" in msg_low:
                return _enrich_payload(
                    train_no=train_no,
                    train_name=train_name,
                    delay_text="Cancelled",
                    stops=ttd_stops if len(ttd_stops) >= 2 else ((store.build_static_status(train_no) or {}).get("stops") or []),
                    current_station=None,
                    source_name="railyatri",
                    live_available=False,
                    live_status_reason="cancelled",
                    journey_date=journey_date,
                    last_updated="",
                    status_message=str(lts.get("new_message") or lts.get("message") or "Train service cancelled").strip(),
                )
            if lts.get("success") is False:
                reason = (
                    "train_not_supported"
                    if any(k in msg_low for k in ("expired", "not found", "does not exist"))
                    else "provider_temporarily_unavailable"
                )
                fallback_stops = ttd_stops
                if len(fallback_stops) < 2:
                    static_fallback = store.build_static_status(train_no)
                    fallback_stops = (static_fallback or {}).get("stops") or []
                return _enrich_payload(
                    train_no=train_no,
                    train_name=train_name,
                    delay_text=(
                        "Train Discontinued"
                        if reason == "train_not_supported"
                        else "Scheduled"
                    ),
                    stops=fallback_stops,
                    current_station=None,
                    source_name="railyatri",
                    live_available=False,
                    live_status_reason=reason,
                    journey_date=journey_date,
                    last_updated="",
                    status_message=str(lts.get("new_message") or lts.get("message") or "").strip() or None,
                )

            if lts.get("is_run_day") is False and len(ttd_stops) >= 2:
                return _enrich_payload(
                    train_no=train_no,
                    train_name=train_name,
                    delay_text="Not Running Today",
                    stops=ttd_stops,
                    current_station=None,
                    source_name="railyatri",
                    live_available=False,
                    live_status_reason="not_running_on_date",
                    journey_date=journey_date,
                    last_updated="",
                    status_message=str(lts.get("new_message") or "Does not run on selected date").strip(),
                )

            if lts.get("at_src") and lts.get("is_run_day") is True and len(ttd_stops) >= 2:
                if bool(lts.get("awaiting_update")):
                    return _enrich_payload(
                        train_no=train_no,
                        train_name=train_name,
                        delay_text="Scheduled",
                        stops=ttd_stops,
                        current_station=None,
                        source_name="railyatri",
                        live_available=False,
                        live_status_reason="awaiting_live_update",
                        journey_date=journey_date,
                        last_updated="",
                        status_message=str(lts.get("new_message") or "Awaiting live update").strip(),
                    )
                origin = ttd_stops[0]
                origin["p"] = "not_departed"
                dep_12h = _format_hhmm_12h(origin.get("sd"))
                src_msg = (
                    f"Yet to start from {origin['n']} • Dep {dep_12h}"
                    if dep_12h
                    else f"Yet to start from {origin['n']}"
                )
                return _enrich_payload(
                    train_no=train_no,
                    train_name=train_name,
                    delay_text=delay_str or "Right Time",
                    stops=ttd_stops,
                    current_station=origin["s"],
                    source_name="railyatri",
                    live_available=True,
                    live_status_reason="not_started_yet",
                    journey_date=journey_date,
                    last_updated="Right now",
                    status_message=src_msg,
                )

            return None

        store.ensure_loaded()
        canonical = store.resolve_canonical_train_no(train_no)
        raw_sched = store.schedules.get(train_no) or store.schedules.get(canonical) or []
        # Map official timetable entries: intermediate stops with sa == sd are pass-through points.
        sched_pass_through: set[str] = set()
        sched_halts: set[str] = set()
        for row_idx, row in enumerate(raw_sched):
            if not (isinstance(row, list) and len(row) >= 3):
                continue
            r_code = str(row[0]).strip().upper()
            r_sa, r_sd = row[1], row[2]
            if row_idx == 0 or row_idx == len(raw_sched) - 1:
                sched_halts.add(r_code)
            elif r_sa and r_sd and str(r_sa) == str(r_sd):
                sched_pass_through.add(r_code)
            else:
                sched_halts.add(r_code)

        main_codes = {
            str(s.get("station_code") or "").strip().upper()
            for s in (*prev_list, *up_list)
            if isinstance(s, dict) and s.get("station_code")
        }
        non_stop_codes = {
            str(ns.get("station_code") or "").strip().upper()
            for s in (*prev_list, *up_list)
            if isinstance(s, dict)
            for ns in (s.get("non_stops") or [])
            if isinstance(ns, dict) and ns.get("station_code")
        }

        stops: List[Dict[str, Any]] = []
        seen_codes = set()

        # 1. Passed stations + pass-through non_stops
        for idx, st in enumerate(prev_list):
            if not isinstance(st, dict):
                continue
            stop_obj = _ry_stop_dict(st, state="departed")
            if stop_obj and stop_obj["s"] not in seen_codes:
                tt_entry = ttd_meta.get(stop_obj["s"])
                if tt_entry and stop_obj.get("pf") is None and tt_entry.get("pf"):
                    stop_obj["pf"] = tt_entry["pf"]
                seen_codes.add(stop_obj["s"])
                stops.append(stop_obj)
            next_anchor = (
                _extract_time(str(prev_list[idx + 1].get("sta") or ""))
                if idx + 1 < len(prev_list)
                else _extract_time(str(lts.get("cur_stn_sta") or ""))
            )
            _append_non_stops(
                stops,
                st.get("non_stops"),
                anchor_start_hhmm=stop_obj["sd"] if stop_obj else None,
                anchor_end_hhmm=next_anchor,
                state="departed",
                seen_codes=seen_codes,
            )

        # 2. Active live current station (if not already emitted)
        cur_is_pass_through = False
        if cur_code and cur_code not in seen_codes:
            seen_codes.add(cur_code)
            cur_name = _clean_station_display_name(
                str(lts.get("current_station_name") or cur_code),
                cur_code,
            )
            cur_sa = _extract_time(str(lts.get("cur_stn_sta") or lts.get("eta") or ""))
            cur_sd = _extract_time(str(lts.get("cur_stn_std") or lts.get("etd") or ""))
            cur_aa = _extract_time(str(lts.get("eta") or ""))
            cur_ad = _extract_time(str(lts.get("etd") or ""))
            tt_cur = ttd_meta.get(cur_code)
            pf = _sanitize_platform(lts.get("platform_number")) or (
                tt_cur.get("pf") if tt_cur else None
            )
            dist = lts.get("distance_from_source")
            km_val = int(dist) if isinstance(dist, (int, float)) else (
                tt_cur.get("km") if tt_cur else None
            )

            at_dstn = bool(lts.get("at_dstn"))
            at_origin = bool(lts.get("at_src")) or (
                len(prev_list) == 0
                and (len(up_list) > 0 or bool(lts.get("next_station_code")))
            )
            equal_sched = bool((cur_sa or cur_sd) and (cur_sa == cur_sd))
            cur_is_pass_through = not at_dstn and not at_origin and (
                cur_code in non_stop_codes
                or (cur_code not in main_codes and cur_code in sched_pass_through and pf is None)
                or (
                    bool(sched_halts)
                    and cur_code not in main_codes
                    and cur_code not in sched_halts
                    and equal_sched
                    and pf is None
                )
            )

            stops.append({
                "s": cur_code,
                "n": cur_name,
                "sa": cur_sa or cur_sd,
                "sd": cur_sd or cur_sa,
                "aa": cur_aa,
                "ad": cur_ad if str(lts.get("status") or "").strip().upper() == "D" else cur_ad,
                "km": km_val,
                "pf": None if cur_is_pass_through else pf,
                "p": "passing"
                if cur_is_pass_through
                else (
                    "destination_reached"
                    if at_dstn
                    else (
                        "departed"
                        if str(lts.get("status") or "").strip().upper() == "D" and not at_origin
                        else "arrived"
                    )
                ),
                "ns": cur_is_pass_through,
            })
        elif cur_code:
            for existing in stops:
                if existing.get("s") == cur_code and existing.get("ns") is True:
                    cur_is_pass_through = True
                    existing["p"] = "passing"
                    break

        # 3. Upcoming stations + pass-through non_stops
        for idx, st in enumerate(up_list):
            if not isinstance(st, dict):
                continue
            stop_obj = _ry_stop_dict(st, state="upcoming")
            if stop_obj and stop_obj["s"] not in seen_codes:
                tt_entry = ttd_meta.get(stop_obj["s"])
                if tt_entry and stop_obj.get("pf") is None and tt_entry.get("pf"):
                    stop_obj["pf"] = tt_entry["pf"]
                seen_codes.add(stop_obj["s"])
                stops.append(stop_obj)
            next_anchor = (
                _extract_time(str(up_list[idx + 1].get("sta") or ""))
                if idx + 1 < len(up_list)
                else None
            )
            _append_non_stops(
                stops,
                st.get("non_stops"),
                anchor_start_hhmm=stop_obj["sd"] if stop_obj else None,
                anchor_end_hhmm=next_anchor,
                state="upcoming",
                seen_codes=seen_codes,
            )

        if len(stops) < 2:
            return None

        enriched = _enrich_payload(
            train_no=train_no,
            train_name=train_name,
            delay_text=delay_str,
            stops=stops,
            current_station=cur_code,
            source_name="railyatri",
            journey_date=journey_date,
        )
        if enriched is not None:
            if isinstance(lts.get("cur_stn_lat"), (int, float)):
                enriched["lat"] = float(lts["cur_stn_lat"])
            if isinstance(lts.get("cur_stn_lng"), (int, float)):
                enriched["lng"] = float(lts["cur_stn_lng"])
            if lts.get("status_as_of"):
                enriched["lu"] = str(lts["status_as_of"])
                stale_mins = _parse_stale_minutes(enriched["lu"])
                if stale_mins is not None and stale_mins > 45:
                    enriched["_stale_minutes"] = stale_mins

            # Compute rich live statusMessage ("2 km to Bhilad" / "Arrived ..." / "Departed ...")
            st_flag = str(lts.get("status") or "").strip().upper()
            raw_cur_name = str(lts.get("current_station_name") or "").replace("~", "").strip().rstrip("'\" ")
            cur_title = (
                _clean_station_display_name(raw_cur_name, cur_code or "")
                if re.search(r"[A-Za-z0-9]{2,}", raw_cur_name)
                else _clean_station_display_name("", cur_code or "")
            )
            ahead_km = lts.get("ahead_distance")
            next_name = (
                _clean_station_display_name(
                    str(up_list[0].get("station_name") or ""),
                    str(up_list[0].get("station_code") or ""),
                )
                if up_list and isinstance(up_list[0], dict)
                else ""
            )
            if cur_is_pass_through and cur_title:
                if isinstance(ahead_km, (int, float)) and ahead_km > 0 and next_name:
                    dist_int = int(round(ahead_km))
                    enriched["statusMessage"] = (
                        f"{dist_int} km to {next_name}"
                        if dist_int >= 1
                        else f"Passing {cur_title}"
                    )
                else:
                    enriched["statusMessage"] = f"Passing {cur_title}"
            elif st_flag == "A" and cur_title:
                enriched["statusMessage"] = f"Arrived {cur_title}"
            elif isinstance(ahead_km, (int, float)) and ahead_km > 0 and next_name:
                dist_int = int(round(ahead_km))
                if dist_int >= 1:
                    enriched["statusMessage"] = f"{dist_int} km to {next_name}"
                elif cur_title:
                    enriched["statusMessage"] = f"Departed {cur_title}"
            elif cur_title:
                enriched["statusMessage"] = f"Departed {cur_title}" if st_flag == "D" else f"At {cur_title}"
        return enriched
    except Exception as exc:
        logger.warning("RailYatri __NEXT_DATA__ parse error for %s: %s", train_no, exc)
        return None


def _parse_confirmtkt_html(html: str, train_no: str) -> Optional[Dict[str, Any]]:
    """Parse ConfirmTkt SSR HTML station blocks as backup live source."""
    soup = BeautifulSoup(html, _BS_PARSER)
    st_divs = soup.select('div[class*="_station_"]')
    if len(st_divs) < 2:
        return None

    store.ensure_loaded()
    canonical = store.resolve_canonical_train_no(train_no)
    raw_sched = store.schedules.get(train_no) or store.schedules.get(canonical) or []
    sched_codes = [str(r[0]).strip().upper() for r in raw_sched if isinstance(r, list) and r]
    sched_cursor = 0

    stops: List[Dict[str, Any]] = []
    current_station: Optional[str] = None
    delay_text: Optional[str] = None
    passed_count = 0
    seen_codes: set[str] = set()

    for div in st_divs:
        text = div.get_text(" ", strip=True)
        classes = " ".join(div.get("class") or []).lower()
        passed = "stationpassed" in classes or "passed" in classes
        current = "current" in classes or "active" in classes

        tm = re.search(r"\b(\d{1,2}:\d{2})\b", text)
        hhmm = tm.group(1) if tm else None
        raw_name = re.split(r"(?:Delay by|Right Time|On Time|Day \d+)", text, maxsplit=1)[0].strip()
        if not raw_name:
            continue

        name_low = raw_name.lower()
        if any(tok in name_low for tok in ("arrives", "departs", "station date")):
            continue

        dm = re.search(r"(Delay by \d+\s*min|Right Time|On Time)", text, re.I)
        if dm and (current or passed or not delay_text):
            delay_text = dm.group(1)

        code, sched_cursor = _resolve_confirmtkt_station_code(raw_name, sched_codes, sched_cursor)
        if not code or code in seen_codes:
            continue
        seen_codes.add(code)

        if passed:
            passed_count += 1
        at_sched_origin = not sched_codes or code == sched_codes[0]
        is_not_started = (
            current
            and passed_count == 0
            and len(stops) == 0
            and at_sched_origin
            and (
                not delay_text
                or "right time" in delay_text.lower()
                or "on time" in delay_text.lower()
            )
        )
        state = (
            "not_departed"
            if is_not_started
            else ("arrived" if current else ("departed" if passed else "upcoming"))
        )
        if state in ("arrived", "departed", "not_departed"):
            current_station = code

        stops.append({
            "s": code,
            "n": _clean_station_display_name(raw_name, code),
            "sa": hhmm,
            "sd": hhmm,
            "aa": hhmm if passed or (current and not is_not_started) else None,
            "ad": hhmm if passed else None,
            "km": None,
            "pf": None,
            "p": state,
            "ns": False,
        })

    if not current_station:
        return None

    now_ist = datetime.now(_IST)
    now_mins = now_ist.hour * 60 + now_ist.minute
    cur_idx = next(
        (i for i, st in enumerate(stops) if st.get("s") == current_station),
        -1,
    )
    if cur_idx > 0:
        for i in range(cur_idx):
            if stops[i].get("p") in ("upcoming", "not_departed", ""):
                stops[i]["p"] = "departed"
                stops[i]["aa"] = stops[i].get("aa") or stops[i].get("sa")
                stops[i]["ad"] = stops[i].get("ad") or stops[i].get("sd")
        if stops[cur_idx].get("p") == "not_departed":
            stops[cur_idx]["p"] = "arrived"
            stops[cur_idx]["aa"] = stops[cur_idx].get("aa") or stops[cur_idx].get("sa")

    status_msg: Optional[str] = None
    reason: Optional[str] = None
    if cur_idx == 0 and stops[0].get("p") == "not_departed":
        dep_mins = _hhmm_to_mins(stops[0].get("sd"))
        # If ConfirmTkt shows 0 passed stops and "Right Time" past scheduled departure,
        # live running data hasn't started flowing yet — do not misreport as live at origin.
        if dep_mins is not None and now_mins > dep_mins + 5:
            return _enrich_payload(
                train_no=train_no,
                train_name=train_no,
                delay_text="Scheduled",
                stops=stops,
                current_station=None,
                source_name="confirmtkt_ssr",
                live_available=False,
                live_status_reason="awaiting_live_update",
                journey_date=now_ist.strftime("%Y-%m-%d"),
                last_updated="",
                status_message=f"Awaiting live update after {_format_hhmm_12h(stops[0].get('sd')) or stops[0].get('sd')} departure",
            )
        reason = "not_started_yet"
        dep_12h = _format_hhmm_12h(stops[0].get("sd"))
        status_msg = (
            f"Yet to start from {stops[0]['n']} • Dep {dep_12h}"
            if dep_12h
            else f"Yet to start from {stops[0]['n']}"
        )
    elif 0 <= cur_idx < len(stops):
        cur_stop = stops[cur_idx]
        cur_state = cur_stop.get("p")
        if cur_state == "departed":
            status_msg = f"Departed {cur_stop['n']}"
        elif cur_state in ("arrived", "destination_reached"):
            status_msg = f"Arrived {cur_stop['n']}"

    return _enrich_payload(
        train_no=train_no,
        train_name=train_no,
        delay_text=delay_text,
        stops=stops,
        current_station=current_station,
        source_name="confirmtkt_ssr",
        live_status_reason=reason,
        journey_date=now_ist.strftime("%Y-%m-%d"),
        status_message=status_msg,
    )


async def _run_source(
    source_name: str,
    url: str,
    parser: Callable[[str, str], Optional[Dict[str, Any]]],
    train_no: str,
    *,
    referer: Optional[str] = None,
    timeout_sec: float = PER_SOURCE_TIMEOUT_SEC,
    retry_on_timeout: bool = False,
) -> SourceProbeResult:
    global _RUNNINGSTATUS_BLOCKED_UNTIL, _RAILRADAR_BLOCKED_UNTIL
    store.ensure_loaded()
    norm_tn = train_no.strip().upper()
    source_category = (
        "local"
        if (norm_tn in store.local_trains_by_no or bool(re.match(r"^[69]\d{4}$", norm_tn)))
        else "express"
    )
    t0 = time.perf_counter()
    client = get_http_client()
    status_code: Optional[int] = None
    attempts = 2 if retry_on_timeout else 1

    for attempt in range(attempts):
        attempt_timeout = min(timeout_sec, 3.2) if retry_on_timeout and attempt == 0 else timeout_sec
        try:
            resp = await asyncio.wait_for(
                client.get(
                    url,
                    headers=build_browser_headers(
                        referer=referer,
                        accept_json=(source_name == "railradar"),
                    ),
                ),
                timeout=attempt_timeout,
            )
            status_code = resp.status_code
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            if resp.status_code >= 400:
                if source_name == "runningstatus_in" and resp.status_code in (403, 429):
                    _RUNNINGSTATUS_BLOCKED_UNTIL = time.monotonic() + 3600.0
                if source_name == "railradar":
                    if resp.status_code == 429:
                        if (
                            retry_on_timeout
                            and attempt + 1 < attempts
                            and not is_railradar_rate_limited()
                        ):
                            await asyncio.sleep(0.35)
                            continue
                        _RAILRADAR_BLOCKED_UNTIL = time.monotonic() + 12.0
                    elif resp.status_code == 422:
                        static_nr = store.build_static_status(train_no)
                        day_label = ""
                        try:
                            day_label = f" ({datetime.strptime(url.split('date=')[-1][:10], '%Y-%m-%d').strftime('%a, %d %b')})"
                        except Exception:
                            pass
                        if isinstance(static_nr, dict):
                            static_nr["liveAvailable"] = False
                            static_nr["dl"] = "Not Running Today"
                            static_nr["liveStatusReason"] = "not_running_on_date"
                            static_nr["statusMessage"] = (
                                f"Does not run on selected date{day_label} • Showing scheduled route"
                            )
                            static_nr["source"] = "railradar"
                        return SourceProbeResult(
                            source=source_name,
                            ok=False,
                            status_code=status_code,
                            latency_ms=latency_ms,
                            stops_count=len((static_nr or {}).get("stops") or []),
                            error="not_running_on_date",
                            authoritative=False,
                            payload=static_nr,
                        )
                err_txt = f"HTTP {resp.status_code}"
                source_health.record(
                    source_name,
                    outcome="error",
                    category=source_category,
                    latency_ms=latency_ms,
                    status_code=status_code,
                    error=err_txt,
                )
                return SourceProbeResult(
                    source=source_name,
                    ok=False,
                    status_code=status_code,
                    latency_ms=latency_ms,
                    error=err_txt,
                )
            raw_body = resp.text
            if len(raw_body) > 15_000:
                parsed = await run_in_parse_executor(parser, raw_body, train_no)
            else:
                parsed = parser(raw_body, train_no)
            if not parsed or not parsed.get("stops"):
                err_txt = "Parsed 0 stops (unexpected HTML layout or anti-bot challenge)"
                source_health.record(
                    source_name,
                    outcome="error",
                    category=source_category,
                    latency_ms=latency_ms,
                    status_code=status_code,
                    error=err_txt,
                )
                return SourceProbeResult(
                    source=source_name,
                    ok=False,
                    status_code=status_code,
                    latency_ms=latency_ms,
                    error=err_txt,
                )
            if not _is_valid_payload_for_train(train_no, parsed):
                err_txt = "Mismatched local timetable schedule rejected"
                source_health.record(
                    source_name,
                    outcome="mismatched",
                    category=source_category,
                    latency_ms=latency_ms,
                    status_code=status_code,
                    error=err_txt,
                )
                return SourceProbeResult(
                    source=source_name,
                    ok=False,
                    status_code=status_code,
                    latency_ms=latency_ms,
                    error=err_txt,
                )
            is_live = bool(parsed.get("liveAvailable"))
            reason = str(parsed.get("liveStatusReason") or "")
            unverified_cancel = bool(parsed.get("_unverified_cancel"))
            norm_tn = train_no.strip().upper()
            known_in_db = (
                norm_tn in store.local_trains_by_no
                or norm_tn in store.trains_by_no
            )
            # RailYatri falsely emits "train_not_supported" ("expired") for valid AC locals
            # and renumbered Express trains; keep non-authoritative when train is in our DB.
            is_auth_negative = (
                not is_live
                and not unverified_cancel
                and (
                    reason == "not_running_on_date"
                    or (reason == "cancelled" and source_name == "railradar")
                    or (reason == "train_not_supported" and not known_in_db)
                )
            )
            if is_live:
                stale_mins = parsed.get("_stale_minutes")
                if isinstance(stale_mins, int) and stale_mins > 45:
                    source_health.record(
                        source_name,
                        outcome="stale",
                        category=source_category,
                        latency_ms=latency_ms,
                        status_code=status_code,
                        error=f"Stale feed ({stale_mins} min old)",
                    )
                elif parsed.get("_shallow"):
                    source_health.record(
                        source_name,
                        outcome="shallow",
                        category=source_category,
                        latency_ms=latency_ms,
                        status_code=status_code,
                    )
                else:
                    source_health.record(
                        source_name,
                        outcome="ok",
                        category=source_category,
                        latency_ms=latency_ms,
                        status_code=status_code,
                    )
            elif is_auth_negative:
                source_health.record(
                    source_name,
                    outcome="authoritative_inactive",
                    category=source_category,
                    latency_ms=latency_ms,
                    status_code=status_code,
                )
            return SourceProbeResult(
                source=source_name,
                ok=is_live,
                status_code=status_code,
                latency_ms=latency_ms,
                stops_count=len(parsed["stops"]),
                live_detected=is_live,
                current_station=parsed.get("cs"),
                delay=parsed.get("dl"),
                error=reason if not is_live and reason else None,
                authoritative=is_auth_negative,
                payload=parsed,
            )
        except asyncio.TimeoutError:
            if record_client_timeout():
                client = get_http_client()
            if attempt + 1 < attempts:
                continue
            lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            err_txt = f"Timeout after {timeout_sec}s"
            source_health.record(
                source_name,
                outcome="error",
                category=source_category,
                latency_ms=lat_ms,
                status_code=status_code,
                error=err_txt,
            )
            return SourceProbeResult(
                source=source_name,
                ok=False,
                status_code=status_code,
                latency_ms=lat_ms,
                error=err_txt,
            )
        except Exception as exc:
            if isinstance(exc, httpx.TransportError):
                schedule_http_pool_reset()
                client = get_http_client()
            if attempt + 1 < attempts:
                continue
            lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            err_txt = f"{type(exc).__name__}: {exc}"
            source_health.record(
                source_name,
                outcome="error",
                category=source_category,
                latency_ms=lat_ms,
                status_code=status_code,
                error=err_txt,
            )
            return SourceProbeResult(
                source=source_name,
                ok=False,
                status_code=status_code,
                latency_ms=lat_ms,
                error=err_txt,
            )

    return SourceProbeResult(
        source=source_name,
        ok=False,
        status_code=status_code,
        latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        error="Exhausted retries",
    )


def _adapter_specs(
    train_no: str,
    journey_dt: datetime,
    *,
    for_debug: bool = False,
) -> List[Tuple[str, Callable[[], Awaitable[SourceProbeResult]]]]:
    clean_no = train_no.strip().upper()
    ntes_date = journey_dt.strftime("%d-%m-%Y")
    date_key = journey_dt.strftime("%Y-%m-%d")
    today_date = datetime.now(_IST).date()
    day_diff = max(0, min(3, (today_date - journey_dt.date()).days))

    rr_url = f"https://railradar.in/api/v1/trains/{clean_no}/live?date={date_key}"
    ntes_url = (
        "https://enquiry.indianrail.gov.in/mntes/q"
        f"?opt=RunningStatus&subOpt=showRunSts"
        f"&trainNo={clean_no}&journeyDate={ntes_date}&boardingStationCode="
    )
    ry_url = f"https://www.railyatri.in/live-train-status/{clean_no}?start_day={day_diff}"
    ctkt_url = f"https://www.confirmtkt.com/train-running-status/{clean_no}"
    rs_url = f"https://runningstatus.in/status/{clean_no}"

    store.ensure_loaded()
    is_local = clean_no in store.local_trains_by_no or bool(re.match(r"^[69]\d{4}$", clean_no))

    specs: List[Tuple[str, Callable[[], Awaitable[SourceProbeResult]]]] = []

    def _add_railyatri() -> None:
        specs.append((
            "railyatri",
            lambda: _run_source(
                "railyatri",
                ry_url,
                _parse_railyatri_or_next_data,
                clean_no,
                referer="https://www.railyatri.in/",
                retry_on_timeout=False,
            ),
        ))

    def _add_railradar() -> None:
        is_fast_board = _FAST_BOARD_CTX.get()
        if for_debug or not is_fast_board or time.monotonic() >= _RAILRADAR_BLOCKED_UNTIL:
            cat = "local" if is_local else "express"
            can_retry = (
                not is_fast_board
                and not for_debug
                and not is_railradar_rate_limited()
                and source_health.get_status("railradar", category=cat) != "down"
            )
            specs.append((
                "railradar",
                lambda: _run_source(
                    "railradar",
                    rr_url,
                    lambda txt, tn: _parse_railradar_live(txt, tn, expected_date_key=date_key),
                    clean_no,
                    referer="https://railradar.in/",
                    retry_on_timeout=can_retry,
                ),
            ))

    if is_local:
        _add_railradar()
        # Mumbai 9xxxx EMUs always fail RailYatri timetable matching; keep it for 6xxxx MEMUs/debug.
        if for_debug or not clean_no.startswith("9"):
            _add_railyatri()
    else:
        _add_railradar()
        _add_railyatri()

    # ConfirmTkt SSR serves today's Express departure instance without date query support.
    if for_debug or (not is_local and day_diff == 0):
        specs.append((
            "confirmtkt_ssr",
            lambda: _run_source(
                "confirmtkt_ssr",
                ctkt_url,
                _parse_confirmtkt_html,
                clean_no,
                referer="https://www.confirmtkt.com/",
            ),
        ))
    if for_debug:
        specs.append((
            "ntes_direct",
            lambda: _run_source(
                "ntes_direct",
                ntes_url,
                _parse_ntes_html,
                clean_no,
                referer="https://enquiry.indianrail.gov.in/mntes/",
            ),
        ))
    is_fast_board = _FAST_BOARD_CTX.get()
    if for_debug or (
        not is_local
        and not is_fast_board
        and day_diff == 0
        and time.monotonic() >= _RUNNINGSTATUS_BLOCKED_UNTIL
    ):
        specs.append((
            "runningstatus_in",
            lambda: _run_source(
                "runningstatus_in",
                rs_url,
                _parse_runningstatus_html,
                clean_no,
                referer="https://runningstatus.in/",
            ),
        ))
    return specs


async def _delayed_run(delay_sec: float, fn: Callable[[], Awaitable[SourceProbeResult]]) -> SourceProbeResult:
    if delay_sec > 0:
        await asyncio.sleep(delay_sec)
    return await fn()


def _is_shallow_not_started_probe(probe: SourceProbeResult) -> bool:
    """Return True for sparse, truncated, or stale probes that should not abort richer sources."""
    if not probe.ok or probe.payload is None:
        return False
    payload = probe.payload
    if payload.get("_shallow"):
        return True
    reason = str(payload.get("liveStatusReason") or "")
    stale_mins = payload.get("_stale_minutes")
    if (
        isinstance(stale_mins, int)
        and stale_mins > 45
        and reason not in ("not_started_yet", "destination_reached")
    ):
        return True
    if probe.source == "confirmtkt_ssr":
        if reason == "not_started_yet" or probe.stops_count <= 6:
            return True
        tn = str(payload.get("tn") or "").strip().upper()
        if tn and len(store.schedules.get(tn, [])) >= 20 and probe.stops_count <= 10:
            return True
    return reason == "not_started_yet" and probe.stops_count <= 6


def _strip_internal_fields(payload: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(payload, dict):
        return payload
    for key in ("_shallow", "_stale_minutes", "_unverified_cancel"):
        payload.pop(key, None)
    return payload


def _parse_iso_lu(raw_lu: Any) -> Optional[datetime]:
    if not raw_lu:
        return None
    text = str(raw_lu).strip()
    if "T" not in text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_IST)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _current_stop_idx_for_payload(payload: Dict[str, Any]) -> int:
    stops = payload.get("stops") or []
    if not isinstance(stops, list) or not stops:
        return -1
    cs = _canon_local_code(payload.get("cs"))
    if cs:
        for i, st in enumerate(stops):
            if _canon_local_code(st.get("s")) == cs:
                return i
    last_dep = -1
    for i, st in enumerate(stops):
        state = str(st.get("p") or "").strip().lower()
        if state in ("arrived", "passing", "destination_reached", "not_departed"):
            return i
        if state == "departed":
            last_dep = i
    return last_dep


def _stops_agree(p_payload: Dict[str, Any], q_payload: Dict[str, Any]) -> int:
    """Return agreement strength: 2 = same station, 1 = within ±1 stop, 0 = disagree."""
    cs_p = _canon_local_code(p_payload.get("cs"))
    cs_q = _canon_local_code(q_payload.get("cs"))
    if not cs_p or not cs_q:
        return 0
    if cs_p == cs_q:
        return 2
    stops_p = p_payload.get("stops") or []
    idx_p = _current_stop_idx_for_payload(p_payload)
    if idx_p >= 0:
        for j, st in enumerate(stops_p):
            if _canon_local_code(st.get("s")) == cs_q:
                return 1 if abs(idx_p - j) <= 1 else 0
    return 0


def choose_best_live_candidate(
    candidates: List[SourceProbeResult],
) -> Tuple[SourceProbeResult, bool]:
    """Score multiple live probes using freshness, progress, consensus, and source health."""
    if len(candidates) == 1:
        return candidates[0], False

    rich_peers = [
        c for c in candidates
        if not _is_shallow_not_started_probe(c) and c.payload is not None
    ]

    best_probe = candidates[0]
    best_score = float("-inf")
    best_agreements = 0

    for probe in candidates:
        payload = probe.payload or {}
        stops = payload.get("stops") or []
        reason = str(payload.get("liveStatusReason") or "")
        stale_mins = payload.get("_stale_minutes")
        cur_idx = _current_stop_idx_for_payload(payload)
        observed_actuals = sum(
            1 for st in stops
            if isinstance(st, dict) and (st.get("aa") or st.get("ad"))
        )
        msg = str(payload.get("statusMessage") or payload.get("msg") or "").lower()

        score = 0.0
        if isinstance(stale_mins, int):
            score -= min(stale_mins, 600) * 1.5
            if stale_mins > 45:
                score -= 400.0
        if _is_shallow_not_started_probe(probe):
            score -= 500.0

        if reason == "destination_reached" or bool(payload.get("journeyCompleted")):
            score += 35.0
        elif reason == "not_started_yet":
            # Penalize stale "not started" if a healthy fresh peer already departed origin
            contradicted = any(
                peer is not probe
                and peer.payload is not None
                and str(peer.payload.get("liveStatusReason") or "") != "not_started_yet"
                and _current_stop_idx_for_payload(peer.payload) >= 1
                for peer in rich_peers
            )
            if contradicted:
                score -= 120.0

        if cur_idx >= 0 and len(stops) > 1:
            score += (cur_idx / max(len(stops) - 1, 1)) * 40.0

        score += min(len(stops), 25) * 0.6
        score += min(observed_actuals, 10) * 1.5
        if "km to " in msg or "passing " in msg:
            score += 10.0

        lu_self = _parse_iso_lu(payload.get("lu"))
        agree_hits = 0
        if not _is_shallow_not_started_probe(probe):
            for peer in rich_peers:
                if peer is probe or peer.payload is None:
                    continue
                agree = _stops_agree(payload, peer.payload)
                if agree == 2:
                    score += 45.0
                    agree_hits += 1
                elif agree == 1:
                    score += 20.0
                    agree_hits += 1
                if lu_self is not None:
                    lu_peer = _parse_iso_lu(peer.payload.get("lu"))
                    if lu_peer is not None:
                        gap_sec = abs((lu_self - lu_peer).total_seconds())
                        if 120 < gap_sec < 86400:
                            score += 18.0 if lu_self > lu_peer else -18.0

        score += 15.0 * source_health.get_score(probe.source)
        if score > best_score:
            best_score = score
            best_probe = probe
            best_agreements = agree_hits

    return best_probe, best_agreements > 0


async def fetch_live_raced(
    train_no: str,
    journey_dt: Optional[datetime] = None,
    *,
    fast_board: bool = False,
) -> Optional[Dict[str, Any]]:
    """Race multiple live sources with 2-source cross-verify, freshness rank, and dynamic health ordering.

    When `fast_board=True` (used by multi-train list/board enrichment), returns as soon as the
    first healthy rich source succeeds without waiting the extra 0.65s peer cross-verify window.
    """
    dt = journey_dt or datetime.now(_IST)
    clean_no = train_no.strip().upper()
    store.ensure_loaded()
    is_local = clean_no in store.local_trains_by_no or bool(re.match(r"^[69]\d{4}$", clean_no))
    token = _FAST_BOARD_CTX.set(fast_board)
    try:
        specs = _adapter_specs(clean_no, dt, for_debug=False)
    finally:
        _FAST_BOARD_CTX.reset(token)
    delays = source_health.compute_race_delays(
        is_local=is_local,
        available_sources=[name for name, _ in specs],
        min_secondary_delay=1.0 if (fast_board and is_local) else 0.0,
    )
    tasks = [
        asyncio.create_task(
            _delayed_run(delays.get(name, 0.5), fn),
            name=name,
        )
        for name, fn in specs
    ]

    pending = set(tasks)
    rich_ok_probes: List[SourceProbeResult] = []
    shallow_ok_probes: List[SourceProbeResult] = []
    winner: Optional[Dict[str, Any]] = None
    best_unavailable: Optional[Dict[str, Any]] = None
    probe_errors: List[str] = []
    probe_status_codes: List[Optional[int]] = []

    loop = asyncio.get_running_loop()
    overall_deadline = loop.time() + (
        4.6 if fast_board else (PER_SOURCE_TIMEOUT_SEC + 1.0)
    )
    cross_verify_deadline: Optional[float] = None
    fast_board_done = False

    try:
        while pending:
            now_mono = loop.time()
            active_deadline = (
                min(overall_deadline, cross_verify_deadline)
                if cross_verify_deadline is not None
                else overall_deadline
            )
            wait_timeout = max(0.0, active_deadline - now_mono)
            if wait_timeout <= 0.0:
                break
            done, pending = await asyncio.wait(
                pending,
                timeout=wait_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                break
            for finished in done:
                try:
                    probe = finished.result()
                except Exception as exc:
                    probe_errors.append(str(exc))
                    continue
                probe_status_codes.append(probe.status_code)
                if probe.ok and probe.payload is not None:
                    if _is_shallow_not_started_probe(probe):
                        shallow_ok_probes.append(probe)
                    else:
                        rich_ok_probes.append(probe)
                        cat_key = "local" if is_local else "express"
                        if fast_board and source_health.get_status(probe.source, category=cat_key) != "down":
                            fast_board_done = True
                            break
                        if len(rich_ok_probes) >= 2:
                            break
                        if cross_verify_deadline is None:
                            has_healthy_peer = any(
                                source_health.get_status(t.get_name(), category=cat_key) != "down"
                                for t in pending
                            )
                            if has_healthy_peer:
                                cross_verify_deadline = loop.time() + (
                                    0.25 if fast_board else (0.35 if is_local else CROSS_VERIFY_WINDOW_SEC)
                                )
                            else:
                                fast_board_done = True
                                break
                    continue
                if probe.authoritative and probe.payload is not None and not rich_ok_probes:
                    winner = probe.payload
                    break
                if probe.payload is not None:
                    # Prefer awaiting/not_running/non-cancelled over unverified cancelled stubs
                    if best_unavailable is None or best_unavailable.get("_unverified_cancel"):
                        best_unavailable = probe.payload
                if probe.error:
                    probe_errors.append(f"{probe.source}:{probe.error}")
            if winner is not None or fast_board_done or len(rich_ok_probes) >= 2:
                break
            if cross_verify_deadline is not None and len(rich_ok_probes) >= 1 and not pending:
                break
    finally:
        for leftover in pending:
            leftover.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    meta = store.trains_by_no.get(clean_no) or store.trains_by_no.get(
        store.resolve_canonical_train_no(clean_no)
    )
    known_in_db = (
        clean_no in store.trains_by_no
        or clean_no in store.local_trains_by_no
        or store.resolve_canonical_train_no(clean_no) != clean_no
    )
    is_special_or_legacy = clean_no.startswith("0") or bool((meta or {}).get("legacy"))

    def _refine_unavailable(payload: Dict[str, Any]) -> Dict[str, Any]:
        reason = str(payload.get("liveStatusReason") or "").strip()
        if reason == "train_not_supported":
            if not known_in_db:
                payload["liveStatusReason"] = "invalid_train_number"
                payload["statusMessage"] = (
                    f"Train {clean_no} not found in active Indian Railways directory"
                )
            elif is_special_or_legacy:
                payload["liveStatusReason"] = "discontinued_special_train"
                payload["statusMessage"] = (
                    "Seasonal/Special train inactive or discontinued • Showing archived schedule"
                )
            else:
                # Active train in our verified directory (e.g. Mumbai Local 92241 or Express):
                # upstream RailYatri "expired" / empty probe must NEVER masquerade as "Live Not Supported".
                payload["liveStatusReason"] = "provider_temporarily_unavailable"
                payload["statusMessage"] = (
                    "Live railway feeds temporarily unavailable • Tap Retry"
                )
        elif reason == "cancelled" and not payload.get("statusMessage"):
            payload["statusMessage"] = (
                "Train service cancelled by Indian Railways • Showing scheduled route"
            )
        return _strip_internal_fields(payload)  # type: ignore[return-value]

    if rich_ok_probes:
        chosen_probe, cross_verified = choose_best_live_candidate(rich_ok_probes)
        chosen_payload = _strip_internal_fields(chosen_probe.payload)
        if isinstance(chosen_payload, dict):
            chosen_payload["verifiedSources"] = list(
                dict.fromkeys(p.source for p in (rich_ok_probes + shallow_ok_probes))
            )
            chosen_payload["crossVerified"] = cross_verified
        return chosen_payload

    if winner is not None:
        return _refine_unavailable(winner) if not winner.get("liveAvailable") else _strip_internal_fields(winner)

    if shallow_ok_probes:
        chosen_probe, cross_verified = choose_best_live_candidate(shallow_ok_probes)
        chosen_payload = _strip_internal_fields(chosen_probe.payload)
        if isinstance(chosen_payload, dict):
            chosen_payload["verifiedSources"] = list(
                dict.fromkeys(p.source for p in shallow_ok_probes)
            )
            chosen_payload["crossVerified"] = cross_verified
        return chosen_payload
    if best_unavailable is not None:
        return _refine_unavailable(best_unavailable)
    if probe_errors:
        logger.warning(
            "Live race failed for train=%s: %s",
            train_no,
            "; ".join(probe_errors),
        )
        timeout_count = sum(1 for e in probe_errors if "Timeout" in e or "WriteError" in e)
        if timeout_count >= 2:
            schedule_http_pool_reset()
        # Classify network / rate-limit / not-found failure explicitly onto static schedule
        has_rate_limit = any(c in (429, 403) for c in probe_status_codes) or any(
            "429" in e or "HTTP 403" in e for e in probe_errors
        )
        all_not_found = all(
            ("404" in e or "train_not_supported" in e or "Parsed 0 stops" in e)
            for e in probe_errors
        ) and not any("Timeout" in e or "429" in e for e in probe_errors)
        static_fb = store.build_static_status(clean_no)
        if static_fb is not None:
            static_fb["journeyDate"] = dt.strftime("%Y-%m-%d")
            if all_not_found:
                if is_special_or_legacy:
                    static_fb["liveStatusReason"] = "discontinued_special_train"
                    static_fb["statusMessage"] = (
                        "Seasonal/Special train inactive or discontinued • Showing archived schedule"
                    )
                elif known_in_db:
                    static_fb["liveStatusReason"] = "provider_temporarily_unavailable"
                    static_fb["statusMessage"] = (
                        "Live railway feeds temporarily unavailable • Tap Retry"
                    )
                else:
                    static_fb["liveStatusReason"] = "train_not_supported"
                    static_fb["statusMessage"] = (
                        "Live telemetry not published by railway feeds today • Showing scheduled route"
                    )
            elif has_rate_limit:
                static_fb["liveStatusReason"] = "rate_limited"
                static_fb["statusMessage"] = (
                    "Live feeds temporarily rate-limited • Tap Retry in a moment"
                )
            else:
                static_fb["liveStatusReason"] = "provider_temporarily_unavailable"
                static_fb["statusMessage"] = (
                    "Upstream live railway feeds timed out • Tap Retry"
                )
            return static_fb
    return None


async def debug_all_sources(
    train_no: str,
    journey_dt: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Run all adapters concurrently and report status_code, latency_ms, and errors."""
    dt = journey_dt or datetime.now(_IST)
    specs = _adapter_specs(train_no, dt, for_debug=True)
    results = await asyncio.gather(*(fn() for _, fn in specs), return_exceptions=True)
    diagnostics: List[Dict[str, Any]] = []
    for (name, _), res in zip(specs, results):
        if isinstance(res, SourceProbeResult):
            diagnostics.append(res.to_debug_dict())
        else:
            diagnostics.append({
                "source": name,
                "ok": False,
                "status_code": None,
                "latency_ms": 0.0,
                "stops_count": 0,
                "live_detected": False,
                "error": str(res),
            })
    return diagnostics


_RR_DAY_CODE = {
    "mon": "MON",
    "tue": "TUE",
    "wed": "WED",
    "thu": "THU",
    "fri": "FRI",
    "sat": "SAT",
    "sun": "SUN",
}


def _format_railradar_run_days(run_days: Any) -> str:
    if not isinstance(run_days, list) or not run_days:
        return ""
    norm = [
        _RR_DAY_CODE[str(d).strip().lower()]
        for d in run_days
        if str(d).strip().lower() in _RR_DAY_CODE
    ]
    if len(norm) == 7:
        return "Daily"
    return ",".join(norm)


async def fetch_railradar_search_trains(
    query: str,
    limit: int = 30,
) -> List[Dict[str, Any]]:
    """Fallback live search on RailRadar when offline 5,325-train index misses a train."""
    q = query.strip()
    if len(q) < 2:
        return []
    client = get_http_client()
    headers = build_browser_headers(referer="https://railradar.in/")
    try:
        resp = await client.get(
            "https://railradar.in/api/v1/trains/search",
            params={"q": q},
            headers=headers,
            timeout=2.8,
        )
        if resp.status_code != 200:
            return []
        blob = resp.json()
        items = blob.get("data") if isinstance(blob, dict) else None
        if not isinstance(items, list):
            return []
        out: List[Dict[str, Any]] = []
        for entry in items[:limit]:
            if not isinstance(entry, dict):
                continue
            tn = str(entry.get("number") or "").strip()
            nm = str(entry.get("name") or "").strip()
            fr = str(entry.get("source") or "").strip().upper()
            to = str(entry.get("destinationCode") or entry.get("dest") or "").strip().upper()
            fr_name = str(entry.get("sourceName") or fr).strip()
            to_name = str(entry.get("destName") or entry.get("destination") or to).strip()
            if not tn or not nm:
                continue
            out.append({
                "tn": tn,
                "nm": nm,
                "fr": fr,
                "to": to,
                "frName": fr_name,
                "toName": to_name,
                "dy": _format_railradar_run_days(entry.get("runDays")),
                "dl": "Scheduled",
                "status": "upcoming",
                "liveAvailable": False,
                "source": "railradar_search",
            })
        return out
    except Exception:
        return []


async def fetch_railradar_between_stations(
    from_code: str,
    to_code: str,
    limit: int = 80,
) -> Dict[str, List[Dict[str, Any]]]:
    """Fetch up-to-date Express services stopping at from_code -> to_code from RailRadar."""
    fr_up = from_code.strip().upper()
    to_up = to_code.strip().upper()
    if not fr_up or not to_up or fr_up == to_up:
        return {"trains": [], "routes": []}

    client = get_http_client()
    headers = build_browser_headers(referer="https://railradar.in/")
    try:
        r_from, r_to = await asyncio.gather(
            client.get(
                f"https://railradar.in/api/v1/stations/{fr_up}/trains",
                headers=headers,
                timeout=3.5,
            ),
            client.get(
                f"https://railradar.in/api/v1/stations/{to_up}/trains",
                headers=headers,
                timeout=3.5,
            ),
        )
        if r_from.status_code != 200 or r_to.status_code != 200:
            return {"trains": [], "routes": []}
        from_data = (r_from.json().get("data") or {})
        to_data = (r_to.json().get("data") or {})
        from_trains = from_data.get("trains") or []
        to_trains = to_data.get("trains") or []
        from_st_name = str((from_data.get("station") or {}).get("name") or fr_up).strip()
        to_st_name = str((to_data.get("station") or {}).get("name") or to_up).strip()

        def _is_suburban_only_service(tr_obj: Dict[str, Any]) -> bool:
            t_up = str(tr_obj.get("type") or "").upper()
            if "SUBURBAN" in t_up:
                return True
            # Keep intercity MEMU / DEMU trains (e.g. 69115 Vadodara - Vatva MEMU);
            # skip only pure suburban EMU locals.
            return "EMU" in t_up and "MEMU" not in t_up and "DEMU" not in t_up

        to_by_no: Dict[str, Dict[str, Any]] = {}
        for item in to_trains:
            if not isinstance(item, dict):
                continue
            tr = item.get("train") or {}
            if _is_suburban_only_service(tr):
                continue
            tn = str(tr.get("number") or "").strip()
            stop = item.get("stop") or {}
            if tn and stop.get("stopType") in ("halt", "source", "destination"):
                to_by_no[tn] = item

        trains_out: List[Dict[str, Any]] = []
        routes_out: List[Dict[str, Any]] = []
        for item in from_trains:
            if not isinstance(item, dict):
                continue
            tr = item.get("train") or {}
            if _is_suburban_only_service(tr):
                continue
            tn = str(tr.get("number") or "").strip()
            if not tn or tn not in to_by_no:
                continue
            f_stop = item.get("stop") or {}
            if f_stop.get("stopType") not in ("halt", "source", "destination"):
                continue
            t_stop = to_by_no[tn].get("stop") or {}
            f_seq = f_stop.get("sequence")
            t_seq = t_stop.get("sequence")
            if not isinstance(f_seq, int) or not isinstance(t_seq, int) or f_seq >= t_seq:
                continue

            dep_hhmm = _extract_time(str(f_stop.get("departure") or f_stop.get("arrival") or ""))
            arr_hhmm = _extract_time(str(t_stop.get("arrival") or t_stop.get("departure") or ""))
            if not dep_hhmm or not arr_hhmm:
                continue
            b_day = int(f_stop.get("departureDay") or f_stop.get("arrivalDay") or 1)
            a_day = int(t_stop.get("arrivalDay") or t_stop.get("departureDay") or b_day)
            dep_mins = _hhmm_to_mins(dep_hhmm) or 0
            arr_mins = _hhmm_to_mins(arr_hhmm) or 0
            dur_mins = ((a_day - b_day) * 1440) + (arr_mins - dep_mins)
            if dur_mins <= 0:
                dur_mins = (arr_mins - dep_mins + 1440) % 1440

            src = tr.get("source") or {}
            dst = tr.get("destination") or {}
            orig_code = str(src.get("code") or fr_up).strip().upper()
            orig_name = str(src.get("name") or orig_code).strip()
            dst_code = str(dst.get("code") or to_up).strip().upper()
            dst_name = str(dst.get("name") or dst_code).strip()
            dy = _format_railradar_run_days(tr.get("runDays"))

            trains_out.append({
                "tn": tn,
                "nm": str(tr.get("name") or f"Train {tn}").strip(),
                "fr": orig_code,
                "to": dst_code,
                "dy": dy,
                "dp": dep_hhmm,
                "ar": arr_hhmm,
            })
            routes_out.append({
                "trainNo": tn,
                "trainName": str(tr.get("name") or f"Train {tn}").strip(),
                "originCode": orig_code,
                "originName": orig_name,
                "destinationCode": dst_code,
                "destinationName": dst_name,
                "boardingCode": fr_up,
                "boardingName": from_st_name,
                "alightingCode": to_up,
                "alightingName": to_st_name,
                "boardingDeparture": dep_hhmm,
                "alightingArrival": arr_hhmm,
                "boardingDay": b_day,
                "alightingDay": a_day if a_day >= b_day else b_day,
                "durationMinutes": dur_mins,
                "scheduleNote": dy,
            })
            if len(routes_out) >= limit:
                break

        return {"trains": trains_out, "routes": routes_out}
    except Exception:
        return {"trains": [], "routes": []}


async def fetch_railradar_coach_composition(train_no: str) -> Optional[Dict[str, Any]]:
    """Fetch verified Indian Railways rake coach composition from RailRadar."""
    clean_no = train_no.strip().upper()
    if not clean_no:
        return None
    client = get_http_client()
    headers = build_browser_headers(referer="https://railradar.in/")
    for attempt in range(2):
        try:
            resp = await client.get(
                f"https://railradar.in/api/v1/trains/{clean_no}/coaches",
                headers=headers,
                timeout=4.5,
            )
            if resp.status_code == 404:
                return None
            if resp.status_code == 429 and attempt == 0:
                await asyncio.sleep(0.25)
                continue
            if resp.status_code != 200:
                return None
            payload = resp.json()
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, dict):
                return None
            rake_raw = data.get("rake")
            coach_pos = str(data.get("coachPosition") or "").strip()
            coaches: List[Dict[str, Any]] = []
            if isinstance(rake_raw, list):
                for item in rake_raw:
                    if not isinstance(item, dict):
                        continue
                    code = str(item.get("code") or "").strip().upper()
                    if not code:
                        continue
                    coaches.append({
                        "position": item.get("position"),
                        "code": code,
                        "classType": str(item.get("classType") or "").strip().upper(),
                        "className": str(item.get("className") or "").strip(),
                        "category": str(item.get("category") or "").strip().lower(),
                        "totalBerths": int(item.get("totalBerths") or 0),
                        "hasSeats": bool(item.get("hasSeats")),
                    })
            if not coaches and coach_pos:
                for idx, raw_code in enumerate(coach_pos.split("-"), start=1):
                    code = raw_code.strip().upper()
                    if code:
                        coaches.append({
                            "position": idx,
                            "code": code,
                            "classType": "",
                            "className": "",
                            "category": "",
                            "totalBerths": 0,
                            "hasSeats": False,
                        })
            if not coaches:
                return None
            return {
                "trainNo": clean_no,
                "trainName": str(data.get("trainName") or f"Train {clean_no}").strip(),
                "coachPosition": coach_pos or "-".join(c["code"] for c in coaches),
                "totalCoaches": len(coaches),
                "source": "railradar",
                "coaches": coaches,
                "hasReversal": bool(data.get("hasReversal")),
                "coachAvailable": True,
            }
        except Exception:
            if attempt == 0:
                await asyncio.sleep(0.15)
                continue
            return None
    return None

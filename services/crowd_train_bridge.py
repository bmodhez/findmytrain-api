"""Bridge on-board passenger Crowd-Live telemetry into standard TrainStatus payloads."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from crowd_live_store import crowd_live_store
from services.store import store

_IST = timezone(timedelta(hours=5, minutes=30))


def _hhmm_to_mins(raw: Any) -> Optional[int]:
    text = str(raw or "").strip()
    if ":" not in text:
        return None
    parts = text.split(":", 1)
    if not (parts[0].isdigit() and parts[1][:2].isdigit()):
        return None
    h, m = int(parts[0]), int(parts[1][:2])
    if 0 <= h <= 23 and 0 <= m <= 59:
        return h * 60 + m
    return None


def build_crowd_live_train_status(
    train_no: str,
    date_key: str,
    *,
    max_age_sec: int = 360,
) -> Optional[Dict[str, Any]]:
    """Build a verified TrainStatus payload from recent on-board passengers when upstream fails."""
    clean_no = train_no.strip().upper()
    if not clean_no:
        return None

    crowd = crowd_live_store.get_live("train", clean_no)
    if not crowd.get("live_available"):
        return None

    chosen: Optional[Dict[str, Any]] = None
    active_trips = crowd.get("active_trips") or []
    for trip in active_trips:
        if str(trip.get("trip_id") or "").strip() == date_key:
            chosen = trip
            break
    if chosen is None:
        top_tid = str(crowd.get("trip_id") or "").strip()
        if not top_tid or top_tid == date_key:
            chosen = crowd
    if chosen is None:
        return None

    raw_age = chosen.get("age_seconds")
    if raw_age is None:
        raw_age = crowd.get("age_seconds")
    age_sec = int(raw_age) if raw_age is not None else 9999
    if age_sec > max_age_sec:
        return None

    store.ensure_loaded()
    static_payload = store.build_static_status(clean_no)
    if not isinstance(static_payload, dict) or len(static_payload.get("stops") or []) < 2:
        return None

    stops = static_payload["stops"]
    raw_idx = int(chosen.get("stop_index") or 0)
    raw_stop_name = str(chosen.get("stop_name") or "").strip().lower()
    cur_idx = max(0, min(raw_idx, len(stops) - 1))
    if raw_stop_name:
        for i, st in enumerate(stops):
            name_low = str(st.get("n") or "").strip().lower()
            code_low = str(st.get("s") or "").strip().lower()
            if raw_stop_name == name_low or raw_stop_name == code_low:
                cur_idx = i
                break

    dist_m = chosen.get("distance_meters")
    is_between = isinstance(dist_m, int) and dist_m >= 250 and cur_idx < len(stops) - 1
    for i in range(cur_idx):
        stops[i]["p"] = "departed"
    stops[cur_idx]["p"] = "departed" if is_between else (
        "destination_reached" if cur_idx == len(stops) - 1 else "arrived"
    )

    cur_stop = stops[cur_idx]
    cur_name = str(cur_stop.get("n") or cur_stop.get("s") or "").strip()
    next_name = str(chosen.get("next_stop_name") or "").strip()
    if not next_name and cur_idx + 1 < len(stops):
        next_name = str(stops[cur_idx + 1].get("n") or "").strip()

    riders = int(chosen.get("active_riders") or crowd.get("active_riders") or 1)
    if is_between and next_name:
        if dist_m >= 1000:
            km_str = f"{dist_m / 1000.0:.1f}".rstrip("0").rstrip(".")
            status_msg = f"{km_str} km to {next_name}"
        else:
            status_msg = f"{dist_m} m to {next_name}"
    else:
        status_msg = f"At {cur_name}"

    now_ist = datetime.now(_IST)
    now_mins = now_ist.hour * 60 + now_ist.minute
    sched_mins = _hhmm_to_mins(cur_stop.get("sd") or cur_stop.get("sa"))
    delay_min = 0
    if sched_mins is not None:
        raw_diff = now_mins - sched_mins
        if raw_diff < -720:
            raw_diff += 1440
        if 2 <= raw_diff <= 180:
            delay_min = raw_diff
    delay_text = f"{delay_min} min late" if delay_min > 0 else "Right Time"

    static_payload["cs"] = cur_stop.get("s")
    static_payload["currentStationName"] = cur_name
    static_payload["dl"] = delay_text
    static_payload["status"] = "late" if delay_min > 0 else "on_time"
    static_payload["lu"] = str(chosen.get("updated_at") or crowd.get("updated_at") or now_ist.isoformat())
    static_payload["liveAvailable"] = True
    static_payload["liveStatusReason"] = None
    static_payload["journeyDate"] = date_key
    static_payload["statusMessage"] = status_msg
    static_payload["source"] = "crowd_onboard"
    static_payload["crowdRiders"] = riders
    static_payload["verifiedSources"] = ["crowd_onboard"]
    static_payload["crossVerified"] = riders >= 2
    return static_payload

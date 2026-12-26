"""Bus routes, nearby stops, timetable, and honest live tracking API."""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from crowd_live_store import crowd_live_store

router = APIRouter(prefix="/api/bus", tags=["bus"])

_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
_IST = timezone(timedelta(hours=5, minutes=30))


class _BusStore:
    def __init__(self) -> None:
        self._loaded = False
        self.stops: Dict[str, Dict[str, Any]] = {}
        self.routes: List[Dict[str, Any]] = []
        self.routes_by_id: Dict[str, Dict[str, Any]] = {}
        self.routes_by_stop: Dict[str, List[Dict[str, Any]]] = {}

    def ensure_loaded(self) -> None:
        if self._loaded:
            return
        stops_path = _DATA_DIR / "bus_stops.json"
        routes_path = _DATA_DIR / "bus_routes.json"
        if stops_path.exists():
            self.stops = json.loads(stops_path.read_text(encoding="utf-8"))
        if routes_path.exists():
            self.routes = json.loads(routes_path.read_text(encoding="utf-8"))
        for r in self.routes:
            rid = str(r.get("route_id", ""))
            if not rid:
                continue
            self.routes_by_id[rid] = r
            seen_stops: set[str] = set()
            for sid in r.get("stop_ids") or []:
                if sid in seen_stops:
                    continue
                seen_stops.add(sid)
                self.routes_by_stop.setdefault(sid, []).append(r)
        self._loaded = True


_bus_store = _BusStore()


def _haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _now_ist_minutes() -> int:
    now = datetime.now(_IST)
    return now.hour * 60 + now.minute


def _parse_hhmm(raw: str) -> Optional[int]:
    parts = (raw or "").split(":")
    if len(parts) < 2:
        return None
    try:
        return int(parts[0]) * 60 + int(parts[1])
    except ValueError:
        return None


def _fmt_hhmm(minutes: int) -> str:
    m = minutes % (24 * 60)
    return f"{m // 60:02d}:{m % 60:02d}"


def _next_departure(departures: List[str], now_min: int) -> Optional[str]:
    if not departures:
        return None
    for d in departures:
        m = _parse_hhmm(d)
        if m is not None and m >= now_min:
            return d
    return departures[0]


@router.get("/routes")
async def search_bus_routes(
    q: str = Query("", description="Bus number, route name, or stop name"),
    operator: str = Query("", description="BEST, NMMT, TMT, KDMT, VVMT"),
    limit: int = Query(50, ge=1, le=200),
) -> Dict[str, Any]:
    _bus_store.ensure_loaded()
    query = q.strip().lower()
    op = operator.strip().upper()
    now_min = _now_ist_minutes()

    matches: List[tuple[int, Dict[str, Any]]] = []
    for r in _bus_store.routes:
        if op and op != "ALL" and r.get("operator", "").upper() != op:
            continue
        bus_no = str(r.get("bus_no", ""))
        rname = str(r.get("route_name", ""))
        origin = str(r.get("origin", ""))
        dest = str(r.get("destination", ""))
        score = 0
        if query:
            bno_l = bus_no.lower()
            if bno_l == query:
                score = 100
            elif bno_l.startswith(query):
                score = 80
            elif query in bno_l:
                score = 60
            elif query in rname.lower() or query in origin.lower() or query in dest.lower():
                score = 40
            else:
                stop_hit = any(
                    query in (_bus_store.stops.get(sid, {}).get("name", "").lower())
                    for sid in (r.get("stop_ids") or [])
                )
                if not stop_hit:
                    continue
                score = 20
        else:
            score = 10

        departures = r.get("departures") or []
        matches.append(
            (
                score,
                {
                    "route_id": r["route_id"],
                    "operator": r["operator"],
                    "bus_no": bus_no,
                    "route_name": rname,
                    "origin": origin,
                    "destination": dest,
                    "direction": r.get("direction", f"Towards {dest}"),
                    "stops_count": len(r.get("stop_ids") or []),
                    "next_departure": _next_departure(departures, now_min),
                    "departures_count": len(departures),
                },
            )
        )

    matches.sort(key=lambda item: (-item[0], item[1]["bus_no"], item[1]["route_id"]))
    results = [item[1] for item in matches[:limit]]
    return {
        "count": len(results),
        "total_matched": len(matches),
        "routes": results,
    }


@router.get("/stops/nearby")
async def nearby_bus_stops(
    lat: float = Query(..., ge=-90.0, le=90.0),
    lng: float = Query(..., ge=-180.0, le=180.0),
    radius_km: float = Query(2.0, ge=0.1, le=20.0),
    limit: int = Query(20, ge=1, le=50),
) -> Dict[str, Any]:
    _bus_store.ensure_loaded()
    nearby: List[Dict[str, Any]] = []
    for sid, st in _bus_store.stops.items():
        if not st.get("lat") or not st.get("lng"):
            continue
        d_km = _haversine_km(lat, lng, float(st["lat"]), float(st["lng"]))
        if d_km > radius_km:
            continue
        dist_m = round(d_km * 1000)
        walk_min = max(1, round(dist_m / 80.0))  # ~4.8 km/h walking speed
        serving = _bus_store.routes_by_stop.get(sid, [])
        buses = []
        seen_bno: set[str] = set()
        for r in serving:
            key = f"{r['operator']}:{r['bus_no']}"
            if key in seen_bno:
                continue
            seen_bno.add(key)
            buses.append(
                {
                    "route_id": r["route_id"],
                    "operator": r["operator"],
                    "bus_no": r["bus_no"],
                    "destination": r["destination"],
                }
            )
            if len(buses) >= 12:
                break
        nearby.append(
            {
                "stop_id": sid,
                "name": st["name"],
                "lat": st["lat"],
                "lng": st["lng"],
                "distance_m": dist_m,
                "walking_minutes": walk_min,
                "buses": buses,
            }
        )

    nearby.sort(key=lambda x: x["distance_m"])
    return {"count": min(len(nearby), limit), "stops": nearby[:limit]}


@router.get("/route/{route_id}")
async def get_bus_route_detail(route_id: str) -> Dict[str, Any]:
    _bus_store.ensure_loaded()
    r = _bus_store.routes_by_id.get(route_id)
    if not r:
        raise HTTPException(status_code=404, detail=f"Bus route {route_id} not found")

    departures = r.get("departures") or []
    base_dep = _next_departure(departures, _now_ist_minutes()) or "06:00"
    base_min = _parse_hhmm(base_dep) or 360

    stop_ids = r.get("stop_ids") or []
    offsets = r.get("stop_offsets_min") or []
    ordered_stops: List[Dict[str, Any]] = []
    has_offsets = len(offsets) == len(stop_ids) and len(offsets) > 0
    for idx, sid in enumerate(stop_ids):
        st = _bus_store.stops.get(sid, {"id": sid, "name": sid, "lat": 0.0, "lng": 0.0})
        if has_offsets:
            off = int(offsets[idx])
            sched = _fmt_hhmm(base_min + off)
        else:
            off = -1
            sched = ""
        ordered_stops.append(
            {
                "sequence": idx + 1,
                "stop_id": sid,
                "name": st["name"],
                "lat": st["lat"],
                "lng": st["lng"],
                "offset_min": off,
                "scheduled_arrival": sched,
                "scheduled_departure": sched,
            }
        )

    return {
        "route_id": r["route_id"],
        "operator": r["operator"],
        "bus_no": r["bus_no"],
        "route_name": r["route_name"],
        "origin": r["origin"],
        "destination": r["destination"],
        "direction": r.get("direction", f"Towards {r['destination']}"),
        "days": r.get("days", "1111111"),
        "is_cancelled": bool(r.get("is_cancelled", False)),
        "departures": departures,
        "stops": ordered_stops,
    }


class BusPingRequest(BaseModel):
    route_id: str
    lat: float
    lng: float
    accuracy: Optional[float] = None
    speed_kmph: Optional[float] = None
    user_id: Optional[str] = "bus_commuter"


@router.post("/ping")
async def report_bus_passenger_ping(body: BusPingRequest) -> Dict[str, Any]:
    """Accept an anonymous onboard bus ping validated within 500m of the bus route."""
    _bus_store.ensure_loaded()
    rid = body.route_id.strip()
    r = _bus_store.routes_by_id.get(rid)
    if not r:
        raise HTTPException(status_code=404, detail=f"Bus route {rid} not found")

    if not (
        math.isfinite(body.lat)
        and math.isfinite(body.lng)
        and -90.0 <= body.lat <= 90.0
        and -180.0 <= body.lng <= 180.0
    ):
        raise HTTPException(status_code=400, detail="Invalid GPS coordinates")

    if body.accuracy is not None:
        if not math.isfinite(body.accuracy) or body.accuracy <= 0 or body.accuracy > 100.0:
            raise HTTPException(
                status_code=400,
                detail="GPS accuracy must be <= 100m to relay onboard bus location",
            )

    stop_ids = list(r.get("stop_ids") or [])
    best_idx = -1
    best_sid = ""
    best_stop: Optional[Dict[str, Any]] = None
    best_dist_km = float("inf")
    for idx, sid in enumerate(stop_ids):
        st = _bus_store.stops.get(sid)
        if not isinstance(st, dict):
            continue
        slat, slng = st.get("lat"), st.get("lng")
        if slat is None or slng is None:
            continue
        d_km = _haversine_km(body.lat, body.lng, float(slat), float(slng))
        if d_km < best_dist_km:
            best_dist_km = d_km
            best_idx = idx
            best_sid = sid
            best_stop = st

    if best_stop is None:
        raise HTTPException(status_code=400, detail="Route stop coordinates unavailable")
    if best_dist_km > 0.5:
        raise HTTPException(
            status_code=400,
            detail="Ping rejected: GPS is more than 500m away from bus route stops",
        )

    next_stop_name: Optional[str] = None
    if 0 <= best_idx + 1 < len(stop_ids):
        nxt = _bus_store.stops.get(stop_ids[best_idx + 1])
        if isinstance(nxt, dict):
            next_stop_name = str(nxt.get("name") or stop_ids[best_idx + 1])

    dist_m = int(round(best_dist_km * 1000.0))
    stop_name = str(best_stop.get("name") or best_sid)
    uid = (body.user_id or "bus_commuter").strip()[:64] or "bus_commuter"
    snap = crowd_live_store.report_position(
        mode="bus",
        route_id=rid,
        user_id=uid,
        stop_name=stop_name,
        stop_index=best_idx,
        next_stop_name=next_stop_name,
        distance_meters=dist_m,
        lat=body.lat,
        lng=body.lng,
        speed_kmph=body.speed_kmph,
    )
    return {
        "status": "ok",
        "route_id": rid,
        "stop_name": stop_name,
        "stop_index": best_idx,
        "next_stop_name": next_stop_name,
        "distance_meters": dist_m,
        "is_crowd_verified": True,
        "live": snap,
    }


@router.get("/live/{route_id}")
async def get_bus_live_status(route_id: str) -> Dict[str, Any]:
    """Return crowd-sourced live bus feed if active; otherwise honest UNAVAILABLE/CANCELLED state."""
    _bus_store.ensure_loaded()
    r = _bus_store.routes_by_id.get(route_id)
    if not r:
        raise HTTPException(status_code=404, detail=f"Bus route {route_id} not found")

    days_mask = str(r.get("days") or "1111111").strip()
    today_wd = datetime.now(_IST).weekday()
    not_running_today = len(days_mask) == 7 and days_mask[today_wd] == "0"
    if r.get("is_cancelled") or not_running_today:
        day_names = (
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
            "Sunday",
        )
        msg = (
            f"Not on {day_names[today_wd]} • Bus route does not operate today"
            if not_running_today
            else "Bus service cancelled today"
        )
        return {
            "route_id": route_id,
            "operator": r["operator"],
            "bus_no": r["bus_no"],
            "state": "CANCELLED",
            "is_cancelled": True,
            "live_available": False,
            "vehicles": [],
            "last_updated": datetime.now(_IST).isoformat(),
            "message": msg,
        }

    crowd = crowd_live_store.get_live("bus", route_id)
    age_sec = int(crowd.get("age_seconds") or 0)
    if crowd.get("live_available") and age_sec <= 300:
        riders = int(crowd.get("active_riders") or 1)
        rider_label = "commuter" if riders == 1 else "commuters"
        return {
            "route_id": route_id,
            "operator": r["operator"],
            "bus_no": r["bus_no"],
            "state": "LIVE_CROWD",
            "live_available": True,
            "source": "crowd_onboard",
            "is_crowd_verified": True,
            "updated_seconds_ago": age_sec,
            "active_riders": riders,
            "stop_name": crowd.get("stop_name"),
            "stop_index": crowd.get("stop_index"),
            "next_stop_name": crowd.get("next_stop_name"),
            "distance_meters": crowd.get("distance_meters"),
            "vehicles": [
                {
                    "stop_name": crowd.get("stop_name"),
                    "stop_index": crowd.get("stop_index"),
                    "next_stop_name": crowd.get("next_stop_name"),
                    "distance_meters": crowd.get("distance_meters"),
                    "active_riders": riders,
                    "updated_at": crowd.get("updated_at"),
                }
            ],
            "last_updated": crowd.get("updated_at"),
            "message": f"Near {crowd.get('stop_name')} ({riders} {rider_label} on board)",
        }

    # No public keyless GTFS-RT feed is open for BEST/NMMT/TMT/KDMT/VVMT;
    # never fabricate bus positions or fake ETAs.
    return {
        "route_id": route_id,
        "operator": r["operator"],
        "bus_no": r["bus_no"],
        "state": "UNAVAILABLE",
        "live_available": False,
        "vehicles": [],
        "last_updated": datetime.now(_IST).isoformat(),
        "message": "Live tracking unavailable — showing verified scheduled route.",
    }


def _next_stop_departure(
    departures: List[str],
    stop_offset_min: int,
    earliest_min: int,
) -> Optional[tuple[int, bool]]:
    """Return (absolute_minutes_from_today_midnight, is_next_day) for next valid bus at stop."""
    if not departures:
        return None
    base_day = (earliest_min // 1440) * 1440
    best: Optional[int] = None
    for day_offset in (0, 1440):
        for raw in departures:
            m = _parse_hhmm(raw)
            if m is None:
                continue
            stop_dep = base_day + day_offset + m + stop_offset_min
            if stop_dep >= earliest_min:
                if best is None or stop_dep < best:
                    best = stop_dep
        if best is not None:
            return best, best >= 1440
    return None


@router.get("/plan")
async def plan_bus_journey(
    to_q: str = Query(..., min_length=1, description="Destination stop name"),
    from_q: str = Query("Your Location", description="Origin stop name or Your Location"),
    lat: Optional[float] = Query(None, ge=-90.0, le=90.0),
    lng: Optional[float] = Query(None, ge=-180.0, le=180.0),
    departure_min: Optional[int] = Query(None, ge=0, le=1439),
    sort: str = Query("best", description="best | fastest | fewest_transfers"),
    direct_only: bool = Query(False),
    operator: str = Query("ALL"),
    limit: int = Query(25, ge=1, le=50),
) -> Dict[str, Any]:
    _bus_store.ensure_loaded()
    to_norm = to_q.strip().lower()
    from_raw = from_q.strip()
    use_gps = from_raw == "" or from_raw.lower() == "your location"
    op_filter = operator.strip().upper()
    now_min = departure_min if departure_min is not None else _now_ist_minutes()

    # 1. Identify destination stop IDs
    dest_stop_ids = {
        sid
        for sid, st in _bus_store.stops.items()
        if to_norm in st.get("name", "").lower()
    }
    if not dest_stop_ids:
        return {
            "count": 0,
            "journeys": [],
            "schedule_type": "SCHEDULED",
            "message": f'No bus stops found matching "{to_q}".',
        }

    # 2. Identify origin stop IDs + optional walking distance/minutes
    origin_walk: Dict[str, tuple[Optional[int], Optional[int]]] = {}
    if use_gps:
        if lat is None or lng is None:
            return {
                "count": 0,
                "journeys": [],
                "schedule_type": "SCHEDULED",
                "message": "GPS location unavailable. Enter a boarding stop name or enable GPS.",
            }
        for sid, st in _bus_store.stops.items():
            if not st.get("lat") or not st.get("lng"):
                continue
            d_km = _haversine_km(lat, lng, float(st["lat"]), float(st["lng"]))
            if d_km <= 2.0:
                dist_m = round(d_km * 1000)
                walk_m = max(1, round(dist_m / 80.0))
                origin_walk[sid] = (dist_m, walk_m)
    else:
        fn = from_raw.lower()
        for sid, st in _bus_store.stops.items():
            if fn in st.get("name", "").lower():
                origin_walk[sid] = (None, None)

    if not origin_walk:
        return {
            "count": 0,
            "journeys": [],
            "schedule_type": "SCHEDULED",
            "message": "No valid boarding bus stops found near your origin.",
        }

    journeys: List[Dict[str, Any]] = []
    seen_sigs: set[str] = set()

    def _build_leg(
        r: Dict[str, Any],
        b_idx: int,
        a_idx: int,
        earliest_board_min: int,
    ) -> Optional[Dict[str, Any]]:
        stop_ids = r.get("stop_ids") or []
        offsets = r.get("stop_offsets_min") or []
        has_offsets = len(offsets) == len(stop_ids) and len(offsets) > 0
        b_off = int(offsets[b_idx]) if has_offsets else 0
        a_off = int(offsets[a_idx]) if has_offsets else 0
        bus_dur = max(1, a_off - b_off) if has_offsets else None

        departures = r.get("departures") or []
        dep_res = _next_stop_departure(departures, b_off, earliest_board_min)
        dep_abs = dep_res[0] if dep_res else None
        is_next_day = dep_res[1] if dep_res else False
        arr_abs = (dep_abs + bus_dur) if (dep_abs is not None and bus_dur is not None) else None

        b_sid = stop_ids[b_idx]
        a_sid = stop_ids[a_idx]
        return {
            "route_id": r["route_id"],
            "operator": r["operator"],
            "bus_no": r["bus_no"],
            "direction": r.get("direction", f"Towards {r['destination']}"),
            "boarding_stop_id": b_sid,
            "boarding_stop_name": _bus_store.stops.get(b_sid, {}).get("name", b_sid),
            "alighting_stop_id": a_sid,
            "alighting_stop_name": _bus_store.stops.get(a_sid, {}).get("name", a_sid),
            "stops_count": a_idx - b_idx,
            "departure_min": dep_abs,
            "departure_hhmm": _fmt_hhmm(dep_abs) if dep_abs is not None else None,
            "arrival_min": arr_abs,
            "arrival_hhmm": _fmt_hhmm(arr_abs) if arr_abs is not None else None,
            "duration_min": bus_dur,
            "is_next_day": is_next_day,
            "timetable_available": dep_abs is not None,
        }

    # 3. Direct Journeys
    candidate_dest_routes: List[tuple[Dict[str, Any], int]] = []
    for r in _bus_store.routes:
        if op_filter not in ("", "ALL") and r.get("operator", "").upper() != op_filter:
            continue
        stop_ids = r.get("stop_ids") or []
        to_indices = [i for i, sid in enumerate(stop_ids) if sid in dest_stop_ids]
        if not to_indices:
            continue
        to_idx = to_indices[-1]
        candidate_dest_routes.append((r, to_idx))

        best_b_idx = None
        best_walk = 10**9
        for i in range(to_idx):
            sid = stop_ids[i]
            if sid in origin_walk:
                dm = origin_walk[sid][0]
                w = dm if dm is not None else 0
                if w < best_walk:
                    best_walk = w
                    best_b_idx = i
        if best_b_idx is None:
            continue

        b_sid = stop_ids[best_b_idx]
        dist_m, walk_min = origin_walk[b_sid]
        earliest = now_min + (walk_min or 0)
        leg = _build_leg(r, best_b_idx, to_idx, earliest)
        if not leg:
            continue
        sig = f"D:{r['route_id']}:{b_sid}:{leg['alighting_stop_id']}"
        if sig in seen_sigs:
            continue
        seen_sigs.add(sig)

        wait_min = (leg["departure_min"] - earliest) if leg["departure_min"] is not None else None
        total_dur = (
            (walk_min or 0) + (wait_min or 0) + leg["duration_min"]
            if leg["duration_min"] is not None and wait_min is not None
            else leg["duration_min"]
        )
        journeys.append(
            {
                "id": sig,
                "is_direct": True,
                "transfers": 0,
                "boarding_stop_name": leg["boarding_stop_name"],
                "destination_stop_name": leg["alighting_stop_name"],
                "walk_distance_m": dist_m,
                "walk_minutes": walk_min,
                "wait_minutes": wait_min,
                "total_duration_min": total_dur,
                "fare_inr": None,
                "schedule_type": "SCHEDULED",
                "legs": [leg],
            }
        )

    # 4. 1-Transfer Journeys
    if not direct_only:
        # Pick top origin routes
        origin_routes: List[tuple[Dict[str, Any], int, str]] = []
        seen_orig_r: set[str] = set()
        sorted_orig_sids = sorted(
            origin_walk.keys(),
            key=lambda s: origin_walk[s][0] if origin_walk[s][0] is not None else 0,
        )[:15]
        for b_sid in sorted_orig_sids:
            for r1 in _bus_store.routes_by_stop.get(b_sid, []):
                if op_filter not in ("", "ALL") and r1.get("operator", "").upper() != op_filter:
                    continue
                if r1["route_id"] in seen_orig_r:
                    continue
                stop_ids1 = r1.get("stop_ids") or []
                if b_sid not in stop_ids1:
                    continue
                b_idx = stop_ids1.index(b_sid)
                if b_idx >= len(stop_ids1) - 1:
                    continue
                seen_orig_r.add(r1["route_id"])
                origin_routes.append((r1, b_idx, b_sid))

        for r1, b_idx, b_sid in origin_routes[:60]:
            stop_ids1 = r1.get("stop_ids") or []
            s1_after = {sid: idx for idx, sid in enumerate(stop_ids1) if idx > b_idx}
            if not s1_after:
                continue
            dist_m, walk_min = origin_walk[b_sid]
            earliest1 = now_min + (walk_min or 0)

            for r2, to_idx in candidate_dest_routes[:80]:
                if r2["route_id"] == r1["route_id"] or r2["bus_no"] == r1["bus_no"]:
                    continue
                stop_ids2 = r2.get("stop_ids") or []
                xfer_match = None
                for x_idx2 in range(to_idx):
                    x_sid = stop_ids2[x_idx2]
                    if x_sid in s1_after and x_sid not in dest_stop_ids and x_sid != b_sid:
                        xfer_match = (x_sid, s1_after[x_sid], x_idx2)
                        break
                if xfer_match is None:
                    continue

                x_sid, x_idx1, x_idx2 = xfer_match
                leg1 = _build_leg(r1, b_idx, x_idx1, earliest1)
                if not leg1 or leg1["arrival_min"] is None:
                    continue
                leg2 = _build_leg(r2, x_idx2, to_idx, leg1["arrival_min"] + 3)
                if not leg2 or leg2["departure_min"] is None:
                    continue

                sig = f"T:{r1['route_id']}:{x_sid}:{r2['route_id']}"
                if sig in seen_sigs:
                    continue
                seen_sigs.add(sig)

                wait1 = (leg1["departure_min"] - earliest1) if leg1["departure_min"] is not None else 0
                wait2 = leg2["departure_min"] - leg1["arrival_min"]
                if wait2 > 180:
                    continue
                total_dur = (
                    (walk_min or 0)
                    + wait1
                    + (leg1["duration_min"] or 0)
                    + wait2
                    + (leg2["duration_min"] or 0)
                    if leg2["duration_min"] is not None
                    else None
                )
                journeys.append(
                    {
                        "id": sig,
                        "is_direct": False,
                        "transfers": 1,
                        "boarding_stop_name": leg1["boarding_stop_name"],
                        "destination_stop_name": leg2["alighting_stop_name"],
                        "transfer_stop_name": leg1["alighting_stop_name"],
                        "walk_distance_m": dist_m,
                        "walk_minutes": walk_min,
                        "wait_minutes": wait1 + wait2,
                        "total_duration_min": total_dur,
                        "fare_inr": None,
                        "schedule_type": "SCHEDULED",
                        "legs": [leg1, leg2],
                    }
                )

    def _sort_key(j: Dict[str, Any]) -> tuple[Any, ...]:
        dur = j["total_duration_min"] if j["total_duration_min"] is not None else 10**6
        xfers = j["transfers"]
        wait = j["wait_minutes"] or 0
        walk = j["walk_minutes"] or 0
        if sort == "fastest":
            return (dur, xfers, j["id"])
        if sort == "fewest_transfers":
            return (xfers, dur, j["id"])
        # best route: deterministic weighted score
        score = dur + xfers * 12 + wait * 0.25 + walk * 0.5
        return (score, xfers, dur, j["id"])

    journeys.sort(key=_sort_key)
    trimmed = journeys[:limit]
    return {
        "count": len(trimmed),
        "total_found": len(journeys),
        "schedule_type": "SCHEDULED",
        "journeys": trimmed,
    }

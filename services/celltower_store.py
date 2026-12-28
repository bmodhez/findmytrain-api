"""Serverless-friendly Cell-Tower persistence: Supabase REST -> Postgres -> RAM fallback."""

from __future__ import annotations

import asyncio
import logging
import math
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from services.http_pool import get_http_client, schedule_http_pool_reset
from services.store import store

logger = logging.getLogger(__name__)

# In-memory fallback when neither SUPABASE_URL nor DATABASE_URL is configured.
_CELL_AGG: Dict[Tuple[int, int, int, int], List[float]] = {}
_RECENT_TRAIN_PINGS: Dict[str, List[Dict[str, Any]]] = {}
_CROWD_RELAY_MAX_OFF_ROUTE_KM = 5.0
_CROWD_RELAY_AT_STATION_KM = 0.45


def _clean_env_value(raw: Optional[str]) -> str:
    if not raw:
        return ""
    cleaned = raw.replace("\ufeff", "").replace("\u200b", "").strip()
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in ("'", '"'):
        cleaned = cleaned[1:-1].strip()
    return cleaned


def _supabase_config() -> Optional[Tuple[str, str]]:
    url = _clean_env_value(os.getenv("SUPABASE_URL")).rstrip("/")
    key = (
        _clean_env_value(os.getenv("SUPABASE_SERVICE_ROLE_KEY"))
        or _clean_env_value(os.getenv("SUPABASE_KEY"))
        or _clean_env_value(os.getenv("SUPABASE_ANON_KEY"))
    )
    if url and key:
        return url, key
    return None


def _supabase_headers(key: str) -> Dict[str, str]:
    headers: Dict[str, str] = {
        "apikey": key,
        "Content-Type": "application/json",
    }
    if key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {key}"
    return headers


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2.0) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * (math.sin(d_lon / 2.0) ** 2)
    )
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def nearest_station(lat: float, lon: float) -> Optional[Dict[str, Any]]:
    """Find the closest railway station in RAM for resolved cell-tower coordinates."""
    store.ensure_loaded()
    best: Optional[Dict[str, Any]] = None
    best_dist = float("inf")
    for st in store.stations_list:
        slat = st.get("lat")
        slng = st.get("lng")
        if slat is None or slng is None:
            continue
        if abs(slat - lat) > 0.6 or abs(slng - lon) > 0.6:
            continue
        d = _haversine_km(lat, lon, float(slat), float(slng))
        if d < best_dist:
            best_dist = d
            best = {
                "code": st["code"],
                "name": st["name"],
                "distance_km": round(d, 2),
            }
    return best


def backend_mode() -> str:
    if _supabase_config() is not None:
        return "supabase_rest"
    if (os.getenv("DATABASE_URL") or "").strip():
        return "postgres"
    return "memory"


_LAST_SUPABASE_ERROR: Optional[str] = None


def _parse_content_range_count(content_range: Optional[str]) -> Optional[int]:
    if not content_range or "/" not in content_range:
        return None
    total = content_range.split("/")[-1].strip()
    if total.isdigit():
        return int(total)
    return None


async def get_diagnostics() -> Dict[str, Any]:
    """Probe Supabase REST table health & counts across all app tables."""
    from services import alerts_store

    mode = backend_mode()
    info: Dict[str, Any] = {
        "status": "ok",
        "storage": mode,
        "memory_towers": len(_CELL_AGG),
        "supabase_configured": _supabase_config() is not None,
        "supabase_tables_ready": False,
        "supabase_locations_count": None,
        "supabase_reports_count": None,
        "supabase_platform_contributions_count": None,
        "supabase_platform_consensus_count": None,
        "supabase_railway_alerts_count": None,
        "last_error": _LAST_SUPABASE_ERROR or alerts_store.get_last_supabase_error(),
    }
    sb = _supabase_config()
    if sb is None:
        return info

    sb_url, sb_key = sb
    client = get_http_client()
    headers = {**_supabase_headers(sb_key), "Prefer": "count=exact"}

    tables = (
        ("cell_tower_locations", "supabase_locations_count"),
        ("cell_tower_reports", "supabase_reports_count"),
        ("platform_contributions", "supabase_platform_contributions_count"),
        ("platform_consensus", "supabase_platform_consensus_count"),
        ("railway_alerts", "supabase_railway_alerts_count"),
    )

    try:
        resps = await asyncio.wait_for(
            asyncio.gather(
                *[
                    client.get(
                        f"{sb_url}/rest/v1/{table}",
                        headers=headers,
                        params={"select": "id", "limit": "1"},
                    )
                    for table, _ in tables
                ],
                return_exceptions=True,
            ),
            timeout=5.0,
        )
        errors: List[str] = []
        core_ready = True
        for (table, field), resp in zip(tables, resps):
            if isinstance(resp, Exception):
                errors.append(f"{table}: {str(resp)[:120]}")
                if table in ("cell_tower_locations", "cell_tower_reports"):
                    core_ready = False
                continue
            if resp.status_code < 400:
                info[field] = _parse_content_range_count(
                    resp.headers.get("content-range")
                )
            else:
                errors.append(f"{table} HTTP {resp.status_code}: {resp.text[:120]}")
                if table in ("cell_tower_locations", "cell_tower_reports"):
                    core_ready = False

        info["supabase_tables_ready"] = core_ready and all(
            not isinstance(r, Exception) and r.status_code < 400 for r in resps
        )
        try:
            from services import feedback_store

            fb_counts = await asyncio.wait_for(
                feedback_store.get_feedback_table_counts(),
                timeout=3.0,
            )
            info["supabase_issue_reports_count"] = fb_counts.get("issue_reports")
            info["supabase_feature_suggestions_count"] = fb_counts.get(
                "feature_suggestions"
            )
            info["supabase_user_feedback_count"] = fb_counts.get("user_feedback")
        except Exception:
            pass
        if errors:
            info["last_error"] = "; ".join(errors)
    except asyncio.TimeoutError:
        schedule_http_pool_reset()
        info["last_error"] = "Supabase REST diagnostics timed out after 5.0s"
    except Exception as exc:
        info["last_error"] = str(exc)[:200]

    return info


async def upload_reports(reports: List[Dict[str, Any]]) -> Tuple[int, str]:
    """Persist cell-tower observations into Supabase, Postgres, or RAM fallback."""
    global _LAST_SUPABASE_ERROR
    if not reports:
        return 0, backend_mode()

    now_iso = datetime.now(timezone.utc).isoformat()
    normalized_reports: List[Dict[str, Any]] = []
    for rep in reports:
        item = dict(rep)
        if not item.get("ts"):
            item["ts"] = now_iso
        normalized_reports.append(item)
    reports = normalized_reports

    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        headers = _supabase_headers(sb_key)

        async def _send_one(rep: Dict[str, Any]) -> bool:
            payload_rpc = {
                "p_mcc": int(rep["mcc"]),
                "p_mnc": int(rep["mnc"]),
                "p_lac": int(rep["lac"]),
                "p_cell_id": int(rep["cellId"]),
                "p_lat": float(rep["lat"]),
                "p_lon": float(rep["lon"]),
                "p_train_no": rep.get("trainNo"),
                "p_ts": rep.get("ts"),
            }
            resp = await client.post(
                f"{sb_url}/rest/v1/rpc/upsert_cell_tower_observation",
                headers=headers,
                json=payload_rpc,
            )
            if resp.status_code < 400:
                return True

            # Direct table fallback if RPC wasn't created or cached yet
            mcc = int(rep["mcc"])
            mnc = int(rep["mnc"])
            lac = int(rep["lac"])
            cid = int(rep["cellId"])
            lat = float(rep["lat"])
            lon = float(rep["lon"])
            await client.post(
                f"{sb_url}/rest/v1/cell_tower_reports",
                headers=headers,
                json={
                    "mcc": mcc,
                    "mnc": mnc,
                    "lac": lac,
                    "cell_id": cid,
                    "lat": lat,
                    "lon": lon,
                    "train_no": rep.get("trainNo"),
                    "ts": rep.get("ts"),
                },
            )
            existing = await client.get(
                f"{sb_url}/rest/v1/cell_tower_locations",
                headers=headers,
                params={
                    "mcc": f"eq.{mcc}",
                    "mnc": f"eq.{mnc}",
                    "lac": f"eq.{lac}",
                    "cell_id": f"eq.{cid}",
                    "select": "lat,lon,sample_count",
                    "limit": "1",
                },
            )
            new_lat, new_lon, new_count = lat, lon, 1
            if existing.status_code == 200 and existing.json():
                cur = existing.json()[0]
                cnt = int(cur.get("sample_count", 1))
                new_count = cnt + 1
                new_lat = (float(cur["lat"]) * cnt + lat) / new_count
                new_lon = (float(cur["lon"]) * cnt + lon) / new_count
            up = await client.post(
                f"{sb_url}/rest/v1/cell_tower_locations",
                headers={
                    **headers,
                    "Prefer": "resolution=merge-duplicates",
                },
                params={"on_conflict": "mcc,mnc,lac,cell_id"},
                json={
                    "mcc": mcc,
                    "mnc": mnc,
                    "lac": lac,
                    "cell_id": cid,
                    "lat": new_lat,
                    "lon": new_lon,
                    "sample_count": new_count,
                },
            )
            if up.status_code >= 400:
                global _LAST_SUPABASE_ERROR
                _LAST_SUPABASE_ERROR = (
                    f"RPC HTTP {resp.status_code}: {resp.text[:120]} | "
                    f"REST HTTP {up.status_code}: {up.text[:120]}"
                )
            return up.status_code < 400

        try:
            outcomes = await asyncio.gather(*(_send_one(r) for r in reports))
            ok_count = sum(1 for o in outcomes if o)
            if ok_count > 0:
                _LAST_SUPABASE_ERROR = None
                return ok_count, "supabase_rest"
        except Exception as exc:
            _LAST_SUPABASE_ERROR = str(exc)[:200]
            logger.warning("Supabase REST upload failed, using memory fallback: %s", exc)

    db_url = (os.getenv("DATABASE_URL") or "").strip()
    if db_url:
        try:
            from services import db_service

            await db_service.create_tables()
            inserted = await db_service.insert_cell_reports_bulk(reports)
            return inserted, "postgres"
        except Exception as exc:
            logger.warning("Postgres upload failed, using memory fallback: %s", exc)

    for r in reports:
        key = (int(r["mcc"]), int(r["mnc"]), int(r["lac"]), int(r["cellId"]))
        lat = float(r["lat"])
        lon = float(r["lon"])
        entry = _CELL_AGG.get(key)
        if entry is None:
            _CELL_AGG[key] = [lat, lon, 1.0]
        else:
            count = entry[2] + 1.0
            entry[0] = (entry[0] * entry[2] + lat) / count
            entry[1] = (entry[1] * entry[2] + lon) / count
            entry[2] = count
    _record_recent_train_pings(reports)
    return len(reports), "memory"


async def _persist_resolved_tower(
    mcc: int,
    mnc: int,
    lac: int,
    cell_id: int,
    lat: float,
    lon: float,
    sample_count: int = 1,
) -> str:
    """Persist an externally resolved cell tower into Supabase / Postgres / RAM."""
    global _LAST_SUPABASE_ERROR
    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        headers = {
            **_supabase_headers(sb_key),
            "Prefer": "resolution=merge-duplicates",
        }
        try:
            up = await client.post(
                f"{sb_url}/rest/v1/cell_tower_locations",
                headers=headers,
                params={"on_conflict": "mcc,mnc,lac,cell_id"},
                json={
                    "mcc": mcc,
                    "mnc": mnc,
                    "lac": lac,
                    "cell_id": cell_id,
                    "lat": round(lat, 6),
                    "lon": round(lon, 6),
                    "sample_count": max(1, sample_count),
                },
            )
            if up.status_code < 400:
                _LAST_SUPABASE_ERROR = None
                try:
                    from services.sync_broker import sync_broker

                    sync_broker.bump("celltower")
                except Exception:
                    pass
                return "supabase_rest"
            _LAST_SUPABASE_ERROR = (
                f"Auto-seed location upsert HTTP {up.status_code}: {up.text[:140]}"
            )
            logger.warning("Supabase auto-seed failed: %s", _LAST_SUPABASE_ERROR)
        except Exception as exc:
            _LAST_SUPABASE_ERROR = str(exc)[:200]
            logger.warning("Supabase auto-seed failed: %s", exc)

    if (os.getenv("DATABASE_URL") or "").strip():
        try:
            from services import db_service

            await db_service.create_tables()
            await db_service.insert_cell_reports_bulk(
                [
                    {
                        "mcc": mcc,
                        "mnc": mnc,
                        "lac": lac,
                        "cellId": cell_id,
                        "lat": lat,
                        "lon": lon,
                    }
                ]
            )
            return "postgres"
        except Exception as exc:
            logger.warning("Postgres auto-seed failed: %s", exc)

    _CELL_AGG[(mcc, mnc, lac, cell_id)] = [lat, lon, float(max(1, sample_count))]
    return "memory"


def _is_valid_coords(lat: Any, lon: Any) -> Optional[Tuple[float, float]]:
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return None
    if (
        not math.isfinite(lat_f)
        or not math.isfinite(lon_f)
        or (lat_f == 0.0 and lon_f == 0.0)
        or not (-90.0 <= lat_f <= 90.0)
        or not (-180.0 <= lon_f <= 180.0)
    ):
        return None
    return lat_f, lon_f


_BEACONDB_FALLBACK_RADIOS: Tuple[str, ...] = ("lte", "gsm", "wcdma", "nr")


def _normalize_radio_type(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    clean = str(raw).strip().lower()
    if clean in ("lte", "4g", "lte-a"):
        return "lte"
    if clean in ("gsm", "2g", "edge", "gprs"):
        return "gsm"
    if clean in ("wcdma", "umts", "3g", "hspa", "hspa+", "hspap"):
        return "wcdma"
    if clean in ("nr", "5g", "nr5g"):
        return "nr"
    return None


async def _resolve_via_beacondb(
    mcc: int,
    mnc: int,
    lac: int,
    cell_id: int,
    radio_type: Optional[str] = None,
) -> Optional[Tuple[float, float, str]]:
    """Query BeaconDB (keyless open geolocation API) with required lowercase radioType."""
    client = get_http_client()
    explicit = _normalize_radio_type(radio_type)
    candidates: List[str] = (
        [explicit] if explicit is not None else list(_BEACONDB_FALLBACK_RADIOS)
    )

    for rt in candidates:
        payload = {
            "considerIp": False,
            "cellTowers": [
                {
                    "radioType": rt,
                    "mobileCountryCode": mcc,
                    "mobileNetworkCode": mnc,
                    "locationAreaCode": lac,
                    "cellId": cell_id,
                }
            ],
        }
        try:
            resp = await client.post(
                "https://beacondb.net/v1/geolocate",
                headers={
                    "User-Agent": "FindMyTrain/1.0",
                    "Content-Type": "application/json",
                },
                json=payload,
                timeout=3.5,
                follow_redirects=True,
            )
            if resp.status_code != 200:
                continue
            data = resp.json()
            loc = data.get("location") if isinstance(data, dict) else None
            if not isinstance(loc, dict):
                continue
            coords = _is_valid_coords(loc.get("lat"), loc.get("lng"))
            if coords is None:
                continue
            return coords[0], coords[1], "beacondb"
        except Exception as exc:
            logger.debug(
                "BeaconDB geolocate failed for %s/%s/%s/%s (%s): %s",
                mcc,
                mnc,
                lac,
                cell_id,
                rt,
                exc,
            )
    return None


async def _resolve_via_opencellid(
    mcc: int,
    mnc: int,
    lac: int,
    cell_id: int,
) -> Optional[Tuple[float, float, str]]:
    """Query OpenCelliD single-cell API when OPENCELLID_KEY / OPENCELLID_API_KEY is set."""
    ocid_key = _clean_env_value(
        os.getenv("OPENCELLID_KEY") or os.getenv("OPENCELLID_API_KEY")
    )
    if not ocid_key:
        return None
    client = get_http_client()
    try:
        resp = await client.get(
            "https://opencellid.org/cell/get",
            params={
                "key": ocid_key,
                "mcc": str(mcc),
                "mnc": str(mnc),
                "lac": str(lac),
                "cellid": str(cell_id),
                "format": "json",
            },
            timeout=3.5,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        if not isinstance(data, dict) or data.get("error"):
            return None
        coords = _is_valid_coords(data.get("lat"), data.get("lon"))
        if coords is None:
            return None
        return coords[0], coords[1], "opencellid"
    except Exception as exc:
        logger.debug("OpenCelliD lookup failed for %s/%s/%s/%s: %s", mcc, mnc, lac, cell_id, exc)
        return None


async def lookup_tower(
    mcc: int,
    mnc: int,
    lac: int,
    cell_id: int,
    radio_type: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Lookup tower in Supabase/Postgres/RAM, auto-seeding misses via BeaconDB & OpenCelliD."""
    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        try:
            resp = await client.get(
                f"{sb_url}/rest/v1/cell_tower_locations",
                headers=_supabase_headers(sb_key),
                params={
                    "mcc": f"eq.{mcc}",
                    "mnc": f"eq.{mnc}",
                    "lac": f"eq.{lac}",
                    "cell_id": f"eq.{cell_id}",
                    "select": "mcc,mnc,lac,cell_id,lat,lon,sample_count",
                    "limit": "1",
                },
            )
            if resp.status_code == 200:
                rows = resp.json()
                if isinstance(rows, list) and rows:
                    row = rows[0]
                    lat = float(row["lat"])
                    lon = float(row["lon"])
                    return {
                        "mcc": int(row["mcc"]),
                        "mnc": int(row["mnc"]),
                        "lac": int(row["lac"]),
                        "cellId": int(row["cell_id"]),
                        "lat": round(lat, 6),
                        "lon": round(lon, 6),
                        "sample_count": int(row.get("sample_count", 1)),
                        "nearest_station": nearest_station(lat, lon),
                        "storage": "supabase_rest",
                    }
        except Exception as exc:
            logger.warning("Supabase REST lookup failed: %s", exc)

    if (os.getenv("DATABASE_URL") or "").strip():
        try:
            from services import db_service

            loc = await db_service.get_cell_location(mcc, mnc, lac, cell_id)
            if loc is not None:
                lat = float(loc["lat"])
                lon = float(loc["lon"])
                return {
                    "mcc": loc["mcc"],
                    "mnc": loc["mnc"],
                    "lac": loc["lac"],
                    "cellId": loc["cell_id"],
                    "lat": round(lat, 6),
                    "lon": round(lon, 6),
                    "sample_count": loc["sample_count"],
                    "nearest_station": nearest_station(lat, lon),
                    "storage": "postgres",
                }
        except Exception as exc:
            logger.warning("Postgres lookup failed: %s", exc)

    mem = _CELL_AGG.get((mcc, mnc, lac, cell_id))
    if mem is not None:
        lat, lon = mem[0], mem[1]
        return {
            "mcc": mcc,
            "mnc": mnc,
            "lac": lac,
            "cellId": cell_id,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "sample_count": int(mem[2]),
            "nearest_station": nearest_station(lat, lon),
            "storage": "memory",
        }

    # Cache miss across primary store: try BeaconDB (free, no key) -> OpenCelliD fallback
    resolved = await _resolve_via_beacondb(
        mcc,
        mnc,
        lac,
        cell_id,
        radio_type=radio_type,
    )
    if resolved is None:
        resolved = await _resolve_via_opencellid(mcc, mnc, lac, cell_id)
    if resolved is None:
        return None

    res_lat, res_lon, source_name = resolved
    persisted_to = await _persist_resolved_tower(
        mcc,
        mnc,
        lac,
        cell_id,
        res_lat,
        res_lon,
        sample_count=1,
    )
    return {
        "mcc": mcc,
        "mnc": mnc,
        "lac": lac,
        "cellId": cell_id,
        "lat": round(res_lat, 6),
        "lon": round(res_lon, 6),
        "sample_count": 1,
        "nearest_station": nearest_station(res_lat, res_lon),
        "storage": f"{persisted_to}+{source_name}",
    }


def _parse_iso_ts(raw: Any) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp string or datetime into UTC-aware datetime."""
    if isinstance(raw, datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
    if not raw:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _record_recent_train_pings(reports: List[Dict[str, Any]]) -> None:
    """Keep a bounded in-memory ring of recent train pings for non-Supabase mode."""
    for rep in reports:
        raw_train = str(rep.get("trainNo") or rep.get("train_no") or "").strip().upper()
        if not raw_train:
            continue
        try:
            lat = float(rep["lat"])
            lon = float(rep["lon"])
        except (KeyError, TypeError, ValueError):
            continue
        if not (math.isfinite(lat) and math.isfinite(lon) and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            continue
        ts_val = rep.get("ts") or datetime.now(timezone.utc).isoformat()
        bucket = _RECENT_TRAIN_PINGS.setdefault(raw_train, [])
        bucket.append({"lat": lat, "lon": lon, "ts": str(ts_val), "train_no": raw_train})
        if len(bucket) > 25:
            del bucket[:-25]


def _resolve_route_stops_with_coords(train_no: str) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """Return static train payload plus route stops that have valid coordinates."""
    store.ensure_loaded()
    static_payload = store.build_static_status(train_no)
    if not isinstance(static_payload, dict):
        return None, []
    stops = static_payload.get("stops") or []
    geo_stops: List[Dict[str, Any]] = []
    for idx, stop in enumerate(stops):
        if not isinstance(stop, dict):
            continue
        code = str(stop.get("s") or "").strip().upper()
        if not code:
            continue
        st_info = store.stations_by_code.get(code)
        if not isinstance(st_info, dict):
            continue
        slat = st_info.get("lat")
        slng = st_info.get("lng")
        if slat is None or slng is None:
            continue
        try:
            f_lat = float(slat)
            f_lng = float(slng)
        except (TypeError, ValueError):
            continue
        if not (math.isfinite(f_lat) and math.isfinite(f_lng)):
            continue
        geo_stops.append(
            {
                "route_idx": idx,
                "code": code,
                "name": str(stop.get("n") or st_info.get("name") or code),
                "lat": f_lat,
                "lon": f_lng,
                "km": stop.get("km"),
            }
        )
    return static_payload, geo_stops


async def _fetch_candidate_train_pings(
    clean_no: str,
    cutoff_dt: datetime,
    max_age_seconds: int,
) -> List[Dict[str, Any]]:
    """Query Supabase -> Postgres -> RAM ring for recent cell_tower_reports rows."""
    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        try:
            resp = await client.get(
                f"{sb_url}/rest/v1/cell_tower_reports",
                headers=_supabase_headers(sb_key),
                params={
                    "train_no": f"eq.{clean_no}",
                    "ts": f"gte.{cutoff_dt.isoformat()}",
                    "select": "lat,lon,ts,train_no",
                    "order": "ts.desc",
                    "limit": "5",
                },
            )
            if resp.status_code == 200:
                payload = resp.json()
                return payload if isinstance(payload, list) else []
            logger.warning(
                "Supabase train ping query HTTP %s for %s",
                resp.status_code,
                clean_no,
            )
        except Exception as exc:
            logger.warning("Supabase train ping query failed for %s: %s", clean_no, exc)

    if (os.getenv("DATABASE_URL") or "").strip():
        try:
            from services import db_service

            rows = await db_service.get_recent_train_pings(clean_no, max_age_seconds)
            if rows:
                return rows
        except Exception as exc:
            logger.warning("Postgres train ping query failed for %s: %s", clean_no, exc)

    return list(_RECENT_TRAIN_PINGS.get(clean_no, []))


def _pick_forward_segment(
    latest_lat: float,
    latest_lon: float,
    best_geo_pos: int,
    best_dist_km: float,
    geo_stops: List[Dict[str, Any]],
    prev_ping: Optional[Tuple[float, float, datetime]],
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], Optional[float]]:
    """Determine (current_stop, next_stop, distance_to_next_km) along the train route."""
    cur_stop = geo_stops[best_geo_pos]
    is_at_station = best_dist_km <= _CROWD_RELAY_AT_STATION_KM

    if is_at_station:
        next_stop = (
            geo_stops[best_geo_pos + 1]
            if best_geo_pos + 1 < len(geo_stops)
            else None
        )
        dist_next = (
            round(_haversine_km(latest_lat, latest_lon, next_stop["lat"], next_stop["lon"]), 2)
            if next_stop is not None
            else None
        )
        return cur_stop, next_stop, dist_next

    # Decide if ping lies between (best_geo_pos - 1 -> best_geo_pos) or (best_geo_pos -> best_geo_pos + 1).
    has_prev = best_geo_pos > 0
    has_next = best_geo_pos + 1 < len(geo_stops)

    approaching_best: Optional[bool] = None
    if prev_ping is not None:
        prev_dist = _haversine_km(prev_ping[0], prev_ping[1], cur_stop["lat"], cur_stop["lon"])
        if prev_dist - best_dist_km > 0.05:
            approaching_best = True
        elif best_dist_km - prev_dist > 0.05:
            approaching_best = False

    if approaching_best is None:
        # Geometric dot product against forward (cur -> next) and backward (cur -> prev) vectors.
        cos_scale = max(0.2, math.cos(math.radians(cur_stop["lat"])))
        dx = (latest_lon - cur_stop["lon"]) * cos_scale
        dy = latest_lat - cur_stop["lat"]
        if has_next and not has_prev:
            approaching_best = False
        elif has_prev and not has_next:
            approaching_best = True
        elif has_next and has_prev:
            nxt = geo_stops[best_geo_pos + 1]
            prv = geo_stops[best_geo_pos - 1]
            fnx = (nxt["lon"] - cur_stop["lon"]) * cos_scale
            fny = nxt["lat"] - cur_stop["lat"]
            bpx = (prv["lon"] - cur_stop["lon"]) * cos_scale
            bpy = prv["lat"] - cur_stop["lat"]
            dot_next = dx * fnx + dy * fny
            dot_prev = dx * bpx + dy * bpy
            approaching_best = dot_prev > dot_next

    if approaching_best and has_prev:
        seg_cur = geo_stops[best_geo_pos - 1]
        seg_next = cur_stop
        return seg_cur, seg_next, round(best_dist_km, 2)

    if has_next:
        seg_next = geo_stops[best_geo_pos + 1]
        dist_next = _haversine_km(latest_lat, latest_lon, seg_next["lat"], seg_next["lon"])
        return cur_stop, seg_next, round(dist_next, 2)

    return cur_stop, None, None


async def get_fresh_train_ping(
    train_no: str,
    max_age_seconds: int = 300,
    *,
    now: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Fetch & route-validate the latest passenger ping for `train_no` within `max_age_seconds`."""
    clean_no = (train_no or "").strip().upper()
    if not clean_no or max_age_seconds <= 0:
        return None

    now_dt = now or datetime.now(timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=timezone.utc)
    cutoff_dt = now_dt - timedelta(seconds=max_age_seconds)

    raw_rows = await _fetch_candidate_train_pings(clean_no, cutoff_dt, max_age_seconds)
    if not raw_rows:
        return None

    parsed_rows: List[Tuple[float, float, datetime]] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        try:
            lat = float(row.get("lat"))
            lon = float(row.get("lon"))
        except (TypeError, ValueError):
            continue
        if not (math.isfinite(lat) and math.isfinite(lon) and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            continue
        ts_dt = _parse_iso_ts(row.get("ts") or row.get("created_at"))
        if ts_dt is None:
            continue
        age_sec = (now_dt - ts_dt).total_seconds()
        if age_sec < -30 or age_sec > max_age_seconds:
            continue
        parsed_rows.append((lat, lon, ts_dt))

    if not parsed_rows:
        return None
    parsed_rows.sort(key=lambda r: r[2], reverse=True)

    static_payload, geo_stops = _resolve_route_stops_with_coords(clean_no)
    if static_payload is None or not geo_stops:
        return None

    # Validate against actual route corridor (reject off-route pings > 5 km).
    valid_pings: List[Tuple[float, float, datetime, int, float]] = []
    for lat, lon, ts_dt in parsed_rows:
        best_pos = -1
        best_dist = float("inf")
        for g_idx, g_stop in enumerate(geo_stops):
            d_km = _haversine_km(lat, lon, g_stop["lat"], g_stop["lon"])
            if d_km < best_dist:
                best_dist = d_km
                best_pos = g_idx
        if best_pos < 0 or best_dist > _CROWD_RELAY_MAX_OFF_ROUTE_KM:
            continue
        valid_pings.append((lat, lon, ts_dt, best_pos, best_dist))

    if not valid_pings:
        return None

    latest_lat, latest_lon, latest_ts, best_pos, best_dist_km = valid_pings[0]
    prev_ping: Optional[Tuple[float, float, datetime]] = None
    speed_kmph: Optional[float] = None
    for cand_lat, cand_lon, cand_ts, _, _ in valid_pings[1:]:
        dt_sec = (latest_ts - cand_ts).total_seconds()
        if dt_sec >= 2.0:
            prev_ping = (cand_lat, cand_lon, cand_ts)
            moved_km = _haversine_km(cand_lat, cand_lon, latest_lat, latest_lon)
            if moved_km <= 15.0:
                calc_speed = (moved_km / dt_sec) * 3600.0
                if 0.0 <= calc_speed <= 180.0:
                    speed_kmph = round(calc_speed, 1)
            break

    cur_stop, next_stop, dist_next_km = _pick_forward_segment(
        latest_lat,
        latest_lon,
        best_pos,
        best_dist_km,
        geo_stops,
        prev_ping,
    )
    updated_seconds_ago = max(0, int(round((now_dt - latest_ts).total_seconds())))
    is_at_station = best_dist_km <= _CROWD_RELAY_AT_STATION_KM

    return {
        "train_no": clean_no,
        "lat": round(latest_lat, 6),
        "lon": round(latest_lon, 6),
        "ts": latest_ts.isoformat(),
        "updated_seconds_ago": updated_seconds_ago,
        "current_station_code": cur_stop["code"],
        "current_station_name": cur_stop["name"],
        "current_route_idx": cur_stop["route_idx"],
        "next_station_code": next_stop["code"] if next_stop is not None else None,
        "next_station_name": next_stop["name"] if next_stop is not None else None,
        "distance_to_next_km": dist_next_km,
        "is_at_station": is_at_station,
        "speed_kmph": speed_kmph,
        "route_distance_km": round(best_dist_km, 3),
    }


def build_crowd_relay_train_status(
    train_no: str,
    date_key: Optional[str],
    ping: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Convert a validated `get_fresh_train_ping` dict into a `TrainStatus` API payload."""
    clean_no = (train_no or "").strip().upper()
    static_payload = store.build_static_status(clean_no)
    if not isinstance(static_payload, dict):
        return None

    stops_out: List[Dict[str, Any]] = []
    cur_code = str(ping.get("current_station_code") or "").strip().upper()
    cur_route_idx = ping.get("current_route_idx")
    raw_stops = static_payload.get("stops") or []

    resolved_idx: Optional[int] = None
    if isinstance(cur_route_idx, int) and 0 <= cur_route_idx < len(raw_stops):
        resolved_idx = cur_route_idx
    else:
        for i, s in enumerate(raw_stops):
            if str(s.get("s") or "").strip().upper() == cur_code:
                resolved_idx = i
                break

    for i, s in enumerate(raw_stops):
        if not isinstance(s, dict):
            continue
        item = dict(s)
        if resolved_idx is not None:
            if i < resolved_idx:
                item["p"] = "passed"
            elif i == resolved_idx:
                item["p"] = "current"
            else:
                item["p"] = "upcoming"
        stops_out.append(item)

    ago = int(ping.get("updated_seconds_ago") or 0)
    payload = dict(static_payload)
    payload.update(
        {
            "tn": clean_no,
            "dl": "Passenger Live",
            "cs": ping.get("current_station_code"),
            "currentStationName": ping.get("current_station_name"),
            "lu": ping.get("ts"),
            "status": "on_time",
            "lat": ping.get("lat"),
            "lng": ping.get("lon"),
            "liveAvailable": True,
            "liveStatusReason": None,
            "source": "crowd_relay",
            "isCrowdVerified": True,
            "updatedSecondsAgo": ago,
            "nextStationCode": ping.get("next_station_code"),
            "distanceToNextKm": ping.get("distance_to_next_km"),
            "isAtStation": bool(ping.get("is_at_station", False)),
            "statusMessage": f"Verified by passenger inside \u2022 {ago}s ago",
            "journeyDate": date_key,
            "stops": stops_out,
        }
    )
    if ping.get("speed_kmph") is not None:
        payload["speedKmph"] = ping["speed_kmph"]
    return payload

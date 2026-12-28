"""Crowd-sourced real-time Bus, Metro & Train passenger telemetry (MongoDB + 10-min TTL)."""

from __future__ import annotations

import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

VALID_CROWD_MODES = {"bus", "metro", "train"}
CROWD_TTL_SECONDS = 600  # 10 minutes active window


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


class CrowdLiveStore:
    """Stores recent on-board passenger GPS stop matches for Bus & Metro."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._memory: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._col = None
        self._active_train_channels: set[str] = set()
        self._active_train_channels_ts: float = 0.0
        uri = (os.getenv("MONGODB_URI") or "").strip()
        if uri:
            try:
                from pymongo import ASCENDING, DESCENDING, MongoClient

                client = MongoClient(
                    uri,
                    serverSelectionTimeoutMS=4000,
                    tz_aware=True,
                )
                db_name = (os.getenv("MONGODB_DB") or "findmytrain").strip()
                col = client[db_name]["crowd_live_reports"]
                col.create_index(
                    [("updated_at_dt", ASCENDING)],
                    expireAfterSeconds=CROWD_TTL_SECONDS,
                    background=True,
                )
                col.create_index(
                    [("channel_key", ASCENDING), ("updated_at_dt", DESCENDING)],
                    background=True,
                )
                col.create_index(
                    [("channel_key", ASCENDING), ("user_id", ASCENDING)],
                    unique=True,
                    background=True,
                )
                self._col = col
            except Exception:
                self._col = None

    @staticmethod
    def _channel(mode: str, route_id: str) -> str:
        return f"{mode.strip().lower()}|{route_id.strip()}"

    def report_position(
        self,
        *,
        mode: str,
        route_id: str,
        user_id: str,
        stop_name: str,
        stop_index: int,
        next_stop_name: Optional[str] = None,
        distance_meters: Optional[int] = None,
        lat: Optional[float] = None,
        lng: Optional[float] = None,
        trip_id: Optional[str] = None,
        speed_kmph: Optional[float] = None,
    ) -> Dict[str, Any]:
        m = mode.strip().lower()
        if m not in VALID_CROWD_MODES:
            raise ValueError("Invalid mode; expected 'bus', 'metro', or 'train'")
        rid = route_id.strip()
        uid = user_id.strip()
        if not rid or not uid or not stop_name.strip():
            raise ValueError("route_id, user_id, and stop_name are required")

        now = _utcnow()
        now_iso = _iso(now)
        channel = self._channel(m, rid)
        clean_trip = (trip_id or "").strip() or None
        clean_speed = (
            round(float(speed_kmph), 1)
            if speed_kmph is not None and float(speed_kmph) >= 0
            else None
        )
        doc: Dict[str, Any] = {
            "channel_key": channel,
            "mode": m,
            "route_id": rid,
            "user_id": uid,
            "stop_name": stop_name.strip(),
            "stop_index": max(0, int(stop_index)),
            "next_stop_name": (next_stop_name or "").strip() or None,
            "distance_meters": int(distance_meters)
            if distance_meters is not None
            else None,
            "lat": lat,
            "lng": lng,
            "trip_id": clean_trip,
            "speed_kmph": clean_speed,
            "updated_at": now_iso,
            "updated_at_dt": now,
        }

        if self._col is not None:
            self._col.update_one(
                {"channel_key": channel, "user_id": uid},
                {"$set": doc},
                upsert=True,
            )
            if m == "train":
                with self._lock:
                    self._active_train_channels.add(channel)
                    if self._active_train_channels_ts <= 0.0:
                        self._active_train_channels_ts = time.monotonic()
        else:
            with self._lock:
                bucket = self._memory.setdefault(channel, {})
                bucket[uid] = doc

        return self.get_live(m, rid)

    def get_live(self, mode: str, route_id: str) -> Dict[str, Any]:
        m = mode.strip().lower()
        if m not in VALID_CROWD_MODES:
            raise ValueError("Invalid mode; expected 'bus', 'metro', or 'train'")
        rid = route_id.strip()
        channel = self._channel(m, rid)
        cutoff = _utcnow() - timedelta(seconds=CROWD_TTL_SECONDS)

        docs: List[Dict[str, Any]] = []
        if self._col is not None:
            if m == "train":
                now_mono = time.monotonic()
                need_refresh = False
                with self._lock:
                    if (now_mono - self._active_train_channels_ts) > 10.0:
                        need_refresh = True
                if need_refresh:
                    try:
                        keys = set(
                            self._col.distinct(
                                "channel_key",
                                {
                                    "mode": "train",
                                    "updated_at_dt": {"$gte": cutoff},
                                },
                            )
                        )
                        with self._lock:
                            self._active_train_channels = keys
                            self._active_train_channels_ts = time.monotonic()
                    except Exception:
                        pass
                with self._lock:
                    has_hint = (
                        self._active_train_channels_ts > 0.0
                        and channel not in self._active_train_channels
                    )
                if has_hint:
                    return {
                        "mode": m,
                        "route_id": rid,
                        "live_available": False,
                        "active_riders": 0,
                        "active_trips": [],
                    }
            docs = list(
                self._col.find(
                    {
                        "channel_key": channel,
                        "updated_at_dt": {"$gte": cutoff},
                    }
                )
                .sort("updated_at_dt", -1)
                .limit(20)
            )
        else:
            with self._lock:
                bucket = self._memory.get(channel, {})
                expired = [
                    uid
                    for uid, d in bucket.items()
                    if d["updated_at_dt"] < cutoff
                ]
                for uid in expired:
                    del bucket[uid]
                docs = sorted(
                    bucket.values(),
                    key=lambda d: d["updated_at_dt"],
                    reverse=True,
                )

        if not docs:
            return {
                "mode": m,
                "route_id": rid,
                "live_available": False,
                "active_riders": 0,
                "active_trips": [],
            }

        latest = docs[0]
        latest_dt = latest["updated_at_dt"]
        if latest_dt.tzinfo is None:
            latest_dt = latest_dt.replace(tzinfo=timezone.utc)
        age_sec = max(0, int((_utcnow() - latest_dt).total_seconds()))

        # Aggregate active trips so Metro results cards can show per-departure live telemetry.
        trip_buckets: Dict[str, List[Dict[str, Any]]] = {}
        for d in docs:
            tid = (d.get("trip_id") or "").strip()
            if tid:
                trip_buckets.setdefault(tid, []).append(d)

        active_trips: List[Dict[str, Any]] = []
        for tid, bucket in trip_buckets.items():
            head = bucket[0]
            hdt = head["updated_at_dt"]
            if hdt.tzinfo is None:
                hdt = hdt.replace(tzinfo=timezone.utc)
            active_trips.append(
                {
                    "trip_id": tid,
                    "active_riders": len(bucket),
                    "stop_name": head["stop_name"],
                    "stop_index": head["stop_index"],
                    "next_stop_name": head.get("next_stop_name"),
                    "distance_meters": head.get("distance_meters"),
                    "speed_kmph": head.get("speed_kmph"),
                    "updated_at": head["updated_at"],
                    "age_seconds": max(0, int((_utcnow() - hdt).total_seconds())),
                }
            )

        return {
            "mode": m,
            "route_id": rid,
            "live_available": True,
            "active_riders": len(docs),
            "stop_name": latest["stop_name"],
            "stop_index": latest["stop_index"],
            "next_stop_name": latest.get("next_stop_name"),
            "distance_meters": latest.get("distance_meters"),
            "trip_id": latest.get("trip_id"),
            "speed_kmph": latest.get("speed_kmph"),
            "updated_at": latest["updated_at"],
            "age_seconds": age_sec,
            "active_trips": active_trips,
            "source": "crowd_onboard",
        }


crowd_live_store = CrowdLiveStore()

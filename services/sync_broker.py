"""Lightweight in-memory revision tracker & SSE event coordinator for backend-to-UI sync."""

from __future__ import annotations

import asyncio
import hashlib
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

_IST = timezone(timedelta(hours=5, minutes=30))
_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
_WATCHED_DATA_FILES = (
    "express_schedules.json",
    "express_index.json",
    "local_timetable.json",
    "local_fares.json",
    "metro_fares.json",
    "bus_stops.json",
    "bus_routes.json",
    "station_codes.json",
    "popular_trains.json",
)


def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return max(lo, min(hi, int(raw)))
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return default


def build_remote_config() -> Dict[str, Any]:
    """Server-controlled client tuning shipped via /api/data/sync."""
    return {
        "boardChunkSize": _env_int("REMOTE_BOARD_CHUNK_SIZE", 8, 2, 12),
        "boardMaxParallel": _env_int("REMOTE_BOARD_MAX_PARALLEL", 2, 1, 4),
        "boardMaxTrains": _env_int("REMOTE_BOARD_MAX_TRAINS", 24, 6, 40),
        "boardTimeoutMs": _env_int("REMOTE_BOARD_TIMEOUT_MS", 12000, 4000, 25000),
        "snapshotTimeoutMs": _env_int("REMOTE_SNAPSHOT_TIMEOUT_MS", 10000, 4000, 25000),
        "snapshotCacheSec": _env_int("REMOTE_SNAPSHOT_CACHE_SEC", 18, 5, 120),
        "directRailRadarFallback": _env_bool("REMOTE_DIRECT_RAILRADAR_FALLBACK", True),
    }


class SyncBroker:
    """Tracks monotonic per-domain backend revisions and wakes SSE listeners immediately."""

    def __init__(self) -> None:
        self.seq: int = 1
        self.schedules_version: str = os.getenv("DATA_VERSION", "1.0.0").strip() or "1.0.0"
        self.alerts_rev: int = 1
        self.platforms_rev: int = 1
        self.stations_rev: int = 1
        self.celltower_rev: int = 1
        self.changed_domains: List[str] = ["schedules"]
        self.changed_trains: List[str] = []
        self.active_date: str = datetime.now(_IST).strftime("%Y-%m-%d")
        self.updated_at: str = datetime.now(_IST).isoformat()
        self._base_disk_fingerprint: str = self._compute_disk_fingerprint()
        self.local_timetable_hash: str = ""
        self.local_fares_hash: str = ""
        self.metro_fares_hash: str = ""
        self.metro_networks_hash: str = ""
        self.bus_bundle_hash: str = ""
        self.stations_bundle_hash: str = ""
        self._refresh_bundle_hashes()
        self._waiters: set[asyncio.Event] = set()

    @staticmethod
    def _metro_network_filenames() -> List[str]:
        try:
            return sorted(
                p.name
                for p in _DATA_DIR.glob("metro_*.json")
                if p.name != "metro_fares.json"
            )
        except OSError:
            return []

    @staticmethod
    def _compute_file_hash(filename: str) -> str:
        p = _DATA_DIR / filename
        try:
            return hashlib.sha1(p.read_bytes()).hexdigest()[:10]
        except OSError:
            return ""

    @staticmethod
    def _compute_multi_file_hash(filenames: List[str]) -> str:
        h = hashlib.sha1()
        found = 0
        for name in filenames:
            p = _DATA_DIR / name
            try:
                raw = p.read_bytes()
            except OSError:
                continue
            found += 1
            h.update(f"{name}:".encode("utf-8"))
            h.update(raw)
            h.update(b"\n")
        return h.hexdigest()[:10] if found else ""

    @staticmethod
    def _compute_local_timetable_hash() -> str:
        return SyncBroker._compute_file_hash("local_timetable.json")

    def _refresh_bundle_hashes(self) -> None:
        self.local_timetable_hash = self._compute_file_hash("local_timetable.json")
        self.local_fares_hash = self._compute_file_hash("local_fares.json")
        self.metro_fares_hash = self._compute_file_hash("metro_fares.json")
        self.metro_networks_hash = self._compute_multi_file_hash(
            self._metro_network_filenames()
        )
        self.bus_bundle_hash = self._compute_multi_file_hash(
            ["bus_stops.json", "bus_routes.json"]
        )
        self.stations_bundle_hash = self._compute_multi_file_hash(
            ["station_codes.json", "popular_trains.json"]
        )

    @staticmethod
    def _compute_disk_fingerprint() -> str:
        parts: List[str] = []
        watched = [*_WATCHED_DATA_FILES, *SyncBroker._metro_network_filenames()]
        for fname in watched:
            p = _DATA_DIR / fname
            try:
                st = p.stat()
                parts.append(f"{fname}:{st.st_mtime_ns}:{st.st_size}")
            except OSError:
                continue
        return hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()[:12]

    def check_disk_changes(self) -> bool:
        """Detect live on-disk dataset edits without full file reads."""
        current = self._compute_disk_fingerprint()
        if current != self._base_disk_fingerprint:
            self._base_disk_fingerprint = current
            self._refresh_bundle_hashes()
            suffix = current[:6]
            base = self.schedules_version.split("+")[0]
            self.bump("schedules", schedule_version=f"{base}+{suffix}")
            return True
        return False

    def check_daily_rollover(self, now_ist: Optional[datetime] = None) -> bool:
        """Advance server state cleanly once IST midnight passes."""
        today_ist = (now_ist or datetime.now(_IST)).strftime("%Y-%m-%d")
        if today_ist == self.active_date:
            return False
        self.active_date = today_ist
        self.bump("alerts")
        return True

    def bump(
        self,
        domain: str,
        *,
        train_no: Optional[str] = None,
        schedule_version: Optional[str] = None,
    ) -> int:
        """Increment monotonic revision and notify all active SSE waiters."""
        self.seq += 1
        self.updated_at = datetime.now(_IST).isoformat()

        if domain == "schedules":
            if schedule_version and schedule_version.strip():
                self.schedules_version = schedule_version.strip()
            else:
                base = self.schedules_version.split("+")[0]
                self.schedules_version = f"{base}+r{self.seq}"
        elif domain == "alerts":
            self.alerts_rev += 1
        elif domain == "platforms":
            self.platforms_rev += 1
        elif domain == "stations":
            self.stations_rev += 1
        elif domain == "celltower":
            self.celltower_rev += 1

        if domain not in self.changed_domains:
            self.changed_domains = [domain, *self.changed_domains][:5]
        if train_no:
            clean = train_no.strip().upper()
            if clean and clean not in self.changed_trains:
                self.changed_trains = [clean, *self.changed_trains][:20]

        for waiter in list(self._waiters):
            waiter.set()
        return self.seq

    def etag(self) -> str:
        cfg = build_remote_config()
        cfg_sig = hashlib.sha1(repr(sorted(cfg.items())).encode("utf-8")).hexdigest()[:6]
        return (
            f'"{self.seq}:{self.schedules_version}:{self.local_timetable_hash}:'
            f'{self.local_fares_hash}:{self.metro_fares_hash}:{self.metro_networks_hash}:'
            f'{self.bus_bundle_hash}:{self.stations_bundle_hash}:'
            f'{self.alerts_rev}:{self.platforms_rev}:{self.stations_rev}:{cfg_sig}"'
        )

    def snapshot(self, client_version: Optional[str] = None) -> Dict[str, Any]:
        latest = self.schedules_version
        needs_update = (
            client_version is not None
            and client_version.strip() != ""
            and client_version.strip() != latest
        )
        remote_config = build_remote_config()
        return {
            "seq": self.seq,
            "update": needs_update,
            "latest_version": latest,
            "schedules_version": latest,
            "local_timetable_hash": self.local_timetable_hash,
            "local_fares_hash": self.local_fares_hash,
            "metro_fares_hash": self.metro_fares_hash,
            "metro_networks_hash": self.metro_networks_hash,
            "bus_bundle_hash": self.bus_bundle_hash,
            "stations_bundle_hash": self.stations_bundle_hash,
            "alerts_rev": self.alerts_rev,
            "platforms_rev": self.platforms_rev,
            "stations_rev": self.stations_rev,
            "celltower_rev": self.celltower_rev,
            "changed_domains": list(self.changed_domains),
            "changed_trains": list(self.changed_trains),
            "active_date": self.active_date,
            "updated_at": self.updated_at,
            "remote_config": remote_config,
            "etag": self.etag(),
        }

    async def wait_for_update(self, last_seq: int, timeout: float = 15.0) -> bool:
        """Await until `seq > last_seq` or `timeout` seconds elapse."""
        self.check_disk_changes()
        if self.seq > last_seq:
            return True
        ev = asyncio.Event()
        self._waiters.add(ev)
        try:
            await asyncio.wait_for(ev.wait(), timeout=max(0.05, timeout))
            return self.seq > last_seq
        except asyncio.TimeoutError:
            self.check_disk_changes()
            return self.seq > last_seq
        finally:
            self._waiters.discard(ev)

    def reset(self, version: Optional[str] = None) -> None:
        self.seq = 1
        self.schedules_version = (version or os.getenv("DATA_VERSION", "1.0.0")).strip() or "1.0.0"
        self.alerts_rev = 1
        self.platforms_rev = 1
        self.stations_rev = 1
        self.celltower_rev = 1
        self.changed_domains = ["schedules"]
        self.changed_trains = []
        self.active_date = datetime.now(_IST).strftime("%Y-%m-%d")
        self.updated_at = datetime.now(_IST).isoformat()
        self._base_disk_fingerprint = self._compute_disk_fingerprint()
        self._refresh_bundle_hashes()


sync_broker = SyncBroker()

"""4-layer caching & singleflight anti-stampede coordinator for live train lookups."""

from __future__ import annotations

import asyncio
import copy
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from cachetools import TTLCache

LIVE_CACHE_HEADERS: Dict[str, str] = {
    "Cache-Control": "public, max-age=8, s-maxage=15, stale-while-revalidate=20",
    "CDN-Cache-Control": "public, max-age=15, stale-while-revalidate=20",
}

LOCAL_LIVE_CACHE_HEADERS: Dict[str, str] = {
    "Cache-Control": "public, max-age=4, s-maxage=6, stale-while-revalidate=10",
    "CDN-Cache-Control": "public, max-age=6, stale-while-revalidate=10",
}

STATIC_CACHE_HEADERS: Dict[str, str] = {
    "Cache-Control": "public, max-age=3600, s-maxage=86400",
    "CDN-Cache-Control": "public, max-age=86400",
}


def is_completed_journey(payload: Optional[Dict[str, Any]]) -> bool:
    """Return True only when live tracking confirms arrival at the final destination."""
    if not isinstance(payload, dict) or not payload.get("liveAvailable"):
        return False
    stops = payload.get("stops")
    if not isinstance(stops, list) or len(stops) < 2:
        return False
    reason = str(payload.get("liveStatusReason") or "").strip().lower()
    if reason == "destination_reached" or bool(payload.get("journeyCompleted")):
        return True
    last = stops[-1]
    if not isinstance(last, dict):
        return False
    last_state = str(last.get("p") or "").strip().lower()
    if last_state == "destination_reached":
        return True
    cs = str(payload.get("cs") or "").strip().upper()
    last_code = str(last.get("s") or "").strip().upper()
    if cs and last_code and cs == last_code:
        if last_state == "arrived":
            return True
        msg_low = str(payload.get("statusMessage") or "").strip().lower()
        if msg_low.startswith("arrived "):
            return True
    return False


def normalize_completed_snapshot(
    payload: Dict[str, Any],
    date_key: str,
) -> Dict[str, Any]:
    """Deep-copy and normalize a confirmed completed journey snapshot for a service date."""
    snap = copy.deepcopy(payload)
    snap["liveAvailable"] = True
    snap["journeyCompleted"] = True
    snap["completedDate"] = date_key
    snap["journeyDate"] = str(snap.get("journeyDate") or date_key)
    snap["liveStatusReason"] = "destination_reached"

    stops = snap.get("stops")
    if isinstance(stops, list) and len(stops) >= 2:
        for i in range(len(stops) - 1):
            st = stops[i]
            if isinstance(st, dict) and str(st.get("p") or "") in (
                "upcoming",
                "not_departed",
                "",
            ):
                st["p"] = "departed"
        last = stops[-1]
        if isinstance(last, dict):
            last["p"] = "destination_reached"
            if not snap.get("cs"):
                snap["cs"] = last.get("s")
            dest_name = str(last.get("n") or last.get("s") or "").strip()
            msg = str(snap.get("statusMessage") or "").strip()
            if not msg or not msg.lower().startswith("arrived "):
                snap["statusMessage"] = f"Arrived {dest_name}"
    return snap


_CODE_ALIASES: Dict[str, str] = {
    "BCT": "MMCT",
    "BCL": "MMCT",
    "CSTM": "CSMT",
    "DR": "DDR",
    "JHS": "VGLJ",
    "VGLB": "VGLJ",
    "ALD": "PRYJ",
    "MGS": "DDU",
    "LTT": "LTT",
}
_KM_TO_NEXT_RE = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*(km|kms|m)\s+to\s+(.+)$",
    re.IGNORECASE,
)


def _canon_station_code(code: Any) -> str:
    c = str(code or "").strip().upper()
    return _CODE_ALIASES.get(c, c)


def _parse_iso_dt(raw: Any) -> Optional[datetime]:
    text = str(raw or "").strip()
    if "T" not in text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _extract_progress_rank(
    payload: Dict[str, Any],
    ref_stops: Optional[list[Any]] = None,
) -> Optional[Tuple[int, int, Optional[float]]]:
    """Return `(stop_idx, phase_rank, rem_km)` along `ref_stops` or `payload['stops']`."""
    stops = ref_stops if isinstance(ref_stops, list) and ref_stops else payload.get("stops")
    if not isinstance(stops, list) or len(stops) < 2:
        return None

    cs = _canon_station_code(payload.get("cs"))
    idx = -1
    if cs:
        for i, st in enumerate(stops):
            if isinstance(st, dict) and _canon_station_code(st.get("s")) == cs:
                idx = i
                break
    if idx < 0:
        # Fallback: locate last non-upcoming stop on payload's own stops
        own_stops = payload.get("stops")
        if isinstance(own_stops, list):
            for i in range(len(own_stops) - 1, -1, -1):
                st = own_stops[i]
                if not isinstance(st, dict):
                    continue
                p = str(st.get("p") or "").strip().lower()
                if p in ("arrived", "passing", "departed", "destination_reached"):
                    cand_code = _canon_station_code(st.get("s"))
                    for j, rs in enumerate(stops):
                        if isinstance(rs, dict) and _canon_station_code(rs.get("s")) == cand_code:
                            idx = j
                            break
                    break
    if idx < 0:
        return None

    msg = str(payload.get("statusMessage") or "").strip()
    msg_low = msg.lower()
    phase_rank = 1
    rem_km: Optional[float] = None
    km_match = _KM_TO_NEXT_RE.match(msg)
    if km_match:
        phase_rank = 3
        val = float(km_match.group(1))
        unit = km_match.group(2).lower()
        rem_km = val / 1000.0 if unit == "m" else val
    elif msg_low.startswith("departed "):
        phase_rank = 2
    elif msg_low.startswith("passing "):
        phase_rank = 1
    elif msg_low.startswith("arrived ") or msg_low.startswith("at "):
        phase_rank = 1

    return idx, phase_rank, rem_km


def is_backward_live_regression(
    prev_payload: Optional[Dict[str, Any]],
    cand_payload: Optional[Dict[str, Any]],
) -> bool:
    """True when `cand_payload` regresses backwards behind `prev_payload` across 1-4 stops."""
    if not isinstance(prev_payload, dict) or not isinstance(cand_payload, dict):
        return False
    if not prev_payload.get("liveAvailable") or not cand_payload.get("liveAvailable"):
        return False
    if cand_payload.get("source") == "crowd_relay" and prev_payload.get("source") != "crowd_relay":
        return False

    prev_reason = str(prev_payload.get("liveStatusReason") or "").strip().lower()
    cand_reason = str(cand_payload.get("liveStatusReason") or "").strip().lower()
    if prev_reason in ("cancelled", "not_running_on_date", "not_started_yet"):
        return False
    if cand_reason in ("cancelled", "not_running_on_date", "destination_reached"):
        return False

    prev_jd = str(prev_payload.get("journeyDate") or "").strip()
    cand_jd = str(cand_payload.get("journeyDate") or "").strip()
    if prev_jd and cand_jd and prev_jd != cand_jd:
        return False

    # Allow genuine override if upstream timestamp jumped forward >= 5 minutes.
    prev_lu = _parse_iso_dt(prev_payload.get("lu"))
    cand_lu = _parse_iso_dt(cand_payload.get("lu"))
    if prev_lu is not None and cand_lu is not None:
        if (cand_lu - prev_lu).total_seconds() >= 300:
            return False

    ref_stops = (
        prev_payload.get("stops")
        if len(prev_payload.get("stops") or []) >= len(cand_payload.get("stops") or [])
        else cand_payload.get("stops")
    )
    prev_rank = _extract_progress_rank(prev_payload, ref_stops=ref_stops)
    cand_rank = _extract_progress_rank(cand_payload, ref_stops=ref_stops)
    if prev_rank is None or cand_rank is None:
        return False

    prev_idx, prev_phase, prev_rem = prev_rank
    cand_idx, cand_phase, cand_rem = cand_rank

    if 1 <= (prev_idx - cand_idx) <= 4:
        return True
    if cand_idx == prev_idx:
        if cand_phase < prev_phase:
            return True
        if (
            cand_rem is not None
            and prev_rem is not None
            and cand_rem > prev_rem + 0.8
        ):
            return True
    return False


_TRANSIENT_FAILURE_REASONS = {
    "provider_temporarily_unavailable",
    "rate_limited",
    "upstream_timeout",
    "awaiting_live_update",
}


class _SharedLiveBackend:
    """Optional cross-instance L2 shared cache (Upstash Redis REST or MongoDB TTL).

    Enables 1,000+ users across multiple serverless containers to share one fresh
    upstream fetch without multiplying rate-limit risk, degrading silently to
    process-local RAM when no shared backend is configured or reachable.
    """

    def __init__(self) -> None:
        self._mongo_checked = False
        self._mongo_col = None

    @staticmethod
    def _l2_enabled() -> bool:
        """Use external L2 cache only on multi-instance serverless or when explicitly enabled."""
        if (os.getenv("LIVE_CACHE_L2_ENABLED") or "").strip().lower() in ("1", "true", "yes"):
            return True
        if (os.getenv("LIVE_CACHE_L2_ENABLED") or "").strip().lower() in ("0", "false", "no"):
            return False
        return bool((os.getenv("VERCEL") or "").strip())

    @property
    def backend_name(self) -> str:
        if os.getenv("PYTEST_CURRENT_TEST"):
            return "memory"
        if not self._l2_enabled():
            return "memory"
        if self._has_upstash():
            return "upstash_redis"
        if self._ensure_mongo() is not None:
            return "mongodb"
        return "memory"

    @staticmethod
    def _has_upstash() -> bool:
        if not _SharedLiveBackend._l2_enabled():
            return False
        return bool(
            (os.getenv("UPSTASH_REDIS_REST_URL") or "").strip()
            and (os.getenv("UPSTASH_REDIS_REST_TOKEN") or "").strip()
        )

    def _ensure_mongo(self):
        if self._mongo_col is not None:
            return self._mongo_col
        if self._mongo_checked:
            return None
        self._mongo_checked = True
        uri = (os.getenv("MONGODB_URI") or "").strip()
        if not uri or os.getenv("PYTEST_CURRENT_TEST"):
            return None
        try:
            from pymongo import ASCENDING, MongoClient

            client = MongoClient(
                uri,
                serverSelectionTimeoutMS=1500,
                connectTimeoutMS=1500,
                socketTimeoutMS=1500,
                tz_aware=True,
            )
            db_name = (os.getenv("MONGODB_DB") or "findmytrain").strip()
            col = client[db_name]["live_train_snapshots"]
            col.create_index([("expire_at", ASCENDING)], expireAfterSeconds=0, background=True)
            col.create_index([("cache_id", ASCENDING)], unique=True, background=True)
            self._mongo_col = col
        except Exception:
            self._mongo_col = None
        return self._mongo_col

    @staticmethod
    def _doc_id(kind: str, key: Tuple[str, str]) -> str:
        return f"fmt:{kind}:{key[0]}|{key[1]}"

    async def get_json(self, kind: str, key: Tuple[str, str]) -> Optional[Dict[str, Any]]:
        if os.getenv("PYTEST_CURRENT_TEST") and not self._has_upstash():
            return None
        doc_id = self._doc_id(kind, key)
        if self._has_upstash():
            try:
                from services.http_pool import get_http_client

                base = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
                token = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
                resp = await asyncio.wait_for(
                    get_http_client().get(
                        f"{base}/get/{doc_id}",
                        headers={"Authorization": f"Bearer {token}"},
                    ),
                    timeout=0.55,
                )
                if resp.status_code == 200:
                    raw_val = (resp.json() or {}).get("result")
                    if isinstance(raw_val, str) and raw_val:
                        parsed = json.loads(raw_val)
                        if isinstance(parsed, dict):
                            return parsed
            except Exception:
                return None
            return None

        col = self._ensure_mongo()
        if col is None:
            return None
        try:
            from services.executors import run_in_mongo_executor

            now_utc = datetime.now(timezone.utc)
            doc = await asyncio.wait_for(
                run_in_mongo_executor(
                    col.find_one,
                    {"cache_id": doc_id, "expire_at": {"$gt": now_utc}},
                    {"payload": 1, "_id": 0},
                ),
                timeout=0.65,
            )
            if isinstance(doc, dict) and isinstance(doc.get("payload"), dict):
                return copy.deepcopy(doc["payload"])
        except Exception:
            return None
        return None

    async def set_json(
        self,
        kind: str,
        key: Tuple[str, str],
        payload: Dict[str, Any],
        ttl_seconds: int,
    ) -> None:
        if os.getenv("PYTEST_CURRENT_TEST") and not self._has_upstash():
            return
        if not isinstance(payload, dict):
            return
        doc_id = self._doc_id(kind, key)
        if self._has_upstash():
            try:
                from services.http_pool import get_http_client

                base = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
                token = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
                encoded = json.dumps(payload, separators=(",", ":"))
                await asyncio.wait_for(
                    get_http_client().post(
                        f"{base}/set/{doc_id}?EX={int(ttl_seconds)}",
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Content-Type": "text/plain",
                        },
                        content=encoded,
                    ),
                    timeout=0.6,
                )
            except Exception:
                pass
            return

        col = self._ensure_mongo()
        if col is None:
            return
        try:
            from services.executors import run_in_mongo_executor

            expire_at = datetime.now(timezone.utc) + timedelta(seconds=int(ttl_seconds))
            snap = copy.deepcopy(payload)
            await asyncio.wait_for(
                run_in_mongo_executor(
                    col.update_one,
                    {"cache_id": doc_id},
                    {
                        "$set": {
                            "cache_id": doc_id,
                            "kind": kind,
                            "payload": snap,
                            "expire_at": expire_at,
                            "updated_at": datetime.now(timezone.utc),
                        }
                    },
                    upsert=True,
                ),
                timeout=0.8,
            )
        except Exception:
            pass


class SingleflightLiveCache:
    """In-memory TTLCache + shared L2 cache + completed snapshot + singleflight.

    When 1,000 requests hit the same `(train_no, start_date)` concurrently on a cache miss,
    only 1 upstream fetch executes while all callers await and share the exact result.
    Confirmed completed journeys are preserved per `(train_no, start_date)` for 48 hours so
    subsequent refreshes after live feeds go silent never overwrite arrival history.
    """

    def __init__(
        self,
        maxsize: int = 2048,
        ttl_seconds: int = 60,
        stale_backup_seconds: int = 180,
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._stale_backup_seconds = stale_backup_seconds
        self._cache: TTLCache[Tuple[str, str], Any] = TTLCache(
            maxsize=maxsize,
            ttl=ttl_seconds,
        )
        self._stale_cache: TTLCache[Tuple[str, str], Dict[str, Any]] = TTLCache(
            maxsize=maxsize,
            ttl=stale_backup_seconds,
        )
        self._completed_cache: TTLCache[Tuple[str, str], Dict[str, Any]] = TTLCache(
            maxsize=max(maxsize, 4096),
            ttl=48 * 3600,
        )
        self._cache_ts: Dict[Tuple[str, str], float] = {}
        self._inflight: Dict[Tuple[str, str], asyncio.Future[Any]] = {}
        self._shared = _SharedLiveBackend()
        self._pending_writes: set[asyncio.Task[None]] = set()

    @property
    def shared_backend_name(self) -> str:
        return self._shared.backend_name

    def _schedule_l2_write(
        self,
        kind: str,
        key: Tuple[str, str],
        payload: Dict[str, Any],
        ttl_seconds: int,
    ) -> None:
        if self._shared.backend_name == "memory" and not self._shared._has_upstash():
            return
        if len(self._pending_writes) >= 12:
            return
        try:
            task = asyncio.create_task(
                self._shared.set_json(kind, key, payload, ttl_seconds)
            )
            self._pending_writes.add(task)
            task.add_done_callback(self._pending_writes.discard)
        except Exception:
            pass

    def get_cached(self, key: Tuple[str, str]) -> Any:
        return self._cache.get(key)

    def set_cached(
        self,
        key: Tuple[str, str],
        value: Any,
        *,
        skip_l2: bool = False,
    ) -> None:
        self._cache[key] = value
        self._cache_ts[key] = time.monotonic()
        if isinstance(value, dict) and value.get("liveAvailable"):
            self._stale_cache[key] = copy.deepcopy(value)
            if not skip_l2 and self._shared.backend_name != "memory":
                self._schedule_l2_write("live", key, value, max(self._ttl_seconds, 20))
                if (os.getenv("LIVE_CACHE_L2_EPHEMERAL") or "").strip().lower() in ("1", "true", "yes"):
                    self._schedule_l2_write("stale", key, value, self._stale_backup_seconds)

    def get_completed(self, key: Tuple[str, str]) -> Optional[Dict[str, Any]]:
        snap = self._completed_cache.get(key)
        return copy.deepcopy(snap) if isinstance(snap, dict) else None

    def set_completed(
        self,
        key: Tuple[str, str],
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        normalized = normalize_completed_snapshot(payload, key[1])
        self._completed_cache[key] = normalized
        self._schedule_l2_write("done", key, normalized, 48 * 3600)
        return copy.deepcopy(normalized)

    def clear(self) -> None:
        self._cache.clear()
        self._stale_cache.clear()
        self._completed_cache.clear()
        self._cache_ts.clear()
        self._inflight.clear()

    async def get_or_fetch(
        self,
        key: Tuple[str, str],
        fetcher: Callable[[], Awaitable[Any]],
        *,
        bypass_cache: bool = False,
        max_cache_age_seconds: Optional[int] = None,
        skip_l2: bool = False,
    ) -> Tuple[Any, bool]:
        """Return `(result, cache_hit)` coalescing concurrent misses per key."""
        if not bypass_cache:
            cached = self._cache.get(key)
            if cached is not None:
                within_age = True
                if max_cache_age_seconds is not None:
                    cached_at = self._cache_ts.get(key)
                    if (
                        cached_at is None
                        or (time.monotonic() - cached_at) > max_cache_age_seconds
                    ):
                        within_age = False
                if within_age:
                    return copy.deepcopy(cached) if isinstance(cached, dict) else cached, True
            completed = self.get_completed(key)
            if completed is not None:
                return completed, True
            # Check cross-instance shared cache (Upstash Redis / MongoDB) in parallel before hitting upstream
            if not skip_l2 and (self._shared.backend_name != "memory" or self._shared._has_upstash()):
                l2_done, l2_live = await asyncio.gather(
                    self._shared.get_json("done", key),
                    self._shared.get_json("live", key),
                )
                if isinstance(l2_done, dict) and is_completed_journey(l2_done):
                    restored = self.set_completed(key, l2_done)
                    self._cache[key] = restored
                    return restored, True
                if isinstance(l2_live, dict) and l2_live.get("liveAvailable"):
                    l2_fresh = True
                    if max_cache_age_seconds is not None:
                        lu_dt = _parse_iso_dt(l2_live.get("lu"))
                        if lu_dt is not None:
                            l2_age = (datetime.now(timezone.utc) - lu_dt).total_seconds()
                            if l2_age > max(max_cache_age_seconds, 12):
                                l2_fresh = False
                    if l2_fresh:
                        self._cache[key] = l2_live
                        self._cache_ts[key] = time.monotonic()
                        self._stale_cache[key] = copy.deepcopy(l2_live)
                        return copy.deepcopy(l2_live), True

        existing_future = self._inflight.get(key)
        if existing_future is not None:
            result = await asyncio.shield(existing_future)
            return result, False

        prev_live_raw = self._cache.get(key) or self._stale_cache.get(key)
        prev_live = (
            copy.deepcopy(prev_live_raw)
            if isinstance(prev_live_raw, dict) and prev_live_raw.get("liveAvailable")
            else None
        )

        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        self._inflight[key] = future

        try:
            result = await fetcher()
            if isinstance(result, dict):
                if is_completed_journey(result):
                    result = self.set_completed(key, result)
                    self._cache[key] = result
                else:
                    existing_completed = self.get_completed(key)
                    if existing_completed is not None:
                        # Preserve confirmed terminal arrival for this service date when
                        # upstream drops live data or emits a regressive stub on refresh.
                        result = existing_completed
                        self._cache[key] = result
                    else:
                        if prev_live is not None and is_backward_live_regression(
                            prev_live,
                            result,
                        ):
                            result = prev_live
                        is_live = bool(result.get("liveAvailable"))
                        reason = str(result.get("liveStatusReason") or "").strip().lower()
                        if is_live:
                            self.set_cached(key, result, skip_l2=skip_l2)
                        elif reason in ("not_running_on_date", "invalid_train_number", "cancelled"):
                            self._cache[key] = result
                        elif reason in _TRANSIENT_FAILURE_REASONS:
                            # Serve recent <=180s emergency live backup across outages instead of flashing Unavailable
                            backup = self._stale_cache.get(key)
                            if (
                                not skip_l2
                                and not isinstance(backup, dict)
                                and (
                                    self._shared.backend_name != "memory"
                                    or self._shared._has_upstash()
                                )
                            ):
                                backup = await self._shared.get_json("stale", key)
                            if isinstance(backup, dict) and backup.get("liveAvailable"):
                                result = copy.deepcopy(backup)
                                self._cache[key] = result
            else:
                existing_completed = self.get_completed(key)
                if existing_completed is not None:
                    result = existing_completed
                elif result is not None:
                    self._cache[key] = result
            if not future.done():
                future.set_result(result)
            return result, False
        except BaseException as exc:
            if not future.done():
                future.set_exception(exc)
            raise
        finally:
            if self._inflight.get(key) is future:
                self._inflight.pop(key, None)


live_cache = SingleflightLiveCache(maxsize=2048, ttl_seconds=45)

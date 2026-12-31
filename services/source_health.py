"""Rolling provider health scoring & dynamic hedged-race priority ordering."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import threading
from typing import Deque, Dict, Iterable, List, Optional, Tuple

_IST = timezone(timedelta(hours=5, minutes=30))

BASE_PRIORITY_LOCAL: Tuple[str, ...] = (
    "railradar",
    "railyatri",
    "confirmtkt_ssr",
    "runningstatus_in",
)
BASE_PRIORITY_EXPRESS: Tuple[str, ...] = (
    "railradar",
    "railyatri",
    "confirmtkt_ssr",
    "runningstatus_in",
)

_OUTCOME_WEIGHTS: Dict[str, float] = {
    "ok": 1.0,
    "shallow": 0.55,
    "stale": 0.30,
    "mismatched": 0.15,
    "error": 0.0,
}


@dataclass
class _SourceStats:
    outcomes: Deque[Tuple[float, float, str]] = field(default_factory=lambda: deque(maxlen=30))
    total_probes: int = 0
    success_count: int = 0
    stale_count: int = 0
    mismatch_count: int = 0
    error_count: int = 0
    rate_limit_count: int = 0
    consecutive_failures: int = 0
    last_ok_at: Optional[str] = None
    last_error: Optional[str] = None
    last_status_code: Optional[int] = None


class SourceHealthTracker:
    """Thread-safe rolling health tracker for upstream railway live feeds (scoped by express/local)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stats: Dict[str, _SourceStats] = {}
        self._scoped: Dict[Tuple[str, str], _SourceStats] = {}

    def reset(self) -> None:
        with self._lock:
            self._stats.clear()
            self._scoped.clear()

    def record(
        self,
        source: str,
        *,
        outcome: str,
        category: str = "express",
        latency_ms: float = 0.0,
        status_code: Optional[int] = None,
        error: Optional[str] = None,
    ) -> None:
        """Record a probe outcome (`ok`, `authoritative_inactive`, `shallow`, `stale`, `mismatched`, `error`)."""
        clean_src = source.strip().lower()
        clean_cat = "local" if category == "local" else "express"
        if not clean_src:
            return
        with self._lock:
            targets = [
                self._stats.setdefault(clean_src, _SourceStats()),
                self._scoped.setdefault((clean_src, clean_cat), _SourceStats()),
            ]
            for st in targets:
                st.total_probes += 1
                if status_code is not None:
                    st.last_status_code = status_code

                if outcome == "authoritative_inactive":
                    # Train legitimately not running today / cancelled — do not penalize provider.
                    st.consecutive_failures = 0
                    continue

                weight = _OUTCOME_WEIGHTS.get(outcome, 0.0)
                st.outcomes.append((weight, max(0.0, float(latency_ms)), outcome))

                if outcome == "ok":
                    st.success_count += 1
                    st.consecutive_failures = 0
                    st.last_ok_at = datetime.now(_IST).isoformat()
                    st.last_error = None
                elif outcome == "stale":
                    st.stale_count += 1
                    st.consecutive_failures += 1
                    st.last_error = error or "Stale upstream timestamp"
                elif outcome == "mismatched":
                    st.mismatch_count += 1
                    st.consecutive_failures += 1
                    st.last_error = error or "Mismatched timetable route"
                elif outcome == "shallow":
                    st.consecutive_failures = 0
                    if error:
                        st.last_error = error
                else:
                    st.error_count += 1
                    if status_code in (403, 429):
                        st.rate_limit_count += 1
                    st.consecutive_failures += 1
                    st.last_error = error or (
                        f"HTTP {status_code}" if status_code else "Probe failed"
                    )

    def _evaluate_unlocked(self, st: Optional[_SourceStats]) -> Tuple[float, str, float]:
        if st is None or len(st.outcomes) == 0:
            return 1.0, "healthy", 0.0

        # Wait for at least 3 scored probes before marking degraded from a single blip
        avg_weight = sum(w for w, _, _ in st.outcomes) / len(st.outcomes)
        avg_latency = sum(lat for _, lat, _ in st.outcomes) / len(st.outcomes)

        # Penalize consecutive ongoing failures strongly
        if st.consecutive_failures >= 3:
            effective = min(avg_weight, 0.25)
            status = "down"
        elif st.consecutive_failures == 2 and len(st.outcomes) >= 2:
            effective = min(avg_weight, 0.45)
            status = "degraded"
        elif len(st.outcomes) < 3 and st.consecutive_failures <= 1:
            effective = max(avg_weight, 0.85)
            status = "healthy"
        else:
            effective = avg_weight
            if effective >= 0.65:
                status = "healthy"
            elif effective >= 0.35:
                status = "degraded"
            else:
                status = "down"

        return round(effective, 3), status, round(avg_latency, 1)

    def get_score(self, source: str, *, category: Optional[str] = None) -> float:
        with self._lock:
            clean = source.strip().lower()
            st = (
                self._scoped.get((clean, "local" if category == "local" else "express"))
                if category is not None
                else self._stats.get(clean)
            )
            score, _, _ = self._evaluate_unlocked(st)
            return score

    def get_status(self, source: str, *, category: Optional[str] = None) -> str:
        with self._lock:
            clean = source.strip().lower()
            st = (
                self._scoped.get((clean, "local" if category == "local" else "express"))
                if category is not None
                else self._stats.get(clean)
            )
            _, status, _ = self._evaluate_unlocked(st)
            return status

    def compute_race_delays(
        self,
        *,
        is_local: bool,
        available_sources: Iterable[str],
        min_secondary_delay: float = 0.0,
    ) -> Dict[str, float]:
        """Compute staggered hedge delays dynamically promoting healthy sources above degraded/down ones."""
        base_order = BASE_PRIORITY_LOCAL if is_local else BASE_PRIORITY_EXPRESS
        base_idx = {name: i for i, name in enumerate(base_order)}
        cat = "local" if is_local else "express"
        unique = list(dict.fromkeys(s.strip().lower() for s in available_sources if s.strip()))

        with self._lock:
            scored: List[Tuple[int, float, int, str, str]] = []
            for src in unique:
                score, status, _ = self._evaluate_unlocked(self._scoped.get((src, cat)))
                tier = 0 if status == "healthy" else (1 if status == "degraded" else 2)
                scored.append((tier, -score, base_idx.get(src, 99), src, status))

        # Preserve default priority order among equally healthy sources
        scored.sort(key=lambda item: (item[0], item[2] if item[0] == 0 else item[1]))

        healthy_slots = (0.0, 0.25, 0.95, 1.45)
        delays: Dict[str, float] = {}
        healthy_pos = 0
        degraded_pos = 0
        for idx, (tier, _, _, src, _) in enumerate(scored):
            if tier == 0:
                delay = healthy_slots[min(healthy_pos, len(healthy_slots) - 1)]
                healthy_pos += 1
            elif tier == 1:
                delay = 1.20 + degraded_pos * 0.25
                degraded_pos += 1
            else:
                delay = 1.80 + degraded_pos * 0.25
                degraded_pos += 1
            if idx > 0 and min_secondary_delay > 0.0 and delay < min_secondary_delay:
                delay = min_secondary_delay + (idx - 1) * 0.25
            delays[src] = round(delay, 2)
        return delays

    def snapshot(self) -> Dict[str, object]:
        """Return diagnostic health telemetry and live priority orders across all known providers."""
        all_known = list(dict.fromkeys(BASE_PRIORITY_EXPRESS + BASE_PRIORITY_LOCAL))
        with self._lock:
            for k in self._stats:
                if k not in all_known:
                    all_known.append(k)
            sources_report: Dict[str, Dict[str, object]] = {}
            for src in all_known:
                st = self._stats.get(src)
                score, status, avg_lat = self._evaluate_unlocked(st)
                sources_report[src] = {
                    "status": status,
                    "score": score,
                    "avgLatencyMs": avg_lat,
                    "totalProbes": st.total_probes if st else 0,
                    "successCount": st.success_count if st else 0,
                    "staleCount": st.stale_count if st else 0,
                    "mismatchCount": st.mismatch_count if st else 0,
                    "errorCount": st.error_count if st else 0,
                    "rateLimitCount": st.rate_limit_count if st else 0,
                    "consecutiveFailures": st.consecutive_failures if st else 0,
                    "lastStatusCode": st.last_status_code if st else None,
                    "lastOkAt": st.last_ok_at if st else None,
                    "lastError": st.last_error if st else None,
                }

        express_delays = self.compute_race_delays(is_local=False, available_sources=BASE_PRIORITY_EXPRESS)
        local_delays = self.compute_race_delays(is_local=True, available_sources=BASE_PRIORITY_LOCAL)
        return {
            "expressPriority": sorted(express_delays, key=lambda s: express_delays[s]),
            "localPriority": sorted(local_delays, key=lambda s: local_delays[s]),
            "sources": sources_report,
        }


source_health = SourceHealthTracker()

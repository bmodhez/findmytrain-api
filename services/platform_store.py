"""Transactional Platform Correction & Community Verification Store.

Supports:
- Supabase REST RPC (`submit_platform_correction` with `pg_advisory_xact_lock`)
- Transactional SQLite (`BEGIN IMMEDIATE` + thread/async locks) local persistence
  across restarts when Supabase is not configured.

Guarantees:
1. Strict positive-integer validation (`1..30`, max 2 digits) before DB writes.
2. Pending user isolation: unverified submissions are `PENDING_VERIFICATION` and
   shown ONLY to the submitting user until community consensus approves them.
3. Majority threshold: requires >= 5 unique users AND >= 70% agreement on the
   same `(train_no, station_code, direction)` before promoting to `APPROVED`.
4. Anti-spam & deduplication: repeated identical votes return `duplicate=True`,
   and changing one's vote marks the previous record `SUPERSEDED` while counting
   only 1 active vote per unique user.
5. Complete correction history ledger with statuses (`PENDING_VERIFICATION`,
   `APPROVED`, `REJECTED`, `SUPERSEDED`), vote counts, submission & approval
   timestamps, and user notifications on approval/rejection.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from services.celltower_store import _supabase_config, _supabase_headers
from services.http_pool import get_http_client

logger = logging.getLogger(__name__)

MIN_UNIQUE_USERS = 5
MIN_AGREEMENT_PCT = 70
MAX_PLATFORM_LENGTH = 2
MAX_PLATFORM_NUMBER = 30

STATUS_PENDING = "PENDING_VERIFICATION"
STATUS_APPROVED = "APPROVED"
STATUS_REJECTED = "REJECTED"
STATUS_SUPERSEDED = "SUPERSEDED"

VALID_STATUSES = frozenset({
    STATUS_PENDING,
    STATUS_APPROVED,
    STATUS_REJECTED,
    STATUS_SUPERSEDED,
})

_INVALID_PLATFORMS = frozenset({
    "",
    "-1",
    "0",
    "-",
    "?",
    "NA",
    "N/A",
    "NONE",
    "NULL",
    "SCHED",
    "SCHEDULED",
    "UNAVAILABLE",
})

_DEFAULT_SQLITE_PATH = (
    Path(__file__).resolve().parent.parent / "data" / "platform_store.db"
)

# Kept only so legacy test cleanups calling `.clear()` do not AttributeError.
_MEM_VOTES: Dict[Any, Any] = {}
_MEM_CONSENSUS: Dict[Any, Any] = {}

_SQLITE_LOCK = threading.RLock()
_ASYNC_SUBMIT_LOCK = asyncio.Lock()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_direction(raw: Optional[str]) -> str:
    clean = re.sub(r"\s+", " ", str(raw or "")).strip().upper()
    if not clean:
        return "ALL"
    return clean[:32]


def _normalize_user_id(user_id: Optional[str], device_id: Optional[str]) -> str:
    candidate = (user_id or "").strip() or (device_id or "").strip()
    return candidate[:64]


def sanitize_platform(raw: Any) -> Optional[str]:
    """Normalize upstream railway platform labels ('1', '2', '1A') or None."""
    if raw is None or isinstance(raw, bool):
        return None
    clean = str(raw).strip().upper()
    if clean in _INVALID_PLATFORMS:
        return None
    if clean.isdigit():
        num = int(clean)
        if num <= 0 or num > MAX_PLATFORM_NUMBER:
            return None
        return str(num)
    if re.fullmatch(r"[1-9][0-9]{0,2}[A-Z]?", clean):
        return clean
    return None


def sanitize_exit_side(raw: Any) -> Optional[str]:
    """Normalize passenger-submitted exit door side ('left' / 'right') or None."""
    if raw is None or isinstance(raw, bool):
        return None
    clean = re.sub(r"\s+", " ", str(raw)).strip().lower()
    if clean in ("left", "l", "exit left"):
        return "left"
    if clean in ("right", "r", "exit right"):
        return "right"
    return None


def validate_platform_value(raw: Any) -> str:
    """Strictly validate user-submitted platform numbers as positive integers 1..30."""
    if raw is None or isinstance(raw, bool):
        raise ValueError("Platform number is required (enter digits 1-30)")
    clean = str(raw).strip()
    if not clean:
        raise ValueError("Platform number cannot be empty")
    if len(clean) > MAX_PLATFORM_LENGTH:
        raise ValueError("Platform number cannot exceed 2 digits (1-30)")
    if not re.fullmatch(r"[0-9]+", clean):
        raise ValueError(
            "Invalid platform number: use positive integers only (no letters, symbols, decimals, or negatives)"
        )
    num = int(clean)
    if num < 1 or num > MAX_PLATFORM_NUMBER:
        raise ValueError(f"Platform number must be between 1 and {MAX_PLATFORM_NUMBER}")
    return str(num)


def _sqlite_path() -> Path:
    override = (os.getenv("PLATFORM_SQLITE_PATH") or "").strip()
    if override:
        return Path(override)
    try:
        _DEFAULT_SQLITE_PATH.parent.mkdir(parents=True, exist_ok=True)
        probe = _DEFAULT_SQLITE_PATH.parent / ".write_probe"
        probe.touch(exist_ok=True)
        probe.unlink(missing_ok=True)
        return _DEFAULT_SQLITE_PATH
    except OSError:
        return Path(tempfile.gettempdir()) / "platform_store.db"


def _open_sqlite() -> sqlite3.Connection:
    db_path = _sqlite_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=10000;")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS platform_contributions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            train_no TEXT NOT NULL,
            station_code TEXT NOT NULL,
            direction TEXT NOT NULL DEFAULT 'ALL',
            vote TEXT NOT NULL CHECK (vote IN ('confirm', 'correct')),
            previous_platform TEXT,
            suggested_platform TEXT NOT NULL,
            verification_status TEXT NOT NULL DEFAULT 'PENDING_VERIFICATION'
                CHECK (verification_status IN (
                    'PENDING_VERIFICATION', 'APPROVED', 'REJECTED', 'SUPERSEDED'
                )),
            vote_count INTEGER NOT NULL DEFAULT 1,
            is_active INTEGER NOT NULL DEFAULT 1,
            notified INTEGER NOT NULL DEFAULT 0,
            approved_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_pc_group_active
            ON platform_contributions (train_no, station_code, direction, is_active);

        CREATE INDEX IF NOT EXISTS idx_pc_user_train
            ON platform_contributions (user_id, train_no, station_code, direction, id DESC);

        CREATE UNIQUE INDEX IF NOT EXISTS idx_pc_one_active_per_user
            ON platform_contributions (user_id, train_no, station_code, direction)
            WHERE is_active = 1;

        CREATE TABLE IF NOT EXISTS platform_consensus (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            train_no TEXT NOT NULL,
            station_code TEXT NOT NULL,
            direction TEXT NOT NULL DEFAULT 'ALL',
            verified_platform TEXT,
            previous_verified_platform TEXT,
            candidate_platform TEXT,
            candidate_votes INTEGER NOT NULL DEFAULT 0,
            total_votes INTEGER NOT NULL DEFAULT 0,
            agreement_pct REAL NOT NULL DEFAULT 0.0,
            confirmations INTEGER NOT NULL DEFAULT 0,
            epoch INTEGER NOT NULL DEFAULT 0,
            approved_at TEXT,
            updated_at TEXT NOT NULL,
            UNIQUE (train_no, station_code, direction)
        );

        CREATE INDEX IF NOT EXISTS idx_pcons_train
            ON platform_consensus (train_no, station_code);

        CREATE TABLE IF NOT EXISTS station_exit_votes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            station_code TEXT NOT NULL,
            platform TEXT NOT NULL,
            direction TEXT NOT NULL DEFAULT 'ALL',
            exit_side TEXT NOT NULL CHECK (exit_side IN ('left', 'right')),
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_sev_group_active
            ON station_exit_votes (station_code, platform, direction, is_active);

        CREATE TABLE IF NOT EXISTS station_platform_exits (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            station_code TEXT NOT NULL,
            platform TEXT NOT NULL,
            direction TEXT NOT NULL DEFAULT 'ALL',
            verified_exit_side TEXT CHECK (verified_exit_side IN ('left', 'right')),
            candidate_exit_side TEXT CHECK (candidate_exit_side IN ('left', 'right')),
            candidate_votes INTEGER NOT NULL DEFAULT 0,
            total_votes INTEGER NOT NULL DEFAULT 0,
            agreement_pct REAL NOT NULL DEFAULT 0.0,
            updated_at TEXT NOT NULL,
            UNIQUE (station_code, platform, direction)
        );

        CREATE INDEX IF NOT EXISTS idx_spe_station
            ON station_platform_exits (station_code, platform);
        """
    )
    return conn


def reset_state_for_tests() -> None:
    """Reset in-memory caches and wipe current SQLite test DB cleanly."""
    _MEM_VOTES.clear()
    _MEM_CONSENSUS.clear()
    with _SQLITE_LOCK:
        db_path = _sqlite_path()
        if db_path.exists():
            conn = _open_sqlite()
            try:
                conn.execute("DELETE FROM platform_contributions")
                conn.execute("DELETE FROM platform_consensus")
                conn.execute("DELETE FROM station_exit_votes")
                conn.execute("DELETE FROM station_platform_exits")
            finally:
                conn.close()


def _sqlite_submit_tx(
    *,
    train_no: str,
    station_code: str,
    direction: str,
    user_id: str,
    vote: str,
    suggested_platform: str,
    previous_platform: Optional[str],
) -> Dict[str, Any]:
    now = _now_iso()
    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cons = conn.execute(
                """
                SELECT * FROM platform_consensus
                WHERE train_no = ? AND station_code = ? AND direction = ?
                """,
                (train_no, station_code, direction),
            ).fetchone()

            resolved_prev = previous_platform
            if resolved_prev is None and cons is not None and cons["verified_platform"]:
                resolved_prev = str(cons["verified_platform"])

            # Check active submission by this unique user in the current round
            active_prev = conn.execute(
                """
                SELECT * FROM platform_contributions
                WHERE user_id = ? AND train_no = ? AND station_code = ? AND direction = ?
                  AND is_active = 1
                ORDER BY id DESC LIMIT 1
                """,
                (user_id, train_no, station_code, direction),
            ).fetchone()

            if (
                active_prev is not None
                and active_prev["suggested_platform"] == suggested_platform
                and active_prev["vote"] == vote
            ):
                user_count = conn.execute(
                    """
                    SELECT COUNT(*) FROM platform_contributions
                    WHERE user_id = ? AND verification_status IN ('PENDING_VERIFICATION', 'APPROVED')
                    """,
                    (user_id,),
                ).fetchone()[0]
                conn.execute("ROLLBACK")
                return {
                    "status": "ok",
                    "trainNo": train_no,
                    "stationCode": station_code,
                    "direction": direction,
                    "verificationStatus": active_prev["verification_status"],
                    "verifiedPlatform": cons["verified_platform"] if cons else None,
                    "userPendingPlatform": (
                        active_prev["suggested_platform"]
                        if active_prev["verification_status"] == STATUS_PENDING
                        else None
                    ),
                    "candidatePlatform": (
                        cons["candidate_platform"] if cons else suggested_platform
                    ),
                    "candidateVotes": int(cons["candidate_votes"]) if cons else 1,
                    "totalVotes": int(cons["total_votes"]) if cons else 1,
                    "agreementPct": float(cons["agreement_pct"]) if cons else 100.0,
                    "confirmations": int(cons["confirmations"]) if cons else 0,
                    "userContributionCount": max(1, int(user_count)),
                    "duplicate": True,
                    "approvedNow": False,
                    "storage": "sqlite",
                }

            # Also check if user already voted this exact winning platform in the latest
            # settled consensus round so repeat taps after approval do not start spam rounds.
            latest_settled = conn.execute(
                """
                SELECT * FROM platform_contributions
                WHERE user_id = ? AND train_no = ? AND station_code = ? AND direction = ?
                ORDER BY id DESC LIMIT 1
                """,
                (user_id, train_no, station_code, direction),
            ).fetchone()
            if (
                active_prev is None
                and latest_settled is not None
                and latest_settled["verification_status"] == STATUS_APPROVED
                and cons is not None
                and cons["verified_platform"] == suggested_platform
                and latest_settled["suggested_platform"] == suggested_platform
                and cons["approved_at"]
                and latest_settled["approved_at"]
                and str(latest_settled["approved_at"]) >= str(cons["approved_at"])
            ):
                user_count = conn.execute(
                    """
                    SELECT COUNT(*) FROM platform_contributions
                    WHERE user_id = ? AND verification_status IN ('PENDING_VERIFICATION', 'APPROVED')
                    """,
                    (user_id,),
                ).fetchone()[0]
                conn.execute("ROLLBACK")
                return {
                    "status": "ok",
                    "trainNo": train_no,
                    "stationCode": station_code,
                    "direction": direction,
                    "verificationStatus": STATUS_APPROVED,
                    "verifiedPlatform": cons["verified_platform"],
                    "userPendingPlatform": None,
                    "candidatePlatform": cons["candidate_platform"],
                    "candidateVotes": int(cons["candidate_votes"]),
                    "totalVotes": int(cons["total_votes"]),
                    "agreementPct": float(cons["agreement_pct"]),
                    "confirmations": int(cons["confirmations"]),
                    "userContributionCount": max(1, int(user_count)),
                    "duplicate": True,
                    "approvedNow": False,
                    "storage": "sqlite",
                }

            # If user had an earlier active pending submission with a different value,
            # mark it SUPERSEDED so each unique user has strictly 1 active vote.
            if active_prev is not None:
                conn.execute(
                    """
                    UPDATE platform_contributions
                    SET verification_status = ?, is_active = 0, updated_at = ?
                    WHERE id = ?
                    """,
                    (STATUS_SUPERSEDED, now, active_prev["id"]),
                )

            conn.execute(
                """
                INSERT INTO platform_contributions (
                    user_id, device_id, train_no, station_code, direction, vote,
                    previous_platform, suggested_platform, verification_status,
                    vote_count, is_active, notified, approved_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1, 0, NULL, ?, ?)
                """,
                (
                    user_id,
                    user_id,
                    train_no,
                    station_code,
                    direction,
                    vote,
                    resolved_prev,
                    suggested_platform,
                    STATUS_PENDING,
                    now,
                    now,
                ),
            )

            # Tally active unique-user votes in the current round
            grouped = conn.execute(
                """
                SELECT suggested_platform, COUNT(*) AS cnt, MAX(id) AS last_id
                FROM platform_contributions
                WHERE train_no = ? AND station_code = ? AND direction = ? AND is_active = 1
                GROUP BY suggested_platform
                ORDER BY cnt DESC, last_id ASC
                """,
                (train_no, station_code, direction),
            ).fetchall()

            confirm_votes = conn.execute(
                """
                SELECT COUNT(*) FROM platform_contributions
                WHERE train_no = ? AND station_code = ? AND direction = ?
                  AND is_active = 1 AND vote = 'confirm'
                """,
                (train_no, station_code, direction),
            ).fetchone()[0]

            total_votes = sum(int(r["cnt"]) for r in grouped)
            top_plat: Optional[str] = grouped[0]["suggested_platform"] if grouped else None
            top_votes: int = int(grouped[0]["cnt"]) if grouped else 0
            second_votes: int = int(grouped[1]["cnt"]) if len(grouped) > 1 else 0
            agreement_pct = (
                round((top_votes * 100.0) / total_votes, 2) if total_votes > 0 else 0.0
            )

            # Update live vote_count on each active pending entry for its chosen platform
            for r in grouped:
                conn.execute(
                    """
                    UPDATE platform_contributions
                    SET vote_count = ?, updated_at = ?
                    WHERE train_no = ? AND station_code = ? AND direction = ?
                      AND is_active = 1 AND suggested_platform = ?
                    """,
                    (
                        int(r["cnt"]),
                        now,
                        train_no,
                        station_code,
                        direction,
                        r["suggested_platform"],
                    ),
                )

            approved_now = bool(
                top_plat is not None
                and total_votes > 0
                and top_votes >= MIN_UNIQUE_USERS
                and (top_votes * 100) >= (MIN_AGREEMENT_PCT * total_votes)
                and top_votes > second_votes
            )

            prev_verified = cons["verified_platform"] if cons else resolved_prev
            verified_out: Optional[str] = cons["verified_platform"] if cons else None
            new_epoch = int(cons["epoch"]) if cons else 0

            if approved_now and top_plat is not None:
                # Supersede any older previously approved rows if platform changed
                conn.execute(
                    """
                    UPDATE platform_contributions
                    SET verification_status = ?, updated_at = ?
                    WHERE train_no = ? AND station_code = ? AND direction = ?
                      AND verification_status = ? AND is_active = 0
                    """,
                    (
                        STATUS_SUPERSEDED,
                        now,
                        train_no,
                        station_code,
                        direction,
                        STATUS_APPROVED,
                    ),
                )
                # Approve winning voters & reject conflicting voters cleanly
                conn.execute(
                    """
                    UPDATE platform_contributions
                    SET verification_status = CASE
                            WHEN suggested_platform = ? THEN 'APPROVED'
                            ELSE 'REJECTED'
                        END,
                        approved_at = CASE WHEN suggested_platform = ? THEN ? ELSE NULL END,
                        vote_count = CASE WHEN suggested_platform = ? THEN ? ELSE vote_count END,
                        is_active = 0,
                        notified = 0,
                        updated_at = ?
                    WHERE train_no = ? AND station_code = ? AND direction = ? AND is_active = 1
                    """,
                    (
                        top_plat,
                        top_plat,
                        now,
                        top_plat,
                        top_votes,
                        now,
                        train_no,
                        station_code,
                        direction,
                    ),
                )
                verified_out = top_plat
                new_epoch += 1
                approved_ts = now
            else:
                approved_ts = cons["approved_at"] if cons else None

            conn.execute(
                """
                INSERT INTO platform_consensus (
                    train_no, station_code, direction, verified_platform,
                    previous_verified_platform, candidate_platform, candidate_votes,
                    total_votes, agreement_pct, confirmations, epoch, approved_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(train_no, station_code, direction) DO UPDATE SET
                    verified_platform = excluded.verified_platform,
                    previous_verified_platform = COALESCE(
                        platform_consensus.verified_platform,
                        excluded.previous_verified_platform
                    ),
                    candidate_platform = excluded.candidate_platform,
                    candidate_votes = excluded.candidate_votes,
                    total_votes = excluded.total_votes,
                    agreement_pct = excluded.agreement_pct,
                    confirmations = excluded.confirmations,
                    epoch = excluded.epoch,
                    approved_at = excluded.approved_at,
                    updated_at = excluded.updated_at
                """,
                (
                    train_no,
                    station_code,
                    direction,
                    verified_out,
                    prev_verified,
                    top_plat,
                    top_votes,
                    total_votes,
                    agreement_pct,
                    int(confirm_votes),
                    new_epoch,
                    approved_ts,
                    now,
                ),
            )

            user_count = conn.execute(
                """
                SELECT COUNT(*) FROM platform_contributions
                WHERE user_id = ? AND verification_status IN ('PENDING_VERIFICATION', 'APPROVED')
                """,
                (user_id,),
            ).fetchone()[0]

            conn.execute("COMMIT")

            user_status = (
                STATUS_APPROVED
                if (approved_now and suggested_platform == top_plat)
                else (STATUS_REJECTED if approved_now else STATUS_PENDING)
            )
            return {
                "status": "ok",
                "trainNo": train_no,
                "stationCode": station_code,
                "direction": direction,
                "verificationStatus": user_status,
                "verifiedPlatform": verified_out,
                "userPendingPlatform": (
                    None if approved_now else suggested_platform
                ),
                "candidatePlatform": top_plat,
                "candidateVotes": top_votes,
                "totalVotes": total_votes,
                "agreementPct": agreement_pct,
                "confirmations": int(confirm_votes),
                "userContributionCount": max(1, int(user_count)),
                "duplicate": False,
                "approvedNow": approved_now,
                "storage": "sqlite",
            }
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def _sqlite_submit_exit_vote(
    *,
    station_code: str,
    platform: str,
    direction: str,
    user_id: str,
    exit_side: str,
) -> Dict[str, Any]:
    now = _now_iso()
    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                UPDATE station_exit_votes
                SET is_active = 0, updated_at = ?
                WHERE user_id = ? AND station_code = ? AND platform = ? AND direction = ? AND is_active = 1
                """,
                (now, user_id, station_code, platform, direction),
            )
            conn.execute(
                """
                INSERT INTO station_exit_votes (
                    user_id, station_code, platform, direction, exit_side, is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (user_id, station_code, platform, direction, exit_side, now, now),
            )

            vote_rows = conn.execute(
                """
                SELECT exit_side, COUNT(DISTINCT user_id) AS cnt
                FROM station_exit_votes
                WHERE station_code = ? AND platform = ? AND direction = ? AND is_active = 1
                GROUP BY exit_side
                ORDER BY cnt DESC
                """,
                (station_code, platform, direction),
            ).fetchall()

            total_votes = sum(int(r["cnt"] or 0) for r in vote_rows)
            top_side = str(vote_rows[0]["exit_side"]) if vote_rows else exit_side
            top_votes = int(vote_rows[0]["cnt"] or 0) if vote_rows else 0
            agreement = round((top_votes * 100.0) / total_votes, 1) if total_votes > 0 else 0.0

            existing_cons = conn.execute(
                """
                SELECT verified_exit_side FROM station_platform_exits
                WHERE station_code = ? AND platform = ? AND direction = ?
                """,
                (station_code, platform, direction),
            ).fetchone()
            verified_side = (
                str(existing_cons["verified_exit_side"])
                if existing_cons and existing_cons["verified_exit_side"]
                else None
            )
            if total_votes >= MIN_UNIQUE_USERS and agreement >= MIN_AGREEMENT_PCT:
                verified_side = top_side

            conn.execute(
                """
                INSERT INTO station_platform_exits (
                    station_code, platform, direction, verified_exit_side,
                    candidate_exit_side, candidate_votes, total_votes, agreement_pct, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (station_code, platform, direction) DO UPDATE SET
                    verified_exit_side = COALESCE(excluded.verified_exit_side, station_platform_exits.verified_exit_side),
                    candidate_exit_side = excluded.candidate_exit_side,
                    candidate_votes = excluded.candidate_votes,
                    total_votes = excluded.total_votes,
                    agreement_pct = excluded.agreement_pct,
                    updated_at = excluded.updated_at
                """,
                (
                    station_code,
                    platform,
                    direction,
                    verified_side,
                    top_side,
                    top_votes,
                    total_votes,
                    agreement,
                    now,
                ),
            )
            conn.execute("COMMIT")
            return {
                "verifiedExitSide": verified_side,
                "userPendingExitSide": None if verified_side == exit_side else exit_side,
            }
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def _sqlite_fetch_exit_maps(
    *,
    user_id: Optional[str] = None,
    direction: Optional[str] = None,
) -> Dict[str, Any]:
    dir_norm = _normalize_direction(direction) if direction else None
    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            verified: Dict[str, str] = {}
            rows = conn.execute(
                """
                SELECT station_code, platform, direction, verified_exit_side
                FROM station_platform_exits
                WHERE verified_exit_side IS NOT NULL
                """
            ).fetchall()
            for r in rows:
                row_dir = _normalize_direction(r["direction"])
                if dir_norm and row_dir not in (dir_norm, "ALL"):
                    continue
                sc = str(r["station_code"]).upper()
                pf = str(r["platform"]).upper()
                side = sanitize_exit_side(r["verified_exit_side"])
                if not side:
                    continue
                key = f"{sc}|{pf}"
                if key not in verified or (dir_norm and row_dir == dir_norm):
                    verified[key] = side

            pending: Dict[str, str] = {}
            if user_id:
                p_rows = conn.execute(
                    """
                    SELECT station_code, platform, direction, exit_side
                    FROM station_exit_votes
                    WHERE user_id = ? AND is_active = 1
                    ORDER BY id DESC
                    """,
                    (user_id,),
                ).fetchall()
                for r in p_rows:
                    row_dir = _normalize_direction(r["direction"])
                    if dir_norm and row_dir not in (dir_norm, "ALL"):
                        continue
                    key = f"{str(r['station_code']).upper()}|{str(r['platform']).upper()}"
                    if key not in verified:
                        pending.setdefault(key, str(r["exit_side"]))

            return {"verifiedExits": verified, "userPendingExits": pending}
        finally:
            conn.close()


async def get_station_exit_map(
    *,
    direction: Optional[str] = None,
) -> Dict[str, str]:
    """Return global verified `(STATION_CODE|PF) -> left|right` map across all stations."""
    dir_norm = _normalize_direction(direction) if direction else None
    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        try:
            resp = await client.get(
                f"{sb_url}/rest/v1/station_platform_exits",
                headers=_supabase_headers(sb_key),
                params={
                    "verified_exit_side": "not.is.null",
                    "select": "station_code,platform,direction,verified_exit_side",
                    "limit": "2000",
                },
                timeout=4.0,
            )
            if resp.status_code == 200 and isinstance(resp.json(), list):
                out: Dict[str, str] = {}
                for row in resp.json():
                    side = sanitize_exit_side(row.get("verified_exit_side"))
                    if not side:
                        continue
                    row_dir = _normalize_direction(row.get("direction"))
                    if dir_norm and row_dir not in (dir_norm, "ALL"):
                        continue
                    sc = str(row.get("station_code") or "").strip().upper()
                    pf = str(row.get("platform") or "").strip().upper()
                    if not sc or not pf:
                        continue
                    key = f"{sc}|{pf}"
                    if key not in out or (dir_norm and row_dir == dir_norm):
                        out[key] = side
                return out
        except Exception as exc:
            logger.debug("Supabase station_platform_exits fetch fallback to SQLite: %s", exc)
    return _sqlite_fetch_exit_maps(direction=dir_norm)["verifiedExits"]


async def submit_contribution(
    *,
    train_no: str,
    station_code: str,
    device_id: Optional[str] = None,
    user_id: Optional[str] = None,
    direction: Optional[str] = None,
    vote: str,
    suggested_platform: str,
    base_platform: Optional[str] = None,
    previous_platform: Optional[str] = None,
    exit_side: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate and atomically record a platform confirmation or correction."""
    t_no = train_no.strip().upper()
    s_code = station_code.strip().upper()
    u_id = _normalize_user_id(user_id, device_id)
    dir_norm = _normalize_direction(direction)
    vote_norm = vote.strip().lower()
    plat = validate_platform_value(suggested_platform)
    prev_raw = previous_platform if previous_platform is not None else base_platform
    prev_clean = sanitize_platform(prev_raw) if prev_raw is not None else None
    clean_exit = sanitize_exit_side(exit_side) if exit_side is not None else None

    if vote_norm not in ("confirm", "correct"):
        raise ValueError("vote must be 'confirm' or 'correct'")
    if not t_no or not s_code or not u_id:
        raise ValueError("trainNo, stationCode, and userId are required")

    exit_res: Dict[str, Any] = {}
    if clean_exit is not None:
        exit_res = _sqlite_submit_exit_vote(
            station_code=s_code,
            platform=plat,
            direction=dir_norm,
            user_id=u_id,
            exit_side=clean_exit,
        )

    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        headers = _supabase_headers(sb_key)
        try:
            rpc_resp = await client.post(
                f"{sb_url}/rest/v1/rpc/submit_platform_correction",
                headers=headers,
                json={
                    "p_train_no": t_no,
                    "p_station_code": s_code,
                    "p_direction": dir_norm,
                    "p_user_id": u_id,
                    "p_vote": vote_norm,
                    "p_suggested_platform": plat,
                    "p_previous_platform": prev_clean,
                },
                timeout=6.0,
            )
            if rpc_resp.status_code == 200 and isinstance(rpc_resp.json(), dict):
                payload = rpc_resp.json()
                from services.sync_broker import sync_broker

                if not payload.get("duplicate") or clean_exit is not None:
                    sync_broker.bump("platforms", train_no=t_no)
                return {
                    **payload,
                    **exit_res,
                    "trainNo": t_no,
                    "stationCode": s_code,
                    "direction": dir_norm,
                    "storage": "supabase_rpc",
                }
        except Exception as exc:
            logger.warning(
                "Supabase RPC platform submit failed, falling back to SQLite: %s",
                exc,
            )

    async with _ASYNC_SUBMIT_LOCK:
        res = _sqlite_submit_tx(
            train_no=t_no,
            station_code=s_code,
            direction=dir_norm,
            user_id=u_id,
            vote=vote_norm,
            suggested_platform=plat,
            previous_platform=prev_clean,
        )

    if exit_res:
        res = {**res, **exit_res}

    if not res.get("duplicate") or clean_exit is not None:
        from services.sync_broker import sync_broker

        sync_broker.bump("platforms", train_no=t_no)
    return res


def _sqlite_fetch_train_platforms(
    *,
    train_no: str,
    user_id: Optional[str],
    direction: Optional[str],
) -> Dict[str, Any]:
    dir_norm = _normalize_direction(direction) if direction else None
    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            cons_rows = conn.execute(
                """
                SELECT station_code, direction, verified_platform, candidate_votes,
                       total_votes, agreement_pct, approved_at
                FROM platform_consensus
                WHERE train_no = ? AND verified_platform IS NOT NULL
                """,
                (train_no,),
            ).fetchall()

            platforms: Dict[str, str] = {}
            verified_meta: Dict[str, Dict[str, Any]] = {}
            # Apply exact direction match over 'ALL' when direction is supplied
            for r in cons_rows:
                sc = r["station_code"]
                row_dir = r["direction"]
                if dir_norm and row_dir not in (dir_norm, "ALL"):
                    continue
                if sc not in platforms or (dir_norm and row_dir == dir_norm):
                    platforms[sc] = r["verified_platform"]
                    verified_meta[sc] = {
                        "verifiedPlatform": r["verified_platform"],
                        "direction": row_dir,
                        "voteCount": int(r["candidate_votes"] or 0),
                        "totalVotes": int(r["total_votes"] or 0),
                        "agreementPct": float(r["agreement_pct"] or 0.0),
                        "approvedAt": r["approved_at"],
                    }

            user_pending: Dict[str, Dict[str, Any]] = {}
            user_notifications: List[Dict[str, Any]] = []
            if user_id:
                pending_rows = conn.execute(
                    """
                    SELECT station_code, direction, suggested_platform, previous_platform,
                           verification_status, vote_count, created_at
                    FROM platform_contributions
                    WHERE user_id = ? AND train_no = ?
                      AND verification_status = 'PENDING_VERIFICATION' AND is_active = 1
                    ORDER BY id DESC
                    """,
                    (user_id, train_no),
                ).fetchall()
                for r in pending_rows:
                    sc = r["station_code"]
                    row_dir = r["direction"]
                    if dir_norm and row_dir not in (dir_norm, "ALL"):
                        continue
                    user_pending.setdefault(
                        sc,
                        {
                            "suggestedPlatform": r["suggested_platform"],
                            "previousPlatform": r["previous_platform"],
                            "status": r["verification_status"],
                            "voteCount": int(r["vote_count"] or 1),
                            "direction": row_dir,
                            "createdAt": r["created_at"],
                        },
                    )

                notif_rows = conn.execute(
                    """
                    SELECT id, station_code, direction, suggested_platform,
                           verification_status, vote_count, approved_at, updated_at
                    FROM platform_contributions
                    WHERE user_id = ? AND train_no = ?
                      AND verification_status IN ('APPROVED', 'REJECTED')
                      AND notified = 0
                    ORDER BY id DESC
                    LIMIT 20
                    """,
                    (user_id, train_no),
                ).fetchall()
                for r in notif_rows:
                    sc = r["station_code"]
                    row_dir = r["direction"]
                    if dir_norm and row_dir not in (dir_norm, "ALL"):
                        continue
                    user_notifications.append(
                        {
                            "id": int(r["id"]),
                            "trainNo": train_no,
                            "stationCode": sc,
                            "direction": row_dir,
                            "suggestedPlatform": r["suggested_platform"],
                            "verifiedPlatform": platforms.get(sc),
                            "status": r["verification_status"],
                            "voteCount": int(r["vote_count"] or 0),
                            "approvedAt": r["approved_at"],
                            "updatedAt": r["updated_at"],
                        }
                    )

            exit_maps = _sqlite_fetch_exit_maps(user_id=user_id, direction=dir_norm)
            return {
                "trainNo": train_no,
                "direction": dir_norm or "ALL",
                "platforms": platforms,
                "verifiedMeta": verified_meta,
                "userPending": user_pending,
                "userNotifications": user_notifications,
                **exit_maps,
                "storage": "sqlite",
            }
        finally:
            conn.close()


async def get_train_platforms(
    train_no: str,
    *,
    user_id: Optional[str] = None,
    direction: Optional[str] = None,
) -> Dict[str, Any]:
    """Return global verified platforms plus caller's own pending/notifications."""
    t_no = train_no.strip().upper()
    if not t_no:
        return {
            "trainNo": "",
            "direction": _normalize_direction(direction),
            "platforms": {},
            "userPending": {},
            "userNotifications": [],
            "storage": "sqlite",
        }
    u_id = user_id.strip()[:64] if user_id and user_id.strip() else None
    dir_norm = _normalize_direction(direction) if direction else None

    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        headers = _supabase_headers(sb_key)
        try:
            resp = await client.get(
                f"{sb_url}/rest/v1/platform_consensus",
                headers=headers,
                params={
                    "train_no": f"eq.{t_no}",
                    "select": "station_code,direction,verified_platform,candidate_votes,total_votes,agreement_pct,approved_at",
                },
            )
            if resp.status_code == 200:
                rows = resp.json()
                platforms: Dict[str, str] = {}
                verified_meta: Dict[str, Dict[str, Any]] = {}
                for row in rows:
                    vp = sanitize_platform(row.get("verified_platform"))
                    if not vp:
                        continue
                    sc = str(row.get("station_code") or "").upper()
                    row_dir = _normalize_direction(row.get("direction"))
                    if dir_norm and row_dir not in (dir_norm, "ALL"):
                        continue
                    if sc not in platforms or (dir_norm and row_dir == dir_norm):
                        platforms[sc] = vp
                        verified_meta[sc] = {
                            "verifiedPlatform": vp,
                            "direction": row_dir,
                            "voteCount": int(row.get("candidate_votes") or 0),
                            "totalVotes": int(row.get("total_votes") or 0),
                            "agreementPct": float(row.get("agreement_pct") or 0.0),
                            "approvedAt": row.get("approved_at"),
                        }

                user_pending: Dict[str, Dict[str, Any]] = {}
                user_notifications: List[Dict[str, Any]] = []
                if u_id:
                    u_resp = await client.get(
                        f"{sb_url}/rest/v1/platform_contributions",
                        headers=headers,
                        params={
                            "train_no": f"eq.{t_no}",
                            "user_id": f"eq.{u_id}",
                            "select": "id,station_code,direction,suggested_platform,previous_platform,verification_status,vote_count,is_active,notified,created_at,approved_at,updated_at",
                            "order": "id.desc",
                            "limit": "40",
                        },
                    )
                    if u_resp.status_code == 200 and isinstance(u_resp.json(), list):
                        for r in u_resp.json():
                            sc = str(r.get("station_code") or "").upper()
                            row_dir = _normalize_direction(r.get("direction"))
                            if dir_norm and row_dir not in (dir_norm, "ALL"):
                                continue
                            st = r.get("verification_status")
                            if st == STATUS_PENDING and r.get("is_active") is True:
                                user_pending.setdefault(
                                    sc,
                                    {
                                        "suggestedPlatform": r.get("suggested_platform"),
                                        "previousPlatform": r.get("previous_platform"),
                                        "status": st,
                                        "voteCount": int(r.get("vote_count") or 1),
                                        "direction": row_dir,
                                        "createdAt": r.get("created_at"),
                                    },
                                )
                            elif st in (STATUS_APPROVED, STATUS_REJECTED) and r.get("notified") is False:
                                user_notifications.append(
                                    {
                                        "id": int(r["id"]),
                                        "trainNo": t_no,
                                        "stationCode": sc,
                                        "direction": row_dir,
                                        "suggestedPlatform": r.get("suggested_platform"),
                                        "verifiedPlatform": platforms.get(sc),
                                        "status": st,
                                        "voteCount": int(r.get("vote_count") or 0),
                                        "approvedAt": r.get("approved_at"),
                                        "updatedAt": r.get("updated_at"),
                                    }
                                )

                exit_maps = _sqlite_fetch_exit_maps(user_id=u_id, direction=dir_norm)
                return {
                    "trainNo": t_no,
                    "direction": dir_norm or "ALL",
                    "platforms": platforms,
                    "verifiedMeta": verified_meta,
                    "userPending": user_pending,
                    "userNotifications": user_notifications,
                    **exit_maps,
                    "storage": "supabase_rest",
                }
        except Exception as exc:
            logger.warning("Supabase platform fetch failed, falling back to SQLite: %s", exc)

    return _sqlite_fetch_train_platforms(
        train_no=t_no,
        user_id=u_id,
        direction=dir_norm,
    )


async def acknowledge_notifications(
    *,
    user_id: str,
    notification_ids: List[int],
) -> Dict[str, Any]:
    """Mark APPROVED/REJECTED platform notifications as delivered for [user_id]."""
    u_id = user_id.strip()[:64]
    clean_ids = [int(i) for i in notification_ids if isinstance(i, int) and i > 0]
    if not u_id or not clean_ids:
        return {"updated": 0}

    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        try:
            ids_in = ",".join(str(i) for i in clean_ids[:50])
            resp = await client.patch(
                f"{sb_url}/rest/v1/platform_contributions",
                headers=_supabase_headers(sb_key),
                params={
                    "id": f"in.({ids_in})",
                    "user_id": f"eq.{u_id}",
                },
                json={"notified": True, "updated_at": _now_iso()},
                timeout=4.0,
            )
            if resp.status_code < 400:
                return {"updated": len(clean_ids), "storage": "supabase_rest"}
        except Exception as exc:
            logger.warning("Supabase ack notification failed: %s", exc)

    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            placeholders = ",".join("?" for _ in clean_ids)
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                f"""
                UPDATE platform_contributions
                SET notified = 1, updated_at = ?
                WHERE user_id = ? AND id IN ({placeholders})
                """,
                (_now_iso(), u_id, *clean_ids),
            )
            conn.execute("COMMIT")
            return {"updated": cur.rowcount, "storage": "sqlite"}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


async def get_correction_history(
    train_no: str,
    station_code: str,
    *,
    direction: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Return full chronological correction audit ledger for a train/station."""
    t_no = train_no.strip().upper()
    s_code = station_code.strip().upper()
    dir_norm = _normalize_direction(direction) if direction else None
    if not t_no or not s_code:
        return []

    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            if dir_norm:
                rows = conn.execute(
                    """
                    SELECT * FROM platform_contributions
                    WHERE train_no = ? AND station_code = ? AND direction = ?
                    ORDER BY id DESC
                    """,
                    (t_no, s_code, dir_norm),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM platform_contributions
                    WHERE train_no = ? AND station_code = ?
                    ORDER BY id DESC
                    """,
                    (t_no, s_code),
                ).fetchall()
            return [
                {
                    "id": int(r["id"]),
                    "userId": r["user_id"],
                    "trainNo": r["train_no"],
                    "stationCode": r["station_code"],
                    "direction": r["direction"],
                    "vote": r["vote"],
                    "previousPlatform": r["previous_platform"],
                    "suggestedPlatform": r["suggested_platform"],
                    "verificationStatus": r["verification_status"],
                    "voteCount": int(r["vote_count"]),
                    "isActive": bool(r["is_active"]),
                    "approvedAt": r["approved_at"],
                    "createdAt": r["created_at"],
                    "updatedAt": r["updated_at"],
                }
                for r in rows
            ]
        finally:
            conn.close()


async def get_station_board_platforms(
    station_codes: List[str],
    train_nos: List[str],
) -> Dict[str, str]:
    """Batch-lookup ONLY globally verified consensus platforms for [train_nos]."""
    clean_codes = [c.strip().upper() for c in station_codes if c and c.strip()]
    clean_trains = [t.strip().upper() for t in train_nos if t and t.strip()]
    if not clean_codes or not clean_trains:
        return {}

    result: Dict[str, str] = {}

    sb = _supabase_config()
    if sb is not None:
        sb_url, sb_key = sb
        client = get_http_client()
        codes_in = ",".join(dict.fromkeys(clean_codes))
        unique_trains = list(dict.fromkeys(clean_trains))
        for start in range(0, len(unique_trains), 40):
            batch = unique_trains[start : start + 40]
            trains_in = ",".join(batch)
            try:
                resp = await client.get(
                    f"{sb_url}/rest/v1/platform_consensus",
                    headers=_supabase_headers(sb_key),
                    params={
                        "station_code": f"in.({codes_in})",
                        "train_no": f"in.({trains_in})",
                        "select": "train_no,station_code,verified_platform",
                    },
                    timeout=3.0,
                )
                if resp.status_code == 200:
                    for row in resp.json():
                        tn = str(row.get("train_no") or "").strip().upper()
                        pf = sanitize_platform(row.get("verified_platform"))
                        if tn and pf is not None:
                            result[tn] = pf
            except Exception as exc:
                logger.warning("Supabase batch platform lookup failed: %s", exc)
        if result:
            return result

    with _SQLITE_LOCK:
        conn = _open_sqlite()
        try:
            code_ph = ",".join("?" for _ in clean_codes)
            train_ph = ",".join("?" for _ in clean_trains)
            rows = conn.execute(
                f"""
                SELECT train_no, verified_platform
                FROM platform_consensus
                WHERE station_code IN ({code_ph})
                  AND train_no IN ({train_ph})
                  AND verified_platform IS NOT NULL
                """,
                (*clean_codes, *clean_trains),
            ).fetchall()
            for r in rows:
                tn = str(r["train_no"]).upper()
                pf = sanitize_platform(r["verified_platform"])
                if pf is not None:
                    result[tn] = pf
        finally:
            conn.close()

    return result

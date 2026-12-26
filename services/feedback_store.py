"""Persistent user submissions store for Issue Reports, Feature Suggestions,
and Feedback/Ratings: Supabase REST -> Postgres -> local SQLite DB.

Important: When Supabase REST is configured, write/read failures raise
`FeedbackStorageError` rather than silently succeeding in RAM so failed network
or DB calls are never falsely reported as saved.
"""

from __future__ import annotations

import logging
import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from services.celltower_store import _supabase_config, _supabase_headers
from services.http_pool import get_http_client

logger = logging.getLogger(__name__)

ISSUE_CATEGORIES: Tuple[str, ...] = (
    "Wrong Train Timing",
    "Wrong Platform",
    "App Bug",
    "Missing Station/Train",
    "Live Status Issue",
    "Other",
)

ISSUE_STATUSES: Tuple[str, ...] = (
    "Pending",
    "In Progress",
    "Resolved",
    "Rejected",
)

SUGGESTION_STATUSES: Tuple[str, ...] = (
    "Pending",
    "Under Review",
    "Planned",
    "Implemented",
    "Rejected",
)

_DEFAULT_SQLITE_PATH = (
    Path(__file__).resolve().parent.parent / "data" / "feedback_store.db"
)


class FeedbackStorageError(RuntimeError):
    """Raised when persistent storage cannot complete an operation."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_text(raw: Optional[str], *, max_len: int) -> str:
    if not raw:
        return ""
    cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", "", str(raw))
    return cleaned.strip()[:max_len]


def _normalize_contact(raw: Optional[str]) -> Optional[str]:
    clean = _sanitize_text(raw, max_len=120)
    if not clean:
        return None
    is_email = bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", clean))
    digits = re.sub(r"[\s\-\+\(\)]", "", clean)
    is_phone = bool(re.fullmatch(r"\d{7,15}", digits))
    if not (is_email or is_phone):
        raise ValueError("Contact must be a valid email address or phone number")
    return clean


def _normalize_client_id(raw: Optional[str]) -> Optional[str]:
    clean = _sanitize_text(raw, max_len=64)
    return clean or None


def _sqlite_path() -> Path:
    override = (os.getenv("FEEDBACK_SQLITE_PATH") or "").strip()
    return Path(override) if override else _DEFAULT_SQLITE_PATH


def _open_sqlite() -> sqlite3.Connection:
    db_path = _sqlite_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS issue_reports (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT,
            category TEXT NOT NULL,
            description TEXT NOT NULL,
            contact TEXT,
            client_request_id TEXT UNIQUE,
            status TEXT NOT NULL DEFAULT 'Pending'
                CHECK (status IN ('Pending', 'In Progress', 'Resolved', 'Rejected')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS feature_suggestions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT,
            title TEXT NOT NULL,
            description TEXT NOT NULL,
            client_request_id TEXT UNIQUE,
            status TEXT NOT NULL DEFAULT 'Pending'
                CHECK (status IN ('Pending', 'Under Review', 'Planned', 'Implemented', 'Rejected')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS user_feedback (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT,
            rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
            message TEXT NOT NULL DEFAULT '',
            client_request_id TEXT UNIQUE,
            created_at TEXT NOT NULL
        );
        """
    )
    return conn


def active_storage_mode() -> str:
    if _supabase_config() is not None:
        return "supabase_rest"
    if (os.getenv("DATABASE_URL") or "").strip():
        return "postgres"
    return "sqlite"


async def _sb_find_by_client_id(
    table: str,
    client_request_id: str,
) -> Optional[Dict[str, Any]]:
    cfg = _supabase_config()
    if not cfg:
        return None
    url, key = cfg
    client = get_http_client()
    resp = await client.get(
        f"{url}/rest/v1/{table}",
        params={
            "select": "*",
            "client_request_id": f"eq.{client_request_id}",
            "limit": "1",
        },
        headers=_supabase_headers(key),
        timeout=5.0,
    )
    if resp.status_code != 200:
        raise FeedbackStorageError(
            f"Supabase lookup failed on {table} (HTTP {resp.status_code}): {resp.text[:160]}"
        )
    rows = resp.json()
    if isinstance(rows, list) and rows:
        return dict(rows[0])
    return None


async def _sb_insert_row(
    table: str,
    payload: Dict[str, Any],
) -> Tuple[Dict[str, Any], bool]:
    cfg = _supabase_config()
    if not cfg:
        raise FeedbackStorageError("Supabase not configured")
    url, key = cfg
    client = get_http_client()
    headers = {
        **_supabase_headers(key),
        "Prefer": "return=representation",
    }
    try:
        resp = await client.post(
            f"{url}/rest/v1/{table}",
            headers=headers,
            json=payload,
            timeout=6.0,
        )
    except Exception as exc:
        raise FeedbackStorageError(f"Supabase request error: {exc}") from exc

    if resp.status_code in (200, 201):
        data = resp.json()
        if isinstance(data, list) and data:
            return dict(data[0]), False
        if isinstance(data, dict):
            return data, False
        raise FeedbackStorageError(f"Unexpected Supabase response on {table}")

    if resp.status_code == 409 and payload.get("client_request_id"):
        existing = await _sb_find_by_client_id(
            table,
            str(payload["client_request_id"]),
        )
        if existing is not None:
            return existing, True

    raise FeedbackStorageError(
        f"Supabase insert failed on {table} (HTTP {resp.status_code}): {resp.text[:180]}"
    )


async def create_issue_report(
    *,
    category: str,
    description: str,
    contact: Optional[str] = None,
    user_id: Optional[str] = None,
    client_request_id: Optional[str] = None,
) -> Tuple[Dict[str, Any], bool]:
    clean_cat = _sanitize_text(category, max_len=64)
    if clean_cat not in ISSUE_CATEGORIES:
        raise ValueError(
            f"Unsupported category. Choose one of: {', '.join(ISSUE_CATEGORIES)}"
        )
    clean_desc = _sanitize_text(description, max_len=2000)
    if len(clean_desc) < 10:
        raise ValueError("Issue description must be at least 10 characters")
    clean_contact = _normalize_contact(contact)
    clean_uid = _sanitize_text(user_id, max_len=64) or None
    req_id = _normalize_client_id(client_request_id)

    now = _now_iso()
    payload: Dict[str, Any] = {
        "user_id": clean_uid,
        "category": clean_cat,
        "description": clean_desc,
        "contact": clean_contact,
        "status": "Pending",
        "created_at": now,
        "updated_at": now,
    }
    if req_id:
        payload["client_request_id"] = req_id

    if _supabase_config() is not None:
        if req_id:
            existing = await _sb_find_by_client_id("issue_reports", req_id)
            if existing is not None:
                return existing, True
        return await _sb_insert_row("issue_reports", payload)

    conn = _open_sqlite()
    try:
        if req_id:
            row = conn.execute(
                "SELECT * FROM issue_reports WHERE client_request_id = ?",
                (req_id,),
            ).fetchone()
            if row is not None:
                return dict(row), True

        cur = conn.execute(
            """
            INSERT INTO issue_reports
                (user_id, category, description, contact, client_request_id, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 'Pending', ?, ?)
            """,
            (clean_uid, clean_cat, clean_desc, clean_contact, req_id, now, now),
        )
        conn.commit()
        saved = conn.execute(
            "SELECT * FROM issue_reports WHERE id = ?",
            (cur.lastrowid,),
        ).fetchone()
        if saved is None:
            raise FeedbackStorageError("Failed to read back inserted issue report")
        return dict(saved), False
    finally:
        conn.close()


async def create_feature_suggestion(
    *,
    title: str,
    description: str,
    user_id: Optional[str] = None,
    client_request_id: Optional[str] = None,
) -> Tuple[Dict[str, Any], bool]:
    clean_title = _sanitize_text(title, max_len=160)
    if len(clean_title) < 3:
        raise ValueError("Feature title must be at least 3 characters")
    clean_desc = _sanitize_text(description, max_len=2000)
    if len(clean_desc) < 10:
        raise ValueError("Feature description must be at least 10 characters")
    clean_uid = _sanitize_text(user_id, max_len=64) or None
    req_id = _normalize_client_id(client_request_id)

    now = _now_iso()
    payload: Dict[str, Any] = {
        "user_id": clean_uid,
        "title": clean_title,
        "description": clean_desc,
        "status": "Pending",
        "created_at": now,
        "updated_at": now,
    }
    if req_id:
        payload["client_request_id"] = req_id

    if _supabase_config() is not None:
        if req_id:
            existing = await _sb_find_by_client_id("feature_suggestions", req_id)
            if existing is not None:
                return existing, True
        return await _sb_insert_row("feature_suggestions", payload)

    conn = _open_sqlite()
    try:
        if req_id:
            row = conn.execute(
                "SELECT * FROM feature_suggestions WHERE client_request_id = ?",
                (req_id,),
            ).fetchone()
            if row is not None:
                return dict(row), True

        cur = conn.execute(
            """
            INSERT INTO feature_suggestions
                (user_id, title, description, client_request_id, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'Pending', ?, ?)
            """,
            (clean_uid, clean_title, clean_desc, req_id, now, now),
        )
        conn.commit()
        saved = conn.execute(
            "SELECT * FROM feature_suggestions WHERE id = ?",
            (cur.lastrowid,),
        ).fetchone()
        if saved is None:
            raise FeedbackStorageError("Failed to read back inserted feature suggestion")
        return dict(saved), False
    finally:
        conn.close()


async def create_user_feedback(
    *,
    rating: int,
    message: str = "",
    user_id: Optional[str] = None,
    client_request_id: Optional[str] = None,
) -> Tuple[Dict[str, Any], bool]:
    if not isinstance(rating, int) or rating < 1 or rating > 5:
        raise ValueError("Rating must be an integer between 1 and 5")
    clean_msg = _sanitize_text(message, max_len=2000)
    clean_uid = _sanitize_text(user_id, max_len=64) or None
    req_id = _normalize_client_id(client_request_id)

    now = _now_iso()
    payload: Dict[str, Any] = {
        "user_id": clean_uid,
        "rating": rating,
        "message": clean_msg,
        "created_at": now,
    }
    if req_id:
        payload["client_request_id"] = req_id

    if _supabase_config() is not None:
        if req_id:
            existing = await _sb_find_by_client_id("user_feedback", req_id)
            if existing is not None:
                return existing, True
        return await _sb_insert_row("user_feedback", payload)

    conn = _open_sqlite()
    try:
        if req_id:
            row = conn.execute(
                "SELECT * FROM user_feedback WHERE client_request_id = ?",
                (req_id,),
            ).fetchone()
            if row is not None:
                return dict(row), True

        cur = conn.execute(
            """
            INSERT INTO user_feedback
                (user_id, rating, message, client_request_id, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (clean_uid, rating, clean_msg, req_id, now),
        )
        conn.commit()
        saved = conn.execute(
            "SELECT * FROM user_feedback WHERE id = ?",
            (cur.lastrowid,),
        ).fetchone()
        if saved is None:
            raise FeedbackStorageError("Failed to read back inserted feedback")
        return dict(saved), False
    finally:
        conn.close()


def _matches_filters(
    row: Dict[str, Any],
    *,
    search: Optional[str],
    status: Optional[str],
    category: Optional[str],
    date_from: Optional[str],
    date_to: Optional[str],
) -> bool:
    if status and str(row.get("status") or "").lower() != status.strip().lower():
        return False
    if category and str(row.get("category") or "").lower() != category.strip().lower():
        return False
    created_day = str(row.get("created_at") or "")[:10]
    if date_from and created_day and created_day < date_from.strip()[:10]:
        return False
    if date_to and created_day and created_day > date_to.strip()[:10]:
        return False
    if search:
        needle = search.strip().lower()
        haystack = " ".join(
            str(row.get(k) or "")
            for k in ("title", "category", "description", "message", "contact", "user_id", "id")
        ).lower()
        if needle not in haystack:
            return False
    return True


async def list_submissions(
    *,
    submission_type: str = "all",
    status: Optional[str] = None,
    category: Optional[str] = None,
    search: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
) -> Dict[str, Any]:
    kind = submission_type.strip().lower()
    if kind not in ("all", "issues", "suggestions", "feedback"):
        raise ValueError("submission_type must be all, issues, suggestions, or feedback")

    table_map: List[Tuple[str, str]] = [
        ("issues", "issue_reports"),
        ("suggestions", "feature_suggestions"),
        ("feedback", "user_feedback"),
    ]
    selected_tables = [
        (tag, tbl) for tag, tbl in table_map if kind == "all" or kind == tag
    ]

    all_items: List[Dict[str, Any]] = []
    counts: Dict[str, int] = {"issues": 0, "suggestions": 0, "feedback": 0}

    cfg = _supabase_config()
    if cfg is not None:
        url, key = cfg
        client = get_http_client()
        for tag, tbl in selected_tables:
            resp = await client.get(
                f"{url}/rest/v1/{tbl}",
                params={"select": "*", "order": "created_at.desc", "limit": "500"},
                headers=_supabase_headers(key),
                timeout=6.0,
            )
            if resp.status_code != 200:
                raise FeedbackStorageError(
                    f"Supabase read failed on {tbl} (HTTP {resp.status_code}): {resp.text[:160]}"
                )
            rows = resp.json() if isinstance(resp.json(), list) else []
            for raw_row in rows:
                row = dict(raw_row)
                row["type"] = tag
                if _matches_filters(
                    row,
                    search=search,
                    status=status,
                    category=category,
                    date_from=date_from,
                    date_to=date_to,
                ):
                    counts[tag] += 1
                    all_items.append(row)
    else:
        conn = _open_sqlite()
        try:
            for tag, tbl in selected_tables:
                rows = conn.execute(
                    f"SELECT * FROM {tbl} ORDER BY created_at DESC, id DESC LIMIT 500"
                ).fetchall()
                for r in rows:
                    row = dict(r)
                    row["type"] = tag
                    if _matches_filters(
                        row,
                        search=search,
                        status=status,
                        category=category,
                        date_from=date_from,
                        date_to=date_to,
                    ):
                        counts[tag] += 1
                        all_items.append(row)
        finally:
            conn.close()

    all_items.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
    total = len(all_items)
    sliced = all_items[offset : offset + max(1, min(500, limit))]
    return {
        "storage": active_storage_mode(),
        "total": total,
        "counts": counts,
        "items": sliced,
    }


async def update_submission_status(
    *,
    table_type: str,
    item_id: int,
    new_status: str,
) -> Dict[str, Any]:
    clean_status = new_status.strip()
    if table_type == "issues":
        table = "issue_reports"
        allowed = ISSUE_STATUSES
    elif table_type == "suggestions":
        table = "feature_suggestions"
        allowed = SUGGESTION_STATUSES
    else:
        raise ValueError("Unsupported table_type for status update")

    if clean_status not in allowed:
        raise ValueError(f"Invalid status '{clean_status}'. Allowed: {', '.join(allowed)}")

    now = _now_iso()
    cfg = _supabase_config()
    if cfg is not None:
        url, key = cfg
        client = get_http_client()
        resp = await client.patch(
            f"{url}/rest/v1/{table}",
            params={"id": f"eq.{item_id}"},
            headers={**_supabase_headers(key), "Prefer": "return=representation"},
            json={"status": clean_status, "updated_at": now},
            timeout=5.0,
        )
        if resp.status_code not in (200, 204):
            raise FeedbackStorageError(
                f"Supabase update failed on {table} (HTTP {resp.status_code}): {resp.text[:160]}"
            )
        data = resp.json() if resp.text else []
        if not isinstance(data, list) or not data:
            raise LookupError(f"{table_type} item {item_id} not found")
        return dict(data[0])

    conn = _open_sqlite()
    try:
        cur = conn.execute(
            f"UPDATE {table} SET status = ?, updated_at = ? WHERE id = ?",
            (clean_status, now, item_id),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise LookupError(f"{table_type} item {item_id} not found")
        row = conn.execute(f"SELECT * FROM {table} WHERE id = ?", (item_id,)).fetchone()
        if row is None:
            raise LookupError(f"{table_type} item {item_id} not found")
        return dict(row)
    finally:
        conn.close()


async def get_feedback_table_counts() -> Dict[str, Optional[int]]:
    """Return row counts for issue_reports, feature_suggestions, and user_feedback."""
    cfg = _supabase_config()
    counts: Dict[str, Optional[int]] = {
        "issue_reports": None,
        "feature_suggestions": None,
        "user_feedback": None,
    }
    if cfg is not None:
        url, key = cfg
        client = get_http_client()
        for tbl in ("issue_reports", "feature_suggestions", "user_feedback"):
            try:
                resp = await client.get(
                    f"{url}/rest/v1/{tbl}",
                    params={"select": "id", "limit": "1"},
                    headers={**_supabase_headers(key), "Prefer": "count=exact"},
                    timeout=3.5,
                )
                if resp.status_code in (200, 206):
                    cr = resp.headers.get("content-range", "")
                    if "/" in cr and cr.split("/")[-1].strip().isdigit():
                        counts[tbl] = int(cr.split("/")[-1].strip())
                    else:
                        counts[tbl] = len(resp.json()) if isinstance(resp.json(), list) else 0
            except Exception:
                pass
        return counts

    conn = _open_sqlite()
    try:
        for tbl in ("issue_reports", "feature_suggestions", "user_feedback"):
            r = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
            counts[tbl] = int(r[0]) if r else 0
        return counts
    finally:
        conn.close()

"""Line-wise Train Community Chat storage (MongoDB with 7-day TTL + in-memory fallback)."""

from __future__ import annotations

import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

VALID_LINES: Dict[str, str] = {
    "western": "Western Line",
    "central": "Central Line",
    "harbour": "Harbour Line",
    "trans_harbour": "Trans Harbour Line",
    "uran": "Uran Line",
}

RETENTION_DAYS = 7
SPAM_AUTO_DELETE_THRESHOLD = 15


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _parse_iso(raw: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


class ChatStore:
    """Persistent chat store backed by MongoDB when MONGODB_URI is set, else in-memory."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._memory: Dict[str, Dict[str, Dict[str, Any]]] = {
            line: {} for line in VALID_LINES
        }
        self._col = None
        uri = (os.getenv("MONGODB_URI") or "").strip()
        if uri:
            try:
                from pymongo import ASCENDING, DESCENDING, MongoClient

                client = MongoClient(uri, serverSelectionTimeoutMS=4000)
                db_name = (os.getenv("MONGODB_DB") or "findmytrain").strip()
                col = client[db_name]["line_chat_messages"]
                col.create_index(
                    [("created_at_dt", ASCENDING)],
                    expireAfterSeconds=RETENTION_DAYS * 86400,
                    background=True,
                )
                col.create_index(
                    [("line_id", ASCENDING), ("created_at_dt", DESCENDING)],
                    background=True,
                )
                col.create_index(
                    [
                        ("line_id", ASCENDING),
                        ("train_number", ASCENDING),
                        ("created_at_dt", DESCENDING),
                    ],
                    background=True,
                )
                col.create_index(
                    [("message_id", ASCENDING)],
                    unique=True,
                    background=True,
                )
                self._col = col
            except Exception:
                self._col = None

    def _cleanup_expired(self) -> None:
        cutoff = _utcnow() - timedelta(days=RETENTION_DAYS)
        if self._col is not None:
            # MongoDB TTL index handles 7-day expiry automatically; avoid extra delete_many roundtrip on every GET.
            return
        with self._lock:
            for line_msgs in self._memory.values():
                expired = [
                    mid
                    for mid, doc in line_msgs.items()
                    if doc["created_at_dt"] < cutoff
                ]
                for mid in expired:
                    del line_msgs[mid]

    def _serialize(self, doc: Dict[str, Any], viewer_id: str) -> Dict[str, Any]:
        likes: List[str] = list(doc.get("liked_by") or [])
        reporters: List[str] = list(doc.get("spam_reporters") or [])
        return {
            "message_id": doc["message_id"],
            "line_id": doc["line_id"],
            "sender_id": doc["sender_id"],
            "sender_name": doc["sender_name"],
            "message_text": doc["message_text"],
            "sent_from_station": doc.get("sent_from_station"),
            "train_number": doc.get("train_number"),
            "train_type": doc.get("train_type"),
            "journey_time": doc.get("journey_time"),
            "from_station": doc.get("from_station"),
            "to_station": doc.get("to_station"),
            "created_at": doc["created_at"],
            "updated_at": doc["updated_at"],
            "likes_count": len(likes),
            "liked_by_me": bool(viewer_id and viewer_id in likes),
            "spam_count": len(reporters),
            "reported_by_me": bool(viewer_id and viewer_id in reporters),
            "reply_to_message_id": doc.get("reply_to_message_id"),
            "reply_preview": doc.get("reply_preview"),
        }

    def list_messages(
        self,
        line_id: str,
        *,
        before: Optional[str] = None,
        limit: int = 30,
        viewer_id: str = "",
        train_number: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        if line_id not in VALID_LINES:
            raise ValueError("Invalid line_id")
        self._cleanup_expired()
        limit = max(1, min(limit, 100))
        before_dt = _parse_iso(before) if before else None
        tn = (train_number or "").strip() or None

        if self._col is not None:
            query: Dict[str, Any] = {"line_id": line_id}
            if tn is not None:
                query["train_number"] = tn
            if before_dt is not None:
                query["created_at_dt"] = {"$lt": before_dt}
            docs = list(
                self._col.find(query)
                .sort("created_at_dt", -1)
                .limit(limit)
            )
            docs.reverse()
            return [self._serialize(d, viewer_id) for d in docs]

        with self._lock:
            docs = list(self._memory[line_id].values())
            if tn is not None:
                docs = [d for d in docs if d.get("train_number") == tn]
            if before_dt is not None:
                docs = [d for d in docs if d["created_at_dt"] < before_dt]
            docs.sort(key=lambda d: d["created_at_dt"])
            if len(docs) > limit:
                docs = docs[-limit:]
            return [self._serialize(d, viewer_id) for d in docs]

    def create_message(
        self,
        *,
        line_id: str,
        sender_id: str,
        sender_name: str,
        message_text: str,
        sent_from_station: Optional[str] = None,
        train_number: Optional[str] = None,
        train_type: Optional[str] = None,
        journey_time: Optional[str] = None,
        from_station: Optional[str] = None,
        to_station: Optional[str] = None,
        reply_to_message_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if line_id not in VALID_LINES:
            raise ValueError("Invalid line_id")
        text = message_text.strip()
        if not text:
            raise ValueError("Message cannot be empty")
        self._cleanup_expired()

        now = _utcnow()
        now_iso = _iso(now)
        msg_id = uuid.uuid4().hex
        reply_preview: Optional[Dict[str, str]] = None

        if reply_to_message_id:
            parent = self._get_doc(line_id, reply_to_message_id)
            if parent is not None:
                parent_text = parent["message_text"]
                parent_stn = (parent.get("sent_from_station") or "").strip()
                if parent_stn:
                    parent_text = f"{parent_text} (sent from {parent_stn} Stn.)"
                reply_preview = {
                    "sender_name": parent["sender_name"],
                    "message_text": parent_text[:160],
                }

        doc: Dict[str, Any] = {
            "message_id": msg_id,
            "line_id": line_id,
            "sender_id": sender_id.strip() or "anon",
            "sender_name": (sender_name.strip() or "Commuter")[:40],
            "message_text": text[:1000],
            "sent_from_station": (sent_from_station or "").strip() or None,
            "train_number": (train_number or "").strip() or None,
            "train_type": (train_type or "").strip() or None,
            "journey_time": (journey_time or "").strip() or None,
            "from_station": (from_station or "").strip() or None,
            "to_station": (to_station or "").strip() or None,
            "created_at": now_iso,
            "updated_at": now_iso,
            "created_at_dt": now,
            "liked_by": [],
            "spam_reporters": [],
            "reply_to_message_id": reply_to_message_id or None,
            "reply_preview": reply_preview,
        }

        if self._col is not None:
            self._col.insert_one(dict(doc))
        else:
            with self._lock:
                self._memory[line_id][msg_id] = doc

        return self._serialize(doc, sender_id)

    def _get_doc(self, line_id: str, message_id: str) -> Optional[Dict[str, Any]]:
        if self._col is not None:
            return self._col.find_one({"line_id": line_id, "message_id": message_id})
        with self._lock:
            return self._memory.get(line_id, {}).get(message_id)

    def toggle_like(
        self, line_id: str, message_id: str, user_id: str
    ) -> Optional[Dict[str, Any]]:
        if line_id not in VALID_LINES:
            raise ValueError("Invalid line_id")
        uid = user_id.strip()
        if not uid:
            raise ValueError("user_id required")

        if self._col is not None:
            doc = self._col.find_one({"line_id": line_id, "message_id": message_id})
            if not doc:
                return None
            liked_by = list(doc.get("liked_by") or [])
            if uid in liked_by:
                liked_by.remove(uid)
            else:
                liked_by.append(uid)
            now_iso = _iso(_utcnow())
            self._col.update_one(
                {"line_id": line_id, "message_id": message_id},
                {"$set": {"liked_by": liked_by, "updated_at": now_iso}},
            )
            doc["liked_by"] = liked_by
            doc["updated_at"] = now_iso
            return self._serialize(doc, uid)

        with self._lock:
            doc = self._memory.get(line_id, {}).get(message_id)
            if not doc:
                return None
            liked_by = doc["liked_by"]
            if uid in liked_by:
                liked_by.remove(uid)
            else:
                liked_by.append(uid)
            doc["updated_at"] = _iso(_utcnow())
            return self._serialize(doc, uid)

    def report_spam(
        self,
        line_id: str,
        message_id: str,
        user_id: str,
        reason: str = "spam",
    ) -> Dict[str, Any]:
        if line_id not in VALID_LINES:
            raise ValueError("Invalid line_id")
        uid = user_id.strip()
        if not uid:
            raise ValueError("user_id required")

        if self._col is not None:
            doc = self._col.find_one({"line_id": line_id, "message_id": message_id})
            if not doc:
                return {"found": False, "already_reported": False, "auto_deleted": False}
            reporters = list(doc.get("spam_reporters") or [])
            if uid in reporters:
                return {
                    "found": True,
                    "already_reported": True,
                    "auto_deleted": False,
                    "spam_count": len(reporters),
                }
            reporters.append(uid)
            if len(reporters) >= SPAM_AUTO_DELETE_THRESHOLD:
                self._col.delete_one({"line_id": line_id, "message_id": message_id})
                return {
                    "found": True,
                    "already_reported": False,
                    "auto_deleted": True,
                    "spam_count": len(reporters),
                }
            self._col.update_one(
                {"line_id": line_id, "message_id": message_id},
                {"$set": {"spam_reporters": reporters}},
            )
            return {
                "found": True,
                "already_reported": False,
                "auto_deleted": False,
                "spam_count": len(reporters),
            }

        with self._lock:
            doc = self._memory.get(line_id, {}).get(message_id)
            if not doc:
                return {"found": False, "already_reported": False, "auto_deleted": False}
            reporters = doc["spam_reporters"]
            if uid in reporters:
                return {
                    "found": True,
                    "already_reported": True,
                    "auto_deleted": False,
                    "spam_count": len(reporters),
                }
            reporters.append(uid)
            if len(reporters) >= SPAM_AUTO_DELETE_THRESHOLD:
                del self._memory[line_id][message_id]
                return {
                    "found": True,
                    "already_reported": False,
                    "auto_deleted": True,
                    "spam_count": len(reporters),
                }
            return {
                "found": True,
                "already_reported": False,
                "auto_deleted": False,
                "spam_count": len(reporters),
            }

    def delete_own_message(
        self, line_id: str, message_id: str, sender_id: str
    ) -> Dict[str, Any]:
        if line_id not in VALID_LINES:
            raise ValueError("Invalid line_id")
        uid = sender_id.strip()
        if self._col is not None:
            doc = self._col.find_one({"line_id": line_id, "message_id": message_id})
            if not doc:
                return {"found": False, "deleted": False}
            if doc.get("sender_id") != uid:
                return {"found": True, "deleted": False, "forbidden": True}
            self._col.delete_one({"line_id": line_id, "message_id": message_id})
            return {"found": True, "deleted": True}

        with self._lock:
            doc = self._memory.get(line_id, {}).get(message_id)
            if not doc:
                return {"found": False, "deleted": False}
            if doc.get("sender_id") != uid:
                return {"found": True, "deleted": False, "forbidden": True}
            del self._memory[line_id][message_id]
            return {"found": True, "deleted": True}


chat_store = ChatStore()

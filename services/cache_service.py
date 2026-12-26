"""Redis-backed cache service with JSON serialization."""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Optional

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

_redis: Optional[aioredis.Redis] = None


async def connect() -> aioredis.Redis:
    """Create (or return existing) async Redis connection."""
    global _redis
    if _redis is None:
        url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        _redis = aioredis.from_url(url, decode_responses=True)
        logger.info("Connected to Redis at %s", url)
    return _redis


async def close() -> None:
    """Gracefully close the Redis connection."""
    global _redis
    if _redis is not None:
        await _redis.close()
        _redis = None
        logger.info("Redis connection closed.")


async def get(key: str) -> Optional[Any]:
    """Retrieve a JSON-serialized value from Redis.

    Returns ``None`` on cache miss or connection error.
    """
    try:
        conn = await connect()
        raw = await conn.get(key)
        if raw is None:
            return None
        return json.loads(raw)
    except Exception:
        logger.exception("Cache GET failed for key=%s", key)
        return None


async def set(key: str, value: Any, ttl_seconds: int = 300) -> bool:
    """Store a JSON-serialized value in Redis with an expiry.

    Args:
        key: Cache key.
        value: Any JSON-serializable Python object.
        ttl_seconds: Time-to-live in seconds (default 5 min).

    Returns ``True`` on success.
    """
    try:
        conn = await connect()
        await conn.setex(key, ttl_seconds, json.dumps(value, default=str))
        return True
    except Exception:
        logger.exception("Cache SET failed for key=%s", key)
        return False


async def delete(key: str) -> bool:
    """Remove a key from the cache.  Returns ``True`` on success."""
    try:
        conn = await connect()
        await conn.delete(key)
        return True
    except Exception:
        logger.exception("Cache DELETE failed for key=%s", key)
        return False

"""Persistent HTTP/2 async connection pool and rotating User-Agent helpers."""

from __future__ import annotations

import asyncio
import json
import random
import time
from pathlib import Path
from typing import Dict, List, Optional

import httpx

_UA_PATH = Path(__file__).resolve().parent.parent / "data" / "user_agents.json"

_DEFAULT_USER_AGENTS: List[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.6478.122 Mobile Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:127.0) Gecko/20100101 Firefox/127.0",
]

_user_agents: List[str] = []
_client: Optional[httpx.AsyncClient] = None
_client_loop_id: Optional[int] = None
_last_reset_mono: float = 0.0
_last_used_mono: float = 0.0
_timeout_window_start: float = 0.0
_timeout_hits: int = 0
_RESET_COOLDOWN_SEC: float = 10.0
_IDLE_ROTATE_SEC: float = 90.0


def _load_user_agents() -> List[str]:
    global _user_agents
    if not _user_agents:
        try:
            with open(_UA_PATH, encoding="utf-8") as f:
                loaded = json.load(f)
            if isinstance(loaded, list) and loaded:
                _user_agents = [str(u) for u in loaded if u]
        except Exception:
            _user_agents = list(_DEFAULT_USER_AGENTS)
    return _user_agents or _DEFAULT_USER_AGENTS


def random_user_agent() -> str:
    """Return a realistic desktop/mobile User-Agent string."""
    return random.choice(_load_user_agents())


def build_browser_headers(*, referer: Optional[str] = None, accept_json: bool = False) -> Dict[str, str]:
    """Construct realistic browser headers for upstream HTTP/2 requests."""
    headers: Dict[str, str] = {
        "User-Agent": random_user_agent(),
        "Accept": (
            "application/json, text/plain, */*"
            if accept_json
            else "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
        ),
        "Accept-Language": "en-IN,en-GB;q=0.9,en-US;q=0.8,en;q=0.7",
        "Cache-Control": "no-cache",
    }
    if referer:
        headers["Referer"] = referer
    return headers


def get_http_client() -> httpx.AsyncClient:
    """Return a live HTTP/1.1 AsyncClient bound to the current running event loop."""
    global _client, _client_loop_id, _last_used_mono
    try:
        cur_loop_id: Optional[int] = id(asyncio.get_running_loop())
    except RuntimeError:
        cur_loop_id = None

    now = time.monotonic()
    # Rotate idle keepalive pools (>90s unused) before dead NAT entries cause 4.2s hangs.
    if (
        _client is not None
        and not _client.is_closed
        and _last_used_mono > 0.0
        and (now - _last_used_mono) >= _IDLE_ROTATE_SEC
    ):
        schedule_http_pool_reset(force=True)

    if (
        _client is None
        or _client.is_closed
        or (cur_loop_id is not None and _client_loop_id != cur_loop_id)
    ):
        _client = httpx.AsyncClient(
            http2=False,
            timeout=httpx.Timeout(6.5, connect=3.5),
            limits=httpx.Limits(
                max_connections=80,
                max_keepalive_connections=16,
                keepalive_expiry=10.0,
            ),
            follow_redirects=True,
        )
        _client_loop_id = cur_loop_id
    _last_used_mono = now
    return _client


def record_client_timeout() -> bool:
    """Reset the pool early if >=2 outbound timeouts cluster within 8 seconds."""
    global _timeout_window_start, _timeout_hits
    now = time.monotonic()
    if (now - _timeout_window_start) > 8.0:
        _timeout_window_start = now
        _timeout_hits = 1
        return False
    _timeout_hits += 1
    if _timeout_hits >= 2:
        _timeout_hits = 0
        return schedule_http_pool_reset()
    return False


def schedule_http_pool_reset(*, force: bool = False) -> bool:
    """Swap out a wedged AsyncClient immediately and close the old pool asynchronously."""
    global _client, _client_loop_id, _last_reset_mono
    now = time.monotonic()
    if not force and (now - _last_reset_mono) < _RESET_COOLDOWN_SEC:
        return False

    old = _client
    if old is None:
        return False

    _last_reset_mono = now
    _client = None
    _client_loop_id = None

    if not old.is_closed:
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(_quiet_close(old))
        except RuntimeError:
            pass
    return True


async def _quiet_close(client: httpx.AsyncClient) -> None:
    try:
        await client.aclose()
    except Exception:
        pass


async def close_http_client() -> None:
    """Gracefully close the shared connection pool on shutdown."""
    global _client, _client_loop_id
    if _client is not None and not _client.is_closed:
        try:
            await _client.aclose()
        except Exception:
            pass
    _client = None
    _client_loop_id = None

"""Persistent HTTP/2 async connection pool and rotating User-Agent helpers."""

from __future__ import annotations

import asyncio
import json
import random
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
    """Return a live HTTP/2 AsyncClient bound to the current running event loop."""
    global _client, _client_loop_id
    try:
        cur_loop_id: Optional[int] = id(asyncio.get_running_loop())
    except RuntimeError:
        cur_loop_id = None

    if (
        _client is None
        or _client.is_closed
        or (cur_loop_id is not None and _client_loop_id != cur_loop_id)
    ):
        _client = httpx.AsyncClient(
            http2=True,
            timeout=httpx.Timeout(6.5, connect=3.5),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
            follow_redirects=True,
        )
        _client_loop_id = cur_loop_id
    return _client


async def close_http_client() -> None:
    """Gracefully close the shared HTTP/2 connection pool on shutdown."""
    global _client, _client_loop_id
    if _client is not None and not _client.is_closed:
        try:
            await _client.aclose()
        except Exception:
            pass
    _client = None
    _client_loop_id = None

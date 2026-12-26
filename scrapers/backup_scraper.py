"""Thin compatibility wrapper delegating aggregator fallback scraping to pooled sources."""

from __future__ import annotations

from typing import Any, Dict, Optional

from scrapers.sources import (
    _adapter_specs,
    _parse_runningstatus_html,
    resolve_journey_date,
)


async def fetch_running_status(
    train_no: str,
    journey_date: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Fetch live running status from runningstatus.in via shared HTTP/2 pool."""
    dt = resolve_journey_date(journey_date)
    for name, fn in _adapter_specs(train_no, dt):
        if name == "runningstatus_in":
            probe = await fn()
            return probe.payload
    return None


def _parse_html(html: str, train_no: str) -> Optional[Dict[str, Any]]:
    return _parse_runningstatus_html(html, train_no)


__all__ = ["fetch_running_status", "_parse_html"]

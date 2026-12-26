"""Thin compatibility wrapper delegating NTES scraping to pooled sources module."""

from __future__ import annotations

from typing import Any, Dict, Optional

from scrapers.sources import (
    _adapter_specs,
    _parse_ntes_html,
    fetch_live_raced,
    resolve_journey_date,
)


async def fetch_running_status(
    train_no: str,
    journey_date: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Fetch live running status from NTES (using shared HTTP/2 pool)."""
    dt = resolve_journey_date(journey_date)
    for name, fn in _adapter_specs(train_no, dt):
        if name == "ntes_direct":
            probe = await fn()
            return probe.payload
    return await fetch_live_raced(train_no, dt)


__all__ = ["fetch_running_status", "_parse_ntes_html"]

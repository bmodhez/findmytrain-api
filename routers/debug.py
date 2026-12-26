"""Diagnostic endpoint exposing per-source latency, status codes, and parse health."""

from __future__ import annotations

import asyncio
from typing import Any, Dict, Optional

from fastapi import APIRouter, Query, Response

from scrapers.sources import debug_all_sources, resolve_journey_date
from services.live_cache import live_cache
from services.source_health import source_health
from services.store import store

router = APIRouter(prefix="/api/debug", tags=["Debug"])


@router.get("/sources")
async def debug_sources_health(
    response: Response,
    probe: bool = Query(
        False,
        description="Set true to actively probe sample Express & Local trains across all feeds",
    ),
    express_train: str = Query("12951", description="Sample Express train for active probe"),
    local_train: str = Query("90388", description="Sample Local train for active probe"),
) -> Dict[str, Any]:
    """Return rolling provider health scores, active priorities, and optional live cross-source probes."""
    response.headers["Cache-Control"] = "no-store"
    active_probes: Optional[Dict[str, Any]] = None
    if probe:
        journey_dt = resolve_journey_date("Today")
        exp_res, loc_res = await asyncio.gather(
            debug_all_sources(express_train.strip().upper(), journey_dt),
            debug_all_sources(local_train.strip().upper(), journey_dt),
        )
        active_probes = {
            express_train.strip().upper(): exp_res,
            local_train.strip().upper(): loc_res,
        }
    snap = source_health.snapshot()
    return {
        "sharedCache": live_cache.shared_backend_name,
        **snap,
        **({"activeProbes": active_probes} if active_probes is not None else {}),
    }


@router.get("/train/{train_no}")
async def debug_train_sources(
    train_no: str,
    response: Response,
    date: Optional[str] = Query(None, description="Today, Yesterday, or YYYY-MM-DD"),
) -> Dict[str, Any]:
    """Probe all live upstream adapters and static schedule fallback for a train number."""
    store.ensure_loaded()
    clean_no = train_no.strip().upper()
    canonical = store.resolve_canonical_train_no(clean_no)
    journey_dt = resolve_journey_date(date)

    static_data = store.build_static_status(clean_no)
    sources = await debug_all_sources(clean_no, journey_dt)

    response.headers["Cache-Control"] = "no-store"
    return {
        "trainNo": clean_no,
        "canonicalTrainNo": canonical,
        "journeyDate": journey_dt.strftime("%Y-%m-%d"),
        "staticAvailable": static_data is not None,
        "staticStopsCount": len(static_data.get("stops", [])) if static_data else 0,
        "liveWinnerSource": next((s["source"] for s in sources if s.get("ok")), None),
        "health": source_health.snapshot()["sources"],
        "sources": sources,
    }

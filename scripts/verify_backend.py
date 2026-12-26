"""Live diagnostic & benchmark script for Find My Train serverless FastAPI backend."""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

import httpx

_BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(_BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(_BACKEND_ROOT))

from api.index import app  # noqa: E402
from services.live_cache import live_cache  # noqa: E402
from services.store import store  # noqa: E402


async def main() -> None:
    store.ensure_loaded()
    print(
        f"[BOOT] Loaded {len(store.trains_by_no)} trains, "
        f"{len(store.stations_by_code)} stations, {len(store.schedules)} schedules."
    )

    # 1. Measure pure in-memory search speed (<5ms target)
    store.search_trains("19218")
    t0 = time.perf_counter()
    hits = store.search_trains("19218")
    t_train = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    st_hits = store.search_stations("BCT")
    t_st = (time.perf_counter() - t1) * 1000.0

    t2 = time.perf_counter()
    bw_hits = store.find_trains_between("MMCT", "NDLS")
    t_bw = (time.perf_counter() - t2) * 1000.0

    print(
        f"[SEARCH] train('19218')={len(hits)} in {t_train:.3f}ms | "
        f"station('BCT')={len(st_hits)} in {t_st:.3f}ms | "
        f"between(MMCT->NDLS)={len(bw_hits)} in {t_bw:.3f}ms"
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 2. Probe live 19218 debug endpoint across real upstream adapters
        dbg = await client.get("/api/debug/train/19218", params={"date": "Today"})
        print("[DEBUG /api/debug/train/19218]", dbg.status_code, dbg.json())

        # 3. Benchmark 50 concurrent live requests for 19218
        live_cache.clear()
        t_conc = time.perf_counter()
        resps = await asyncio.gather(
            *[client.get("/api/express/live/19218") for _ in range(50)]
        )
        conc_ms = (time.perf_counter() - t_conc) * 1000.0
        sample = resps[0].json()
        print(
            f"[50x CONCURRENT /api/express/live/19218] "
            f"statuses={set(r.status_code for r in resps)} "
            f"total_wall={conc_ms:.1f}ms "
            f"stops={len(sample.get('stops', []))} "
            f"liveAvailable={sample.get('liveAvailable')} "
            f"source={sample.get('source')} "
            f"Cache-Control={resps[0].headers.get('Cache-Control')}"
        )


if __name__ == "__main__":
    asyncio.run(main())

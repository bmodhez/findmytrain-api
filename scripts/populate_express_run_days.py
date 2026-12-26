"""Populate verified per-train running days (`dy`) in `express_index.json` using eRail + RailRadar.

Zero fabrication: trains without a verified 7-day mask from eRail/RailRadar
keep `dy` unset so the UI displays `Scheduled` rather than guessing days.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional

import httpx

ROOT = Path(r"d:\AFindmyTrain")
FE_INDEX = ROOT / "frontend" / "assets" / "data" / "express_index.json"
BE_INDEX = ROOT / "backend" / "data" / "express_index.json"

sys.path.insert(0, str(ROOT / "backend"))
from services.http_pool import build_browser_headers  # noqa: E402

_MON_FIRST_TOKENS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
_RAILRADAR_MAP = {
    "mon": "MON",
    "tue": "TUE",
    "wed": "WED",
    "thu": "THU",
    "fri": "FRI",
    "sat": "SAT",
    "sun": "SUN",
}


def _mask_to_dy(mask: str) -> Optional[str]:
    if len(mask) != 7 or not set(mask) <= {"0", "1"}:
        return None
    if mask == "0000000":
        return None
    if mask == "1111111":
        return "Daily"
    days = [_MON_FIRST_TOKENS[i] for i, ch in enumerate(mask) if ch == "1"]
    return ",".join(days)


def _rundays_list_to_dy(run_days: List[str]) -> Optional[str]:
    norm = [_RAILRADAR_MAP[str(d).strip().lower()] for d in run_days if str(d).strip().lower() in _RAILRADAR_MAP]
    if not norm:
        return None
    # Deduplicate preserving Mon..Sun canonical order
    ordered = [tok for tok in _MON_FIRST_TOKENS if tok in set(norm)]
    if len(ordered) == 7:
        return "Daily"
    return ",".join(ordered)


async def _fetch_erail_batch(train_nos: List[str]) -> Dict[str, str]:
    results: Dict[str, str] = {}
    hdrs = build_browser_headers(referer="https://erail.in/")
    sem = asyncio.Semaphore(30)
    limits = httpx.Limits(max_connections=40, max_keepalive_connections=25)
    async with httpx.AsyncClient(http2=False, headers=hdrs, timeout=10.0, limits=limits) as client:
        async def fetch_one(tn: str) -> None:
            for attempt in range(2):
                try:
                    async with sem:
                        r = await client.get(f"https://erail.in/rail/getTrains.aspx?TrainNo={tn}")
                    if r.status_code == 200 and "^" in r.text:
                        parts = r.text.split("^")[1].split("~")
                        if len(parts) > 13:
                            dy = _mask_to_dy(parts[13].strip())
                            if dy:
                                results[tn] = dy
                        return
                except Exception:
                    if attempt == 0:
                        await asyncio.sleep(0.3)
        await asyncio.gather(*(fetch_one(tn) for tn in train_nos))
    return results


async def _fetch_railradar_fallback(train_nos: List[str]) -> Dict[str, str]:
    results: Dict[str, str] = {}
    if not train_nos:
        return results
    hdrs = build_browser_headers(referer="https://railradar.in/", accept_json=True)
    sem = asyncio.Semaphore(6)
    async with httpx.AsyncClient(http2=True, headers=hdrs, timeout=10.0) as client:
        async def fetch_one(tn: str) -> None:
            for attempt in range(2):
                try:
                    async with sem:
                        r = await client.get(f"https://railradar.in/api/v1/trains/{tn}")
                        if r.status_code == 429:
                            await asyncio.sleep(1.0 * (attempt + 1))
                            continue
                    if r.status_code == 200:
                        tr = ((r.json().get("data") or {}).get("train") or {})
                        rd = tr.get("runDays") or tr.get("runningDays")
                        if isinstance(rd, list):
                            dy = _rundays_list_to_dy(rd)
                            if dy:
                                results[tn] = dy
                    return
                except Exception:
                    await asyncio.sleep(0.3)
        await asyncio.gather(*(fetch_one(tn) for tn in train_nos))
    return results


async def main() -> None:
    t0 = time.time()
    fe_data = json.loads(FE_INDEX.read_text(encoding="utf-8"))
    active_nos = sorted({
        str(item["tn"]).strip().upper()
        for item in fe_data
        if isinstance(item, dict) and not item.get("legacy") and item.get("tn")
    })
    print(f"Total active trains in express_index: {len(active_nos)}")

    # 1. Primary bulk query via eRail (fast, clean 7-bit Mon-Sun mask)
    erail_days = await _fetch_erail_batch(active_nos)
    print(f"eRail verified runDays: {len(erail_days)} / {len(active_nos)} in {time.time() - t0:.1f}s")

    # 2. Check missing regular (non-0xxxx, non-slip) trains via RailRadar
    missing_regular = [
        tn for tn in active_nos
        if tn not in erail_days and not tn.endswith(("-SLIP", "-SLIP2")) and not tn.startswith("0")
    ]
    rr_days: Dict[str, str] = {}
    if missing_regular:
        print(f"Probing {len(missing_regular)} missing regular trains on RailRadar...")
        rr_days = await _fetch_railradar_fallback(missing_regular)
        print(f"RailRadar recovered: {len(rr_days)}")

    merged = {**rr_days, **erail_days}
    updated_count = 0
    for path in (FE_INDEX, BE_INDEX):
        blob = json.loads(path.read_text(encoding="utf-8"))
        c = 0
        for item in blob:
            if not isinstance(item, dict):
                continue
            tn = str(item.get("tn") or "").strip().upper()
            dy = merged.get(tn)
            if dy:
                item["dy"] = dy
                c += 1
            else:
                item.pop("dy", None)
        path.write_text(json.dumps(blob, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        updated_count = c
        print(f"Updated {path}: {c} trains have verified `dy`")

    print(f"Done in {time.time() - t0:.1f}s (total verified: {updated_count})")


if __name__ == "__main__":
    asyncio.run(main())

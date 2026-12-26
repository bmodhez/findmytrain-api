"""Populate verified per-train running days (`days`) in `local_timetable.json` via eRail.

Zero fabrication: only trains with a verified 7-bit Mon..Sun mask (not equal to
`1111111`) get `days` populated; daily trains omit `days` (default `1111111`).
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Dict, List

import httpx

ROOT = Path(r"d:\AFindmyTrain")
FE_LOCAL = ROOT / "frontend" / "assets" / "data" / "local_timetable.json"
BE_LOCAL = ROOT / "backend" / "data" / "local_timetable.json"

sys.path.insert(0, str(ROOT / "backend"))
from services.http_pool import build_browser_headers  # noqa: E402


def _valid_mask(mask: str) -> bool:
    return len(mask) == 7 and set(mask) <= {"0", "1"} and mask != "0000000"


async def _fetch_erail_masks(train_nos: List[str]) -> Dict[str, str]:
    results: Dict[str, str] = {}
    hdrs = build_browser_headers(referer="https://erail.in/")
    sem = asyncio.Semaphore(32)
    limits = httpx.Limits(max_connections=40, max_keepalive_connections=25)
    async with httpx.AsyncClient(
        http2=False, headers=hdrs, timeout=10.0, limits=limits
    ) as client:

        async def fetch_one(tn: str) -> None:
            for attempt in range(2):
                try:
                    async with sem:
                        r = await client.get(
                            f"https://erail.in/rail/getTrains.aspx?TrainNo={tn}"
                        )
                    if r.status_code == 200 and "^" in r.text:
                        parts = r.text.split("^")[1].split("~")
                        if len(parts) > 13:
                            mask = parts[13].strip()
                            if _valid_mask(mask):
                                results[tn] = mask
                        return
                except Exception:
                    if attempt == 0:
                        await asyncio.sleep(0.3)

        await asyncio.gather(*(fetch_one(tn) for tn in train_nos))
    return results


async def main() -> None:
    t0 = time.time()
    fe_data = json.loads(FE_LOCAL.read_text(encoding="utf-8"))
    be_data = json.loads(BE_LOCAL.read_text(encoding="utf-8"))
    train_nos = sorted(
        {
            str(item.get("train_no") or "").strip().upper()
            for item in fe_data
            if isinstance(item, dict) and item.get("train_no")
        }
    )
    print(f"Fetching eRail running-day masks for {len(train_nos)} local trains...")
    masks = await _fetch_erail_masks(train_nos)
    non_daily = {tn: m for tn, m in masks.items() if m != "1111111"}
    print(
        f"Fetched {len(masks)}/{len(train_nos)} masks in {time.time()-t0:.1f}s; "
        f"{len(non_daily)} non-daily local trains (e.g. 92094={masks.get('92094')})"
    )

    for dataset_name, path, data in [
        ("frontend", FE_LOCAL, fe_data),
        ("backend", BE_LOCAL, be_data),
    ]:
        updated = 0
        for row in data:
            if not isinstance(row, dict):
                continue
            tn = str(row.get("train_no") or "").strip().upper()
            mask = masks.get(tn)
            if mask and mask != "1111111":
                row["days"] = mask
                updated += 1
            else:
                row.pop("days", None)
        path.write_text(
            json.dumps(data, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        print(f"Updated {updated} non-daily entries in {dataset_name}: {path}")


if __name__ == "__main__":
    asyncio.run(main())

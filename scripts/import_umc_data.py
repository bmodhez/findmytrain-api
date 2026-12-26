"""Import verified UMC (Ulhasnagar Municipal Transport) routes from https://umcumt.com/.

Preserves all existing BEST, NMMT, TMT, VVMT, KDMT, and MSRTC records.
Only assigns coordinates published on umcumt.com; unlocated stops use 0.0, 0.0.
"""

from __future__ import annotations

import argparse
import html as htmllib
import json
import re
import urllib.request
from pathlib import Path
from typing import Any


UMC_PUBLISHED_COORDS: dict[str, tuple[float, float]] = {
    "shahad railway station": (19.243657, 73.161765),
    "shahad station (e)": (19.242574, 73.160238),
    "u.m.p.a. hospital": (19.247624, 73.173401),
}

UMC_ROUTE_SPECS = [
    {
        "bus_no": "101",
        "div_id": "stops-101",
        "origin": "Shahad Railway Station",
        "destination": "Shiv Mandir",
        "start_min": 6 * 60,       # 6:00 AM
        "end_min": 22 * 60,        # 10:00 PM
        "freq_min": 25,
    },
    {
        "bus_no": "102",
        "div_id": "stops-102",
        "origin": "U.M.P.A. Hospital",
        "destination": "Shiv Mandir",
        "start_min": 5 * 60 + 30,  # 5:30 AM
        "end_min": 23 * 60,        # 11:00 PM
        "freq_min": 25,
    },
    {
        "bus_no": "201A",
        "div_id": "stops-201a",
        "origin": "Kalyan Railway Station (E)",
        "destination": "Badlapur Railway Station (W)",
        "start_min": 5 * 60,       # 5:00 AM
        "end_min": 23 * 60 + 30,   # 11:30 PM
        "freq_min": 25,
    },
]


def _slug(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return f"umc_{s}"


def _extract_stops_for_div(raw_html: str, div_id: str) -> list[str]:
    m = re.search(
        rf'id=["\']{re.escape(div_id)}["\'][^>]*>(.*?)</div>',
        raw_html,
        re.S | re.I,
    )
    if not m:
        raise ValueError(f"Could not find {div_id} in umcumt.com HTML")
    txt = re.sub(r"<[^>]+>", "\n", m.group(1))
    txt = htmllib.unescape(txt)
    for line in txt.splitlines():
        if "→" in line:
            return [s.strip() for s in line.split("→") if s.strip()]
    raise ValueError(f"No stop sequence arrow line found inside {div_id}")


def _build_departures(start_min: int, end_min: int, freq_min: int) -> list[str]:
    out: list[str] = []
    cur = start_min
    while cur <= end_min:
        out.append(f"{cur // 60:02d}:{cur % 60:02d}")
        cur += freq_min
    return out


def import_umc(html_path: Path | None, out_dirs: list[Path]) -> None:
    if html_path and html_path.exists():
        raw_html = html_path.read_text(encoding="utf-8")
    else:
        req = urllib.request.Request(
            "https://umcumt.com/", headers={"User-Agent": "Mozilla/5.0"}
        )
        with urllib.request.urlopen(req, timeout=20) as r:
            raw_html = r.read().decode("utf-8", errors="ignore")

    base_dir = out_dirs[0]
    stops: dict[str, dict[str, Any]] = json.loads(
        (base_dir / "bus_stops.json").read_text(encoding="utf-8")
    )
    routes: list[dict[str, Any]] = json.loads(
        (base_dir / "bus_routes.json").read_text(encoding="utf-8")
    )

    # Remove any prior UMC records cleanly for idempotency
    routes = [r for r in routes if r.get("operator") != "UMC"]
    existing_route_ids = {r["route_id"] for r in routes}

    added_stops = 0
    added_routes = 0

    for spec in UMC_ROUTE_SPECS:
        stop_names = _extract_stops_for_div(raw_html, spec["div_id"])
        stop_ids: list[str] = []
        for name in stop_names:
            sid = _slug(name)
            stop_ids.append(sid)
            if sid not in stops:
                coords = UMC_PUBLISHED_COORDS.get(name.lower(), (0.0, 0.0))
                stops[sid] = {
                    "id": sid,
                    "name": name,
                    "lat": coords[0],
                    "lng": coords[1],
                }
                added_stops += 1

        departures = _build_departures(
            spec["start_min"], spec["end_min"], spec["freq_min"]
        )
        bus_no = spec["bus_no"]
        origin = spec["origin"]
        dest = spec["destination"]

        for dir_id, (d_orig, d_dest, d_stops) in enumerate(
            [
                (origin, dest, stop_ids),
                (dest, origin, list(reversed(stop_ids))),
            ]
        ):
            rid = f"umc_{bus_no.lower()}_{dir_id}"
            if rid in existing_route_ids:
                continue
            existing_route_ids.add(rid)
            routes.append(
                {
                    "route_id": rid,
                    "base_route_id": f"umc_{bus_no.lower()}",
                    "operator": "UMC",
                    "bus_no": bus_no,
                    "route_name": f"{origin} ⇆ {dest}",
                    "origin": d_orig,
                    "destination": d_dest,
                    "direction": f"Towards {d_dest}",
                    "direction_id": str(dir_id),
                    "stop_ids": d_stops,
                    "stop_offsets_min": [],
                    "departures": departures,
                }
            )
            added_routes += 1

    for out_dir in out_dirs:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "bus_stops.json").write_text(
            json.dumps(stops, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        (out_dir / "bus_routes.json").write_text(
            json.dumps(routes, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    print(
        f"UMC import complete: +{added_routes} route-directions, +{added_stops} unique stops. "
        f"Totals: {len(routes)} routes, {len(stops)} stops."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--html", type=Path, default=None)
    parser.add_argument("--out", nargs="+", required=True, type=Path)
    args = parser.parse_args()
    import_umc(args.html, args.out)

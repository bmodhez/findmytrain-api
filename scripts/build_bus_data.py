"""Compile Mumbai GTFS (BEST, NMMT, TMT, KDMT, VVMT) into compact JSON datasets.

Produces:
  - bus_stops.json: {stop_id: {id, name, lat, lng}}
  - bus_routes.json: list of route-direction records with ordered stop_ids,
    stop_offsets_min, and origin departure HH:MM schedules.
"""

from __future__ import annotations

import argparse
import collections
import csv
import io
import json
import zipfile
from pathlib import Path
from typing import Any


def _parse_hhmm_to_min(raw: str) -> int | None:
    parts = (raw or "").strip().split(":")
    if len(parts) < 2:
        return None
    try:
        h = int(parts[0])
        m = int(parts[1])
        return h * 60 + m
    except ValueError:
        return None


def _min_to_hhmm(minutes: int) -> str:
    m = minutes % (24 * 60)
    return f"{m // 60:02d}:{m % 60:02d}"


def build_from_gtfs(zip_path: Path, out_dirs: list[Path]) -> None:
    with zipfile.ZipFile(zip_path, "r") as zf:
        stops_rows = csv.DictReader(io.TextIOWrapper(zf.open("stops.txt"), encoding="utf-8"))
        stops: dict[str, dict[str, Any]] = {}
        for row in stops_rows:
            sid = (row.get("stop_id") or "").strip()
            name = (row.get("stop_name") or "").strip()
            if not sid or not name:
                continue
            try:
                lat = round(float(row["stop_lat"]), 6)
                lng = round(float(row["stop_lon"]), 6)
            except (KeyError, TypeError, ValueError):
                continue
            stops[sid] = {"id": sid, "name": name, "lat": lat, "lng": lng}

        routes_meta: dict[str, dict[str, str]] = {}
        for row in csv.DictReader(io.TextIOWrapper(zf.open("routes.txt"), encoding="utf-8")):
            rid = (row.get("route_id") or "").strip()
            if not rid:
                continue
            routes_meta[rid] = {
                "route_id": rid,
                "operator": (row.get("agency_id") or "").strip().upper(),
                "bus_no": (row.get("route_short_name") or rid).strip(),
                "long_name": (row.get("route_long_name") or "").strip(),
            }

        trips_meta: dict[str, tuple[str, str, str]] = {}
        for row in csv.DictReader(io.TextIOWrapper(zf.open("trips.txt"), encoding="utf-8")):
            tid = (row.get("trip_id") or "").strip()
            rid = (row.get("route_id") or "").strip()
            if not tid or rid not in routes_meta:
                continue
            dir_id = (row.get("direction_id") or "0").strip()
            headsign = (row.get("trip_headsign") or "").strip()
            trips_meta[tid] = (rid, dir_id, headsign)

        trip_stops: dict[str, list[tuple[int, str, int | None, int | None]]] = collections.defaultdict(list)
        for row in csv.DictReader(io.TextIOWrapper(zf.open("stop_times.txt"), encoding="utf-8")):
            tid = (row.get("trip_id") or "").strip()
            if tid not in trips_meta:
                continue
            sid = (row.get("stop_id") or "").strip()
            if sid not in stops:
                continue
            try:
                seq = int(row.get("stop_sequence") or 0)
            except ValueError:
                continue
            arr = _parse_hhmm_to_min(row.get("arrival_time") or "")
            dep = _parse_hhmm_to_min(row.get("departure_time") or "")
            trip_stops[tid].append((seq, sid, arr, dep))

    # Group by (route_id, direction_id)
    grouped: dict[tuple[str, str], list[tuple[str, list[tuple[int, str, int | None, int | None]]]]] = collections.defaultdict(list)
    for tid, seq_list in trip_stops.items():
        if len(seq_list) < 2:
            continue
        seq_list.sort(key=lambda x: x[0])
        rid, dir_id, headsign = trips_meta[tid]
        grouped[(rid, dir_id)].append((headsign, seq_list))

    bus_routes: list[dict[str, Any]] = []
    used_stop_ids: set[str] = set()

    for (rid, dir_id), items in sorted(grouped.items()):
        meta = routes_meta[rid]
        # Pick the most common / longest stop pattern as canonical ordered sequence
        pattern_counts = collections.Counter(tuple(s[1] for s in seq_list) for _, seq_list in items)
        canonical_stops = list(max(pattern_counts.keys(), key=lambda p: (pattern_counts[p], len(p))))
        if len(canonical_stops) < 2:
            continue

        # Pick representative trip matching canonical_stops for offsets & headsign
        rep_seq = None
        headsign_counts: collections.Counter[str] = collections.Counter()
        departures_set: set[int] = set()
        for headsign, seq_list in items:
            if headsign:
                headsign_counts[headsign] += 1
            first_t = seq_list[0][3] if seq_list[0][3] is not None else seq_list[0][2]
            if first_t is not None:
                departures_set.add(first_t % (24 * 60))
            if rep_seq is None and [s[1] for s in seq_list] == canonical_stops:
                rep_seq = seq_list

        if rep_seq is None:
            rep_seq = items[0][1]
            canonical_stops = [s[1] for s in rep_seq]

        base_time = rep_seq[0][3] if rep_seq[0][3] is not None else (rep_seq[0][2] or 0)
        offsets: list[int] = []
        last_off = 0
        for _, _, arr, dep in rep_seq:
            t = arr if arr is not None else dep
            if t is None:
                offsets.append(last_off)
            else:
                off = max(last_off, t - base_time)
                offsets.append(off)
                last_off = off

        origin_name = stops[canonical_stops[0]]["name"]
        dest_name = stops[canonical_stops[-1]]["name"]
        direction_label = (
            headsign_counts.most_common(1)[0][0]
            if headsign_counts
            else f"Towards {dest_name}"
        )
        if not direction_label.lower().startswith("towards"):
            direction_label = f"Towards {direction_label}"

        used_stop_ids.update(canonical_stops)
        departures = [_min_to_hhmm(m) for m in sorted(departures_set)]

        bus_routes.append(
            {
                "route_id": f"{rid}_{dir_id}",
                "base_route_id": rid,
                "operator": meta["operator"],
                "bus_no": meta["bus_no"],
                "route_name": meta["long_name"] or f"{origin_name} - {dest_name}",
                "origin": origin_name,
                "destination": dest_name,
                "direction": direction_label,
                "direction_id": dir_id,
                "stop_ids": canonical_stops,
                "stop_offsets_min": offsets,
                "departures": departures,
            }
        )

    compact_stops = {sid: stops[sid] for sid in sorted(used_stop_ids) if sid in stops}

    for out_dir in out_dirs:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "bus_stops.json").write_text(
            json.dumps(compact_stops, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        (out_dir / "bus_routes.json").write_text(
            json.dumps(bus_routes, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    print(
        f"Built {len(bus_routes)} bus route-directions and {len(compact_stops)} stops."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--zip", required=True, type=Path)
    parser.add_argument("--out", nargs="+", required=True, type=Path)
    args = parser.parse_args()
    build_from_gtfs(args.zip, args.out)

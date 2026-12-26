"""Expand existing Mumbai bus datasets with verified missing data from India_GTFS.

Preserves all existing route_ids and stop_ids from croyla/mumbai-gtfs, then merges:
  1. Missing BEST / TMT / KDMT / VVMT route-directions & stops from
     reclaimchennai/India_GTFS (maharashtra/mumbai/bus.zip).
  2. MMR-serving MSRTC routes & stops from
     reclaimchennai/India_GTFS (maharashtra/msrtc/bus.zip).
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
        return int(parts[0]) * 60 + int(parts[1])
    except ValueError:
        return None


def _min_to_hhmm(minutes: int) -> str:
    m = minutes % (24 * 60)
    return f"{m // 60:02d}:{m % 60:02d}"


def _norm(s: str) -> str:
    return " ".join((s or "").strip().lower().split())


def _extract_gtfs_routes(
    zip_path: Path,
    allowed_route_ids: set[str] | None = None,
    stop_prefix: str = "",
    route_prefix: str = "",
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    with zipfile.ZipFile(zip_path, "r") as zf:
        stops: dict[str, dict[str, Any]] = {}
        for row in csv.DictReader(io.TextIOWrapper(zf.open("stops.txt"), encoding="utf-8")):
            sid = (row.get("stop_id") or "").strip()
            name = (row.get("stop_name") or "").strip()
            if not sid or not name:
                continue
            try:
                lat = round(float(row["stop_lat"]), 6)
                lng = round(float(row["stop_lon"]), 6)
            except (KeyError, TypeError, ValueError):
                continue
            if lat == 0.0 and lng == 0.0:
                continue
            psid = f"{stop_prefix}{sid}"
            stops[psid] = {"id": psid, "name": name, "lat": lat, "lng": lng}

        routes_meta: dict[str, dict[str, str]] = {}
        for row in csv.DictReader(io.TextIOWrapper(zf.open("routes.txt"), encoding="utf-8")):
            rid = (row.get("route_id") or "").strip()
            if not rid:
                continue
            if allowed_route_ids is not None and rid not in allowed_route_ids:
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
            sid = f"{stop_prefix}{(row.get('stop_id') or '').strip()}"
            if sid not in stops:
                continue
            try:
                seq = int(row.get("stop_sequence") or 0)
            except ValueError:
                continue
            arr = _parse_hhmm_to_min(row.get("arrival_time") or "")
            dep = _parse_hhmm_to_min(row.get("departure_time") or "")
            trip_stops[tid].append((seq, sid, arr, dep))

    grouped: dict[tuple[str, str], list[tuple[str, list[tuple[int, str, int | None, int | None]]]]] = collections.defaultdict(list)
    for tid, seq_list in trip_stops.items():
        if len(seq_list) < 2:
            continue
        seq_list.sort(key=lambda x: x[0])
        rid, dir_id, headsign = trips_meta[tid]
        grouped[(rid, dir_id)].append((headsign, seq_list))

    out_routes: list[dict[str, Any]] = []
    for (rid, dir_id), items in sorted(grouped.items()):
        meta = routes_meta[rid]
        pattern_counts = collections.Counter(tuple(s[1] for s in seq_list) for _, seq_list in items)
        canonical_stops = list(max(pattern_counts.keys(), key=lambda p: (pattern_counts[p], len(p))))
        if len(canonical_stops) < 2:
            continue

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

        departures = [_min_to_hhmm(m) for m in sorted(departures_set)]
        if not departures:
            continue

        out_routes.append(
            {
                "route_id": f"{route_prefix}{rid}_{dir_id}",
                "base_route_id": f"{route_prefix}{rid}",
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

    return stops, out_routes


def _msrtc_mmr_route_ids(zip_path: Path) -> set[str]:
    with zipfile.ZipFile(zip_path, "r") as zf:
        stops = {
            r["stop_id"]: r
            for r in csv.DictReader(io.TextIOWrapper(zf.open("stops.txt"), encoding="utf-8"))
        }
        mmr_stops = {
            sid
            for sid, s in stops.items()
            if 18.85 <= float(s.get("stop_lat") or 0) <= 19.55
            and 72.70 <= float(s.get("stop_lon") or 0) <= 73.45
        }
        trips = {
            r["trip_id"]: r["route_id"]
            for r in csv.DictReader(io.TextIOWrapper(zf.open("trips.txt"), encoding="utf-8"))
        }
        mmr_routes: set[str] = set()
        for r in csv.DictReader(io.TextIOWrapper(zf.open("stop_times.txt"), encoding="utf-8")):
            if r["stop_id"] in mmr_stops and r["trip_id"] in trips:
                mmr_routes.add(trips[r["trip_id"]])
    return mmr_routes


def expand_datasets(
    mumbai_zip: Path,
    msrtc_zip: Path,
    out_dirs: list[Path],
) -> None:
    base_dir = out_dirs[0]
    existing_stops: dict[str, dict[str, Any]] = json.loads(
        (base_dir / "bus_stops.json").read_text(encoding="utf-8")
    )
    existing_routes: list[dict[str, Any]] = json.loads(
        (base_dir / "bus_routes.json").read_text(encoding="utf-8")
    )

    before_ops = collections.Counter(r["operator"] for r in existing_routes)
    before_bus_nos = {
        op: {r["bus_no"] for r in existing_routes if r["operator"] == op}
        for op in before_ops
    }
    before_stop_count = len(existing_stops)

    seen_route_ids = {r["route_id"] for r in existing_routes}
    seen_route_sigs = {
        (
            r["operator"].upper(),
            _norm(r["bus_no"]),
            _norm(r["origin"]),
            _norm(r["destination"]),
        )
        for r in existing_routes
    }

    added_routes = 0
    added_stops = 0

    def _merge(new_stops: dict[str, dict[str, Any]], new_routes: list[dict[str, Any]]) -> None:
        nonlocal added_routes, added_stops
        for r in new_routes:
            sig = (
                r["operator"].upper(),
                _norm(r["bus_no"]),
                _norm(r["origin"]),
                _norm(r["destination"]),
            )
            if r["route_id"] in seen_route_ids or sig in seen_route_sigs:
                continue
            seen_route_ids.add(r["route_id"])
            seen_route_sigs.add(sig)
            for sid in r["stop_ids"]:
                if sid not in existing_stops and sid in new_stops:
                    existing_stops[sid] = new_stops[sid]
                    added_stops += 1
            existing_routes.append(r)
            added_routes += 1

    # 1. Expand BEST, TMT, KDMT, VVMT from India_GTFS maharashtra/mumbai/bus.zip
    m_stops, m_routes = _extract_gtfs_routes(
        mumbai_zip, stop_prefix="ig_", route_prefix="ig_"
    )
    _merge(m_stops, m_routes)

    # 2. Add MMR-serving MSRTC routes from India_GTFS maharashtra/msrtc/bus.zip
    mmr_ids = _msrtc_mmr_route_ids(msrtc_zip)
    ms_stops, ms_routes = _extract_gtfs_routes(
        msrtc_zip,
        allowed_route_ids=mmr_ids,
        stop_prefix="msrtc_",
        route_prefix="",
    )
    _merge(ms_stops, ms_routes)

    for out_dir in out_dirs:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "bus_stops.json").write_text(
            json.dumps(existing_stops, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        (out_dir / "bus_routes.json").write_text(
            json.dumps(existing_routes, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    after_ops = collections.Counter(r["operator"] for r in existing_routes)
    after_bus_nos = {
        op: {r["bus_no"] for r in existing_routes if r["operator"] == op}
        for op in after_ops
    }

    print(f"Stops: {before_stop_count} -> {len(existing_stops)} (+{added_stops})")
    print(f"Route-directions: {sum(before_ops.values())} -> {len(existing_routes)} (+{added_routes})")
    for op in sorted(after_ops):
        b_cnt = before_ops.get(op, 0)
        a_cnt = after_ops[op]
        b_no = len(before_bus_nos.get(op, set()))
        a_no = len(after_bus_nos[op])
        print(f"  {op}: bus_nos {b_no} -> {a_no} (+{a_no - b_no}), routes {b_cnt} -> {a_cnt} (+{a_cnt - b_cnt})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mumbai-zip", required=True, type=Path)
    parser.add_argument("--msrtc-zip", required=True, type=Path)
    parser.add_argument("--out", nargs="+", required=True, type=Path)
    args = parser.parse_args()
    expand_datasets(args.mumbai_zip, args.msrtc_zip, args.out)

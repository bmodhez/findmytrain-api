"""Match OpenCelliD India (MCC 404/405) towers to Indian Railways corridors & seed Supabase.

Usage examples:
  python scripts/seed_celltowers.py --opencellid 404.csv.gz --radius-km 2.5 --sql-out rail_towers.sql
  python scripts/seed_celltowers.py --opencellid 404.csv.gz --supabase
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import math
import os
import sys
import zipfile
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

# India geographic bounding box for fast pre-filtering in `--mode bbox`
_INDIA_LAT_MIN = 5.5
_INDIA_LAT_MAX = 38.0
_INDIA_LON_MIN = 67.5
_INDIA_LON_MAX = 98.5

import httpx

_BACKEND_ROOT = Path(__file__).resolve().parent.parent
_STATIONS_PATH = _BACKEND_ROOT / "data" / "station_codes.json"

# Spatial grid step (~3.3 km per cell at Indian latitudes)
_GRID_DEG = 0.03


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2.0) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * (math.sin(d_lon / 2.0) ** 2)
    )
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def _load_rail_points(geojson_path: Optional[Path]) -> List[Tuple[float, float]]:
    points: List[Tuple[float, float]] = []
    if _STATIONS_PATH.exists():
        for st in json.loads(_STATIONS_PATH.read_text(encoding="utf-8")):
            lat, lng = st.get("lat"), st.get("lng")
            if lat is not None and lng is not None:
                points.append((float(lat), float(lng)))

    if geojson_path and geojson_path.exists():
        gj = json.loads(geojson_path.read_text(encoding="utf-8"))
        for feat in gj.get("features", []):
            geom = feat.get("geometry") or {}
            gtype = geom.get("type")
            coords = geom.get("coordinates") or []
            if gtype == "LineString":
                for pt in coords:
                    if len(pt) >= 2:
                        points.append((float(pt[1]), float(pt[0])))
            elif gtype == "MultiLineString":
                for line in coords:
                    for pt in line:
                        if len(pt) >= 2:
                            points.append((float(pt[1]), float(pt[0])))
    return points


def _build_grid(points: List[Tuple[float, float]]) -> Dict[Tuple[int, int], List[Tuple[float, float]]]:
    grid: Dict[Tuple[int, int], List[Tuple[float, float]]] = {}
    for lat, lon in points:
        key = (int(math.floor(lat / _GRID_DEG)), int(math.floor(lon / _GRID_DEG)))
        grid.setdefault(key, []).append((lat, lon))
    return grid


def _near_rail_corridor(
    lat: float,
    lon: float,
    grid: Dict[Tuple[int, int], List[Tuple[float, float]]],
    radius_km: float,
) -> bool:
    gx = int(math.floor(lat / _GRID_DEG))
    gy = int(math.floor(lon / _GRID_DEG))
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            for plat, plon in grid.get((gx + dx, gy + dy), ()):
                if _haversine_km(lat, lon, plat, plon) <= radius_km:
                    return True
    return False


def _iter_csv_text_stream(f: io.TextIOBase) -> Iterable[Dict[str, str]]:
    sample = f.read(1024)
    f.seek(0)
    first_line = sample.splitlines()[0].lower() if sample else ""
    norm_header = first_line.replace("_", "")
    has_header = any(
        tok in norm_header
        for tok in ("mcc", "mobilecountrycode", "cellid", "latitude", "lon,lat", "lat,lon")
    )
    if has_header:
        reader = csv.DictReader(f)
        for row in reader:
            yield {str(k).strip().lower(): v for k, v in row.items() if k is not None}
    else:
        # Standard OpenCelliD / MLS headerless CSV:
        # radio,mcc,net,area,cell,unit,lon,lat,range,samples,changeable,created,updated,averageSignal
        fieldnames = [
            "radio", "mcc", "net", "area", "cell", "unit",
            "lon", "lat", "range", "samples", "changeable", "created", "updated", "averageSignal",
        ]
        reader = csv.DictReader(f, fieldnames=fieldnames)
        for row in reader:
            yield row


def _iter_opencellid_rows(path: Path) -> Iterable[Dict[str, str]]:
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            for name in zf.namelist():
                low = name.lower()
                if not (low.endswith(".csv") or low.endswith(".csv.gz")):
                    continue
                with zf.open(name, "r") as raw:
                    if low.endswith(".gz"):
                        with gzip.open(raw, mode="rt", encoding="utf-8", errors="ignore") as gz:
                            yield from _iter_csv_text_stream(gz)
                    else:
                        with io.TextIOWrapper(raw, encoding="utf-8", errors="ignore") as txt:
                            yield from _iter_csv_text_stream(txt)
        return

    opener = gzip.open if path.suffix.lower() == ".gz" else open
    with opener(path, mode="rt", encoding="utf-8", errors="ignore") as f:
        yield from _iter_csv_text_stream(f)


def extract_railway_towers(
    opencellid_path: Path,
    *,
    geojson_path: Optional[Path] = None,
    radius_km: float = 2.5,
    max_rows: int = 50000,
    mode: str = "corridor",
) -> List[Dict[str, object]]:
    return extract_railway_towers_many(
        [opencellid_path],
        geojson_path=geojson_path,
        radius_km=radius_km,
        max_rows=max_rows,
        mode=mode,
    )


def extract_railway_towers_many(
    opencellid_paths: Sequence[Path],
    *,
    geojson_path: Optional[Path] = None,
    radius_km: float = 2.5,
    max_rows: int = 50000,
    mode: str = "corridor",
) -> List[Dict[str, object]]:
    rail_points = _load_rail_points(geojson_path)
    grid = _build_grid(rail_points)
    matched: List[Dict[str, object]] = []
    seen: Set[Tuple[int, int, int, int]] = set()
    use_bbox = mode == "bbox"

    for opencellid_path in opencellid_paths:
        for row in _iter_opencellid_rows(opencellid_path):
            try:
                mcc = int(row.get("mcc") or row.get("mobilecountrycode") or 0)
                if mcc not in (404, 405):
                    continue
                mnc = int(
                    row.get("net")
                    or row.get("mnc")
                    or row.get("mobilenetworkcode")
                    or 0
                )
                lac = int(
                    row.get("area")
                    or row.get("lac")
                    or row.get("locationareacode")
                    or row.get("tac")
                    or 0
                )
                cell_id = int(
                    row.get("cell")
                    or row.get("cellid")
                    or row.get("cell_id")
                    or row.get("cid")
                    or 0
                )
                lat = float(row.get("lat") or row.get("latitude") or 0.0)
                lon = float(
                    row.get("lon")
                    or row.get("lng")
                    or row.get("longitude")
                    or 0.0
                )
                samples = int(row.get("samples") or row.get("sample_count") or 1)
            except (TypeError, ValueError):
                continue

            if cell_id <= 0 or lat == 0.0 or lon == 0.0:
                continue
            if use_bbox and not (
                _INDIA_LAT_MIN <= lat <= _INDIA_LAT_MAX
                and _INDIA_LON_MIN <= lon <= _INDIA_LON_MAX
            ):
                continue
            key = (mcc, mnc, lac, cell_id)
            if key in seen:
                continue
            if _near_rail_corridor(lat, lon, grid, radius_km):
                seen.add(key)
                matched.append({
                    "mcc": mcc,
                    "mnc": mnc,
                    "lac": lac,
                    "cell_id": cell_id,
                    "lat": round(lat, 6),
                    "lon": round(lon, 6),
                    "sample_count": max(1, samples),
                })
                if len(matched) >= max_rows:
                    return matched
    return matched


def write_sql_file(towers: List[Dict[str, object]], out_path: Path) -> None:
    with open(out_path, "w", encoding="utf-8") as f:
        for i in range(0, len(towers), 500):
            batch = towers[i : i + 500]
            values = ",\n  ".join(
                f"({t['mcc']}, {t['mnc']}, {t['lac']}, {t['cell_id']}, {t['lat']}, {t['lon']}, {t['sample_count']})"
                for t in batch
            )
            f.write(
                "INSERT INTO public.cell_tower_locations (mcc, mnc, lac, cell_id, lat, lon, sample_count)\n"
                f"VALUES\n  {values}\n"
                "ON CONFLICT (mcc, mnc, lac, cell_id) DO NOTHING;\n\n"
            )


def upload_to_supabase(towers: List[Dict[str, object]]) -> int:
    sb_url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    sb_key = (os.getenv("SUPABASE_SERVICE_ROLE_KEY") or os.getenv("SUPABASE_KEY") or "").strip()
    if not sb_url or not sb_key:
        raise RuntimeError("Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY env vars first.")

    headers = {
        "apikey": sb_key,
        "Content-Type": "application/json",
        "Prefer": "resolution=ignore-duplicates",
    }
    if sb_key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {sb_key}"
    uploaded = 0
    with httpx.Client(timeout=20.0) as client:
        for i in range(0, len(towers), 500):
            batch = towers[i : i + 500]
            resp = client.post(
                f"{sb_url}/rest/v1/cell_tower_locations",
                headers=headers,
                json=batch,
            )
            resp.raise_for_status()
            uploaded += len(batch)
    return uploaded


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Seed OpenCelliD / MLS / Kaggle India railway-corridor towers into Supabase."
    )
    parser.add_argument(
        "--opencellid",
        type=Path,
        nargs="+",
        required=True,
        help="Path(s) to OpenCelliD, MLS, or Kaggle CSV / .csv.gz / .zip file(s)",
    )
    parser.add_argument("--railways-geojson", type=Path, default=None, help="Optional DataMeet railways GeoJSON path")
    parser.add_argument(
        "--mode",
        choices=("corridor", "bbox"),
        default="corridor",
        help="corridor (station/track radius) or bbox (India bbox pre-filter + <= 2.0 km rail corridor)",
    )
    parser.add_argument(
        "--radius-km",
        type=float,
        default=None,
        help="Corridor distance threshold in km (default 2.0 for bbox mode, 2.5 for corridor mode)",
    )
    parser.add_argument("--max-rows", type=int, default=50000, help="Maximum towers to extract (default 50000)")
    parser.add_argument("--sql-out", type=Path, default=None, help="Write bulk SQL INSERT file")
    parser.add_argument("--supabase", action="store_true", help="Upload directly to Supabase REST API")
    args = parser.parse_args()

    for p in args.opencellid:
        if not p.exists():
            print(f"File not found: {p}", file=sys.stderr)
            return 1

    radius = args.radius_km if args.radius_km is not None else (2.0 if args.mode == "bbox" else 2.5)
    towers = extract_railway_towers_many(
        args.opencellid,
        geojson_path=args.railways_geojson,
        radius_km=radius,
        max_rows=args.max_rows,
        mode=args.mode,
    )
    print(f"Matched {len(towers)} India rail-corridor towers within {radius} km (mode={args.mode}).")

    if args.sql_out:
        write_sql_file(towers, args.sql_out)
        print(f"Wrote SQL seed to {args.sql_out}")

    if args.supabase and towers:
        n = upload_to_supabase(towers)
        print(f"Uploaded {n} towers to Supabase.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

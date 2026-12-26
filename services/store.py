"""Startup-loaded in-memory index for sub-5ms train, station, and schedule lookups."""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import orjson

    def _loads_bytes(raw: bytes) -> Any:
        return orjson.loads(raw)
except ImportError:
    import json

    def _loads_bytes(raw: bytes) -> Any:
        return json.loads(raw.decode("utf-8"))

logger = logging.getLogger(__name__)

_DATA_DIR = Path(__file__).resolve().parent.parent / "data"

_IST = timezone(timedelta(hours=5, minutes=30))

RENUMBERED_ALIASES: Dict[str, str] = {
    "19217": "19017",
    "19218": "19018",
    "19015": "19215",
    "19016": "19216",
    "22953": "19011",
    "22954": "19012",
}

CODE_ALIASES: Dict[str, List[str]] = {
    "MMCT": ["MMCT", "BCT", "BCL"],
    "BCT": ["BCT", "MMCT", "BCL"],
    "BCL": ["BCL", "MMCT", "BCT"],
    "CSMT": ["CSMT", "CSTM"],
    "CSTM": ["CSTM", "CSMT"],
    "VGLJ": ["VGLJ", "VGLB", "JHS"],
    "VGLB": ["VGLB", "VGLJ", "JHS"],
    "JHS": ["JHS", "VGLJ", "VGLB"],
    "PRYJ": ["PRYJ", "ALD"],
    "ALD": ["ALD", "PRYJ"],
    "DDU": ["DDU", "MGS"],
    "MGS": ["MGS", "DDU"],
    "RKMP": ["RKMP", "HBJ"],
    "HBJ": ["HBJ", "RKMP"],
    "AYC": ["AYC", "AY", "FD"],
    "AY": ["AY", "AYC", "FD"],
    "FD": ["FD", "AYC", "AY"],
    "PYGS": ["PYGS", "PRG"],
    "PRG": ["PRG", "PYGS"],
    "BNRS": ["BNRS", "BSBS", "MUV"],
    "BSBS": ["BSBS", "BNRS", "MUV"],
    "MUV": ["MUV", "BNRS", "BSBS"],
    "ADI": ["ADI", "VTA", "SBIB", "ASV", "ADIJ"],
    "ADIJ": ["ADIJ", "ADI", "VTA", "SBIB", "ASV"],
    "SBIB": ["SBIB", "ADI", "VTA", "ASV"],
    "UJJN": ["UJJN", "UJN"],
    "UJN": ["UJN", "UJJN"],
    "NJPS": ["NJPS", "NJP"],
    "NJP": ["NJP", "NJPS"],
    "RTLM": ["RTLM", "RTM"],
    "RTM": ["RTM", "RTLM"],
    "HNEO": ["HNEO", "HN"],
    "HN": ["HN", "HNEO"],
    "IDGH": ["IDGH", "IDG"],
    "IDG": ["IDG", "IDGH"],
    "WARUD": ["WARUD", "VADR"],
    "VADR": ["VADR", "WARUD"],
}


def _resolve_data_file(*candidates: str) -> Optional[Path]:
    for name in candidates:
        p = _DATA_DIR / name
        if p.exists():
            return p
    return None


def _summary_from_meta(meta: Dict[str, Any], display_tn: Optional[str] = None) -> Dict[str, Any]:
    fr = meta.get("fr", "")
    to = meta.get("to", "")
    tn = display_tn or str(meta.get("tn", ""))
    stops: List[Dict[str, Any]] = []
    if fr:
        stops.append({"s": fr, "n": fr, "sd": meta.get("dp")})
    if to:
        stops.append({"s": to, "n": to, "sa": meta.get("ar"), "km": meta.get("km")})
    res_summary: Dict[str, Any] = {
        "tn": tn,
        "nm": meta.get("nm", f"Train {tn}"),
        "dl": "Scheduled",
        "cs": f"{fr} → {to}" if fr and to else fr or None,
        "lu": None,
        "status": "scheduled",
        "liveAvailable": False,
        "stops": stops,
    }
    if meta.get("dy"):
        res_summary["dy"] = meta.get("dy")
    return res_summary


class MemoryStore:
    """In-memory indexed store loaded once per process for <5ms search & fallback."""

    def __init__(self) -> None:
        self.loaded: bool = False
        self.trains_list: List[Dict[str, Any]] = []
        self.trains_by_no: Dict[str, Dict[str, Any]] = {}
        self.train_summary_by_no: Dict[str, Dict[str, Any]] = {}
        self.train_prefix2: Dict[str, List[Tuple[str, str, Dict[str, Any]]]] = {}
        self.train_stop_positions: List[Dict[str, int]] = []
        self.station_to_train_indices: Dict[str, Set[int]] = {}
        self.train_search_rows: List[Tuple[str, str, Dict[str, Any]]] = []

        self.stations_list: List[Dict[str, Any]] = []
        self.stations_by_code: Dict[str, Dict[str, Any]] = {}
        self.station_prefix2: Dict[str, List[Tuple[str, str, Dict[str, Any]]]] = {}
        self.station_search_rows: List[Tuple[str, str, Dict[str, Any]]] = []

        self.schedules: Dict[str, List[Any]] = {}
        self.popular_by_no: Dict[str, Dict[str, Any]] = {}
        self.station_platforms_by_name: Dict[str, Dict[str, Any]] = {}
        self.station_platforms_by_code: Dict[str, str] = {}
        self.local_trains_by_no: Dict[str, Dict[str, Any]] = {}
        self.local_trains_by_station_norm: Dict[str, List[Dict[str, Any]]] = {}

    def ensure_loaded(self) -> None:
        """Load JSON datasets once into optimized RAM lookup structures."""
        if self.loaded:
            return

        # 1. Load stations
        st_path = _resolve_data_file("stations_index.json", "station_codes.json")
        if st_path is not None:
            raw_stations = _loads_bytes(st_path.read_bytes())
            for s in raw_stations:
                code = str(s.get("code", "")).strip().upper()
                if not code:
                    continue
                name = str(s.get("name", code)).strip()
                item = {
                    "code": code,
                    "name": name,
                    "lat": s.get("lat"),
                    "lng": s.get("lng"),
                    "zone": s.get("zone"),
                }
                self.stations_list.append(item)
                self.stations_by_code[code] = item
                st_row = (code.lower(), name.lower(), item)
                self.station_search_rows.append(st_row)
                if len(st_row[0]) >= 2:
                    self.station_prefix2.setdefault(st_row[0][:2], []).append(st_row)
                for word in st_row[1].split():
                    if len(word) >= 2:
                        self.station_prefix2.setdefault(word[:2], []).append(st_row)

        # 2. Load schedules first so between-station index includes only real passenger halts
        sch_path = _resolve_data_file("train_schedules.json", "express_schedules.json")
        if sch_path is not None:
            raw_sch = _loads_bytes(sch_path.read_bytes())
            self.schedules = {
                str(k).strip().upper(): v for k, v in raw_sch.items()
            }

        # 3. Load express trains index & build inverted halting-station index
        idx_path = _resolve_data_file("trains_index.json", "express_index.json")
        if idx_path is not None:
            raw_trains = _loads_bytes(idx_path.read_bytes())
            for meta in raw_trains:
                tn = str(meta.get("tn", "")).strip().upper()
                if not tn:
                    continue
                meta["tn"] = tn
                summary = _summary_from_meta(meta)
                self.trains_by_no[tn] = meta
                self.train_summary_by_no[tn.lower()] = summary
                tr_row = (tn.lower(), str(meta.get("nm", "")).lower(), summary)
                self.train_search_rows.append(tr_row)
                if len(tr_row[0]) >= 2:
                    self.train_prefix2.setdefault(tr_row[0][:2], []).append(tr_row)
                for word in tr_row[1].split():
                    if len(word) >= 2:
                        self.train_prefix2.setdefault(word[:2], []).append(tr_row)

                if meta.get("legacy"):
                    continue

                pos_idx = len(self.trains_list)
                self.trains_list.append(summary)

                raw_sched = self.schedules.get(tn)
                pos_map: Dict[str, int] = {}
                if isinstance(raw_sched, list) and len(raw_sched) >= 2:
                    total_rows = len(raw_sched)
                    for stop_pos, row in enumerate(raw_sched):
                        if not isinstance(row, list) or not row:
                            continue
                        is_edge = stop_pos == 0 or stop_pos == total_rows - 1
                        arr = row[1] if len(row) > 1 else None
                        dep = row[2] if len(row) > 2 else None
                        is_halt = is_edge or not arr or not dep or str(arr) != str(dep)
                        if not is_halt:
                            continue
                        c = str(row[0]).strip().upper()
                        if c and c not in pos_map:
                            pos_map[c] = stop_pos
                        if c:
                            self.station_to_train_indices.setdefault(c, set()).add(pos_idx)
                else:
                    stops_seq = meta.get("st") or []
                    for stop_pos, st_code in enumerate(stops_seq):
                        c = str(st_code).strip().upper()
                        if c not in pos_map:
                            pos_map[c] = stop_pos
                        self.station_to_train_indices.setdefault(c, set()).add(pos_idx)
                self.train_stop_positions.append(pos_map)

        # Register renumbered train aliases in search corpus & fast lookup
        for alias_tn, canonical_tn in RENUMBERED_ALIASES.items():
            if alias_tn not in self.trains_by_no and canonical_tn in self.trains_by_no:
                meta = self.trains_by_no[canonical_tn]
                alias_summary = _summary_from_meta(meta, display_tn=alias_tn)
                self.train_summary_by_no[alias_tn.lower()] = alias_summary
                al_row = (alias_tn.lower(), str(meta.get("nm", "")).lower(), alias_summary)
                self.train_search_rows.insert(0, al_row)
                if len(al_row[0]) >= 2:
                    self.train_prefix2.setdefault(al_row[0][:2], []).insert(0, al_row)

        # 4. Load popular live snapshots
        pop_path = _resolve_data_file("popular_trains.json")
        if pop_path is not None:
            for item in _loads_bytes(pop_path.read_bytes()):
                tn = str(item.get("tn", "")).strip()
                if tn:
                    self.popular_by_no[tn] = item

        # 5. Load station platform configurations (all Mumbai suburban stations)
        sp_path = _resolve_data_file("station_platforms.json")
        if sp_path is not None:
            sp_data = _loads_bytes(sp_path.read_bytes())
            if isinstance(sp_data, dict):
                raw_names = sp_data.get("byName") or {}
                raw_codes = sp_data.get("byCode") or {}
                if isinstance(raw_names, dict):
                    self.station_platforms_by_name = {
                        str(k).strip().lower(): v
                        for k, v in raw_names.items()
                        if isinstance(v, dict)
                    }
                if isinstance(raw_codes, dict):
                    self.station_platforms_by_code = {
                        str(k).strip().upper(): str(v).strip().lower()
                        for k, v in raw_codes.items()
                        if v
                    }

        # 6. Load Mumbai suburban local timetable index for route validation
        lt_path = _resolve_data_file("local_timetable.json")
        if lt_path is not None:
            for lt in _loads_bytes(lt_path.read_bytes()):
                if not isinstance(lt, dict):
                    continue
                tn = str(lt.get("train_no") or "").strip().upper()
                if not tn:
                    continue
                self.local_trains_by_no.setdefault(tn, lt)
                for st_name in lt.get("stops") or []:
                    nk = self._norm_station_key(str(st_name))
                    if nk:
                        self.local_trains_by_station_norm.setdefault(nk, []).append(lt)

        self.loaded = True
        logger.info(
            "MemoryStore loaded: %d trains, %d stations, %d schedules, %d station platform configs",
            len(self.trains_by_no),
            len(self.stations_by_code),
            len(self.schedules),
            len(self.station_platforms_by_name),
        )

    @staticmethod
    def _norm_station_key(name: str) -> str:
        low = re.sub(r"\([^)]*\)", " ", str(name or "").lower())
        low = low.replace(".", " ").replace("-", " ")
        low = re.sub(r"\b(?:jn|junction|terminus|terminal|local)\b", " ", low)
        low = re.sub(r"\s+", " ", low).strip()
        aliases = {
            "nalasopara": "nalla sopara",
            "tilak nagar": "tilaknagar",
            "kanjur marg": "kanjurmarg",
            "ambernath": "ambarnath",
            "vangni": "vangani",
            "palasdari": "palasdhari",
            "dolavali": "dolavli",
            "shemtikhar": "shematikhar",
        }
        return aliases.get(low, low)

    def get_station_platform_config(
        self,
        station_name: str,
        codes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Return actual station platform count & ordered platform labels cleanly."""
        self.ensure_loaded()
        norm = self._norm_station_key(station_name)
        cfg = self.station_platforms_by_name.get(norm)
        if cfg is None and codes:
            for c in codes:
                nkey = self.station_platforms_by_code.get(c.strip().upper())
                if nkey and nkey in self.station_platforms_by_name:
                    cfg = self.station_platforms_by_name[nkey]
                    break
        if cfg is not None:
            platforms = [str(p) for p in (cfg.get("platforms") or []) if str(p).strip()]
            return {
                "name": str(cfg.get("name") or station_name),
                "code": str(cfg.get("code") or (codes[0] if codes else "")),
                "platformCount": int(cfg.get("platformCount") or len(platforms)),
                "platforms": platforms,
            }
        return {
            "name": station_name,
            "code": codes[0] if codes else "",
            "platformCount": 0,
            "platforms": [],
        }

    def resolve_canonical_train_no(self, train_no: str) -> str:
        clean = train_no.strip().upper()
        return RENUMBERED_ALIASES.get(clean, clean)

    def resolve_live_parent_train_no(self, train_no: str) -> str:
        """Resolve canonical/parent 5-digit train number for SLIP or alias lookups."""
        clean = self.resolve_canonical_train_no(train_no)
        slip_stripped = re.sub(r"(-SLIP\d*|S)$", "", clean)
        if slip_stripped != clean and slip_stripped in self.trains_by_no:
            return slip_stripped
        return clean

    def search_trains(self, query: str, limit: int = 30) -> List[Dict[str, Any]]:
        """Return matching trains strictly from RAM (< 1ms for exact/prefix)."""
        self.ensure_loaded()
        q = query.strip().lower()
        if not q:
            return []

        exact_hit = self.train_summary_by_no.get(q)
        if exact_hit is not None and q.isdigit() and len(q) >= 4:
            return [exact_hit]

        exact: List[Dict[str, Any]] = [exact_hit] if exact_hit is not None else []
        prefix: List[Dict[str, Any]] = []
        substring: List[Dict[str, Any]] = []
        seen: Set[str] = {exact_hit["tn"]} if exact_hit is not None else set()

        bucket = self.train_prefix2.get(q[:2]) if len(q) >= 2 else None
        if bucket is not None:
            for tn_low, nm_low, summary in bucket:
                tn = summary["tn"]
                if tn in seen:
                    continue
                if tn_low.startswith(q) or nm_low.startswith(q):
                    seen.add(tn)
                    prefix.append(summary)
                elif q in tn_low or q in nm_low:
                    seen.add(tn)
                    substring.append(summary)
                if len(exact) + len(prefix) + len(substring) >= limit * 2:
                    break
            if exact or prefix or substring:
                return (exact + prefix + substring)[:limit]

        for tn_low, nm_low, summary in self.train_search_rows:
            tn = summary["tn"]
            if tn in seen:
                continue
            if tn_low.startswith(q) or nm_low.startswith(q):
                seen.add(tn)
                prefix.append(summary)
            elif q in tn_low or q in nm_low:
                seen.add(tn)
                substring.append(summary)
            if len(exact) + len(prefix) >= limit and q.isdigit():
                break

        return (exact + prefix + substring)[:limit]

    def search_stations(self, query: str, limit: int = 25) -> List[Dict[str, Any]]:
        """Return matching railway stations strictly from RAM (< 1ms for exact/prefix)."""
        self.ensure_loaded()
        q = query.strip().lower()
        if not q:
            return self.stations_list[:limit]

        exact_hit = self.stations_by_code.get(q.upper())
        exact: List[Dict[str, Any]] = [exact_hit] if exact_hit is not None else []
        prefix: List[Dict[str, Any]] = []
        substring: List[Dict[str, Any]] = []
        seen: Set[str] = {exact_hit["code"]} if exact_hit is not None else set()

        def _rank_key(item: Dict[str, Any]) -> Tuple[int, str]:
            code_u = str(item.get("code", "")).upper()
            return (
                -len(self.station_to_train_indices.get(code_u, ())),
                str(item.get("name", "")).lower(),
            )

        bucket = self.station_prefix2.get(q[:2]) if len(q) >= 2 else None
        if bucket is not None:
            for code_low, name_low, item in bucket:
                code = item["code"]
                if code in seen:
                    continue
                if code_low.startswith(q) or name_low.startswith(q):
                    seen.add(code)
                    prefix.append(item)
                elif q in code_low or q in name_low:
                    seen.add(code)
                    substring.append(item)
            if exact or prefix or substring:
                prefix.sort(key=_rank_key)
                substring.sort(key=_rank_key)
                return (exact + prefix + substring)[:limit]

        for code_low, name_low, item in self.station_search_rows:
            code = item["code"]
            if code in seen:
                continue
            if code_low.startswith(q) or name_low.startswith(q):
                seen.add(code)
                prefix.append(item)
            elif q in code_low or q in name_low:
                seen.add(code)
                substring.append(item)

        prefix.sort(key=_rank_key)
        substring.sort(key=_rank_key)
        return (exact + prefix + substring)[:limit]

    def _expanded_codes(self, code: str) -> List[str]:
        up = code.strip().upper()
        return CODE_ALIASES.get(up, [up])

    def find_trains_between(
        self,
        from_code: Optional[str],
        to_code: Optional[str],
        limit: int = 60,
    ) -> List[Dict[str, Any]]:
        """Find trains between station codes using inverted set intersection (< 2ms)."""
        self.ensure_loaded()
        from_codes = self._expanded_codes(from_code) if from_code else []
        to_codes = self._expanded_codes(to_code) if to_code else []

        if from_codes and to_codes:
            from_set: Set[int] = set()
            for c in from_codes:
                from_set |= self.station_to_train_indices.get(c, set())
            to_set: Set[int] = set()
            for c in to_codes:
                to_set |= self.station_to_train_indices.get(c, set())

            candidates = sorted(from_set & to_set)
            results: List[Dict[str, Any]] = []
            for idx in candidates:
                pos_map = self.train_stop_positions[idx]
                i_pos = min((pos_map[c] for c in from_codes if c in pos_map), default=-1)
                j_pos = min((pos_map[c] for c in to_codes if c in pos_map), default=-1)
                if i_pos != -1 and j_pos != -1 and i_pos < j_pos:
                    results.append(self.trains_list[idx])
                    if len(results) >= limit:
                        break
            return results

        if from_codes or to_codes:
            target = from_codes or to_codes
            hit_set: Set[int] = set()
            for c in target:
                hit_set |= self.station_to_train_indices.get(c, set())
            return [self.trains_list[i] for i in sorted(hit_set)[:limit]]

        return self.trains_list[:limit]

    def build_static_status(self, train_no: str) -> Optional[Dict[str, Any]]:
        """Build full route timeline from static schedules when live sources fail."""
        self.ensure_loaded()
        clean_no = train_no.strip().upper()
        lookup_no = self.resolve_canonical_train_no(clean_no)

        pop = self.popular_by_no.get(clean_no) or self.popular_by_no.get(lookup_no)
        meta = self.trains_by_no.get(clean_no) or self.trains_by_no.get(lookup_no)
        raw_stops = self.schedules.get(clean_no) or self.schedules.get(lookup_no) or []

        if not raw_stops and pop is not None:
            result = dict(pop)
            result["tn"] = clean_no
            result["dl"] = "Scheduled"
            result["cs"] = None
            result["lu"] = None
            result["status"] = "on_time"
            result["liveAvailable"] = False
            result["liveStatusReason"] = "provider_temporarily_unavailable"
            result["source"] = "static_schedule"
            result["stops"] = [
                {
                    "s": s.get("s", ""),
                    "n": s.get("n", ""),
                    "sa": s.get("sa"),
                    "sd": s.get("sd"),
                    "aa": None,
                    "ad": None,
                    "km": s.get("km"),
                    "pf": s.get("pf"),
                    "p": "upcoming",
                    "ns": bool(s.get("ns", False)),
                }
                for s in (pop.get("stops") or [])
                if isinstance(s, dict)
            ]
            return result

        if not raw_stops and meta is None:
            local_meta = self.local_trains_by_no.get(clean_no)
            if isinstance(local_meta, dict) and len(local_meta.get("stops") or []) >= 2:
                return self._build_local_static_status(clean_no, local_meta)
            return None

        pop_stops_by_code = {
            s["s"]: s for s in (pop.get("stops") or []) if isinstance(s, dict) and s.get("s")
        } if pop else {}

        stops: List[Dict[str, Any]] = []
        first_lat: Optional[float] = pop.get("lat") if pop else None
        first_lng: Optional[float] = pop.get("lng") if pop else None

        total_rows = len(raw_stops)
        for idx, row in enumerate(raw_stops):
            if not (isinstance(row, list) and len(row) >= 4):
                continue
            code = str(row[0])
            arr = row[1]
            dep = row[2]
            is_pass_through = (
                0 < idx < total_rows - 1
                and bool(arr)
                and bool(dep)
                and str(arr) == str(dep)
            )
            st_info = self.stations_by_code.get(code)
            if first_lat is None and st_info and st_info.get("lat") is not None:
                first_lat = st_info["lat"]
                first_lng = st_info["lng"]

            p_stop = pop_stops_by_code.get(code)
            if p_stop and "ns" in p_stop:
                is_pass_through = bool(p_stop["ns"])
            elif p_stop and p_stop.get("pf"):
                is_pass_through = False

            from services.station_resolver import resolve_station

            res = resolve_station(
                code=code,
                api_name=(p_stop.get("n") if p_stop else None)
                or (st_info["name"] if st_info else None),
                station_type=st_info.get("type") if st_info else None,
            )
            stop_obj: Dict[str, Any] = {
                "s": code,
                "n": res.display_name,
                "sa": (p_stop.get("sa") if p_stop else None) or arr,
                "sd": (p_stop.get("sd") if p_stop else None) or dep,
                "aa": None,
                "ad": None,
                "km": p_stop.get("km") if p_stop else None,
                "pf": None if is_pass_through else (p_stop.get("pf") if p_stop else None),
                "p": "upcoming",
                "ns": is_pass_through,
            }
            if res.station_type != "station":
                stop_obj["stType"] = res.station_type
            stops.append(stop_obj)

        res_static: Dict[str, Any] = {
            "tn": clean_no,
            "nm": (pop.get("nm") if pop else None) or (meta.get("nm") if meta else f"Train {clean_no}"),
            "dl": "Scheduled",
            "cs": None,
            "lu": None,
            "status": "on_time",
            "lat": first_lat,
            "lng": first_lng,
            "liveAvailable": False,
            "liveStatusReason": "provider_temporarily_unavailable",
            "source": "static_schedule",
            "stops": stops,
        }
        dy_val = (meta.get("dy") if meta else None) or (pop.get("dy") if pop else None)
        if dy_val:
            res_static["dy"] = dy_val
        return res_static

    def _build_local_static_status(
        self,
        train_no: str,
        local_meta: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Build full route timeline from `local_timetable.json` when live feeds fail."""
        from services.station_resolver import resolve_station

        raw_stops = [str(s) for s in (local_meta.get("stops") or []) if str(s).strip()]
        stop_times = local_meta.get("stop_times") or {}
        stop_arrivals = local_meta.get("stop_arrivals") or {}
        stop_platforms = local_meta.get("stop_platforms") or {}

        stops: List[Dict[str, Any]] = []
        first_lat: Optional[float] = None
        first_lng: Optional[float] = None
        total = len(raw_stops)

        for idx, st_name in enumerate(raw_stops):
            cfg = self.get_station_platform_config(st_name)
            code = str(cfg.get("code") or "").strip().upper()
            if not code:
                letters = re.sub(r"[^A-Za-z]", "", st_name).upper()
                code = letters[:4] or "STN"
            st_info = self.stations_by_code.get(code)
            if first_lat is None and st_info and st_info.get("lat") is not None:
                first_lat = st_info["lat"]
                first_lng = st_info["lng"]

            res = resolve_station(code=code, api_name=st_name)
            dep = stop_times.get(st_name)
            if dep is None and idx == 0:
                dep = local_meta.get("departure")
            arr = stop_arrivals.get(st_name)
            if arr is None and idx == total - 1:
                arr = local_meta.get("arrival")
            if idx > 0 and arr is None:
                arr = dep
            if idx < total - 1 and dep is None:
                dep = arr
            if idx == total - 1:
                dep = None

            pf_raw = stop_platforms.get(st_name)
            if pf_raw is None and idx == 0:
                pf_raw = local_meta.get("platform")
            pf = str(pf_raw).strip() if pf_raw and str(pf_raw).strip() not in ("", "-1", "0") else None

            stops.append({
                "s": code,
                "n": res.display_name,
                "sa": arr,
                "sd": dep,
                "aa": None,
                "ad": None,
                "km": None,
                "pf": pf,
                "p": "upcoming",
                "ns": False,
            })

        return {
            "tn": train_no,
            "nm": str(local_meta.get("train_name") or f"Train {train_no}"),
            "dl": "Scheduled",
            "cs": None,
            "lu": None,
            "status": "on_time",
            "lat": first_lat,
            "lng": first_lng,
            "liveAvailable": False,
            "liveStatusReason": "provider_temporarily_unavailable",
            "source": "static_local_schedule",
            "stops": stops,
        }

    def check_local_running_day(
        self,
        train_no: str,
        weekday_0_mon: int,
    ) -> Tuple[bool, Optional[str], Optional[str]]:
        """Check whether a suburban local train operates on `weekday_0_mon` (0=Mon..6=Sun)."""
        self.ensure_loaded()
        clean_no = train_no.strip().upper()
        local_meta = self.local_trains_by_no.get(clean_no)
        if not isinstance(local_meta, dict) or not (0 <= weekday_0_mon < 7):
            return True, None, None
        days = str(local_meta.get("days") or "1111111").strip()
        if len(days) != 7:
            return True, None, None
        if days[weekday_0_mon] == "0":
            day_names = (
                "Monday",
                "Tuesday",
                "Wednesday",
                "Thursday",
                "Friday",
                "Saturday",
                "Sunday",
            )
            day_name = day_names[weekday_0_mon]
            return (
                False,
                f"Not on {day_name}",
                f"Does not run on {day_name} • This train is cancelled today",
            )
        return True, None, None

    def build_local_not_running_status(
        self,
        train_no: str,
        journey_dt: datetime,
    ) -> Optional[Dict[str, Any]]:
        """Return scheduled local route clearly marked not running / cancelled on `journey_dt`."""
        self.ensure_loaded()
        clean_no = train_no.strip().upper()
        local_meta = self.local_trains_by_no.get(clean_no)
        if not isinstance(local_meta, dict) or len(local_meta.get("stops") or []) < 2:
            return None
        runs, not_on_label, status_msg = self.check_local_running_day(
            clean_no, journey_dt.weekday()
        )
        if runs:
            return None
        payload = self._build_local_static_status(clean_no, local_meta)
        payload["dl"] = not_on_label or "Not Running Today"
        payload["status"] = "cancelled"
        payload["liveAvailable"] = False
        payload["liveStatusReason"] = "not_running_on_date"
        payload["journeyDate"] = journey_dt.strftime("%Y-%m-%d")
        payload["statusMessage"] = status_msg or "Does not run on selected date"
        return payload

    def check_express_running_day(
        self,
        train_no: str,
        weekday_0_mon: int,
    ) -> Tuple[bool, Optional[str], Optional[str]]:
        """Check whether an Express/Passenger/MEMU train operates on `weekday_0_mon`."""
        self.ensure_loaded()
        if not (0 <= weekday_0_mon < 7):
            return True, None, None
        clean_no = train_no.strip().upper()
        lookup_no = self.resolve_canonical_train_no(clean_no)
        meta = self.trains_by_no.get(clean_no) or self.trains_by_no.get(lookup_no)
        if not isinstance(meta, dict):
            return True, None, None
        dy = str(meta.get("dy") or "").strip()
        if not dy or "daily" in dy.lower():
            return True, None, None
        tokens = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
        dy_up = dy.upper()
        active_indices = {i for i, tok in enumerate(tokens) if tok in dy_up}
        if not active_indices or weekday_0_mon in active_indices:
            return True, None, None
        day_names = (
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
            "Sunday",
        )
        day_name = day_names[weekday_0_mon]
        return (
            False,
            f"Not on {day_name}",
            f"Does not run on {day_name} • Runs on {dy}",
        )

    def check_running_day(
        self,
        train_no: str,
        weekday_0_mon: int,
    ) -> Tuple[bool, Optional[str], Optional[str]]:
        """Check whether any Local or Express/Special train operates on `weekday_0_mon`."""
        runs_local, lbl_local, msg_local = self.check_local_running_day(
            train_no, weekday_0_mon
        )
        if not runs_local:
            return False, lbl_local, msg_local
        return self.check_express_running_day(train_no, weekday_0_mon)

    def build_not_running_status(
        self,
        train_no: str,
        journey_dt: datetime,
    ) -> Optional[Dict[str, Any]]:
        """Return scheduled route clearly marked `not_running_on_date` for Local or Express."""
        local_nr = self.build_local_not_running_status(train_no, journey_dt)
        if isinstance(local_nr, dict):
            return local_nr
        runs_exp, not_on_label, status_msg = self.check_express_running_day(
            train_no, journey_dt.weekday()
        )
        if runs_exp:
            return None
        static_payload = self.build_static_status(train_no)
        if not isinstance(static_payload, dict):
            return None
        static_payload["dl"] = not_on_label or "Not Running Today"
        static_payload["status"] = "cancelled"
        static_payload["liveAvailable"] = False
        static_payload["liveStatusReason"] = "not_running_on_date"
        static_payload["journeyDate"] = journey_dt.strftime("%Y-%m-%d")
        static_payload["statusMessage"] = (
            status_msg or "Does not run on selected date"
        )
        return static_payload

    def apply_schedule_update(
        self,
        train_no: str,
        rows: List[Any],
        *,
        train_name: Optional[str] = None,
    ) -> None:
        """Apply updated schedule rows in RAM so live & static lookups immediately reflect it."""
        self.ensure_loaded()
        clean_no = train_no.strip().upper()
        lookup_no = self.resolve_canonical_train_no(clean_no)
        self.schedules[clean_no] = rows
        if lookup_no != clean_no and lookup_no in self.schedules:
            self.schedules[lookup_no] = rows
        if train_name and train_name.strip():
            meta = self.trains_by_no.get(clean_no) or self.trains_by_no.get(lookup_no)
            if meta is not None:
                meta["nm"] = train_name.strip()


store = MemoryStore()

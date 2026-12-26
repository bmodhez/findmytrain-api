"""Comprehensive Database & Live-Tracking Audit across ALL trains in Find My Train.

Audits:
1. ALL 5,218 trains in `express_index.json` + `express_schedules.json`
2. ALL 3,156 local trains in `local_timetable.json`
3. ALL 14 popular snapshots in `popular_trains.json`
4. ALL station codes (`station_codes.json`) & station platform configs (`station_platforms.json`)
5. Live upstream source probe diagnostics (`railradar`, `railyatri`, `confirmtkt_ssr`, `runningstatus_in`, `ntes_direct`)
"""

from __future__ import annotations

import asyncio
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BACKEND_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = BACKEND_ROOT / "data"
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from scrapers.sources import debug_all_sources, fetch_live_raced, resolve_journey_date  # noqa: E402
from services.store import RENUMBERED_ALIASES, store  # noqa: E402


def _hhmm_to_mins(raw: Any) -> Optional[int]:
    if not raw or not isinstance(raw, str):
        return None
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", raw)
    if not m:
        return None
    h, mn = int(m.group(1)), int(m.group(2))
    if not (0 <= h <= 23 and 0 <= mn <= 59):
        return None
    return h * 60 + mn


def audit_offline_datasets() -> Dict[str, Any]:
    idx = json.loads((DATA_DIR / "express_index.json").read_bytes())
    sch = json.loads((DATA_DIR / "express_schedules.json").read_bytes())
    loc = json.loads((DATA_DIR / "local_timetable.json").read_bytes())
    pop = json.loads((DATA_DIR / "popular_trains.json").read_bytes())
    stations = json.loads((DATA_DIR / "station_codes.json").read_bytes())
    sp = json.loads((DATA_DIR / "station_platforms.json").read_bytes())

    stations_by_code = {str(s["code"]).upper(): s for s in stations if s.get("code")}
    sp_by_name = sp.get("byName") or {}
    sp_by_code = sp.get("byCode") or {}

    # 1. Express index + schedules audit
    total_express = len(idx)
    total_sched_entries = len(sch)
    total_express_stops = 0
    express_halts = 0
    express_missing_platform_stops = 0  # express_schedules rows store [code, arr, dep, day] (NO pf slot)
    bad_train_numbers: List[Dict[str, Any]] = []
    missing_sched_for_index: List[str] = []
    orphan_sched_not_in_index: List[str] = []
    unknown_station_codes_in_sched: Dict[str, List[str]] = defaultdict(list)
    endpoint_mismatches: List[Dict[str, Any]] = []
    dp_ar_mismatches: List[Dict[str, Any]] = []
    too_few_stops: List[str] = []
    non_monotonic_days: List[Dict[str, Any]] = []
    special_0_trains: List[Dict[str, Any]] = []
    passenger_5_trains: List[Dict[str, Any]] = []
    legacy_flag_trains: List[str] = []
    duplicate_train_nos: List[str] = []
    name_conflicts: List[Dict[str, Any]] = []

    seen_tn = Counter()
    idx_by_tn: Dict[str, Dict[str, Any]] = {}
    for meta in idx:
        tn = str(meta.get("tn") or "").strip().upper()
        seen_tn[tn] += 1
        idx_by_tn[tn] = meta
        nm = str(meta.get("nm") or "").strip()

        if not re.fullmatch(r"\d{5}", tn):
            bad_train_numbers.append({"tn": tn, "nm": nm, "reason": "non_5_digit_train_no"})
        if meta.get("legacy"):
            legacy_flag_trains.append(tn)
        if tn.startswith("0"):
            special_0_trains.append({"tn": tn, "nm": nm, "fr": meta.get("fr"), "to": meta.get("to")})
        elif tn.startswith("5"):
            passenger_5_trains.append({"tn": tn, "nm": nm, "fr": meta.get("fr"), "to": meta.get("to")})

        if tn not in sch:
            missing_sched_for_index.append(tn)
            continue

        rows = sch[tn]
        if not isinstance(rows, list) or len(rows) < 2:
            too_few_stops.append(tn)
            continue

        total_express_stops += len(rows)
        first_code = str(rows[0][0]).upper()
        last_code = str(rows[-1][0]).upper()
        if meta.get("fr") and str(meta["fr"]).upper() != first_code:
            endpoint_mismatches.append({
                "tn": tn,
                "nm": nm,
                "field": "fr vs schedule[0]",
                "index_val": meta.get("fr"),
                "sched_val": first_code,
            })
        if meta.get("to") and str(meta["to"]).upper() != last_code:
            endpoint_mismatches.append({
                "tn": tn,
                "nm": nm,
                "field": "to vs schedule[-1]",
                "index_val": meta.get("to"),
                "sched_val": last_code,
            })

        idx_dp = _hhmm_to_mins(meta.get("dp"))
        sch_dp = _hhmm_to_mins(rows[0][2] or rows[0][1])
        idx_ar = _hhmm_to_mins(meta.get("ar"))
        sch_ar = _hhmm_to_mins(rows[-1][1] or rows[-1][2])
        if idx_dp is not None and sch_dp is not None and idx_dp != sch_dp:
            dp_ar_mismatches.append({
                "tn": tn, "nm": nm, "field": "dp",
                "index_val": meta.get("dp"), "sched_val": rows[0][2] or rows[0][1],
            })
        if idx_ar is not None and sch_ar is not None and idx_ar != sch_ar:
            dp_ar_mismatches.append({
                "tn": tn, "nm": nm, "field": "ar",
                "index_val": meta.get("ar"), "sched_val": rows[-1][1] or rows[-1][2],
            })

        prev_day = 1
        for pos, row in enumerate(rows):
            code = str(row[0]).strip().upper()
            arr, dep = row[1], row[2]
            day = row[3] if len(row) > 3 else 1
            is_edge = pos == 0 or pos == len(rows) - 1
            is_halt = is_edge or not arr or not dep or str(arr) != str(dep)
            if is_halt:
                express_halts += 1
                express_missing_platform_stops += 1
            if code not in stations_by_code:
                unknown_station_codes_in_sched[code].append(tn)
            if isinstance(day, int):
                if day < prev_day or day < 1 or day > 10:
                    non_monotonic_days.append({"tn": tn, "pos": pos, "code": code, "day": day, "prev_day": prev_day})
                prev_day = day

    duplicate_train_nos = [tn for tn, c in seen_tn.items() if c > 1]
    orphan_sched_not_in_index = [tn for tn in sch if tn not in idx_by_tn]

    # Check if 0xxxx / 5xxxx or legacy trains already have corresponding regular 1xxxx/2xxxx matches by same (fr, to, dp)
    route_time_map: Dict[Tuple[str, str, str], List[str]] = defaultdict(list)
    for meta in idx:
        tn = str(meta.get("tn") or "")
        key = (str(meta.get("fr") or ""), str(meta.get("to") or ""), str(meta.get("dp") or ""))
        route_time_map[key].append(tn)
    potential_alias_candidates: List[Dict[str, Any]] = []
    for key, tns in route_time_map.items():
        if len(tns) > 1:
            zeros = [t for t in tns if t.startswith("0")]
            regs = [t for t in tns if not t.startswith("0")]
            if zeros and regs:
                potential_alias_candidates.append({
                    "route": key,
                    "special_0": zeros,
                    "regular": regs,
                })

    # 2. Local timetable audit (3,156 trains)
    local_total = len(loc)
    local_stop_slots = 0
    local_missing_pf_slots = 0
    local_invalid_pf_slots: List[Dict[str, Any]] = []
    local_unmatched_station_cfg: Counter = Counter()
    local_cross_check_mismatches: List[Dict[str, Any]] = []
    local_missing_times: List[Dict[str, Any]] = []
    local_non_digit_tn: List[str] = []
    local_single_stop: List[str] = []
    local_duplicate_tns: Counter = Counter()

    store.ensure_loaded()
    for lt in loc:
        tn = str(lt.get("train_no") or "").strip().upper()
        local_duplicate_tns[tn] += 1
        if not re.fullmatch(r"\d{5}", tn):
            local_non_digit_tn.append(tn)
        stops = lt.get("stops") or []
        if len(stops) < 2:
            local_single_stop.append(tn)
        stop_platforms = lt.get("stop_platforms") or {}
        stop_times = lt.get("stop_times") or {}
        stop_arrivals = lt.get("stop_arrivals") or {}

        for idx_s, st_name in enumerate(stops):
            local_stop_slots += 1
            pf = stop_platforms.get(st_name)
            if pf is None and idx_s == 0:
                pf = lt.get("platform")
            if pf is None or str(pf).strip() in ("", "None", "null"):
                local_missing_pf_slots += 1
            else:
                pf_s = str(pf).strip().upper()
                if pf_s in ("-1", "0", "?", "NA", "N/A"):
                    local_invalid_pf_slots.append({"tn": tn, "station": st_name, "pf": pf_s})
                cfg = store.get_station_platform_config(str(st_name))
                if cfg["platforms"] and pf_s not in [str(x).upper() for x in cfg["platforms"]]:
                    local_cross_check_mismatches.append({
                        "tn": tn,
                        "train_name": lt.get("train_name"),
                        "station": st_name,
                        "found_pf": pf_s,
                        "valid_station_platforms": cfg["platforms"],
                    })
                elif not cfg["platforms"]:
                    local_unmatched_station_cfg[str(st_name)] += 1

            # Check departure/arrival presence
            dep = stop_times.get(st_name) or (lt.get("departure") if idx_s == 0 else None)
            arr = stop_arrivals.get(st_name) or (lt.get("arrival") if idx_s == len(stops) - 1 else None)
            if idx_s == 0 and not dep:
                local_missing_times.append({"tn": tn, "station": st_name, "field": "origin_departure"})
            if idx_s == len(stops) - 1 and not arr:
                local_missing_times.append({"tn": tn, "station": st_name, "field": "dest_arrival"})

    # 3. Popular trains audit
    pop_missing_pf = []
    for p in pop:
        tn = str(p.get("tn") or "")
        for s in p.get("stops") or []:
            if not s.get("ns") and not s.get("pf"):
                pop_missing_pf.append({"tn": tn, "nm": p.get("nm"), "station": s.get("n"), "code": s.get("s")})

    return {
        "express": {
            "total_trains": total_express,
            "total_schedules": total_sched_entries,
            "total_schedule_rows": total_express_stops,
            "scheduled_halts_missing_static_pf": express_missing_platform_stops,
            "bad_train_numbers": bad_train_numbers,
            "duplicate_train_nos": duplicate_train_nos,
            "legacy_flagged_count": len(legacy_flag_trains),
            "legacy_flagged": legacy_flag_trains,
            "special_0_count": len(special_0_trains),
            "special_0_sample": special_0_trains[:25],
            "passenger_5_count": len(passenger_5_trains),
            "passenger_5_sample": passenger_5_trains[:25],
            "missing_sched_for_index": missing_sched_for_index,
            "orphan_sched_not_in_index": orphan_sched_not_in_index,
            "too_few_stops": too_few_stops,
            "unknown_station_codes_count": len(unknown_station_codes_in_sched),
            "unknown_station_codes": {k: v[:5] for k, v in list(unknown_station_codes_in_sched.items())[:30]},
            "endpoint_mismatches_count": len(endpoint_mismatches),
            "endpoint_mismatches": endpoint_mismatches[:25],
            "dp_ar_mismatches_count": len(dp_ar_mismatches),
            "dp_ar_mismatches": dp_ar_mismatches[:25],
            "non_monotonic_days_count": len(non_monotonic_days),
            "non_monotonic_days": non_monotonic_days[:25],
            "potential_special_to_regular_same_route_time": potential_alias_candidates,
            "existing_renumbered_aliases": RENUMBERED_ALIASES,
        },
        "local": {
            "total_trains": local_total,
            "duplicate_train_nos": [tn for tn, c in local_duplicate_tns.items() if c > 1],
            "non_5_digit_tns": local_non_digit_tn,
            "single_stop_trains": local_single_stop,
            "total_stop_slots": local_stop_slots,
            "missing_pf_slots": local_missing_pf_slots,
            "present_pf_slots": local_stop_slots - local_missing_pf_slots,
            "invalid_pf_slots": local_invalid_pf_slots,
            "station_platform_range_mismatches_count": len(local_cross_check_mismatches),
            "station_platform_range_mismatches": local_cross_check_mismatches[:30],
            "unmatched_station_cfg": dict(local_unmatched_station_cfg),
            "missing_endpoint_times": local_missing_times[:30],
        },
        "popular": {
            "total_trains": len(pop),
            "missing_pf_entries": pop_missing_pf,
        },
    }


async def probe_representative_trains() -> List[Dict[str, Any]]:
    dt = resolve_journey_date("Today")
    candidates = [
        # Screenshot trains
        ("59460", "Veraval - Mumbai Central Passenger (Screenshot 1)"),
        ("09562", "OKHA - Bandra Terminus SF Special (Screenshot 2)"),
        # Express & Renumbered
        ("12951", "Mumbai Central - New Delhi Tejas Rajdhani"),
        ("19016", "Porbandar - Dadar Saurashtra Express (renumbered/19216)"),
        ("19218", "Veraval - Bandra Sau Janata alias (19018)"),
        # Representative 0xxxx Specials
        ("09051", "Special 0xxxx"),
        ("01101", "Mumbai LTT - Gwalior Weekly Special"),
        ("09007", "Special 0xxxx"),
        # Representative 5xxxx Passenger / MEMU
        ("59439", "Mumbai Central - Ahmedabad Passenger"),
        ("51401", "Passenger 5xxxx"),
        # Representative Mumbai Locals (Western/Central/Harbour)
        ("90513", "Churchgate - Virar Local (Screenshot Platform Card)"),
        ("90001", "Virar - Churchgate Fast Local"),
        ("61002", "Dombivli - Boisar MEMU/Local"),
    ]
    out: List[Dict[str, Any]] = []
    for tn, desc in candidates:
        try:
            probes = await debug_all_sources(tn, dt)
            raced = await fetch_live_raced(tn, dt)
            pf_count = 0
            stop_count = len((raced or {}).get("stops") or [])
            for s in (raced or {}).get("stops") or []:
                if s.get("pf"):
                    pf_count += 1
            out.append({
                "tn": tn,
                "desc": desc,
                "raced_live": bool((raced or {}).get("liveAvailable")),
                "raced_source": (raced or {}).get("source"),
                "raced_reason": (raced or {}).get("liveStatusReason"),
                "raced_delay": (raced or {}).get("dl"),
                "raced_stops": stop_count,
                "raced_pf_populated": pf_count,
                "probes": [
                    {
                        "source": p.get("source"),
                        "ok": p.get("ok"),
                        "status_code": p.get("status_code"),
                        "live_detected": p.get("live_detected"),
                        "error": p.get("error"),
                        "stops_count": p.get("stops_count"),
                    }
                    for p in probes
                ],
            })
        except Exception as exc:
            out.append({"tn": tn, "desc": desc, "error": str(exc)})
        await asyncio.sleep(0.4)
    return out


async def main() -> None:
    print("=== 1. OFFLINE DATABASE AUDIT ===")
    offline = audit_offline_datasets()
    print(json.dumps(offline, indent=2, ensure_ascii=False))
    print("\n=== 2. REPRESENTATIVE LIVE PROVIDER PROBES ===")
    probes = await probe_representative_trains()
    print(json.dumps(probes, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())

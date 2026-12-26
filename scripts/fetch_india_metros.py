"""Backfill missing OSM coordinates for all existing Indian Metro JSONs and
build connected graph datasets for all remaining operational Metro systems in India
using real OpenStreetMap Overpass API + bounded Nominatim lookups.

Usage:
    python backend/scripts/fetch_india_metros.py
"""

from __future__ import annotations

import asyncio
import json
import math
import re
import time
import urllib.parse
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

DATA_DIR = Path(__file__).resolve().parents[2] / "frontend" / "assets" / "data"
CACHE_DIR = Path(__file__).resolve().parent / ".osm_cache"

PHOTON_URL = "https://photon.komoot.io/api/"
NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) FindMyTrainOSM/1.0"

# City bounding boxes: (south, west, north, east)
CITY_BBOXES: Dict[str, Tuple[float, float, float, float]] = {
    "delhi": (28.20, 76.70, 28.95, 77.65),
    "mumbai": (18.85, 72.75, 19.35, 73.10),
    "bangalore": (12.75, 77.40, 13.20, 77.82),
    "kolkata": (22.35, 88.20, 22.75, 88.55),
    "chennai": (12.85, 80.05, 13.22, 80.35),
    "hyderabad": (17.25, 78.25, 17.58, 78.65),
    "pune": (18.42, 73.72, 18.68, 73.98),
    "nagpur": (21.02, 78.95, 21.22, 79.22),
    "navimumbai": (18.98, 73.00, 19.15, 73.14),
    "ahmedabad": (22.94, 72.46, 23.30, 72.72),
    "lucknow": (26.74, 80.84, 26.96, 81.06),
    "kanpur": (26.40, 80.20, 26.55, 80.42),
    "agra": (27.13, 77.96, 27.23, 78.08),
    "kochi": (9.88, 76.22, 10.16, 76.42),
    "jaipur": (26.84, 75.72, 26.96, 75.88),
    "indore": (22.65, 75.76, 22.82, 75.95),
    "bhopal": (23.17, 77.36, 23.30, 77.49),
    "patna": (25.54, 85.05, 25.65, 85.26),
}

LINE_COLORS: Dict[str, str] = {
    "Red": "#D32F2F",
    "Yellow": "#FBC02D",
    "Blue": "#1565C0",
    "Green": "#2E7D32",
    "Violet": "#7B1FA2",
    "Pink": "#E91E63",
    "Magenta": "#AD1457",
    "Orange": "#EF6C00",
    "Aqua": "#00838F",
    "Purple": "#6A1B9A",
    "Rapid": "#0277BD",
    "Grey": "#546E7A",
    "Line 1": "#1565C0",
    "Line 2": "#E91E63",
}

# Common official -> OSM naming aliases inside cities
ALIASES: Dict[str, List[str]] = {
    "chhatrapati shivaji terminal": ["csmt", "chhatrapati shivaji maharaj terminus", "cst"],
    "csmt": ["chhatrapati shivaji maharaj terminus", "cst metro"],
    "mgr central": ["puratchi thalaivar dr. m.g. ramachandran central", "chennai central", "central metro"],
    "puratchi thalaivar dr. m.g. ramachandran central": ["chennai central", "central"],
    "nadergul": ["nagole"],
    "mg road": ["mahatma gandhi road"],
    "mahatma gandhi road": ["mg road"],
    "hsr layout": ["h.s.r. layout"],
    "halasuru": ["ulsoor"],
    "sv road": ["swami vivekananda road"],
    "swami vivekananda road": ["sv road"],
    "trinity": ["trinity circle"],
    "krishna rajendra market": ["k.r. market", "kr market"],
    "sir m visvesvaraya": ["sir m. visvesvaraya", "central college"],
    "dr br ambedkar station vidhana soudha": ["vidhana soudha"],
    "dr br ambedkar station": ["vidhana soudha", "dr b r ambedkar station"],
    "dr. br ambedkar station (vidhana soudha)": ["vidhana soudha", "dr b r ambedkar station"],
    "kadbi square": ["kadvi square", "kadbi chowk", "kadvi chowk"],
    "zero mile freedom park": ["zero mile", "zero mile metro station nagpur"],
    "belapur terminal": ["belapur terminal navi mumbai", "cbd belapur", "belapur"],
    "pdeu": ["pdpu", "pandit deendayal energy university", "pandit deendayal petroleum university"],
    "nada prabhu kempegowda": ["majestic", "nadaprabhu kempegowda station", "kempegowda"],
    "nadaprabhu kempegowda": ["majestic"],
    "krantivira sangolli rayanna railway station": ["city railway station", "ksr bengaluru"],
    "bangalore city railway station": ["krantivira sangolli rayanna"],
    "kashmere gate": ["kashmiri gate"],
    "new delhi": ["new delhi metro station"],
    "rajiv chowk": ["connaught place"],
    "indraprastha": ["indraprasth"],
    "millennium city centre": ["huda city centre", "millenium city centre gurugram"],
    "huda city centre": ["millennium city centre", "millenium city centre gurugram"],
    "ramakrishna ashram marg": ["rk ashram marg"],
    "rk ashram marg": ["ramakrishna ashram marg"],
    "chhatrapati shivaji maharaj udyan": ["shivaji udyan"],
    "pcmc": ["pimpri chinchwad municipal corporation", "pimpri-chinchwad"],
    "civil court": ["district court pune", "civil court pune"],
    "district court": ["civil court"],
    "mandai": ["mahatma phule mandai"],
    "ccs airport": ["chaudhary charan singh international airport", "amausi airport"],
    "kd singh babu stadium": ["k d singh babu stadium", "k.d. singh babu stadium"],
    "iit kanpur": ["iit"],
    "motera stadium": ["narendra modi stadium", "motera"],
    "mahatma mandir": ["mahatma mandir sector 13c"],
    "patliputra bus terminal": ["new isbt", "isbt patna"],
    "new isbt": ["patliputra bus terminal", "isbt"],
    "thrippunithura": ["tripunithura terminal", "tripunithura"],
    "sn junction": ["s.n. junction"],
    "maharaja's college": ["maharajas college"],
    "esplanade": ["dharmatala"],
    "mahanayak uttam kumar": ["tollygunge"],
    "masterda surya sen": ["bansdroni"],
    "gitanjali": ["naktala"],
    "kavi nazrul": ["garia bazar"],
    "shahid khudiram": ["briji"],
    "kavi subhash": ["new garia"],
    "kavi sukanta": ["kalikapur"],
    "hemanta mukhopadhyay": ["ruby"],
    "satyajit ray": ["ajaynagar"],
    "sealdah": ["sealdah metro"],
    "howrah": ["howrah metro"],
    "howrah maidan": ["howrah maidan metro"],
    "dakshineswar": ["dakshineswar metro"],
    "barahnagar": ["baranagar"],
    "shyambazar": ["shyam bazar"],
    "sovabazar sutanuti": ["shobhabazar sutanuti"],
    "rabindra sadan": ["exide"],
    "netaji bhavan": ["bhawanipore"],
    "jatin das park": ["hazra"],
    "karimpur": ["karimnagar"],
    "alambagh bus stand": ["alambagh isbt"],
    "transport nagar": ["transport nagar metro"],
    "badi chaupar": ["badi chaupar metro"],
    "chhoti chaupar": ["choti chaupar"],
    "subhash nagar": ["subhash nagar underpass"],
    "rani kamalapati": ["habibganj", "rani kamalapati railway station"],
    "aiims": ["aiims bhopal"],
    "yeshwantpur industry": ["goraguntepalya"],
    "chhatarpur": ["chhatarpur", "chattarpur"],
    "bata chowk": ["bata chowk"],
    "malahi pakri": ["malahi pakri", "malahi pakdi"],
}

# New operational Metro networks by city & ordered stations per line
NEW_METRO_NETWORKS: Dict[str, Dict[str, Any]] = {
    "pune": {
        "prefix": "PN",
        "lines": [
            ("Purple", "#6A1B9A", [
                "PCMC", "Sant Tukaram Nagar", "Bhosari", "Kasarwadi", "Phugewadi",
                "Dapodi", "Bopodi", "Khadki", "Range Hill", "Shivaji Nagar",
                "Civil Court", "Kasba Peth", "Mandai", "Swargate",
            ]),
            ("Aqua", "#00838F", [
                "Vanaz", "Anand Nagar", "Ideal Colony", "Nal Stop",
                "Garware College", "Deccan Gymkhana", "Chhatrapati Sambhaji Udyan",
                "PMC", "Civil Court", "Mangalwar Peth", "Pune Railway Station",
                "Ruby Hall Clinic", "Bund Garden", "Yerawada", "Kalyani Nagar",
                "Ramwadi",
            ]),
        ],
    },
    "nagpur": {
        "prefix": "NG",
        "lines": [
            ("Orange", "#EF6C00", [
                "Automotive Square", "Nari Road", "Indora Square", "Kadbi Square",
                "Gaddi Godam Square", "Kasturchand Park", "Zero Mile Freedom Park",
                "Sitabuldi", "Congress Nagar", "Rahate Colony", "Ajni Square",
                "Chhatrapati Square", "Jaiprakash Nagar", "Ujjwal Nagar",
                "Airport", "Airport South", "New Airport", "Khapri",
            ]),
            ("Aqua", "#00838F", [
                "Prajapati Nagar", "Vaishno Devi Square", "Ambedkar Square",
                "Telephone Exchange", "Chitar Oli Square", "Agrasen Square",
                "Dosar Vaishya Square", "Nagpur Railway Station", "Cotton Market",
                "Sitabuldi", "Jhansi Rani Square", "Institution of Engineers",
                "Shankar Nagar Square", "Subhash Nagar", "Rachana Ring Road Junction",
                "Vasudev Nagar", "Bansi Nagar", "Lokmanya Nagar",
            ]),
        ],
    },
    "navimumbai": {
        "prefix": "NM",
        "lines": [
            ("Line 1", "#00838F", [
                "Belapur Terminal", "RBI Colony", "Belpada", "Utsav Chowk",
                "Kendriya Vihar", "Kharghar Village", "Central Park",
                "Pethpada", "Amandoot", "Pethali Taloja", "Pendhar",
            ]),
        ],
    },
    "ahmedabad": {
        "prefix": "AH",
        "lines": [
            ("Blue", "#1565C0", [
                "Thaltej Gam", "Thaltej", "Doordarshan Kendra", "Gurukul Road",
                "Gujarat University", "Commerce Six Road", "SP Stadium",
                "Old High Court", "Shahpur", "Gheekanta", "Kalupur Railway Station",
                "Kankaria East", "Apparel Park", "Amraiwadi", "Rabari Colony",
                "Vastral", "Nirant Cross Road", "Vastral Gam",
            ]),
            ("Red", "#D32F2F", [
                "APMC", "Jivraj", "Rajiv Nagar", "Shreyas", "Paldi",
                "Gandhigram", "Old High Court", "Usmanpura", "Vijay Nagar",
                "Vadaj", "Ranip", "Sabarmati Railway Station", "AEC",
                "Sabarmati", "Motera Stadium", "Koteshwar Road", "Vishwakarma College",
                "Tapovan Circle", "Narmada Canal", "Koba Circle", "Juna Koba",
                "Koba Gam", "GNLU", "PDEU", "Raysan", "Randesan",
                "Dholakuva Circle", "Infocity", "Sector-1", "Sector-10A",
                "Sachivalaya", "Akshardham", "Juna Sachivalaya", "Sector-16",
                "Sector-24", "Mahatma Mandir",
            ]),
        ],
    },
    "lucknow": {
        "prefix": "LK",
        "lines": [
            ("Red", "#D32F2F", [
                "CCS Airport", "Amausi", "Transport Nagar", "Krishna Nagar",
                "Singar Nagar", "Alambagh", "Alambagh Bus Stand", "Mawaiya",
                "Durgapuri", "Charbagh", "Hussainganj", "Sachivalaya",
                "Hazratganj", "KD Singh Babu Stadium", "Vishwavidyalaya",
                "IT College", "Badshah Nagar", "Lekhraj Market",
                "Bhootnath Market", "Indira Nagar", "Munshipulia",
            ]),
        ],
    },
    "kanpur": {
        "prefix": "KP",
        "lines": [
            ("Orange", "#EF6C00", [
                "IIT Kanpur", "Kalyanpur", "SPM Hospital", "Vishwavidyalaya",
                "Gurudev Chauraha", "Geeta Nagar", "Rawatpur", "LLR Hospital",
                "Motijheel", "Chunniganj", "Naveen Market", "Bada Chauraha",
                "Nayaganj", "Kanpur Central",
            ]),
        ],
    },
    "agra": {
        "prefix": "AG",
        "lines": [
            ("Yellow", "#FBC02D", [
                "Taj East Gate", "Basai", "Fatehabad Road",
                "Taj Mahal", "Agra Fort", "Mankameshwar Mandir",
            ]),
        ],
    },
    "kochi": {
        "prefix": "KC",
        "lines": [
            ("Blue", "#0288D1", [
                "Aluva", "Pulinchodu", "Companypady", "Ambattukavu",
                "Muttom", "Kalamassery", "Cochin University", "Pathadipalam",
                "Edapally", "Changampuzha Park", "Palarivattom", "JLN Stadium",
                "Kaloor", "Town Hall", "MG Road", "Maharaja's College",
                "Ernakulam South", "Kadavanthra", "Elamkulam", "Vyttila",
                "Thaikoodam", "Petta", "Vadakkekotta", "SN Junction",
                "Thrippunithura Terminal",
            ]),
        ],
    },
    "jaipur": {
        "prefix": "JP",
        "lines": [
            ("Pink", "#E91E63", [
                "Mansarovar", "New Aatish Market", "Vivek Vihar", "Shyam Nagar",
                "Ram Nagar", "Civil Lines", "Railway Station", "Sindhi Camp",
                "Chandpole", "Chhoti Chaupar", "Badi Chaupar",
            ]),
        ],
    },
    "indore": {
        "prefix": "IN",
        "lines": [
            ("Yellow", "#FBC02D", [
                "Gandhi Nagar", "Super Corridor 6", "Super Corridor 5",
                "Super Corridor 4", "Super Corridor 3",
            ]),
        ],
    },
    "bhopal": {
        "prefix": "BH",
        "lines": [
            ("Orange", "#EF6C00", [
                "Subhash Nagar", "Kendriya Vidyalaya", "DB Mall",
                "MP Nagar", "Rani Kamalapati", "DRM Office", "Alkapuri", "AIIMS",
            ]),
        ],
    },
    "patna": {
        "prefix": "PT",
        "lines": [
            ("Blue", "#1565C0", [
                "New ISBT", "Zero Mile", "Bhootnath", "Khemnichak", "Malahi Pakri",
            ]),
        ],
    },
}


def norm_name(raw: str) -> str:
    txt = raw.lower().strip()
    txt = txt.replace("&", " and ").replace(".", " ").replace("-", " ")
    txt = re.sub(r"\([^)]*\)", " ", txt)
    for suf in (" metro station", " monorail station", " metro", " railway station", " station", " terminal", " square"):
        if txt.endswith(suf) and len(txt) > len(suf) + 2:
            txt = txt[: -len(suf)]
    txt = re.sub(r"[^a-z0-9\s]", " ", txt)
    return re.sub(r"\s+", " ", txt).strip()


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def _in_bbox(lat: float, lng: float, city: str) -> bool:
    s, w, n, e = CITY_BBOXES[city]
    return (s <= lat <= n) and (w <= lng <= e)


def _load_city_geo_cache(city: str) -> Dict[str, Any]:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    p = CACHE_DIR / f"geo_{city}.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return {}


def _save_city_geo_cache(city: str, cache: Dict[str, Any]) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    p = CACHE_DIR / f"geo_{city}.json"
    p.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")


async def _photon_query(
    client: httpx.AsyncClient,
    q: str,
    city: str,
) -> Optional[Tuple[float, float]]:
    s, w, n, e = CITY_BBOXES[city]
    try:
        resp = await client.get(
            PHOTON_URL,
            params={
                "q": q,
                "bbox": f"{w},{s},{e},{n}",
                "limit": 8,
            },
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            timeout=5.0,
        )
        if resp.status_code != 200:
            return None
        feats = resp.json().get("features") or []
        best_rank = -1
        best_coords: Optional[Tuple[float, float]] = None
        for f in feats:
            coords = (f.get("geometry") or {}).get("coordinates") or []
            if len(coords) < 2:
                continue
            lng, lat = float(coords[0]), float(coords[1])
            if not _in_bbox(lat, lng, city):
                continue
            props = f.get("properties") or {}
            osm_key = (props.get("osm_key") or "").lower()
            osm_val = (props.get("osm_value") or "").lower()
            rank = 0
            if osm_key == "railway" and osm_val in ("station", "halt", "subway_entrance"):
                rank = 4
            elif osm_key == "public_transport":
                rank = 3
            elif osm_key == "railway":
                rank = 2
            elif osm_key in ("highway", "place", "amenity", "landuse"):
                rank = 1
            if rank > best_rank:
                best_rank = rank
                best_coords = (round(lat, 5), round(lng, 5))
        return best_coords
    except Exception:
        return None


async def _nominatim_query(
    client: httpx.AsyncClient,
    q: str,
    city: str,
) -> Optional[Tuple[float, float]]:
    s, w, n, e = CITY_BBOXES[city]
    try:
        await asyncio.sleep(1.05)
        resp = await client.get(
            NOMINATIM_URL,
            params={
                "q": q,
                "format": "jsonv2",
                "limit": 4,
                "viewbox": f"{w},{n},{e},{s}",
                "bounded": 1,
            },
            headers={"User-Agent": "FindMyTrainOSM/1.0 (https://findmytr.vercel.app)"},
            timeout=15.0,
        )
        if resp.status_code != 200:
            return None
        hits = resp.json()
        for h in hits:
            lat = float(h["lat"])
            lng = float(h["lon"])
            if _in_bbox(lat, lng, city):
                return (round(lat, 5), round(lng, 5))
    except Exception:
        pass
    return None


async def load_wikidata_india_metros(client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_path = CACHE_DIR / "wikidata_india.json"
    if cache_path.exists():
        return json.loads(cache_path.read_text(encoding="utf-8"))

    sparql = """
    SELECT ?stLabel ?stAltLabel ?coord WHERE {
      ?st wdt:P31/wdt:P279* wd:Q928830;
          wdt:P17 wd:Q668;
          wdt:P625 ?coord.
      SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
    }
    """
    resp = await client.get(
        WIKIDATA_SPARQL_URL,
        params={"query": sparql, "format": "json"},
        headers={"User-Agent": "FindMyTrainDataBot/1.0 (https://findmytr.vercel.app)"},
        timeout=30.0,
    )
    items: List[Dict[str, Any]] = []
    if resp.status_code == 200:
        for b in resp.json().get("results", {}).get("bindings", []):
            raw_coord = (b.get("coord") or {}).get("value") or ""
            m = re.match(r"Point\(\s*([\-0-9.]+)\s+([\-0-9.]+)\s*\)", raw_coord)
            if not m:
                continue
            lng, lat = round(float(m.group(1)), 5), round(float(m.group(2)), 5)
            label = (b.get("stLabel") or {}).get("value") or ""
            alts_raw = (b.get("stAltLabel") or {}).get("value") or ""
            names = [label] + [a.strip() for a in alts_raw.split(",") if a.strip()]
            items.append({"lat": lat, "lng": lng, "names": names})
        if items:
            cache_path.write_text(json.dumps(items, ensure_ascii=False), encoding="utf-8")
    print(f"Loaded {len(items)} Indian metro coordinates from Wikidata.", flush=True)
    return items


def _match_wikidata(
    station_name: str,
    city: str,
    wd_items: List[Dict[str, Any]],
) -> Optional[Tuple[float, float]]:
    target = norm_name(station_name)
    candidates = [target] + [norm_name(a) for a in ALIASES.get(target, [])]
    raw_lower = station_name.lower().strip()
    if raw_lower in ALIASES:
        candidates.extend(norm_name(a) for a in ALIASES[raw_lower])
    candidates = [c for c in candidates if c]

    in_city = [it for it in wd_items if _in_bbox(it["lat"], it["lng"], city)]
    for it in in_city:
        it_norms = {norm_name(n) for n in it["names"] if n}
        if any(c in it_norms for c in candidates):
            return (it["lat"], it["lng"])

    best_score = 0.0
    best_it: Optional[Dict[str, Any]] = None
    for it in in_city:
        for raw_n in it["names"]:
            nn = norm_name(raw_n)
            if not nn:
                continue
            for c in candidates:
                sc = SequenceMatcher(None, c, nn).ratio()
                if sc > best_score:
                    best_score = sc
                    best_it = it
    if best_it is not None and best_score >= 0.84:
        return (best_it["lat"], best_it["lng"])
    return None


async def _wikipedia_query(
    client: httpx.AsyncClient,
    station_name: str,
    city: str,
    candidates: List[str],
) -> Optional[Tuple[float, float]]:
    for cand in candidates[:3]:
        for suffix in (" metro station", ""):
            title = f"{cand}{suffix}".replace(" ", "_")
            try:
                wr = await client.get(
                    "https://en.wikipedia.org/w/api.php",
                    params={
                        "action": "query",
                        "prop": "coordinates",
                        "titles": title,
                        "redirects": 1,
                        "format": "json",
                    },
                    headers={"User-Agent": "FindMyTrainDataBot/1.0 (https://findmytr.vercel.app)"},
                    timeout=8.0,
                )
                if wr.status_code == 200:
                    pages = wr.json().get("query", {}).get("pages", {})
                    for page in pages.values():
                        coords = page.get("coordinates") or []
                        if coords:
                            lat = round(float(coords[0]["lat"]), 5)
                            lng = round(float(coords[0]["lon"]), 5)
                            if _in_bbox(lat, lng, city):
                                return (lat, lng)
            except Exception:
                pass
    return None


async def resolve_station_coords(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    station_name: str,
    city: str,
    cache: Dict[str, Any],
    wd_items: List[Dict[str, Any]],
) -> Optional[Tuple[float, float]]:
    target = norm_name(station_name)
    if station_name in cache and cache[station_name] is not None:
        val = cache[station_name]
        return (val[0], val[1])

    wd_hit = _match_wikidata(station_name, city, wd_items)
    if wd_hit is not None:
        cache[station_name] = [wd_hit[0], wd_hit[1]]
        return wd_hit

    candidates = [station_name]
    candidates.extend(ALIASES.get(target, []))
    candidates.extend(ALIASES.get(station_name.lower().strip(), []))

    async with sem:
        wiki_hit = await _wikipedia_query(client, station_name, city, candidates)
        if wiki_hit is not None:
            cache[station_name] = [wiki_hit[0], wiki_hit[1]]
            return wiki_hit

        city_label = "navi mumbai" if city == "navimumbai" else city
        for cand in candidates[:4]:
            for q in (f"{cand} {city_label}", f"{cand} metro {city_label}"):
                res = await _nominatim_query(client, q, city)
                if res is not None:
                    cache[station_name] = [res[0], res[1]]
                    return res

        for cand in candidates[:2]:
            res = await _photon_query(client, f"{cand} metro station", city)
            if res is not None:
                cache[station_name] = [res[0], res[1]]
                return res
    return None


async def build_new_city_graph_async(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    city: str,
    spec: Dict[str, Any],
    wd_items: List[Dict[str, Any]],
) -> Dict[str, Any]:
    prefix = spec["prefix"]
    cache = _load_city_geo_cache(city)
    name_to_code: Dict[str, str] = {}
    name_to_lines: Dict[str, List[str]] = {}
    unique_order: List[Tuple[str, str]] = []
    for line_name, _color, station_names in spec["lines"]:
        for sname in station_names:
            name_to_lines.setdefault(sname, [])
            if line_name not in name_to_lines[sname]:
                name_to_lines[sname].append(line_name)
            if sname not in name_to_code:
                code = f"{prefix}_{len(name_to_code) + 1:03d}"
                name_to_code[sname] = code
                unique_order.append((sname, line_name))

    coords_list = await asyncio.gather(
        *[
            resolve_station_coords(client, sem, sname, city, cache, wd_items)
            for sname, _ in unique_order
        ]
    )
    _save_city_geo_cache(city, cache)

    stations: List[Dict[str, Any]] = []
    unresolved: List[str] = []
    for (sname, line_name), coords in zip(unique_order, coords_list):
        if coords is None:
            unresolved.append(sname)
            lat, lng = None, None
        else:
            lat, lng = coords
        stations.append({
            "code": name_to_code[sname],
            "name": sname,
            "city": city,
            "line": line_name,
            "lat": lat,
            "lng": lng,
            "is_interchange": len(name_to_lines[sname]) > 1,
        })

    st_by_code = {s["code"]: s for s in stations}
    edges: List[Dict[str, Any]] = []
    seen_edges = set()
    for line_name, color, station_names in spec["lines"]:
        for a, b in zip(station_names, station_names[1:]):
            ca, cb = name_to_code[a], name_to_code[b]
            ek = (ca, cb, line_name)
            if ek in seen_edges:
                continue
            seen_edges.add(ek)
            sa, sb = st_by_code[ca], st_by_code[cb]
            weight = 2.5
            if sa["lat"] is not None and sb["lat"] is not None:
                km = haversine_km(sa["lat"], sa["lng"], sb["lat"], sb["lng"])
                weight = round(max(1.5, min(6.0, km * 2.1 + 0.5)), 1)
            edges.append({
                "from_code": ca,
                "to_code": cb,
                "city": city,
                "line": line_name,
                "weight": weight,
                "color": color,
            })

    if unresolved:
        print(f"  [WARN] {city} unresolved: {unresolved}", flush=True)
    return {"city": city, "stations": stations, "edges": edges}


async def backfill_existing_city_async(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    path: Path,
    wd_items: List[Dict[str, Any]],
) -> Dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    city = data["city"]
    cache = _load_city_geo_cache(city)
    need = [st for st in data["stations"] if st.get("lat") is None or st.get("lng") is None]
    if need:
        resolved = await asyncio.gather(
            *[
                resolve_station_coords(client, sem, st["name"], city, cache, wd_items)
                for st in need
            ]
        )
        _save_city_geo_cache(city, cache)
        filled = 0
        still_missing: List[str] = []
        for st, coords in zip(need, resolved):
            if coords is not None:
                st["lat"], st["lng"] = coords
                filled += 1
            else:
                still_missing.append(st["name"])
        print(
            f"  [backfill] {city}: filled={filled}/{len(need)}, remaining={len(still_missing)} {still_missing[:8]}",
            flush=True,
        )
    else:
        print(f"  [backfill] {city}: already 100% populated ({len(data['stations'])} stations)", flush=True)
    return data


def verify_graph(data: Dict[str, Any]) -> Dict[str, Any]:
    stations = data["stations"]
    edges = data["edges"]
    codes = {s["code"] for s in stations}
    missing_coords = [s["name"] for s in stations if s.get("lat") is None or s.get("lng") is None]
    missing_edge_nodes = [
        (e["from_code"], e["to_code"])
        for e in edges
        if e["from_code"] not in codes or e["to_code"] not in codes
    ]
    adj: Dict[str, List[str]] = {c: [] for c in codes}
    for e in edges:
        if e["from_code"] in adj and e["to_code"] in adj:
            adj[e["from_code"]].append(e["to_code"])
            adj[e["to_code"]].append(e["from_code"])

    visited = set()
    components = 0
    for c in codes:
        if c in visited:
            continue
        components += 1
        stack = [c]
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            stack.extend(adj[cur])

    return {
        "city": data["city"],
        "stations": len(stations),
        "edges": len(edges),
        "missing_coords": len(missing_coords),
        "missing_coord_names": missing_coords,
        "missing_edge_nodes": len(missing_edge_nodes),
        "components": components,
    }


async def async_main() -> None:
    sem = asyncio.Semaphore(5)
    async with httpx.AsyncClient(http2=True) as client:
        wd_items = await load_wikidata_india_metros(client)
        reports = []
        # 1. Backfill existing 6 metro JSONs
        for city in ("delhi", "mumbai", "bangalore", "kolkata", "chennai", "hyderabad"):
            path = DATA_DIR / f"metro_{city}.json"
            print(f"Processing existing city: {city}", flush=True)
            updated = await backfill_existing_city_async(client, sem, path, wd_items)
            path.write_text(
                json.dumps(updated, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
            reports.append(verify_graph(updated))

        # 2. Build all 12 new operational Metro cities
        for city, spec in NEW_METRO_NETWORKS.items():
            path = DATA_DIR / f"metro_{city}.json"
            print(f"Building city graph: {city}", flush=True)
            graph = await build_new_city_graph_async(client, sem, city, spec, wd_items)
            path.write_text(
                json.dumps(graph, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
            reports.append(verify_graph(graph))

        print("\n=== METRO DATASET AUDIT SUMMARY ===", flush=True)
        for r in reports:
            print(
                f"{r['city']:12s} | stations={r['stations']:3d} | edges={r['edges']:3d} "
                f"| missing_coords={r['missing_coords']} | broken_edges={r['missing_edge_nodes']} "
                f"| components={r['components']}",
                flush=True,
            )
            if r["missing_coord_names"]:
                print(f"   MISSING: {r['missing_coord_names']}", flush=True)


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()

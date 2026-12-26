"""Centralized verified railway station & operational point resolver."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class ResolvedStation:
    code: str
    name: str
    station_type: str  # 'station' | 'cabin' | 'yard' | 'signal' | 'operational'
    display_name: str


# Verified canonical station & operational point overrides (12952 corridor,
# XX-/YY- cabins & yards, renamed IR junctions, Mumbai suburban terminals).
VERIFIED_STATION_MASTER: Dict[str, Tuple[str, str]] = {
    # 12952 / Western-Central corridor
    "SWM": ("Sawai Madhopur", "station"),
    "BTE": ("Bharatpur Junction", "station"),
    "BXN": ("Bayana Junction", "station"),
    "SWAR": ("Sewar", "station"),
    "JCU": ("Jaicholi", "station"),
    "PNGR": ("Pingora", "station"),
    "KEV": ("Kela Devi", "station"),
    "SABD": ("Salabad", "station"),
    # Verified XX- & YY- operational cabins and yards
    "XX-BTEC": ("Bharatpur Chord Cabin", "cabin"),
    "XX-ANK": ("Ankai Bypass Cabin", "cabin"),
    "XX-BDXO": ("Badnera Outer Cabin", "cabin"),
    "XX-BECE": ("Berach E Cabin", "cabin"),
    "XX-BSBC": ("Varanasi Outer Cabin", "cabin"),
    "XX-BSPY": ("Bilaspur Goods Yard", "yard"),
    "XX-CLDO": ("Chandlodiya Outer Cabin", "cabin"),
    "XX-CPHO": ("Champa Outer Cabin", "cabin"),
    "XX-GTLB": ("Guntakal Bypass Cabin", "cabin"),
    "XX-HPTB": ("Hosapete Bypass Cabin", "cabin"),
    "XX-JSGB": ("Jharsuguda Bypass Cabin", "cabin"),
    "XX-KJMB": ("Krishnarajapuram Bypass Cabin", "cabin"),
    "XX-MEJB": ("Vanchi Maniyachchi Bypass Cabin", "cabin"),
    "XX-SUNB": ("Surendranagar Bypass Cabin", "cabin"),
    "XX-TNAB": ("Thane B Cabin", "cabin"),
    "XX-TNGC": ("Toranagallu Chord Cabin", "cabin"),
    "YY-BINP": ("Bina Bypass Cabin", "cabin"),
    "YY-BJUC": ("Barauni Chord Cabin", "cabin"),
    "YY-BPLC": ("Bhopal Chord Cabin", "cabin"),
    "YY-DKJC": ("Dornakal Chord Cabin", "cabin"),
    "YY-IDHW": ("Idgah Agra West Cabin", "cabin"),
    "YY-MLYB": ("Moula Ali Bypass Cabin", "cabin"),
    "YY-MMRX": ("Manmad Goods Yard", "yard"),
    "YY-WADB": ("Wadi B Cabin", "cabin"),
    # Additional verified operational points & audit fixes
    "P": ("Mana P.H.", "station"),
    "TGR2": ("Block and Catch Siding Cabin No. 2", "cabin"),
    "TGR3": ("Block and Catch Siding Cabin No. 3", "cabin"),
    "MMDL": ("Mohini Mandal Halt", "station"),
    "SOPR": ("Sonma Pranpur Halt", "station"),
    "YAKUT PUR(YKA": ("Yakutpur Halt", "station"),
    "EOCM": ("Udl East Outer Cabin", "cabin"),
    "DCAB": ("Bhilai D Cabin", "cabin"),
    "GCAB": ("Bhilai G Cabin", "cabin"),
    "RLJC": ("Ranital Link Junction Cabin", "cabin"),
    "BJUP": ("Barauni Bypass", "cabin"),
    "LCAB": ("Andal Link Cabin", "cabin"),
    "PCAB": ("Bondamunda P Cabin", "cabin"),
    "KGPW": ("Kharagpur Workshop", "yard"),
    "BSLX": ("Bhusaval Junction Yard", "yard"),
    "BSGS": ("Bhusaval Goods Yard", "yard"),
    "BVAC": ("Bhimavaram A Cabin", "cabin"),
    "BVBC": ("Bhimavaram B Cabin", "cabin"),
    "BWND": ("Barddhaman Down Yard", "yard"),
    "IGPX": ("Igatpuri Yard", "yard"),
    "NFKN": ("New Farakka North Cabin", "cabin"),
    "NFKS": ("New Farakka South Cabin", "cabin"),
    "OKAC": ("Okhla Bypass B Cabin", "cabin"),
    "RPMY": ("Rampurhat Marshalling Yard", "yard"),
    "NWBV": ("Vijayawada New West Cabin", "cabin"),
    # Mumbai suburban & mainline renamed stations
    "CCG": ("Churchgate", "station"),
    "MEL": ("Marine Lines", "station"),
    "CYR": ("Charni Road", "station"),
    "GTR": ("Grant Road", "station"),
    "MMCT": ("Mumbai Central", "station"),
    "BCL": ("Mumbai Central", "station"),
    "MX": ("Mahalaxmi", "station"),
    "PL": ("Lower Parel", "station"),
    "PBHD": ("Prabhadevi", "station"),
    "DDR": ("Dadar Western", "station"),
    "DR": ("Dadar Central", "station"),
    "MRU": ("Matunga Road", "station"),
    "MM": ("Mahim Jn", "station"),
    "BA": ("Bandra", "station"),
    "BDTS": ("Bandra Terminus", "station"),
    "KHAR": ("Khar Road", "station"),
    "STC": ("Santacruz", "station"),
    "VLP": ("Vile Parle", "station"),
    "ADH": ("Andheri", "station"),
    "JOS": ("Jogeshwari", "station"),
    "RMAR": ("Ram Mandir", "station"),
    "GMN": ("Goregaon", "station"),
    "MDD": ("Malad", "station"),
    "KILE": ("Kandivli", "station"),
    "BVI": ("Borivali", "station"),
    "DIC": ("Dahisar", "station"),
    "MIRA": ("Mira Road", "station"),
    "BYR": ("Bhayandar", "station"),
    "NIG": ("Naigaon", "station"),
    "BSR": ("Vasai Road", "station"),
    "NSP": ("Nallasopara", "station"),
    "VR": ("Virar", "station"),
    "CSMT": ("Mumbai CSMT", "station"),
    "LTT": ("Lokmanya Tilak Term", "station"),
    "TNA": ("Thane", "station"),
    "KYN": ("Kalyan Jn", "station"),
    "RKMP": ("Rani Kamalapati", "station"),
    "DOZ": ("Daurai", "station"),
    "AYC": ("Ayodhya Cantt", "station"),
    "PYGS": ("Prayagraj Sangam", "station"),
    "BNRS": ("Banaras", "station"),
    "VGLJ": ("V Lakshmibai Jhansi", "station"),
    "DDU": ("Pt. Deen Dayal Upadhyaya Jn", "station"),
    "PRYJ": ("Prayagraj Jn", "station"),
}

_VALIDATED_ALIASES: Dict[str, Tuple[str, str]] = {
    "CSTM": ("Mumbai CSMT", "station"),
    "CST": ("Mumbai CSMT", "station"),
    "BCT": ("Mumbai Central", "station"),
    "EPR": ("Prabhadevi", "station"),
    "HBJ": ("Rani Kamalapati", "station"),
    "VGLB": ("V Lakshmibai Jhansi", "station"),
    "JHS": ("V Lakshmibai Jhansi", "station"),
    "ALD": ("Prayagraj Jn", "station"),
    "MGS": ("Pt. Deen Dayal Upadhyaya Jn", "station"),
    "BSBS": ("Banaras", "station"),
    "MUV": ("Banaras", "station"),
    "AY": ("Ayodhya Cantt", "station"),
    "FD": ("Ayodhya Cantt", "station"),
    "PRG": ("Prayagraj Sangam", "station"),
}


def infer_station_type(code: str, name: str = "", explicit_type: Optional[str] = None) -> str:
    if explicit_type and explicit_type in ("station", "cabin", "yard", "signal", "operational"):
        return explicit_type
    code_up = (code or "").strip().upper()
    name_up = (name or "").strip().upper()
    if (
        code_up.startswith(("XX-", "YY-"))
        or "CABIN" in name_up
        or "BLOCK HUT" in name_up
        or "CHORD" in name_up
        or "OUTER" in name_up
    ):
        return "cabin"
    if "YARD" in name_up or "WORKSHOP" in name_up or "SIDING" in name_up:
        return "yard"
    if "SIGNAL" in name_up:
        return "signal"
    return "station"


def _normalize_display_text(raw: str, code_up: str) -> str:
    cleaned = raw.replace("~", "").strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    low = cleaned.lower()
    if low in ("mumbai dadar west", "dadar west"):
        return "Dadar Western"
    if low == "mumbai dadar central":
        return "Dadar Central"
    if low in ("mumbai church gate", "mumbai churchgate", "church gate"):
        return "Churchgate"
    if low in ("mumbai cst", "mumbai cstm", "mumbai csmt"):
        return "Mumbai CSMT"
    if low == "bombay masjid":
        return "Masjid"
    if code_up == "BCL" and low in ("bcl", "mumbai central (local)", "mumbai central local"):
        return "Mumbai Central"

    cleaned = re.sub(
        r"^mumbai\s+(?!(?:central(?:\b|$)|csmt(?:\b|$)|cst(?:\b|$)|cstm(?:\b|$)|bandra\s+terminus(?:\b|$)|ltt(?:\b|$)))",
        "",
        cleaned,
        flags=re.I,
    )
    cleaned = re.sub(r"^bombay\s+(?!(?:central(?:\b|$)))", "", cleaned, flags=re.I)
    if cleaned.isupper():
        cleaned = cleaned.title()
    return cleaned


def _is_raw_or_malformed_name(raw: Optional[str], code_up: str) -> bool:
    cleaned = (raw or "").replace("~", "").strip()
    if not cleaned:
        return True
    if not re.search(r"[A-Za-z0-9]{2,}", cleaned):
        return True
    up = cleaned.upper()
    if code_up and up == code_up:
        return True
    if up.startswith(("XX-", "YY-")) and " " not in cleaned:
        return True
    return False


def resolve_station(
    code: Optional[str],
    api_name: Optional[str] = None,
    station_type: Optional[str] = None,
) -> ResolvedStation:
    """Resolve station metadata using priority:
    1. Verified station master DB
    2. Official railway API station name
    3. Validated alias mapping
    4. Honest fallback (never inventing town names or blindly stripping XX-)
    """
    code_up = (code or "").strip().upper()

    # 1. Verified station master overrides (12952, XX-/YY- cabins, audited fixes)
    if code_up in VERIFIED_STATION_MASTER:
        v_name, v_type = VERIFIED_STATION_MASTER[code_up]
        return ResolvedStation(
            code=code_up,
            name=v_name,
            station_type=v_type,
            display_name=v_name,
        )

    # 2. Official railway API station name (when genuine & non-raw-code)
    if api_name and not _is_raw_or_malformed_name(api_name, code_up):
        norm = _normalize_display_text(str(api_name), code_up)
        inferred = infer_station_type(code_up, norm, station_type)
        return ResolvedStation(
            code=code_up,
            name=norm,
            station_type=inferred,
            display_name=norm,
        )

    # 3. Verified station master JSON database fallback
    from services.store import store

    st_info = store.stations_by_code.get(code_up) if store.loaded and code_up else None
    if st_info and st_info.get("name"):
        db_name_raw = str(st_info["name"]).strip()
        if not _is_raw_or_malformed_name(db_name_raw, code_up):
            norm = _normalize_display_text(db_name_raw, code_up)
            inferred = infer_station_type(code_up, norm, st_info.get("type") or station_type)
            return ResolvedStation(
                code=code_up,
                name=norm,
                station_type=inferred,
                display_name=norm,
            )

    # 3. Validated alias mapping
    if code_up in _VALIDATED_ALIASES:
        a_name, a_type = _VALIDATED_ALIASES[code_up]
        return ResolvedStation(
            code=code_up,
            name=a_name,
            station_type=a_type,
            display_name=a_name,
        )

    # 4. Honest fallback without inventing a town name or blindly stripping XX-
    if code_up.startswith(("XX-", "YY-")):
        fallback = f"Operational Point ({code_up})"
        return ResolvedStation(
            code=code_up,
            name=fallback,
            station_type=station_type or "cabin",
            display_name=fallback,
        )

    return ResolvedStation(
        code=code_up,
        name=code_up,
        station_type=infer_station_type(code_up, "", station_type),
        display_name=code_up,
    )


_MSG_CODE_PATTERN = re.compile(
    r"\b((?:at|to|from|Arrived|Departed|Passing)\s+)((?:XX|YY)-[A-Z0-9]{2,6}|[A-Z]{2,5})\b",
)


def rewrite_message_station_names(message: Optional[str]) -> Optional[str]:
    """Expand raw station or XX- codes in live status messages into full verified names."""
    if not message:
        return message
    text = str(message).strip()
    if not text:
        return text

    from services.store import store

    def _replace(match: re.Match[str]) -> str:
        prefix, tok = match.group(1), match.group(2)
        up = tok.upper()
        known = (
            up in VERIFIED_STATION_MASTER
            or up in _VALIDATED_ALIASES
            or (store.loaded and up in store.stations_by_code)
            or up.startswith(("XX-", "YY-"))
        )
        if not known:
            return match.group(0)
        resolved = resolve_station(up)
        return f"{prefix}{resolved.display_name}"

    return _MSG_CODE_PATTERN.sub(_replace, text)

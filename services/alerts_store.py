"""Dynamic Railway Travel & Service Alerts store:
Merges curated Supabase `railway_alerts` rows with strictly filtered Indian
Railways travel-impact RSS alerts (blocks, cancellations, diversions, delays,
platform changes, and special trains — never general railway news or politics).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from bs4 import BeautifulSoup
from cachetools import TTLCache

from services.celltower_store import _supabase_config, _supabase_headers
from services.http_pool import get_http_client

logger = logging.getLogger(__name__)

_ALERTS_CACHE: TTLCache[str, Dict[str, Any]] = TTLCache(maxsize=4, ttl=300)
_LAST_ALERTS_SIGNATURE: Optional[str] = None
_LAST_ALERTS_SUPABASE_ERROR: Optional[str] = None


def get_last_supabase_error() -> Optional[str]:
    """Return the latest Supabase railway_alerts read error if any."""
    return _LAST_ALERTS_SUPABASE_ERROR

_RSS_FEEDS: List[Dict[str, str]] = [
    {
        "url": (
            "https://news.google.com/rss/search?q="
            "(%22Central+Railway%22+OR+%22Western+Railway%22+OR+%22Mega+Block%22+"
            "OR+%22Power+Block%22+OR+%22Harbour+Line%22)+trains+when:7d"
            "&hl=en-IN&gl=IN&ceid=IN:en"
        ),
        "default_category": "locals",
        "origin": "rss_mumbai",
    },
    {
        "url": (
            "https://news.google.com/rss/search?q="
            "%22Indian+Railways%22+(block+OR+diversion+OR+diverted+OR+rescheduled+OR+cancelled+OR+%22special+train%22)+when:7d"
            "&hl=en-IN&gl=IN&ceid=IN:en"
        ),
        "default_category": "express",
        "origin": "rss_ir",
    },
    {
        "url": "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=3",
        "default_category": "general",
        "origin": "rss_pib",
    },
]

_INDIA_RAIL_KEYWORDS = (
    "indian railway",
    "indian railways",
    "central railway",
    "western railway",
    "northern railway",
    "southern railway",
    "eastern railway",
    "south central railway",
    "south eastern railway",
    "south western railway",
    "north western railway",
    "west central railway",
    "east coast railway",
    "east central railway",
    "north central railway",
    "north eastern railway",
    "northeast frontier railway",
    "south east central railway",
    "konkan railway",
    "mumbai local",
    "mumbai suburban",
    "mega block",
    "megablock",
    "power block",
    "traffic block",
    "harbour line",
    "trans-harbour",
    "csmt",
    "dadar",
    "virar",
    "borivali",
    "churchgate",
    "panvel",
    "kalamboli",
    "kalyan",
    "thane",
    "diva",
    "bandra",
    "andheri",
    "vande bharat",
    "irctc",
    "delhi metro",
    "mumbai metro",
    "metro",
    "special train",
    "special trains",
    "train",
    "trains",
    "railway",
    "railways",
)

_TRAVEL_IMPACT_KEYWORDS = (
    "mega block",
    "megablock",
    "power block",
    "traffic block",
    "cancelled",
    "cancellation",
    "cancellations",
    "diverted",
    "diversion",
    "diversions",
    "rescheduled",
    "rescheduling",
    "short-terminated",
    "short terminated",
    "short termination",
    "short-originated",
    "short originated",
    "short origination",
    "platform change",
    "change of platform",
    "special train",
    "special trains",
    "suspended",
    "suspension",
    "delayed",
    "late running",
    "running late",
    "waterlogging",
    "water-logging",
    "signal failure",
    "signalling failure",
)

_GENERIC_NEWS_EXCLUSIONS = (
    "minister",
    "ashwini vaishnaw",
    "pm modi",
    "prime minister",
    "parliament",
    "lok sabha",
    "rajya sabha",
    "election",
    "manifesto",
    "opposition",
    "congress",
    "bjp",
    "speech",
    "flagged off",
    "flag off",
    "foundation stone",
    "vows to",
    "slams",
    "share price",
    "stock price",
    "stocks",
    "ipo",
    "q1",
    "q2",
    "q3",
    "q4",
    "quarterly",
    "earnings",
    "net profit",
    "revenue",
    "ebitda",
    "dividend",
    "market cap",
    "brokerage",
    "target price",
    "multibagger",
    "order book",
    "tender",
    "tenders",
    "bidding",
    "crore contract",
    "irfc",
    "rvnl",
    "rail vikas nigam",
    "ircon",
    "titagarh",
    "texmaco",
    "editorial",
    "opinion",
    "explainer",
    "feature story",
    "heritage train",
    "luxury train",
    "palace on wheels",
    "vacancy",
    "vacancies",
    "recruitment",
    "rrb",
    "admit card",
    "ex-gratia",
    "compensation announced",
    "probe ordered",
    "inquiry ordered",
    "black box",
    "tourism package",
)

_INDIA_CONTEXT_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(w) for w in _INDIA_RAIL_KEYWORDS) + r")\b",
    re.I,
)
_TRAVEL_IMPACT_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(w) for w in _TRAVEL_IMPACT_KEYWORDS) + r")\b",
    re.I,
)
_GENERIC_NEWS_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(w) for w in _GENERIC_NEWS_EXCLUSIONS) + r")\b",
    re.I,
)
_AVIATION_EXCLUSION_RE = re.compile(
    r"\b(?:"
    r"airport|airports|flight|flights|airline|airlines|airways|"
    r"aviation|aircraft|runway|dgca|indigo|air\s+india|spicejet|"
    r"akasa|vistara|air\s+traffic|air\s+cargo|heliport|chopper|"
    r"airfare|airspace|airliner|boarding\s+pass|flight\s+operations?"
    r")\b",
    re.I,
)

_NON_INDIA_EXCLUSIONS = (
    "claygate",
    "south western railway uk",
    "network rail",
    "national rail",
    "scotrail",
    "northern rail",
    "amtrak",
    "eurostar",
)


def _ordinal(day: int) -> str:
    if 11 <= (day % 100) <= 13:
        return f"{day}th"
    return f"{day}{ {1: 'st', 2: 'nd', 3: 'rd'}.get(day % 10, 'th') }"


def format_published_label(dt: Optional[datetime]) -> str:
    if dt is None:
        return "Published recently"
    ist = dt.astimezone(timezone(timedelta(hours=5, minutes=30)))
    return f"Published on {_ordinal(ist.day)} {ist.strftime('%B')}"


def _clean_html_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    soup = BeautifulSoup(raw_html, "html.parser")
    text = soup.get_text("\n", strip=True)
    # Collapse excess whitespace while preserving line structure
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in text.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def _parse_pub_date(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    raw = raw.strip()
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        pass
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _is_indian_railway_alert(title: str, desc: str) -> bool:
    """Allow only genuine Indian Railway/Suburban/Metro travel-impact alerts.

    Rejects foreign feeds, airport/aviation items, and generic news stories
    (politics, minister speeches, tenders, quarterly earnings, stocks/IPO,
    accident commentary, or features).
    """
    blob = f"{title} {desc}".lower()
    if any(bad in blob for bad in _NON_INDIA_EXCLUSIONS):
        return False
    # For PIB or news items, require strong railway match + avoid pure UK/foreign matches
    if "bbc" in blob and "india" not in blob and "mumbai" not in blob:
        return False
    if _AVIATION_EXCLUSION_RE.search(blob):
        return False
    if _GENERIC_NEWS_RE.search(blob):
        return False
    return bool(_INDIA_CONTEXT_RE.search(blob) and _TRAVEL_IMPACT_RE.search(blob))


def _detect_category(title: str, desc: str, default_cat: str) -> str:
    blob = f"{title} {desc}".lower()
    if "metro" in blob and "mumbai local" not in blob:
        return "metro"
    if any(
        tok in blob
        for tok in (
            "mega block",
            "megablock",
            "power block",
            "harbour line",
            "trans-harbour",
            "central railway",
            "western railway",
            "mumbai local",
            "suburban",
            "virar",
            "csmt",
            "panvel",
        )
    ):
        return "locals"
    if any(tok in blob for tok in ("express", "vande bharat", "konkan", "irctc", "diversion")):
        return "express"
    return default_cat


def _infer_sections_from_text(title: str, desc: str) -> List[Dict[str, Any]]:
    """Build cleanly formatted section(s) from RSS/plain announcement text."""
    lines: List[str] = []
    for raw_ln in desc.splitlines():
        clean = raw_ln.strip()
        if clean and clean.lower() != title.lower():
            lines.append(clean)

    # Split multi-sentence text cleanly if all on one long line
    if len(lines) == 1 and len(lines[0]) > 140:
        parts = [p.strip() for p in re.split(r"(?<=[.!?])\s+(?=[A-Z0-9•])", lines[0]) if p.strip()]
        if len(parts) > 1:
            lines = parts

    bullets: List[str] = []
    paragraphs: List[str] = []
    for ln in lines:
        if ln.startswith(("•", "-", "*")):
            bullets.append(ln.lstrip("•-* ").strip())
        elif re.search(r"\b(up|down|main line|harbour|western|block|affected|diverted|cancelled|from\s+\d)\b", ln, re.I):
            bullets.append(ln)
        else:
            paragraphs.append(ln)

    heading: Optional[str] = None
    blob = f"{title} {desc}"
    for line_name in ("Main Line", "Harbour Line", "Trans-Harbour Line", "Western Line", "Central Railway", "Western Railway"):
        if line_name.lower() in blob.lower():
            heading = line_name
            break

    sections: List[Dict[str, Any]] = []
    if heading or paragraphs or bullets:
        sections.append(
            {
                "heading": heading,
                "body": "\n\n".join(paragraphs) if paragraphs else "",
                "bullets": bullets,
            }
        )
    return sections


def parse_rss_xml(
    xml_text: str,
    *,
    default_category: str = "general",
    origin: str = "rss",
    now: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Parse an RSS 2.0 XML payload into structured railway alert dicts."""
    now_dt = now or datetime.now(timezone.utc)
    if not xml_text or "<item" not in xml_text:
        return []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []

    parsed: List[Dict[str, Any]] = []
    for item in root.findall(".//item"):
        raw_title = (item.findtext("title") or "").strip()
        if not raw_title:
            continue

        # Google News appends " - Publisher"; split it cleanly when present
        source_elem = item.find("source")
        source_name = (source_elem.text or "").strip() if source_elem is not None and source_elem.text else ""
        title = raw_title
        if " - " in raw_title:
            head, tail = raw_title.rsplit(" - ", 1)
            if len(head) > 12 and (not source_name or tail.strip().lower() == source_name.lower() or len(tail) < 35):
                title = head.strip().strip('"')
                if not source_name:
                    source_name = tail.strip()
        if not source_name:
            source_name = "Indian Railways"

        link = (item.findtext("link") or "").strip()
        if link:
            parsed_url = urlparse(link)
            if parsed_url.scheme not in ("http", "https"):
                link = ""

        desc_text = _clean_html_text(item.findtext("description") or "")
        # Remove trailing duplicated source name in Google News description snippets
        if source_name and desc_text.endswith(source_name):
            desc_text = desc_text[: -len(source_name)].strip()

        if not _is_indian_railway_alert(title, desc_text):
            continue

        pub_dt = _parse_pub_date(item.findtext("pubDate"))
        age_days = ((now_dt - pub_dt).total_seconds() / 86400.0) if pub_dt else 0.0
        # Drop ancient > 30 day entries; mark > 7 days old RSS items outdated
        if age_days > 30:
            continue
        is_outdated = age_days > 7.0

        summary = desc_text if desc_text and desc_text.lower() != title.lower() else title
        sections = _infer_sections_from_text(title, summary)
        alert_id = hashlib.sha1(f"{title.lower()}|{pub_dt.isoformat() if pub_dt else ''}".encode()).hexdigest()[:16]

        parsed.append(
            {
                "id": f"rss_{alert_id}",
                "title": title,
                "published_at": pub_dt.isoformat() if pub_dt else now_dt.isoformat(),
                "published_label": format_published_label(pub_dt),
                "expires_at": None,
                "is_outdated": is_outdated,
                "category": _detect_category(title, desc_text, default_category),
                "summary": summary,
                "sections": sections,
                "source_url": link or None,
                "source_name": source_name,
                "priority": (
                    15
                    if any(
                        tok in title.lower()
                        for tok in ("block", "cancel", "suspend", "waterlogging", "signal failure")
                    )
                    else 10
                    if any(
                        tok in title.lower()
                        for tok in ("diver", "reschedul", "short", "platform", "delay", "late")
                    )
                    else 6
                ),
                "origin": origin,
            }
        )
    return parsed


async def _fetch_supabase_alerts(now: datetime) -> Optional[List[Dict[str, Any]]]:
    global _LAST_ALERTS_SUPABASE_ERROR
    cfg = _supabase_config()
    if not cfg:
        return None
    url, key = cfg
    if not url or not key:
        return None
    try:
        client = get_http_client()
        resp = await client.get(
            f"{url}/rest/v1/railway_alerts",
            params={
                "select": "id,title,published_at,published_label,expires_at,summary,sections,source_url,source_name,category,priority",
                "is_active": "eq.true",
                "order": "priority.desc,published_at.desc",
                "limit": "40",
            },
            headers=_supabase_headers(key),
            timeout=3.5,
        )
        if resp.status_code != 200:
            _LAST_ALERTS_SUPABASE_ERROR = (
                f"railway_alerts HTTP {resp.status_code}: {resp.text[:160]}"
            )
            logger.warning("Supabase %s", _LAST_ALERTS_SUPABASE_ERROR)
            return None
        _LAST_ALERTS_SUPABASE_ERROR = None
        rows = resp.json()
        if not isinstance(rows, list):
            return []
        alerts: List[Dict[str, Any]] = []
        for row in rows:
            if not isinstance(row, dict) or not row.get("title"):
                continue
            pub_dt = _parse_pub_date(str(row.get("published_at") or ""))
            exp_dt = _parse_pub_date(str(row.get("expires_at") or ""))
            is_outdated = bool(exp_dt is not None and exp_dt < now)
            sections_raw = row.get("sections")
            sections = sections_raw if isinstance(sections_raw, list) else []
            alerts.append(
                {
                    "id": str(row.get("id") or ""),
                    "title": str(row["title"]).strip(),
                    "published_at": pub_dt.isoformat() if pub_dt else now.isoformat(),
                    "published_label": str(row.get("published_label") or format_published_label(pub_dt)),
                    "expires_at": exp_dt.isoformat() if exp_dt else None,
                    "is_outdated": is_outdated,
                    "category": str(row.get("category") or "general"),
                    "summary": str(row.get("summary") or "").strip(),
                    "sections": sections,
                    "source_url": row.get("source_url"),
                    "source_name": str(row.get("source_name") or "Indian Railways"),
                    "priority": int(row.get("priority") or 20),
                    "origin": "supabase",
                }
            )
        return alerts
    except Exception as exc:
        _LAST_ALERTS_SUPABASE_ERROR = f"railway_alerts read error: {str(exc)[:160]}"
        logger.warning("Supabase railway_alerts read failed: %s", exc)
        return None


async def _fetch_single_rss(feed: Dict[str, str], now: datetime) -> List[Dict[str, Any]]:
    try:
        client = get_http_client()
        resp = await client.get(
            feed["url"],
            timeout=4.5,
            headers={
                "User-Agent": "FindMyTrain/2.0 (+https://findmytr.vercel.app)",
                "Accept": "application/rss+xml, application/xml, text/xml;q=0.9",
            },
        )
        if resp.status_code != 200:
            return []
        return parse_rss_xml(
            resp.text,
            default_category=feed["default_category"],
            origin=feed["origin"],
            now=now,
        )
    except Exception as exc:
        logger.debug("RSS feed %s unavailable: %s", feed["origin"], exc)
        return []


async def get_railway_alerts(
    *,
    include_outdated: bool = False,
    limit: int = 25,
    force_refresh: bool = False,
) -> Dict[str, Any]:
    """Fetch curated Supabase alerts + live Railway RSS alerts with caching."""
    cache_key = f"alerts:{include_outdated}"
    if not force_refresh and cache_key in _ALERTS_CACHE:
        cached = _ALERTS_CACHE[cache_key]
        return {
            **cached,
            "alerts": cached["alerts"][:limit],
            "cached": True,
        }

    now = datetime.now(timezone.utc)
    supabase_task = _fetch_supabase_alerts(now)
    rss_tasks = [_fetch_single_rss(feed, now) for feed in _RSS_FEEDS]
    results = await asyncio.gather(supabase_task, *rss_tasks, return_exceptions=True)

    sb_alerts = results[0] if isinstance(results[0], list) else []
    rss_alerts: List[Dict[str, Any]] = []
    for res in results[1:]:
        if isinstance(res, list):
            rss_alerts.extend(res)

    merged: List[Dict[str, Any]] = []
    seen_titles: set[str] = set()
    for item in [*sb_alerts, *rss_alerts]:
        norm = re.sub(r"[^a-z0-9]+", " ", item["title"].lower()).strip()
        if not norm or norm in seen_titles:
            continue
        seen_titles.add(norm)
        merged.append(item)

    # Active alerts first (by priority desc, then published_at desc), outdated below
    merged.sort(
        key=lambda a: (
            0 if not a.get("is_outdated") else 1,
            -(a.get("priority") or 0),
            a.get("published_at") or "",
        ),
    )
    # Sort descending by date inside same active/priority tier
    active = [a for a in merged if not a.get("is_outdated")]
    outdated = [a for a in merged if a.get("is_outdated")]
    active.sort(key=lambda a: (-(a.get("priority") or 0), -( _parse_pub_date(a.get("published_at")) or now ).timestamp()))
    outdated.sort(key=lambda a: -( _parse_pub_date(a.get("published_at")) or now ).timestamp())

    ordered = active + outdated if include_outdated else active
    sources_used = []
    if sb_alerts:
        sources_used.append("supabase")
    if rss_alerts:
        sources_used.append("live_rss")

    payload = {
        "available": bool(sb_alerts or rss_alerts),
        "source": "+".join(sources_used) if sources_used else "unavailable",
        "fetched_at": now.isoformat(),
        "total_count": len(ordered),
        "outdated_count": len(outdated),
        "alerts": ordered,
        "cached": False,
    }
    global _LAST_ALERTS_SIGNATURE
    sig_src = "|".join(f"{a.get('id')}:{a.get('is_outdated')}" for a in ordered[:25])
    new_sig = hashlib.sha1(sig_src.encode("utf-8")).hexdigest()[:12]
    if _LAST_ALERTS_SIGNATURE is not None and new_sig != _LAST_ALERTS_SIGNATURE:
        from services.sync_broker import sync_broker

        sync_broker.bump("alerts")
    _LAST_ALERTS_SIGNATURE = new_sig

    _ALERTS_CACHE[cache_key] = payload
    return {
        **payload,
        "alerts": ordered[:limit],
    }


def _extract_cancelled_event_from_live(
    train_no: str,
    payload: Dict[str, Any],
    date_key: str,
) -> Optional[Dict[str, Any]]:
    status_low = str(payload.get("status") or "").strip().lower()
    reason_low = str(payload.get("liveStatusReason") or "").strip().lower()
    dl_low = str(payload.get("dl") or "").strip().lower()
    is_partial = bool(payload.get("partialCancelled"))
    is_full_cancel = (
        status_low == "cancelled"
        or reason_low == "cancelled"
        or (not is_partial and "cancel" in dl_low)
    )
    if not is_full_cancel and not is_partial:
        return None
    nm = str(payload.get("nm") or f"Train {train_no}").strip()
    kind = "partial_cancelled" if is_partial and not is_full_cancel else "cancelled"
    kind_label = "Partially Cancelled" if kind == "partial_cancelled" else "Cancelled"
    msg = str(
        payload.get("exceptionMessage")
        or payload.get("statusMessage")
        or f"Train {train_no} ({nm}) is {kind_label.lower()} today."
    ).strip()
    return {
        "trainNo": train_no,
        "trainName": nm,
        "cancellationType": kind,
        "title": f"Train {train_no} {kind_label} • {nm}",
        "message": msg,
        "eventKey": f"{date_key}:{train_no}:{kind}",
        "updatedAt": str(payload.get("lu") or ""),
    }


_CANCELLED_FEED_CACHE: TTLCache = TTLCache(maxsize=64, ttl=300)


async def get_cancelled_trains_feed(
    *,
    trains_csv: Optional[str] = None,
    limit: int = 20,
) -> Dict[str, Any]:
    """Return active full & partially cancelled trains for OS background alerts."""
    from scrapers.sources import fetch_live_raced
    from services.live_cache import live_cache

    ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    today_key = ist_now.strftime("%Y-%m-%d")

    requested: List[str] = []
    if trains_csv:
        seen_req: set[str] = set()
        for raw in trains_csv.split(","):
            tn = raw.strip().upper()
            if re.match(r"^\d{4,5}$", tn) and tn not in seen_req:
                seen_req.add(tn)
                requested.append(tn)
            if len(requested) >= 3:
                break

    cache_key = (today_key, tuple(sorted(requested)), limit)
    cached = _CANCELLED_FEED_CACHE.get(cache_key)
    if isinstance(cached, dict):
        return cached

    events_by_key: Dict[str, Dict[str, Any]] = {}

    if requested:
        async def _probe_watched(tn: str) -> None:
            try:
                payload, _ = await asyncio.wait_for(
                    live_cache.get_or_fetch(
                        (tn, today_key),
                        lambda tn=tn: fetch_live_raced(tn, fast_board=True),
                    ),
                    timeout=3.5,
                )
                if isinstance(payload, dict):
                    ev = _extract_cancelled_event_from_live(tn, payload, today_key)
                    if ev is not None:
                        events_by_key[ev["eventKey"]] = ev
            except Exception:
                pass

        await asyncio.gather(*(_probe_watched(tn) for tn in requested))

    # Also surface any already-cached cancelled / partially cancelled trains from today.
    for key, val in list(live_cache._cache.items()):
        if not isinstance(key, tuple) or len(key) < 2 or key[1] != today_key:
            continue
        tn = str(key[0]).strip().upper()
        if not re.match(r"^\d{4,5}$", tn) or not isinstance(val, dict):
            continue
        ev = _extract_cancelled_event_from_live(tn, val, today_key)
        if ev is not None and ev["eventKey"] not in events_by_key:
            events_by_key[ev["eventKey"]] = ev

    # Merge explicit Indian Railways cancellation alerts from /api/alerts when active
    # (strictly excluding flight/IndiGo news where railways add special trains,
    # and excluding stale > 48h news articles from triggering fresh OS alerts).
    try:
        alerts_res = await get_railway_alerts(limit=15)
        rss_cancel_count = 0
        for alert in alerts_res.get("alerts") or []:
            if not isinstance(alert, dict) or alert.get("is_outdated"):
                continue
            pub_raw = str(alert.get("published_at") or "").strip()
            if pub_raw:
                try:
                    ist_tz = timezone(timedelta(hours=5, minutes=30))
                    pub_dt = datetime.fromisoformat(pub_raw.replace("Z", "+00:00"))
                    if pub_dt.tzinfo is None:
                        pub_dt = pub_dt.replace(tzinfo=ist_tz)
                    if (ist_now - pub_dt.astimezone(ist_tz)).total_seconds() > 48 * 3600:
                        continue
                except ValueError:
                    pass
            title = str(alert.get("title") or "").strip()
            summary = str(alert.get("summary") or "").strip()
            combined = f"{title} {summary}".lower()
            if _AVIATION_EXCLUSION_RE.search(combined):
                continue
            if not re.search(
                r"\b(?:trains?|locals?|emu|memu|express|vande\s+bharat|shatabdi|rajdhani|passenger|services?)\b.{0,45}\bcancel|"
                r"\bcancel\w*\b.{0,45}\b(?:trains?|locals?|emu|memu|express|vande\s+bharat|shatabdi|rajdhani|passenger|services?)|"
                r"\bpartially\s+cancel",
                combined,
            ):
                continue
            m = re.search(r"\b(\d{5})\b", f"{title} {summary}")
            tn = m.group(1) if m else ""
            norm_title = re.sub(r"[^a-z0-9]+", " ", title.lower()).strip()[:72]
            alert_id = str(
                alert.get("id")
                or hashlib.sha1(norm_title.encode("utf-8")).hexdigest()[:12]
            )
            # Train-specific live events are keyed per IST date; multi-day RSS articles
            # use a stable date-independent key so they never re-fire every midnight.
            ev_key = (
                f"{today_key}:{tn}:alert_cancelled"
                if tn
                else f"alert:{alert_id}:alert_cancelled"
            )
            if ev_key not in events_by_key:
                events_by_key[ev_key] = {
                    "alertId": str(alert.get("id") or alert_id),
                    "trainNo": tn,
                    "trainName": "",
                    "cancellationType": "partial_cancelled"
                    if "partial" in combined
                    else "cancelled",
                    "title": title or "Railway Cancellation Alert",
                    "message": summary or title,
                    "eventKey": ev_key,
                    "updatedAt": pub_raw,
                }
                rss_cancel_count += 1
                if rss_cancel_count >= 3:
                    break
    except Exception:
        pass

    events = list(events_by_key.values())[:limit]
    res = {
        "dateKey": today_key,
        "count": len(events),
        "events": events,
    }
    _CANCELLED_FEED_CACHE[cache_key] = res
    return res

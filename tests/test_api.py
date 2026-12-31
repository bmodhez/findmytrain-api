"""Comprehensive tests for <5ms search, 19218 fallback, edge headers, and 50x singleflight."""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional

import httpx
import pytest

_BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(_BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(_BACKEND_ROOT))

from api.index import app  # noqa: E402
from routers import express as express_router  # noqa: E402
from services.live_cache import (  # noqa: E402
    LIVE_CACHE_HEADERS,
    STATIC_CACHE_HEADERS,
    live_cache,
)
from services.store import store  # noqa: E402
from services.sync_broker import sync_broker  # noqa: E402


@pytest.fixture(autouse=True)
def _reset_live_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from services import platform_store
    from services.source_health import source_health

    live_cache.clear()
    source_health.reset()
    store.ensure_loaded()
    sync_broker.reset()
    monkeypatch.setenv("PLATFORM_SQLITE_PATH", str(tmp_path / "platform_store_test.db"))
    platform_store.reset_state_for_tests()


@pytest.mark.anyio
async def test_health_and_vercel_entry() -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["trains"] >= 5000
    assert body["stations"] >= 8000


@pytest.mark.anyio
async def test_sub_5ms_train_and_station_search_and_headers() -> None:
    # Warm in-memory path once
    store.search_trains("19218")
    store.search_stations("BCT")

    t0 = time.perf_counter()
    train_hits = store.search_trains("19218")
    train_ms = (time.perf_counter() - t0) * 1000.0
    assert train_ms < 5.0, f"Train search took {train_ms:.2f}ms"
    assert any(t["tn"] == "19218" for t in train_hits)

    t1 = time.perf_counter()
    st_hits = store.search_stations("Mumbai")
    st_ms = (time.perf_counter() - t1) * 1000.0
    assert st_ms < 5.0, f"Station search took {st_ms:.2f}ms"
    assert len(st_hits) > 0

    t2 = time.perf_counter()
    between_hits = store.find_trains_between("MMCT", "NDLS")
    between_ms = (time.perf_counter() - t2) * 1000.0
    assert between_ms < 5.0, f"Between search took {between_ms:.2f}ms"
    assert len(between_hits) > 0

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        sr = await client.get("/api/express/search", params={"q": "19218"})
        st_r = await client.get("/api/stations/search", params={"q": "BCT"})
        bw_r = await client.get("/api/express/between", params={"from": "MMCT", "to": "NDLS"})

    assert sr.status_code == 200
    assert sr.headers["Cache-Control"] == STATIC_CACHE_HEADERS["Cache-Control"]
    assert st_r.status_code == 200
    assert st_r.headers["Cache-Control"] == STATIC_CACHE_HEADERS["Cache-Control"]
    assert bw_r.status_code == 200
    assert len(bw_r.json()["trains"]) > 0


@pytest.mark.anyio
async def test_50_concurrent_requests_singleflight_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    async def _fake_raced(train_no: str, journey_dt: Any = None) -> Optional[Dict[str, Any]]:
        calls.append(train_no)
        # Simulate slow upstream network latency while all 50 requests arrive concurrently.
        await asyncio.sleep(0.08)
        return None  # Force graceful fallback to static schedule for 19218 -> 19018

    monkeypatch.setattr(express_router, "fetch_live_raced", _fake_raced)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        responses = await asyncio.gather(
            *[client.get("/api/express/live/19218", params={"date": "Yesterday"}) for _ in range(50)]
        )

    assert all(r.status_code == 200 for r in responses)
    assert calls == ["19218", "19018"], f"Expected 1 primary + 1 alias singleflight fetch across 50 callers, saw {calls}"

    sample = responses[0].json()
    assert sample["tn"] == "19218"
    assert sample["liveAvailable"] is False
    assert len(sample["stops"]) >= 50
    assert responses[0].headers["Cache-Control"] == LIVE_CACHE_HEADERS["Cache-Control"]


@pytest.mark.anyio
async def test_debug_endpoint_reports_all_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    from routers import debug as debug_router

    async def _fake_debug(train_no: str, journey_dt: Any = None) -> list[dict[str, Any]]:
        return [
            {"source": "ntes_direct", "ok": False, "status_code": 403, "latency_ms": 120.5, "stops_count": 0, "live_detected": False, "error": "HTTP 403"},
            {"source": "runningstatus_in", "ok": True, "status_code": 200, "latency_ms": 340.1, "stops_count": 48, "live_detected": True, "error": None},
        ]

    monkeypatch.setattr(debug_router, "debug_all_sources", _fake_debug)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/debug/train/19218", params={"date": "Today"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["trainNo"] == "19218"
    assert body["canonicalTrainNo"] == "19018"
    assert body["staticAvailable"] is True
    assert body["staticStopsCount"] > 50
    assert body["liveWinnerSource"] == "runningstatus_in"
    assert len(body["sources"]) == 2


@pytest.mark.anyio
async def test_celltower_upload_lookup_nearest_station_and_seed(tmp_path: Path) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Upload an observation near Mumbai Bandra Terminus (~19.062, 72.841)
        up = await client.post(
            "/api/celltower/upload",
            json=[{
                "mcc": 405,
                "mnc": 861,
                "lac": 1204,
                "cellId": 998877,
                "lat": 19.062,
                "lon": 72.841,
                "trainNo": "19218",
            }],
        )
        assert up.status_code == 200
        assert up.json()["inserted"] == 1

        lk = await client.get(
            "/api/celltower/lookup",
            params={"mcc": 405, "mnc": 861, "lac": 1204, "cell_id": 998877},
        )
        assert lk.status_code == 200
        loc = lk.json()
        assert loc["nearest_station"] is not None
        assert loc["nearest_station"]["distance_km"] < 5.0

        st = await client.get("/api/celltower/stats")
        assert st.status_code == 200
        assert st.json()["status"] == "ok"

    # Verify OpenCelliD corridor matcher filters non-rail towers and keeps rail towers
    from scripts.seed_celltowers import extract_railway_towers

    sample_csv = tmp_path / "404_sample.csv"
    sample_csv.write_text(
        "LTE,405,861,100,111111,0,72.8194,18.9707,1000,5,1,0,0,0\n"
        "LTE,405,861,100,222222,0,0.0,0.0,1000,2,1,0,0,0\n",
        encoding="utf-8",
    )
    matched = extract_railway_towers(sample_csv, radius_km=2.5)
    assert len(matched) == 1
    assert matched[0]["cell_id"] == 111111


@pytest.mark.anyio
async def test_19216_bidirectional_live_alias_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    tried_trains: list[str] = []

    async def _fake_raced(train_no: str, journey_dt: Any = None) -> Optional[Dict[str, Any]]:
        tried_trains.append(train_no)
        if train_no == "19016":
            return {
                "tn": "19016",
                "nm": "Saurashtra Express",
                "dl": "15 min late",
                "cs": "VAPI",
                "msg": "2 km to Karambeli",
                "up": "few seconds ago",
                "src": "railyatri_next_data",
                "liveAvailable": True,
                "stops": [
                    {"s": "PBR", "n": "Porbandar", "sa": "21:05", "sd": "21:05", "km": 0, "p": "departed", "ns": False},
                    {"s": "RJT", "n": "Rajkot Jn", "sa": "02:30", "sd": "02:40", "km": 216, "p": "departed", "ns": False},
                    {"s": "VAPI", "n": "Vapi", "sa": "15:33", "sd": "15:35", "km": 784, "p": "arrived", "ns": False},
                    {"s": "BCT", "n": "Mumbai Central", "sa": "19:15", "sd": "19:15", "km": 955, "p": "upcoming", "ns": False},
                ],
            }
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _fake_raced)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/express/live/19216", params={"date": "Today"})

    assert resp.status_code == 200
    body = resp.json()
    assert tried_trains == ["19216", "19016"]
    assert body["tn"] == "19216"
    assert body["liveAvailable"] is True
    assert body["cs"] == "VAPI"
    assert body["msg"] == "2 km to Karambeli"
    assert len(body["stops"]) >= 4


def test_railyatri_next_data_preserves_ns_flags_and_title_cases_stations() -> None:
    import json
    from scrapers.sources import _parse_railyatri_or_next_data

    next_payload = {
        "props": {
            "pageProps": {
                "ltsData": {
                    "train_name": "Saurashtra Express",
                    "delay": 10,
                    "current_station_code": "VAPI",
                    "current_station_name": "VAPI",
                    "cur_stn_sta": "15:33",
                    "cur_stn_std": "15:35",
                    "eta": "15:43",
                    "etd": "15:45",
                    "distance_from_source": 784,
                    "platform_number": 3,
                    "previous_stations": [
                        {
                            "station_code": "ST",
                            "station_name": "SURAT",
                            "sta": "13:12",
                            "std": "13:17",
                            "distance_from_source": 689,
                            "non_stops": [
                                {"station_code": "KMB", "station_name": "KARAMBELI~", "distance_from_source": 775}
                            ],
                        }
                    ],
                    "upcoming_stations": [
                        {
                            "station_code": "BLD",
                            "station_name": "BHILAD",
                            "sta": "15:48",
                            "std": "15:50",
                            "distance_from_source": 798,
                        }
                    ],
                }
            }
        }
    }
    html = f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(next_payload)}</script></html>'
    parsed = _parse_railyatri_or_next_data(html, "19016")

    assert parsed is not None
    stops = parsed["stops"]
    codes = [s["s"] for s in stops]
    assert codes == ["ST", "KMB", "VAPI", "BLD"]
    assert stops[0]["ns"] is False
    assert stops[1]["ns"] is True
    assert stops[1]["n"] == "Karambeli"
    assert stops[2]["p"] == "arrived"
    assert stops[2]["pf"] == "3"
    assert stops[3]["n"] == "Bhilad"


@pytest.mark.anyio
async def test_pnr_validation_and_official_webview_metadata() -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        ok = await client.get("/api/pnr/1234567890")
        assert ok.status_code == 200
        assert ok.headers.get("cache-control") == "private, no-store"
        body = ok.json()
        assert body["pnr"] == "1234567890"
        assert body["valid"] is True
        assert body["mode"] == "official_webview"
        assert body["officialUrl"] == "https://www.indianrail.gov.in/enquiry/PNR/PnrEnquiry.html"

        bad = await client.get("/api/pnr/12345")
        assert bad.status_code == 400


@pytest.mark.anyio
async def test_platform_contributions_consensus_and_antispam(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from services import platform_store

    db_file = tmp_path / "platform_majority_test.db"
    monkeypatch.setenv("PLATFORM_SQLITE_PATH", str(db_file))
    platform_store.reset_state_for_tests()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Invalid inputs rejected BEFORE hitting DB (alphabetic, symbols, decimal, <=0, >30, empty)
        for invalid in ["!!", "1A", "abc", "0", "-1", "1.5", "31", ""]:
            bad = await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "19016",
                    "stationCode": "GIMB",
                    "userId": "usr-invalid",
                    "vote": "correct",
                    "suggestedPlatform": invalid,
                },
            )
            assert bad.status_code in (400, 422), f"Expected reject for {invalid!r}"

        hist_invalid = await client.get("/api/platforms/history/19016/GIMB")
        assert hist_invalid.status_code == 200
        assert hist_invalid.json()["count"] == 0

        # 2. One user submits PF 4 (existing PF 3) -> PENDING_VERIFICATION, visible ONLY to that user
        r1 = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-1",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["verificationStatus"] == "PENDING_VERIFICATION"
        assert b1["verifiedPlatform"] is None
        assert b1["userPendingPlatform"] == "4"
        assert b1["candidateVotes"] == 1

        view_u1 = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-1", "direction": "BDTS->PBR"},
        )
        assert view_u1.status_code == 200
        assert view_u1.json()["platforms"] == {}
        assert view_u1.json()["userPending"]["DRD"]["suggestedPlatform"] == "4"

        view_other = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-other", "direction": "BDTS->PBR"},
        )
        assert view_other.json()["platforms"] == {}
        assert view_other.json()["userPending"] == {}

        # 3. Same user submits repeatedly -> counted only once (duplicate=True)
        dup = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-1",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )
        assert dup.status_code == 200
        assert dup.json()["duplicate"] is True
        assert dup.json()["candidateVotes"] == 1

        # 4. Same user changes mind -> old row SUPERSEDED, still only 1 active vote
        changed = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-1",
                "vote": "correct",
                "suggestedPlatform": "6",
                "previousPlatform": "3",
            },
        )
        assert changed.status_code == 200
        assert changed.json()["duplicate"] is False
        assert changed.json()["totalVotes"] == 1
        assert changed.json()["verifiedPlatform"] is None

        # User 1 votes back to 4 before consensus
        await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-1",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )

        # 5. Two users -> global still unchanged
        r2 = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-2",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )
        assert r2.json()["candidateVotes"] == 2
        assert r2.json()["verifiedPlatform"] is None

        # 6. Conflicting votes prevent premature approval even with 5 votes on '4':
        # 5 votes for '4' + 4 votes for '3' = 9 total -> 5/9 = 55.56% (< 70%) -> NOT approved!
        for uid in ("usr-3", "usr-4"):
            await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "19016",
                    "stationCode": "DRD",
                    "direction": "BDTS->PBR",
                    "userId": uid,
                    "vote": "correct",
                    "suggestedPlatform": "4",
                    "previousPlatform": "3",
                },
            )
        for uid in ("usr-opp-1", "usr-opp-2", "usr-opp-3", "usr-opp-4"):
            await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "19016",
                    "stationCode": "DRD",
                    "direction": "BDTS->PBR",
                    "userId": uid,
                    "vote": "confirm",
                    "suggestedPlatform": "3",
                    "previousPlatform": "3",
                },
            )
        r_conflict = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-5",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )
        assert r_conflict.json()["candidateVotes"] == 5
        assert r_conflict.json()["totalVotes"] == 9
        assert r_conflict.json()["verifiedPlatform"] is None

        # 7. Reaching >= 5 unique users AND >= 70% agreement (10/14 = 71.43%) approves PF 4!
        for uid in ("usr-6", "usr-7", "usr-8", "usr-9"):
            res_sub = await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "19016",
                    "stationCode": "DRD",
                    "direction": "BDTS->PBR",
                    "userId": uid,
                    "vote": "correct",
                    "suggestedPlatform": "4",
                    "previousPlatform": "3",
                },
            )
            assert res_sub.json()["verifiedPlatform"] is None

        r_approve = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "19016",
                "stationCode": "DRD",
                "direction": "BDTS->PBR",
                "userId": "usr-10",
                "vote": "correct",
                "suggestedPlatform": "4",
                "previousPlatform": "3",
            },
        )
        assert r_approve.status_code == 200
        b_app = r_approve.json()
        assert b_app["approvedNow"] is True
        assert b_app["verificationStatus"] == "APPROVED"
        assert b_app["verifiedPlatform"] == "4"
        assert b_app["candidateVotes"] == 10

        # All users now see verified Platform 4 globally; direction isolation keeps PBR->BDTS clean
        other_view_after = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-brand-new", "direction": "BDTS->PBR"},
        )
        assert other_view_after.json()["platforms"]["DRD"] == "4"

        opp_dir = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-brand-new", "direction": "PBR->BDTS"},
        )
        assert "DRD" not in opp_dir.json()["platforms"]

        # Opposing user receives REJECTED notification; agreeing user receives APPROVED notification
        winner_view = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-1", "direction": "BDTS->PBR"},
        )
        winner_notifs = winner_view.json()["userNotifications"]
        assert any(n["status"] == "APPROVED" and n["suggestedPlatform"] == "4" for n in winner_notifs)

        loser_view = await client.get(
            "/api/platforms/19016",
            params={"userId": "usr-opp-1", "direction": "BDTS->PBR"},
        )
        loser_notifs = loser_view.json()["userNotifications"]
        assert any(n["status"] == "REJECTED" and n["suggestedPlatform"] == "3" for n in loser_notifs)

        # Complete correction history records SUPERSEDED, REJECTED, APPROVED + timestamps
        hist = (
            await client.get(
                "/api/platforms/history/19016/DRD",
                params={"direction": "BDTS->PBR"},
            )
        ).json()["history"]
        statuses = {h["verificationStatus"] for h in hist}
        assert {"APPROVED", "REJECTED", "SUPERSEDED"}.issubset(statuses)
        assert any(h["approvedAt"] is not None for h in hist if h["verificationStatus"] == "APPROVED")

        # 8. Concurrent submission race condition test (10 simultaneous unique users voting '2')
        async def _submit_concurrent(i: int) -> httpx.Response:
            return await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "90513",
                    "stationCode": "DAH",
                    "direction": "CCG->VR",
                    "userId": f"race-u-{i}",
                    "vote": "correct",
                    "suggestedPlatform": "2",
                },
            )

        race_resps = await asyncio.gather(*[_submit_concurrent(i) for i in range(5)])
        assert all(r.status_code == 200 for r in race_resps)
        final_dah = await client.get(
            "/api/platforms/90513",
            params={"direction": "CCG->VR"},
        )
        assert final_dah.json()["platforms"]["DAH"] == "2"

        # 9. Restart persistence: new request after clearing memory caches still loads from SQLite
        platform_store._MEM_VOTES.clear()
        platform_store._MEM_CONSENSUS.clear()
        after_restart = await client.get(
            "/api/platforms/19016",
            params={"direction": "BDTS->PBR"},
        )
        assert after_restart.json()["platforms"]["DRD"] == "4"


@pytest.mark.anyio
async def test_railway_alerts_endpoint_and_rss_parser(monkeypatch: pytest.MonkeyPatch) -> None:
    from services import alerts_store

    alerts_store._ALERTS_CACHE.clear()
    sample_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>Mumbai Special Power and Traffic Block (3rd - 7th December) - Central Railway</title>
        <link>https://cr.indianrailways.gov.in/notice/123</link>
        <pubDate>Tue, 01 Dec 2026 08:00:00 GMT</pubDate>
        <description>Main Line: All stations affected between Panvel and Kalamboli from 3rd December 01:50 to 04:50.</description>
        <source>Central Railway</source>
      </item>
      <item>
        <title>South Western trains so full Claygate passengers cannot board - BBC</title>
        <link>https://www.bbc.com/news/uk</link>
        <pubDate>Tue, 01 Dec 2026 09:00:00 GMT</pubDate>
        <description>UK commuter service disruption.</description>
        <source>BBC</source>
      </item>
      <item>
        <title>Srinagar airport flight operations hit for second consecutive day due to snowfall - PIB</title>
        <link>https://pib.gov.in/PressReleasePage.aspx?PRID=999999</link>
        <pubDate>Tue, 01 Dec 2026 09:30:00 GMT</pubDate>
        <description>40 flights cancelled due to snowfall while northern railway train services ran separately.</description>
        <source>PIB</source>
      </item>
      <item>
        <title>Mumbai Megablock on 15th November - Western Railway</title>
        <link>https://wr.indianrailways.gov.in/notice/99</link>
        <pubDate>Fri, 13 Nov 2026 08:00:00 GMT</pubDate>
        <description>Old block advisory.</description>
        <source>Western Railway</source>
      </item>
    </channel></rss>"""

    from datetime import datetime, timezone

    now_fixed = datetime(2026, 12, 1, 17, 0, tzinfo=timezone.utc)
    parsed = alerts_store.parse_rss_xml(sample_xml, now=now_fixed)
    assert len(parsed) == 2
    assert all("airport" not in p["title"].lower() and "flight" not in p["title"].lower() for p in parsed)
    assert parsed[0]["title"].startswith("Mumbai Special Power and Traffic Block")
    assert parsed[0]["published_label"] == "Published on 1st December"
    assert parsed[0]["source_url"] == "https://cr.indianrailways.gov.in/notice/123"
    assert parsed[0]["is_outdated"] is False
    assert parsed[1]["is_outdated"] is True

    async def fake_sb(_now):
        return [
            {
                "id": "sb_1",
                "title": "Mumbai Special Power and Traffic Block (3rd - 7th December)",
                "published_at": "2026-12-01T10:00:00+00:00",
                "published_label": "Published on 1st December",
                "expires_at": None,
                "is_outdated": False,
                "category": "locals",
                "summary": "All stations affected between Panvel and Kalamboli.",
                "sections": [
                    {
                        "heading": "Main Line",
                        "body": "",
                        "bullets": [
                            "All stations affected between Panvel and Kalamboli for Up and Down Main lines from 3rd December 01:50 - 3rd December 04:50.",
                        ],
                    }
                ],
                "source_url": "https://cr.indianrailways.gov.in/",
                "source_name": "Central Railway",
                "priority": 25,
                "origin": "supabase",
            }
        ]

    async def fake_rss(_feed, _now):
        return parsed

    monkeypatch.setattr(alerts_store, "_fetch_supabase_alerts", fake_sb)
    monkeypatch.setattr(alerts_store, "_fetch_single_rss", fake_rss)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.get("/api/alerts")
        assert res.status_code == 200
        data = res.json()
        assert data["available"] is True
        assert data["outdated_count"] == 1
        assert len(data["alerts"]) == 1
        assert data["alerts"][0]["origin"] == "supabase"
        assert "public" in res.headers.get("cache-control", "")

        res_all = await client.get("/api/alerts?include_outdated=true")
        assert res_all.status_code == 200
        assert len(res_all.json()["alerts"]) == 2

    # When sources are offline/empty, endpoint returns empty without fabricating alerts
    alerts_store._ALERTS_CACHE.clear()
    async def empty_sb(_now):
        return None
    async def empty_rss(_feed, _now):
        return []
    monkeypatch.setattr(alerts_store, "_fetch_supabase_alerts", empty_sb)
    monkeypatch.setattr(alerts_store, "_fetch_single_rss", empty_rss)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        down = await client.get("/api/alerts?force_refresh=true")
        assert down.status_code == 200
        assert down.json()["available"] is False
        assert down.json()["alerts"] == []


def test_railyatri_non_stop_current_station_never_marked_arrived() -> None:
    from scrapers.sources import _parse_railyatri_or_next_data

    payload = {
        "props": {
            "pageProps": {
                "ltsData": {
                    "train_name": "Mumbai Central - New Delhi Tejas Rajdhani Express",
                    "current_station_code": "DRL",
                    "current_station_name": "DEROL~",
                    "cur_stn_sta": "22:17",
                    "cur_stn_std": "22:17",
                    "eta": "22:17",
                    "etd": "22:17",
                    "status": "A",
                    "delay": 10,
                    "previous_stations": [
                        {
                            "station_code": "BRC",
                            "station_name": "VADODARA JN",
                            "sta": "21:06",
                            "std": "21:16",
                            "platform_number": "1",
                        }
                    ],
                    "upcoming_stations": [
                        {
                            "station_code": "RTM",
                            "station_name": "RATLAM JN",
                            "sta": "00:40",
                            "std": "00:43",
                            "platform_number": "4",
                        }
                    ],
                }
            }
        }
    }
    import json
    html = f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(payload)}</script></html>'
    parsed = _parse_railyatri_or_next_data(html, "12951")
    assert parsed is not None
    drl = next(s for s in parsed["stops"] if s["s"] == "DRL")
    assert drl["ns"] is True
    assert drl["p"] == "passing"
    assert drl["pf"] is None
    assert parsed["statusMessage"] == "Passing Derol"
    assert "Arrived Derol" not in parsed["statusMessage"]


def test_scraper_sanitizes_invalid_platforms_and_cleans_mumbai_station_names():
    from scrapers.sources import _clean_station_display_name, _sanitize_platform

    assert _sanitize_platform(-1) is None
    assert _sanitize_platform("-1") is None
    assert _sanitize_platform(0) is None
    assert _sanitize_platform("0") is None
    assert _sanitize_platform("undefined") is None
    assert _sanitize_platform("null") is None
    assert _sanitize_platform("--") is None
    assert _sanitize_platform("1") == "1"
    assert _sanitize_platform(" 3a ") == "3A"

    assert _clean_station_display_name("Bcl", "BCL") == "Mumbai Central"
    assert _clean_station_display_name("Mumbai Dadar West", "DDR") == "Dadar Western"
    assert _clean_station_display_name("Mumbai Dadar Central", "DR") == "Dadar Central"
    assert _clean_station_display_name("Mumbai Grant Road", "GTR") == "Grant Road"
    assert _clean_station_display_name("Mumbai Charni Road", "CYR") == "Charni Road"
    assert _clean_station_display_name("Mumbai Marine Lines", "MEL") == "Marine Lines"
    assert _clean_station_display_name("Mumbai Church Gate", "CCG") == "Churchgate"
    assert _clean_station_display_name("'", "RKMP") == "Rani Kamalapati"


def test_railyatri_timetable_fallback_not_started_and_honest_unavailable() -> None:
    import json
    from scrapers.sources import _parse_confirmtkt_html, _parse_railyatri_or_next_data

    # 1. Pre-departure train (previous_stations=[] & upcoming_stations=[]) uses timeTableData
    not_started_payload = {
        "props": {
            "pageProps": {
                "trainStartDate": "02-12-2026",
                "ltsData": {
                    "success": True,
                    "train_name": "Mumbai Central - New Delhi Tejas Rajdhani",
                    "at_src": True,
                    "is_run_day": True,
                    "awaiting_update": False,
                    "platform_number": 6,
                    "train_start_date": "02-12-2026",
                    "new_message": "Train hasn't started yet. But all looks good.",
                    "previous_stations": [],
                    "upcoming_stations": [],
                },
                "timeTableData": [
                    {
                        "route": [
                            {"station_code": "MMCT", "station_name": "MUMBAI CENTRAL", "sta_min": 0, "std_min": 1020, "distance_from_source": "0.0", "platform_number": 6, "stop": True},
                            {"station_code": "MX", "station_name": "MAHALAKSHMI", "sta_min": 1021, "std_min": 1021, "distance_from_source": "1.4", "platform_number": 0, "stop": False},
                            {"station_code": "BVI", "station_name": "BORIVALI", "sta_min": 1040, "std_min": 1042, "distance_from_source": "30.0", "platform_number": 6, "stop": True},
                            {"station_code": "NDLS", "station_name": "NEW DELHI", "sta_min": 512, "std_min": 0, "distance_from_source": "1386.0", "platform_number": 3, "stop": True},
                        ]
                    }
                ],
            }
        }
    }
    html_not_started = f'<html><script id="__NEXT_DATA__">{json.dumps(not_started_payload)}</script></html>'
    parsed = _parse_railyatri_or_next_data(html_not_started, "12951")
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    assert parsed["liveStatusReason"] == "not_started_yet"
    assert parsed["cs"] == "MMCT"
    assert parsed["journeyDate"] == "2026-12-02"
    assert parsed["stops"][0]["p"] == "not_departed"
    assert parsed["stops"][0]["sa"] is None
    assert parsed["stops"][0]["sd"] == "17:00"
    assert parsed["stops"][0]["pf"] == "6"
    assert parsed["stops"][1]["ns"] is True
    assert parsed["stops"][1]["pf"] is None

    # 2. Awaiting GPS update past departure must NOT fake location at starting station
    awaiting_payload = {
        "props": {
            "pageProps": {
                "ltsData": {
                    "success": True,
                    "train_name": "Test Passenger",
                    "at_src": True,
                    "is_run_day": True,
                    "awaiting_update": True,
                    "train_start_date": "02-12-2026",
                    "new_message": "Train starts at 12:15 but we are still waiting for an update.",
                    "previous_stations": [],
                    "upcoming_stations": [],
                },
                "timeTableData": not_started_payload["props"]["pageProps"]["timeTableData"],
            }
        }
    }
    parsed_await = _parse_railyatri_or_next_data(
        f'<html><script id="__NEXT_DATA__">{json.dumps(awaiting_payload)}</script></html>',
        "59439",
    )
    assert parsed_await is not None
    assert parsed_await["liveAvailable"] is False
    assert parsed_await["liveStatusReason"] == "awaiting_live_update"
    assert parsed_await["cs"] is None

    # 3. Expired train returns train_not_supported without static fake cs
    expired_payload = {
        "props": {
            "pageProps": {
                "ltsData": {
                    "success": False,
                    "train_name": "Old Passenger",
                    "message": "This train has already expired",
                }
            }
        }
    }
    parsed_exp = _parse_railyatri_or_next_data(
        f'<html><script id="__NEXT_DATA__">{json.dumps(expired_payload)}</script></html>',
        "51154",
    )
    assert parsed_exp is not None
    assert parsed_exp["liveAvailable"] is False
    assert parsed_exp["liveStatusReason"] == "train_not_supported"
    assert parsed_exp["cs"] is None

    # 4. ConfirmTkt resolves renamed stations like Ksr Bengaluru / Bengaluru Cant cleanly
    ctkt_html = """
    <html>
      <div class="_station_1 _stationPassed_1">Ksr Bengaluru Right Time Day 1 02-Dec 19:20 Right Time</div>
      <div class="_station_1 _stationCurrent_1">Bengaluru Cant Delay by 12 min Day 1 02-Dec 19:43 Delay by 12 min</div>
      <div class="_station_1 _stationUpcoming_1">Yelhanka Jn Right Time Day 1 02-Dec 20:10 Right Time</div>
    </html>
    """
    ctkt_parsed = _parse_confirmtkt_html(ctkt_html, "12627")
    assert ctkt_parsed is not None
    assert ctkt_parsed["liveAvailable"] is True
    assert ctkt_parsed["cs"] == "BNC"
    assert ctkt_parsed["stops"][0]["s"] == "SBC"
    assert ctkt_parsed["dl"] == "12 min late"

    # 5. Static fallback never impersonates live or assumes starting station
    static_12951 = store.build_static_status("12951")
    assert static_12951 is not None
    assert static_12951["liveAvailable"] is False
    assert static_12951["cs"] is None
    assert static_12951["lu"] is None


@pytest.mark.anyio
async def test_realtime_sync_etag_sse_stream_and_schedule_update() -> None:
    import json

    transport = httpx.ASGITransport(app=app)
    orig_12015 = list(store.schedules.get("12015", []))
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Baseline sync returns ETag & initial seq; matching If-None-Match returns 304
            sync1 = await client.get("/api/data/sync", params={"version": "1.0.0", "last_seq": 0})
            assert sync1.status_code == 200
            etag = sync1.headers.get("etag")
            assert etag
            assert "s-maxage=45" in sync1.headers.get("cache-control", "")
            assert "s-maxage=45" in sync1.headers.get("cdn-cache-control", "")
            assert "If-None-Match" in sync1.headers.get("vary", "")
            body1 = sync1.json()
            assert body1["update"] is False
            assert body1["local_timetable_hash"]
            base_seq = body1["seq"]

            local_tt = await client.get("/api/data/local-timetable")
            assert local_tt.status_code == 200
            local_tt_body = local_tt.json()
            assert local_tt_body["hash"] == body1["local_timetable_hash"]
            assert local_tt_body["count"] > 1000
            t93038 = next(t for t in local_tt_body["trains"] if t["train_no"] == "93038")
            assert t93038["stop_times"]["Virar"] == "21:00"
            assert t93038["stop_arrivals"]["Virar"] == "20:59"

            sync_304 = await client.get(
                "/api/data/sync",
                params={"version": body1["latest_version"], "last_seq": base_seq},
                headers={"If-None-Match": etag},
            )
            assert sync_304.status_code == 304
            assert "s-maxage=45" in sync_304.headers.get("cache-control", "")
            assert "If-None-Match" in sync_304.headers.get("vary", "")

            # 2. Schedule update bumps seq/version, clears stale cache, and exposes delta
            upd = await client.post(
                "/api/data/schedule-update",
                json={
                    "trainNo": "12015",
                    "stops": [
                        {"code": "NDLS", "arrival": None, "departure": "06:05"},
                        {"code": "JP", "arrival": "10:30", "departure": "10:35"},
                        {"code": "AII", "arrival": "12:40", "departure": "12:45"},
                        {"code": "DOZ", "arrival": "13:35", "departure": None},
                    ],
                },
            )
            assert upd.status_code == 200
            upd_body = upd.json()
            assert upd_body["seq"] > base_seq
            assert upd_body["schedules_version"] != "1.0.0"

            sync2 = await client.get("/api/data/sync", params={"version": "1.0.0", "last_seq": base_seq})
            assert sync2.status_code == 200
            assert sync2.json()["update"] is True
            assert "12015" in sync2.json()["changed_trains"]

            changed = await client.get("/api/data/changed-schedules")
            assert changed.status_code == 200
            assert "12015" in changed.json()["trains"]
            assert changed.json()["trains"]["12015"]["stops"][-1]["s"] == "DOZ"

            # 3. SSE stream pushes initial sync_snapshot + live sync_update when bumped
            async def _trigger_bump() -> None:
                await asyncio.sleep(0.05)
                sync_broker.bump("alerts")

            trigger_task = asyncio.create_task(_trigger_bump())
            raw_sse = ""
            async with client.stream(
                "GET",
                "/api/data/stream",
                params={"last_seq": 0, "version": "1.0.0", "max_seconds": 0.35},
            ) as stream_resp:
                assert stream_resp.status_code == 200
                assert "text/event-stream" in stream_resp.headers.get("content-type", "")
                async for chunk in stream_resp.aiter_text():
                    raw_sse += chunk
            await trigger_task

            assert "event: sync_snapshot" in raw_sse
            assert "event: sync_update" in raw_sse
            last_data = [line[6:] for line in raw_sse.splitlines() if line.startswith("data: ")][-1]
            parsed_event = json.loads(last_data)
            assert parsed_event["alerts_rev"] >= 2
    finally:
        if orig_12015:
            store.schedules["12015"] = orig_12015


@pytest.mark.anyio
async def test_daily_midnight_refresh_clears_caches_and_advances_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import datetime, timedelta, timezone
    from routers import stations as stations_router
    from services import alerts_store

    ist = timezone(timedelta(hours=5, minutes=30))
    live_cache._cache[("90960", "2026-12-20")] = {"tn": "90960"}
    stations_router._BOARD_CACHE[("virar", ("90960",), True)] = {"entries": {}}

    async def _fake_alerts(**_kw: Any) -> Dict[str, Any]:
        return {"alerts": [{"id": "a1", "title": "Night block"}], "available": True}

    async def _fake_cancelled(**_kw: Any) -> Dict[str, Any]:
        return {"events": [{"eventKey": "e1", "trainNo": "92094"}]}

    monkeypatch.setattr(alerts_store, "get_railway_alerts", _fake_alerts)
    monkeypatch.setattr(alerts_store, "get_cancelled_trains_feed", _fake_cancelled)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/data/daily-refresh")
        assert resp.status_code == 200
        assert "no-store" in resp.headers.get("cache-control", "")
        data = resp.json()
        assert data["status"] == "ok"
        assert data["alerts_count"] == 1
        assert data["cancelled_count"] == 1
        assert ("90960", "2026-12-20") not in live_cache._cache
        assert ("virar", ("90960",), True) not in stations_router._BOARD_CACHE

    # Verify IST midnight rollover advances active_date & sync seq automatically
    future_ist = datetime.now(ist) + timedelta(days=2)
    rolled = sync_broker.check_daily_rollover(now_ist=future_ist)
    assert rolled is True
    assert sync_broker.active_date == future_ist.strftime("%Y-%m-%d")


@pytest.mark.anyio
async def test_local_station_board_verified_platforms_and_live_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from routers import stations as stations_router
    from services import platform_store

    stations_router._BOARD_CACHE.clear()
    platform_store._MEM_VOTES.clear()
    platform_store._MEM_CONSENSUS.clear()

    # Consensus verifies PF 5 for 90862 at VR after 5 independent user votes
    for idx in range(5):
        await platform_store.submit_contribution(
            train_no="90862",
            station_code="VR",
            user_id=f"dev_vr_{idx}",
            vote="correct",
            suggested_platform="5",
        )

    async def _fake_live(train_no: str, _today: str) -> Optional[Dict[str, Any]]:
        if train_no == "93036":
            return {
                "tn": "93036",
                "dl": "Right Time",
                "liveAvailable": True,
                "stops": [
                    {"s": "DRD", "n": "Dahanu Road", "sd": "19:05", "pf": "1", "p": "departed"},
                    {"s": "VR", "n": "Virar", "sa": "20:16", "sd": "20:16", "pf": "5", "p": "upcoming"},
                    {"s": "CCG", "n": "Churchgate", "sa": "21:35", "pf": "2", "p": "upcoming"},
                ],
            }
        if train_no == "93037":
            return {
                "tn": "93037",
                "dl": "6 min late",
                "liveAvailable": True,
                "stops": [
                    {"s": "CCG", "n": "Churchgate", "sd": "18:50", "pf": "3", "p": "departed"},
                    {"s": "VR", "n": "Virar", "sa": "20:20", "sd": "20:20", "pf": "-1", "p": "upcoming"},
                    {"s": "DRD", "n": "Dahanu Road", "sa": "21:45", "pf": None, "p": "upcoming"},
                ],
            }
        return None

    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _fake_live)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "93036,93037,90862,99999"},
        )
    assert resp.status_code == 200
    body = resp.json()
    assert body["stationCode"] == "VR"
    entries = body["entries"]

    assert entries["93036"]["platform"] == "5"
    assert entries["93036"]["origin"] == "Dahanu Road"
    assert entries["93036"]["destination"] == "Churchgate"
    assert entries["93036"]["status"] == "on_time"
    assert entries["93036"]["delayText"] == "On time"
    assert entries["93036"]["liveLocationText"] == "Between Dahanu Road - Virar"
    assert entries["93036"]["liveAvailable"] is True

    # Invalid `-1` platform from upstream must NEVER leak into `platform`
    # (93037 retains its verified scheduled Virar PF 4 while rejecting `-1`)
    assert entries["93037"]["platform"] != "-1"
    assert entries["93037"]["platform"] == "4"
    assert entries["93037"]["status"] == "delayed"
    assert entries["93037"]["delayMinutes"] == 6
    assert entries["93037"]["delayText"] == "6 min late"
    assert entries["93037"]["liveLocationText"] == "Between Churchgate - Virar, 6 min Late"

    # Verified consensus platform from platform_store populates `90862`
    assert entries["90862"]["platform"] == "5"
    assert "99999" not in entries

    # Helper checks: At station with delay, on-time, and not_started_yet
    assert (
        stations_router._build_local_live_location_text(
            {"liveAvailable": True},
            [
                {"s": "VR", "n": "Virar", "p": "departed"},
                {"s": "BA", "n": "Bandra", "p": "arrived"},
                {"s": "CCG", "n": "Churchgate", "p": "upcoming"},
            ],
            14,
        )
        == "At Bandra, 14 min Late"
    )
    assert (
        stations_router._build_local_live_location_text(
            {"liveAvailable": True},
            [
                {"s": "VR", "n": "Virar", "p": "departed"},
                {"s": "BSR", "n": "Vasai Road", "p": "arrived"},
                {"s": "CCG", "n": "Churchgate", "p": "upcoming"},
            ],
            None,
        )
        == "At Vasai Road"
    )
    assert (
        stations_router._build_local_live_location_text(
            {"liveAvailable": True, "liveStatusReason": "not_started_yet"},
            [{"s": "VR", "n": "Virar", "p": "not_departed"}],
            None,
        )
        is None
    )


@pytest.mark.anyio
async def test_fetch_live_raced_prefers_rich_railyatri_over_shallow_not_started_confirmtkt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from scrapers import sources

    shallow_confirmtkt = {
        "tn": "90852",
        "nm": "Train 90852",
        "cs": "BVI",
        "dl": "Right Time",
        "liveAvailable": True,
        "liveStatusReason": "not_started_yet",
        "msg": "Yet to start from Borivali",
        "src": "confirmtkt_ssr",
        "stops": [{"s": "BVI"}, {"s": "ADH"}, {"s": "BA"}, {"s": "DDR"}],
    }
    rich_railyatri = {
        "tn": "90852",
        "nm": "CHURCH GATE Slow",
        "cs": "BVI",
        "dl": "Right Time",
        "liveAvailable": True,
        "msg": "Departed Borivali",
        "src": "railyatri",
        "stops": [{"s": f"S{i}"} for i in range(23)],
    }

    async def _fast_confirmtkt() -> sources.SourceProbeResult:
        await asyncio.sleep(0.01)
        return sources.SourceProbeResult(
            source="confirmtkt_ssr",
            ok=True,
            status_code=200,
            latency_ms=10.0,
            stops_count=4,
            live_detected=True,
            current_station="BVI",
            payload=shallow_confirmtkt,
        )

    async def _slower_railyatri() -> sources.SourceProbeResult:
        await asyncio.sleep(0.08)
        return sources.SourceProbeResult(
            source="railyatri",
            ok=True,
            status_code=200,
            latency_ms=80.0,
            stops_count=23,
            live_detected=True,
            current_station="BVI",
            payload=rich_railyatri,
        )

    monkeypatch.setattr(
        sources,
        "_adapter_specs",
        lambda train_no, dt, for_debug=False: [
            ("confirmtkt_ssr", _fast_confirmtkt),
            ("railyatri", _slower_railyatri),
        ],
    )

    winner = await sources.fetch_live_raced("90852")
    assert winner is not None
    assert winner["src"] == "railyatri"
    assert winner["nm"] == "CHURCH GATE Slow"
    assert winner["msg"] == "Departed Borivali"


def test_confirmtkt_midroute_borivali_never_marked_not_started_and_railyatri_departed_distance() -> None:
    import json
    from scrapers.sources import _parse_confirmtkt_html, _parse_railyatri_or_next_data

    # 1. ConfirmTkt HTML where Vasai Road & Bhayandar lack passed CSS classes and Borivali is active
    # (90852 schedule starts at Virar, so Borivali is mid-route and must NEVER show Yet to start from Borivali)
    ctkt_mid_html = """
    <html>
      <div class="_station_1">Vasai Road Right Time Day 1 02-Dec 19:39 Right Time</div>
      <div class="_station_1">Bhayandar Right Time Day 1 02-Dec 19:53 Right Time</div>
      <div class="_station_1 _stationCurrent_1">Borivali Right Time Day 1 02-Dec 20:13 Right Time</div>
      <div class="_station_1">Andheri Right Time Day 1 02-Dec 20:52 Right Time</div>
    </html>
    """
    parsed_ct = _parse_confirmtkt_html(ctkt_mid_html, "90852")
    assert parsed_ct is not None
    assert parsed_ct.get("liveStatusReason") != "not_started_yet"
    assert "Yet to start" not in (parsed_ct.get("statusMessage") or "")
    assert parsed_ct["stops"][0]["p"] == "departed"
    assert parsed_ct["stops"][1]["p"] == "departed"
    bvi = next(s for s in parsed_ct["stops"] if s["s"] == "BVI")
    assert bvi["p"] in ("arrived", "departed")
    assert parsed_ct["statusMessage"] in ("Arrived Borivali", "Departed Borivali")

    # 2. RailYatri with status='D' (departed Borivali) and ahead_distance=3 emits 'departed' stop and '3 km to Dahisar'
    ry_payload = {
        "props": {
            "pageProps": {
                "ltsData": {
                    "success": True,
                    "train_name": "VR-CCG Slow",
                    "current_station_code": "BVI",
                    "current_station_name": "BORIVALI",
                    "status": "D",
                    "ahead_distance": 3,
                    "cur_stn_sta": "20:13",
                    "cur_stn_std": "20:14",
                    "eta": "20:13",
                    "etd": "20:14",
                    "delay": 0,
                    "previous_stations": [
                        {"station_code": "BSR", "station_name": "VASAI ROAD", "sta": "19:39", "std": "19:40", "distance_from_source": 10},
                        {"station_code": "BYR", "station_name": "BHAYANDAR", "sta": "19:53", "std": "19:54", "distance_from_source": 18},
                    ],
                    "upcoming_stations": [
                        {"station_code": "DIC", "station_name": "DAHISAR", "sta": "20:19", "std": "20:20", "distance_from_source": 29},
                    ],
                }
            }
        }
    }
    parsed_ry = _parse_railyatri_or_next_data(
        f'<html><script id="__NEXT_DATA__">{json.dumps(ry_payload)}</script></html>',
        "90852",
    )
    assert parsed_ry is not None
    assert parsed_ry["statusMessage"] == "3 km to Dahisar"
    bvi_ry = next(s for s in parsed_ry["stops"] if s["s"] == "BVI")
    assert bvi_ry["p"] == "departed"


@pytest.mark.anyio
async def test_completed_journey_preserved_across_feed_drop_and_date_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    mode = {"feed": "completed_dec2"}

    async def _fake_raced(train_no: str, journey_dt: Any = None) -> Optional[Dict[str, Any]]:
        date_str = journey_dt.strftime("%Y-%m-%d") if journey_dt else ""
        calls.append(f"{train_no}@{date_str}:{mode['feed']}")
        if mode["feed"] == "completed_dec2" and date_str == "2026-12-02":
            return {
                "tn": train_no,
                "nm": "MUMBAI CENTRAL - AHMEDABAD",
                "dl": "11 min late",
                "cs": "BVI",
                "lu": "2026-12-02T15:16:00+05:30",
                "status": "late",
                "liveAvailable": True,
                "liveStatusReason": "destination_reached",
                "journeyDate": "2026-12-02",
                "statusMessage": "Arrived Borivali",
                "source": "railyatri",
                "stops": [
                    {"s": "MMCT", "n": "Mumbai Central", "sa": "13:42", "sd": "13:42", "aa": "13:42", "ad": "13:42", "p": "departed"},
                    {"s": "BVI", "n": "Borivali", "sa": "15:05", "sd": "15:05", "aa": "15:16", "ad": None, "p": "destination_reached"},
                ],
            }
        if mode["feed"] == "dropped":
            return None
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _fake_raced)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/api/express/live/12951", params={"date": "2026-12-02"})
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["liveAvailable"] is True
        assert b1["journeyCompleted"] is True
        assert b1["statusMessage"] == "Arrived Borivali"

        # Upstream feed stops completely & manual refresh runs -> preserved!
        mode["feed"] = "dropped"
        r2 = await client.get(
            "/api/express/live/12951",
            params={"date": "2026-12-02", "refresh": "true"},
        )
        assert r2.status_code == 200
        b2 = r2.json()
        assert b2["liveAvailable"] is True
        assert b2["journeyCompleted"] is True
        assert b2["statusMessage"] == "Arrived Borivali"
        assert b2["lu"] == "2026-12-02T15:16:00+05:30"

        # Next service day (Dec 3) must NOT inherit Dec 2 completed journey
        r3 = await client.get("/api/express/live/12951", params={"date": "2026-12-03"})
        assert r3.status_code == 200
        b3 = r3.json()
        assert b3.get("journeyCompleted") is not True
        assert b3["journeyDate"] == "2026-12-03"
        assert b3["liveAvailable"] is False

        # Re-checking Dec 2 still retains completed journey independently
        r4 = await client.get("/api/express/live/12951", params={"date": "2026-12-02"})
        assert r4.status_code == 200
        b4 = r4.json()
        assert b4["liveAvailable"] is True
        assert b4["journeyCompleted"] is True
        assert b4["statusMessage"] == "Arrived Borivali"


@pytest.mark.anyio
async def test_unconfirmed_elapsed_schedule_shows_passed_status_never_arrived(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _always_none(train_no: str, journey_dt: Any = None) -> Optional[Dict[str, Any]]:
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _always_none)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Query an elapsed service date with zero live confirmation
        resp = await client.get("/api/express/live/12951", params={"date": "2026-11-20"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["liveAvailable"] is False
    assert body.get("journeyCompleted") is not True
    assert body.get("liveStatusReason") == "scheduled_arrival_passed"
    assert body.get("statusMessage") == "Scheduled arrival time passed • Live confirmation unavailable"
    assert body["stops"][-1]["p"] == "upcoming"


@pytest.mark.anyio
async def test_station_platforms_config_and_mismatched_route_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from routers import stations as stations_router
    from services import platform_store

    stations_router._BOARD_CACHE.clear()
    platform_store._MEM_VOTES.clear()
    platform_store._MEM_CONSENSUS.clear()

    async def _fake_live(train_no: str, _today: str) -> Optional[Dict[str, Any]]:
        if train_no == "90012":
            # Stale legacy route missing Virar completely (must NOT corrupt Virar origin!)
            return {
                "tn": "90012",
                "dl": "Right Time",
                "liveAvailable": True,
                "stops": [
                    {"s": "NSP", "n": "Nalla Sopara", "sd": "03:40", "pf": "1", "p": "upcoming"},
                    {"s": "BVI", "n": "Borivali", "sa": "04:11", "pf": "2", "p": "upcoming"},
                ],
            }
        if train_no == "90006":
            return {
                "tn": "90006",
                "dl": "Right Time",
                "liveAvailable": True,
                "stops": [
                    {"s": "VR", "n": "Virar", "sd": "03:25", "pf": "3", "p": "upcoming"},
                    {"s": "CCG", "n": "Churchgate", "sa": "05:05", "pf": "2", "p": "upcoming"},
                ],
            }
        return None

    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _fake_live)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        vr_cfg = await client.get("/api/stations/platforms", params={"station": "Virar"})
        ccg_cfg = await client.get("/api/stations/platforms", params={"station": "Churchgate"})
        board = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "90006,90012"},
        )

    assert vr_cfg.status_code == 200
    assert vr_cfg.json()["platformCount"] == 8
    assert vr_cfg.json()["platforms"] == ["1", "2", "3", "4", "5", "6", "7", "8"]

    assert ccg_cfg.status_code == 200
    assert ccg_cfg.json()["platformCount"] == 4
    assert ccg_cfg.json()["platforms"] == ["1", "2", "3", "4"]

    assert board.status_code == 200
    bjson = board.json()
    assert bjson["platformCount"] == 8
    assert bjson["platforms"] == ["1", "2", "3", "4", "5", "6", "7", "8"]
    entries = bjson["entries"]
    assert entries["90006"]["platform"] == "3"
    assert entries["90006"]["origin"] == "Virar"
    # Stale 90012 route missing VR must NOT leak NSP platform or Nalla Sopara origin
    assert "90012" not in entries


@pytest.mark.anyio
async def test_supabase_alerts_header_fix_and_full_stats_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime, timezone
    from services import alerts_store, celltower_store

    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "eyJ_test_service_key")

    seen_headers: list[Dict[str, str]] = []

    class _FakeResp:
        def __init__(self, status_code: int, payload: Any, content_range: str = "0-0/0") -> None:
            self.status_code = status_code
            self._payload = payload
            self.headers = {"content-range": content_range}
            self.text = str(payload)

        def json(self) -> Any:
            return self._payload

    class _FakeClient:
        async def get(self, url: str, **kwargs: Any) -> _FakeResp:
            seen_headers.append(kwargs.get("headers") or {})
            if url.endswith("/rest/v1/railway_alerts") and "is_active" in (kwargs.get("params") or {}):
                return _FakeResp(
                    200,
                    [
                        {
                            "id": "sb-alert-1",
                            "title": "Western Railway Suburban Block Advisory",
                            "published_at": "2026-12-03T06:00:00+00:00",
                            "summary": "Scheduled maintenance advisory.",
                            "sections": [],
                            "category": "locals",
                            "priority": 30,
                        }
                    ],
                )
            counts = {
                "cell_tower_locations": "0-0/42",
                "cell_tower_reports": "0-0/105",
                "platform_contributions": "0-0/17",
                "platform_consensus": "0-0/6",
                "railway_alerts": "0-0/3",
            }
            for t, cr in counts.items():
                if url.endswith(f"/rest/v1/{t}"):
                    return _FakeResp(200, [{"id": 1}], content_range=cr)
            return _FakeResp(404, {})

    monkeypatch.setattr(alerts_store, "get_http_client", lambda: _FakeClient())
    monkeypatch.setattr(celltower_store, "get_http_client", lambda: _FakeClient())

    alerts = await alerts_store._fetch_supabase_alerts(datetime.now(timezone.utc))
    assert alerts is not None and len(alerts) == 1
    assert alerts[0]["id"] == "sb-alert-1"
    assert alerts[0]["origin"] == "supabase"
    assert alerts_store.get_last_supabase_error() is None
    assert seen_headers[0]["apikey"] == "eyJ_test_service_key"
    assert seen_headers[0]["Authorization"] == "Bearer eyJ_test_service_key"

    diag = await celltower_store.get_diagnostics()
    assert diag["supabase_configured"] is True
    assert diag["supabase_tables_ready"] is True
    assert diag["supabase_locations_count"] == 42
    assert diag["supabase_reports_count"] == 105
    assert diag["supabase_platform_contributions_count"] == 17
    assert diag["supabase_platform_consensus_count"] == 6
    assert diag["supabase_railway_alerts_count"] == 3
    assert diag["last_error"] is None

    # Non-200 HTTP from railway_alerts must record diagnostic error instead of failing silently
    class _FailingAlertsClient(_FakeClient):
        async def get(self, url: str, **kwargs: Any) -> _FakeResp:
            if url.endswith("/rest/v1/railway_alerts") and "is_active" in (kwargs.get("params") or {}):
                return _FakeResp(500, "permission denied")
            return await super().get(url, **kwargs)

    monkeypatch.setattr(alerts_store, "get_http_client", lambda: _FailingAlertsClient())
    failed = await alerts_store._fetch_supabase_alerts(datetime.now(timezone.utc))
    assert failed is None
    assert "railway_alerts HTTP 500" in (alerts_store.get_last_supabase_error() or "")


@pytest.mark.anyio
async def test_celltower_auto_seed_beacondb_then_opencellid_and_persist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services import celltower_store

    celltower_store._CELL_AGG.clear()
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "eyJ_test_service_key")
    monkeypatch.setenv("OPENCELLID_KEY", "pk.test_ocid_token")

    sb_rows: Dict[tuple[int, int, int, int], Dict[str, Any]] = {}
    calls: list[str] = []

    class _Resp:
        def __init__(self, status_code: int, body: Any) -> None:
            self.status_code = status_code
            self._body = body
            self.text = str(body)

        def json(self) -> Any:
            return self._body

    class _MockClient:
        async def get(self, url: str, **kwargs: Any) -> _Resp:
            params = kwargs.get("params") or {}
            if url.endswith("/rest/v1/cell_tower_locations"):
                k = (
                    int(str(params["mcc"]).replace("eq.", "")),
                    int(str(params["mnc"]).replace("eq.", "")),
                    int(str(params["lac"]).replace("eq.", "")),
                    int(str(params["cell_id"]).replace("eq.", "")),
                )
                row = sb_rows.get(k)
                return _Resp(200, [row] if row else [])
            if url == "https://opencellid.org/cell/get":
                calls.append(f"ocid:{params['cellid']}")
                assert params["key"] == "pk.test_ocid_token"
                if params["cellid"] == "777002":
                    # Bandra station area
                    return _Resp(200, {"lat": 19.0544, "lon": 72.8402})
                return _Resp(200, {"error": "Cell not found"})
            return _Resp(404, {})

        async def post(self, url: str, **kwargs: Any) -> _Resp:
            body = kwargs.get("json") or {}
            if url.endswith("/rest/v1/cell_tower_locations"):
                k = (
                    int(body["mcc"]),
                    int(body["mnc"]),
                    int(body["lac"]),
                    int(body["cell_id"]),
                )
                sb_rows[k] = dict(body)
                return _Resp(201, [body])
            if url == "https://beacondb.net/v1/geolocate":
                assert body.get("considerIp") is False
                ct = body["cellTowers"][0]
                assert ct.get("radioType") in ("lte", "gsm", "wcdma", "nr")
                calls.append(f"beacon:{ct['cellId']}")
                if ct["cellId"] == 777001:
                    # Virar station area
                    return _Resp(200, {"location": {"lat": 19.4544, "lng": 72.8117}})
                return _Resp(404, {"error": {"code": 404}})
            return _Resp(404, {})

    monkeypatch.setattr(celltower_store, "get_http_client", lambda: _MockClient())

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Miss in Supabase -> hits BeaconDB -> persists to Supabase -> cached on repeat lookup
        r1 = await client.get(
            "/api/celltower/lookup",
            params={"mcc": 405, "mnc": 861, "lac": 1200, "cell_id": 777001, "radio_type": "LTE"},
        )
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["storage"] == "supabase_rest+beacondb"
        assert d1["nearest_station"] is not None
        assert (405, 861, 1200, 777001) in sb_rows

        r1_cached = await client.get(
            "/api/celltower/lookup",
            params={"mcc": 405, "mnc": 861, "lac": 1200, "cell_id": 777001},
        )
        assert r1_cached.status_code == 200
        assert r1_cached.json()["storage"] == "supabase_rest"

        # 2. BeaconDB miss -> falls back to OpenCelliD -> persists to Supabase
        r2 = await client.get(
            "/api/celltower/lookup",
            params={"mcc": 404, "mnc": 20, "lac": 1300, "cell_id": 777002, "radio_type": "LTE"},
        )
        assert r2.status_code == 200
        assert r2.json()["storage"] == "supabase_rest+opencellid"
        assert (404, 20, 1300, 777002) in sb_rows

        # 3. Unknown tower everywhere -> clean 404
        r3 = await client.get(
            "/api/celltower/lookup",
            params={"mcc": 404, "mnc": 20, "lac": 1300, "cell_id": 777999, "radio_type": "LTE"},
        )
        assert r3.status_code == 404

    assert calls == ["beacon:777001", "beacon:777002", "ocid:777002", "beacon:777999", "ocid:777999"]


def test_seed_celltowers_bbox_mode_and_kaggle_mls_zip(tmp_path: Any) -> None:
    import zipfile
    from scripts.seed_celltowers import extract_railway_towers

    zip_path = tmp_path / "india_kaggle_towers.zip"
    csv_body = (
        "radio,mcc,mnc,lac,cellid,lat,lon,samples\n"
        "LTE,405,861,101,880001,19.4545,72.8118,12\n"   # Inside India bbox & <= 2km from Virar -> KEEP
        "LTE,404,20,101,880002,19.0000,74.5000,8\n"     # Far off railway corridor -> DROP
        "LTE,310,410,101,880003,19.4545,72.8118,5\n"    # Non-India MCC -> DROP
        "LTE,405,861,101,880004,1.0000,72.8118,5\n"     # Outside India bbox -> DROP
    )
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("india_cells.csv", csv_body)

    matched = extract_railway_towers(zip_path, radius_km=2.0, mode="bbox")
    assert len(matched) == 1
    assert matched[0]["cell_id"] == 880001
    assert matched[0]["mcc"] == 405


@pytest.mark.anyio
async def test_popular_trains_rolling_window_and_curated_fallback(monkeypatch: Any) -> None:
    from datetime import datetime, timedelta, timezone
    from services import popularity_store

    popularity_store.reset_for_tests()
    monkeypatch.setattr(popularity_store, "_supabase_config", lambda: None)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Empty search history -> curated fallback with zero fake live fields or duplicates
        r_empty = await client.get("/api/express/popular", params={"limit": 8})
        assert r_empty.status_code == 200
        d_empty = r_empty.json()
        assert d_empty["source"] == "curated_fallback"
        assert 5 <= len(d_empty["trains"]) <= 10
        tns = [t["tn"] for t in d_empty["trains"]]
        assert len(tns) == len(set(tns))
        for t in d_empty["trains"]:
            assert t["liveAvailable"] is False
            assert t["cs"] is None
            assert t["dl"] == "Scheduled"

        # 2. Record rolling-window activity + stale old events outside 7d window
        now_utc = datetime.now(timezone.utc)
        old_utc = now_utc - timedelta(days=20)
        for _ in range(10):
            popularity_store.record_search_event("12951", searched_at=old_utc, schedule_supabase=False)
        for _ in range(4):
            popularity_store.record_search_event("19015", searched_at=now_utc, schedule_supabase=False)
        for _ in range(2):
            popularity_store.record_search_event("22927", searched_at=now_utc, schedule_supabase=False)

        r_log = await client.post("/api/express/search-log", json={"train_no": "19015"})
        assert r_log.status_code == 200
        assert r_log.json()["recorded"] is True

        r_ranked = await client.get(
            "/api/express/popular",
            params={"window_hours": 168, "limit": 8, "refresh": "true"},
        )
        assert r_ranked.status_code == 200
        d_ranked = r_ranked.json()
        assert d_ranked["source"] == "mixed"
        ranked_tns = [t["tn"] for t in d_ranked["trains"]]
        assert ranked_tns[0] == "19015"
        assert d_ranked["trains"][0]["searchCount"] == 5
        assert ranked_tns[1] == "22927"
        assert d_ranked["trains"][1]["searchCount"] == 2
        assert len(ranked_tns) == len(set(ranked_tns))


@pytest.mark.anyio
async def test_live_running_trains_verified_only_and_rejects_stale(monkeypatch: Any) -> None:
    from datetime import datetime, timedelta, timezone
    from services import popularity_store

    popularity_store.reset_for_tests()
    live_cache.clear()
    now_ist = datetime.now(timezone(timedelta(hours=5, minutes=30)))

    async def _mock_fetch(train_no: str, _journey_dt: Any) -> Optional[Dict[str, Any]]:
        if train_no == "12951":
            return {
                "tn": "12951",
                "nm": "Mumbai Central - New Delhi Tejas Rajdhani Express",
                "dl": "12 min late",
                "cs": "KOTA",
                "lu": now_ist.isoformat(),
                "status": "late",
                "liveAvailable": True,
                "stops": [
                    {"s": "MMCT", "n": "Mumbai Central", "p": "departed"},
                    {"s": "KOTA", "n": "Kota Jn", "p": "arrived"},
                    {"s": "NDLS", "n": "New Delhi", "p": "upcoming"},
                ],
            }
        if train_no == "12952":
            # Stale (> 6 hours old) -> must be excluded from homepage live running
            return {
                "tn": "12952",
                "nm": "New Delhi - Mumbai Central Tejas Rajdhani Express",
                "dl": "Right Time",
                "cs": "BRC",
                "lu": (now_ist - timedelta(hours=10)).isoformat(),
                "status": "on_time",
                "liveAvailable": True,
                "stops": [
                    {"s": "NDLS", "n": "New Delhi", "p": "departed"},
                    {"s": "MMCT", "n": "Mumbai Central", "p": "upcoming"},
                ],
            }
        # Static / unavailable -> must be excluded
        return None

    monkeypatch.setattr(popularity_store, "fetch_live_raced", _mock_fetch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_live = await client.get(
            "/api/express/live-running",
            params={"limit": 6, "trains": "12951,12952,12301"},
        )
        assert r_live.status_code == 200
        d_live = r_live.json()
        assert d_live["liveAvailable"] is True
        assert [t["tn"] for t in d_live["trains"]] == ["12951"]
        assert d_live["trains"][0]["currentStationName"] == "Kota Jn"

        # Upstream completely unavailable -> honest empty unavailable state
        async def _mock_none(_train_no: str, _journey_dt: Any) -> Optional[Dict[str, Any]]:
            return None

        live_cache.clear()
        monkeypatch.setattr(popularity_store, "fetch_live_raced", _mock_none)
        r_unavail = await client.get(
            "/api/express/live-running",
            params={"limit": 6, "refresh": "true"},
        )
        assert r_unavail.status_code == 200
        d_unavail = r_unavail.json()
        assert d_unavail["liveAvailable"] is False
        assert d_unavail["trains"] == []
        assert d_unavail["unavailableReason"] == "live_status_unavailable"
        assert "no-store" in r_unavail.headers.get("cache-control", "").lower()


@pytest.mark.anyio
async def test_beacondb_unknown_radio_fallback_and_alerts_safe_unpack(monkeypatch: Any) -> None:
    from datetime import datetime, timezone
    from services import alerts_store, celltower_store

    # 1. Verify alerts_store safely handles missing Supabase env without TypeError
    monkeypatch.setattr(alerts_store, "_supabase_config", lambda: None)
    assert await alerts_store._fetch_supabase_alerts(datetime.now(timezone.utc)) is None

    # 2. Verify BeaconDB unknown radio_type defaults to 'lte' then falls back cleanly to 'gsm'
    seen_radios: list[str] = []

    class _Resp:
        def __init__(self, code: int, payload: Any) -> None:
            self.status_code = code
            self._payload = payload
            self.text = ""

        def json(self) -> Any:
            return self._payload

    class _MockClient:
        async def post(self, url: str, headers: Any = None, json: Any = None, **kwargs: Any) -> _Resp:
            rt = json["cellTowers"][0].get("radioType")
            seen_radios.append(str(rt))
            if rt == "gsm":
                return _Resp(200, {"location": {"lat": 19.4544, "lng": 72.8117}})
            return _Resp(404, {"error": {"code": 404}})

    monkeypatch.setattr(celltower_store, "get_http_client", lambda: _MockClient())
    resolved = await celltower_store._resolve_via_beacondb(404, 20, 1200, 888111, radio_type=None)
    assert resolved == (19.4544, 72.8117, "beacondb")
    assert seen_radios == ["lte", "gsm"]


def test_station_resolver_xx_cabins_12952_and_status_messages() -> None:
    from scrapers.sources import _enrich_payload
    from services.station_resolver import resolve_station, rewrite_message_station_names

    # 1. Verify all 12952 corridor stations + XX-BTEC resolve cleanly
    expected = {
        "SWM": ("Sawai Madhopur", "station"),
        "BTE": ("Bharatpur Junction", "station"),
        "BXN": ("Bayana Junction", "station"),
        "SWAR": ("Sewar", "station"),
        "JCU": ("Jaicholi", "station"),
        "PNGR": ("Pingora", "station"),
        "KEV": ("Kela Devi", "station"),
        "SABD": ("Salabad", "station"),
        "XX-BTEC": ("Bharatpur Chord Cabin", "cabin"),
        "XX-ANK": ("Ankai Bypass Cabin", "cabin"),
        "XX-BSPY": ("Bilaspur Goods Yard", "yard"),
    }
    for code, (name, st_type) in expected.items():
        res = resolve_station(code, api_name=code)
        assert res.display_name == name
        assert res.station_type == st_type
        assert res.code == code

    # Unknown XX- code must NOT blindly strip XX- or invent a town name
    unk = resolve_station("XX-ZZZ9")
    assert unk.display_name == "Operational Point (XX-ZZZ9)"
    assert unk.station_type == "cabin"

    # 2. Message rewriting expands raw station codes
    assert (
        rewrite_message_station_names("Delayed by 5 minutes at SWM")
        == "Delayed by 5 minutes at Sawai Madhopur"
    )
    assert rewrite_message_station_names("Passing XX-BTEC") == "Passing Bharatpur Chord Cabin"
    assert rewrite_message_station_names("Arrived BTE") == "Arrived Bharatpur Junction"

    # 3. Full payload build for 12952 keeps XX-BTEC internally while emitting full names & stType
    payload = _enrich_payload(
        train_no="12952",
        train_name="New Delhi - Mumbai Central Tejas Rajdhani Express",
        delay_text="5 min late",
        stops=[
            {"s": "BTE", "n": "BTE", "sa": "18:10", "sd": "18:10", "km": 176, "p": "departed", "ns": True},
            {"s": "XX-BTEC", "n": "Xx-btec", "sa": "18:14", "sd": "18:14", "km": 178, "p": "departed", "ns": True},
            {"s": "SWM", "n": "SWM", "sa": "19:54", "sd": "19:54", "km": 360, "p": "passing", "ns": True},
        ],
        current_station="SWM",
        status_message="Passing SWM",
        live_available=True,
        source_name="test",
    )
    assert payload is not None
    assert payload["currentStationName"] == "Sawai Madhopur"
    assert payload["statusMessage"] == "Passing Sawai Madhopur"
    assert [s["s"] for s in payload["stops"]] == ["BTE", "XX-BTEC", "SWM"]
    assert [s["n"] for s in payload["stops"]] == [
        "Bharatpur Junction",
        "Bharatpur Chord Cabin",
        "Sawai Madhopur",
    ]
    assert payload["stops"][1]["stType"] == "cabin"


def test_railradar_parser_guards_stale_predicted_date_mismatch_and_local_fallback() -> None:
    import json

    from scrapers.sources import (
        _is_valid_payload_for_train,
        _parse_railradar_live,
        _parse_stale_minutes,
    )
    from services.store import store

    store.ensure_loaded()

    # 1. Valid real-time local train (94136 Virar -> Churchgate AC Fast Local)
    rr_94136 = json.dumps({
        "success": True,
        "data": {
            "trainNumber": "94136",
            "trainName": "Virar - Churchgate Local",
            "startDate": "2026-12-03",
            "lastUpdatedAt": "2026-12-03T21:29:41+05:30",
            "status": "running",
            "isLive": True,
            "trackingMode": "real-time",
            "delayMinutes": 24,
            "currentLocation": {
                "stationCode": "BVI",
                "stationName": "Borivali",
                "sequence": 4,
                "status": "at-station",
                "distanceFromOriginKm": 25.9,
            },
            "nextHalt": {"stationCode": "ADH", "stationName": "Andheri", "distance": 38.3},
            "route": [
                {"sequence": 1, "stationCode": "VR", "stationName": "Virar", "isHalt": True, "status": "departed", "scheduledDeparture": "2026-12-03T20:29:00+05:30", "platform": "1", "distance": 0},
                {"sequence": 2, "stationCode": "NSP", "stationName": "Nalla Sopara", "isHalt": True, "status": "departed", "scheduledArrival": "2026-12-03T20:36:00+05:30", "scheduledDeparture": "2026-12-03T20:37:00+05:30", "actualArrival": "2026-12-03T20:52:00+05:30", "provenance": "observed", "platform": "2", "distance": 4.2},
                {"sequence": 3, "stationCode": "KILE", "stationName": "Kandivali", "isHalt": False, "status": "departed", "scheduledArrival": "2026-12-03T21:10:00+05:30", "scheduledDeparture": "2026-12-03T21:10:00+05:30", "distance": 28.7},
                {"sequence": 4, "stationCode": "BVI", "stationName": "Borivali", "isHalt": True, "status": "at-station", "scheduledArrival": "2026-12-03T21:06:00+05:30", "scheduledDeparture": "2026-12-03T21:07:00+05:30", "actualArrival": "2026-12-03T21:30:00+05:30", "provenance": "observed", "platform": "5", "distance": 25.9},
                {"sequence": 5, "stationCode": "CCG", "stationName": "Churchgate", "isHalt": True, "status": "upcoming", "scheduledArrival": "2026-12-03T21:53:00+05:30", "actualArrival": "2026-12-03T22:17:00+05:30", "provenance": "predicted", "distance": 60.2},
            ],
        },
    })
    parsed = _parse_railradar_live(rr_94136, "94136", expected_date_key="2026-12-03")
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    assert parsed["cs"] == "BVI"
    assert parsed["dl"] == "24 min late"
    assert parsed["stops"][2]["ns"] is True
    assert parsed["stops"][4]["aa"] is None  # predicted ETA never stored as actual arrival
    assert _is_valid_payload_for_train("94136", parsed) is True

    # 2. Fake-location protection: trackingMode='none' + 0 observed stops cannot emit liveAvailable=True
    fake_running = json.loads(rr_94136)
    fake_running["data"]["trackingMode"] = "none"
    for r in fake_running["data"]["route"]:
        r["provenance"] = "predicted"
    parsed_fake = _parse_railradar_live(json.dumps(fake_running), "94136", expected_date_key="2026-12-03")
    assert parsed_fake is not None
    assert parsed_fake["liveAvailable"] is False
    assert parsed_fake["liveStatusReason"] == "awaiting_live_update"

    # 3. Date mismatch protection: 2026-12-04 instance rejected for 2026-12-03 query
    parsed_wrong_date = _parse_railradar_live(rr_94136, "94136", expected_date_key="2026-12-02")
    assert parsed_wrong_date is not None
    assert parsed_wrong_date["liveAvailable"] is False
    assert parsed_wrong_date["liveStatusReason"] == "not_running_on_date"

    # 4. Local timetable mismatch guard: rejects legacy 20:30 run for 91000 (22:55 Virar local)
    bad_local = dict(parsed)
    bad_local["stops"] = [dict(s) for s in parsed["stops"]]
    bad_local["stops"][0]["sd"] = "16:10"
    assert _is_valid_payload_for_train("94136", bad_local) is False

    # 5. Stale parser + local static fallback (no 404 for 94136 / 94132)
    assert _parse_stale_minutes("As of 9 hrs 2 mins ago") == 542
    assert _parse_stale_minutes("As of 6 mins ago") == 6
    static_94136 = store.build_static_status("94136")
    assert static_94136 is not None
    assert static_94136["tn"] == "94136"
    assert len(static_94136["stops"]) >= 10
    static_94132 = store.build_static_status("94132")
    assert static_94132 is not None
    assert static_94132["tn"] == "94132"


def test_fetch_live_raced_prefers_fresh_railradar_over_stale_railyatri_and_unverified_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from scrapers import sources

    stale_ry = {
        "tn": "20901",
        "nm": "Vande Bharat",
        "cs": "KHDB",
        "lu": "As of 9 hrs 2 mins ago",
        "dl": "7 min late",
        "liveAvailable": True,
        "source": "railyatri",
        "_stale_minutes": 542,
        "stops": [
            {"s": "MMCT", "n": "Mumbai Central", "p": "departed"},
            {"s": "KHDB", "n": "Khambhat", "p": "arrived"},
            {"s": "GNC", "n": "Gandhinagar", "p": "upcoming"},
        ],
    }
    fresh_rr = {
        "tn": "20901",
        "nm": "Vande Bharat",
        "cs": "GNC",
        "lu": "2026-12-03T12:26:52+05:30",
        "dl": "Right Time",
        "liveAvailable": True,
        "journeyCompleted": True,
        "liveStatusReason": "destination_reached",
        "source": "railradar",
        "stops": [
            {"s": "MMCT", "n": "Mumbai Central", "p": "departed"},
            {"s": "GNC", "n": "Gandhinagar", "p": "destination_reached"},
        ],
    }

    async def _ry() -> sources.SourceProbeResult:
        return sources.SourceProbeResult(
            source="railyatri",
            ok=True,
            status_code=200,
            latency_ms=10.0,
            stops_count=3,
            live_detected=True,
            payload=stale_ry,
        )

    async def _rr() -> sources.SourceProbeResult:
        await asyncio.sleep(0.05)
        return sources.SourceProbeResult(
            source="railradar",
            ok=True,
            status_code=200,
            latency_ms=50.0,
            stops_count=2,
            live_detected=True,
            payload=fresh_rr,
        )

    async def _run_cases() -> None:
        monkeypatch.setattr(sources, "_adapter_specs", lambda tn, dt, for_debug=False: [("railyatri", _ry), ("railradar", _rr)])
        res = await sources.fetch_live_raced("20901")
        assert res is not None
        assert res["source"] == "railradar"
        assert res["cs"] == "GNC"
        assert "_stale_minutes" not in res

        # Unverified cancel from railradar must NOT preempt active confirmtkt_ssr running train (e.g. 22927)
        unverified_cancel = {
            "tn": "22927",
            "nm": "Lok Shakti Express",
            "dl": "Cancelled",
            "liveAvailable": False,
            "liveStatusReason": "cancelled",
            "source": "railradar",
            "_unverified_cancel": True,
            "stops": [
                {"s": "BDTS", "n": "Bandra Terminus", "p": "upcoming"},
                {"s": "ADI", "n": "Ahmedabad", "p": "upcoming"},
            ],
        }
        live_ctkt = {
            "tn": "22927",
            "nm": "Lok Shakti Express",
            "cs": "SAH",
            "dl": "20 min late",
            "liveAvailable": True,
            "source": "confirmtkt_ssr",
            "stops": [
                {"s": "BDTS", "n": "Bandra Terminus", "p": "departed"},
                {"s": "SAH", "n": "Saphale", "p": "arrived"},
                {"s": "ADI", "n": "Ahmedabad", "p": "upcoming"},
            ],
        }

        async def _rr_cancel() -> sources.SourceProbeResult:
            return sources.SourceProbeResult(
                source="railradar",
                ok=False,
                status_code=200,
                latency_ms=10.0,
                stops_count=2,
                authoritative=False,
                payload=unverified_cancel,
            )

        async def _ctkt_live() -> sources.SourceProbeResult:
            await asyncio.sleep(0.05)
            return sources.SourceProbeResult(
                source="confirmtkt_ssr",
                ok=True,
                status_code=200,
                latency_ms=50.0,
                stops_count=3,
                live_detected=True,
                payload=live_ctkt,
            )

        monkeypatch.setattr(sources, "_adapter_specs", lambda tn, dt, for_debug=False: [("railradar", _rr_cancel), ("confirmtkt_ssr", _ctkt_live)])
        res2 = await sources.fetch_live_raced("22927")
        assert res2 is not None
        assert res2["liveAvailable"] is True
        assert res2["source"] == "confirmtkt_ssr"
        assert res2["cs"] == "SAH"

    asyncio.run(_run_cases())


def test_alerts_strict_operational_filter_rejects_news_keeps_blocks() -> None:
    from datetime import datetime, timezone
    from services import alerts_store

    # 1. Generic news, politics, stocks/IPO, tenders, commentary, and no-impact stories MUST be rejected
    rejected = [
        (
            "Railway Minister speaks on Vande Bharat expansion in Lok Sabha",
            "Minister vows to double train coaches across India.",
        ),
        (
            "IRCTC quarterly earnings jump 18%, share price gains after dividend",
            "Brokerage raises target price on railway PSU stock.",
        ),
        (
            "RVNL wins Rs 500 crore railway tender for track electrification",
            "Order book strengthens after bidding closure.",
        ),
        (
            "Probe ordered into goods train derailment; ex-gratia compensation announced",
            "Opposition slams government in parliament over safety.",
        ),
        (
            "Palace on Wheels heritage train named top luxury train experience",
            "A feature story on scenic Indian Railways tourism packages.",
        ),
        (
            "Central Railway installs new escalators at Thane station",
            "Daily commuters at Mumbai suburban station welcome new foot overbridge.",
        ),
    ]
    for title, desc in rejected:
        assert alerts_store._is_indian_railway_alert(title, desc) is False, title

    # 2. Genuine travel-impacting Indian Railway / Suburban / Metro operational alerts MUST pass
    accepted = [
        (
            "Central Railway Sunday Mega Block between CSMT and Kalyan",
            "Main Line services cancelled and diverted during 5-hour power block.",
        ),
        (
            "Western Railway cancels 6 trains due to night traffic block at Virar",
            "12952 Rajdhani Express and local trains rescheduled or short-terminated.",
        ),
        (
            "Konkan Railway trains diverted due to heavy waterlogging; special train announced",
            "Passengers advised of platform change at Panvel.",
        ),
        (
            "Harbour Line local services delayed after signal failure near Wadala",
            "Late running by 20 minutes; few services short-originated.",
        ),
    ]
    for title, desc in accepted:
        assert alerts_store._is_indian_railway_alert(title, desc) is True, title

    # 3. >7 days old RSS items are marked is_outdated=True so Home banner filters them out
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>Sunday Mega Block on Western Railway Virar corridor - Western Railway</title>
        <link>https://wr.indianrailways.gov.in/notice/1</link>
        <pubDate>Tue, 01 Dec 2026 09:00:00 GMT</pubDate>
        <description>Trains short-terminated between Borivali and Virar.</description>
      </item>
      <item>
        <title>Central Railway Mega Block notification - Central Railway</title>
        <link>https://cr.indianrailways.gov.in/notice/2</link>
        <pubDate>Mon, 23 Nov 2026 08:00:00 GMT</pubDate>
        <description>Harbour Line power block.</description>
      </item>
      <item>
        <title>IRCTC IPO &amp; Q3 quarterly earnings stock rally despite delayed project</title>
        <link>https://example.com/news</link>
        <pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
        <description>Market brokerage report on railway stock earnings.</description>
      </item>
    </channel></rss>"""

    now_fixed = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    parsed = alerts_store.parse_rss_xml(rss_xml, now=now_fixed)
    assert len(parsed) == 2
    assert parsed[0]["is_outdated"] is False
    assert parsed[1]["is_outdated"] is True


@pytest.mark.anyio
async def test_issues_suggestions_feedback_real_sqlite_persistence_and_admin_dashboard(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    import sqlite3
    from services import feedback_store

    db_file = tmp_path / "feedback_audit.db"
    monkeypatch.setenv("FEEDBACK_SQLITE_PATH", str(db_file))
    monkeypatch.delenv("SUPABASE_URL", raising=False)
    monkeypatch.delenv("SUPABASE_SERVICE_ROLE_KEY", raising=False)
    monkeypatch.delenv("SUPABASE_KEY", raising=False)
    monkeypatch.delenv("SUPABASE_ANON_KEY", raising=False)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Invalid inputs are rejected cleanly (422) and never stored
        bad_issue = await client.post(
            "/api/issues",
            json={
                "category": "InvalidCategory",
                "description": "short",
                "contact": "not-an-email-or-phone",
            },
        )
        assert bad_issue.status_code == 422

        bad_suggestion = await client.post(
            "/api/suggestions",
            json={"title": "ab", "description": "too short"},
        )
        assert bad_suggestion.status_code == 422

        bad_feedback = await client.post(
            "/api/feedback",
            json={"rating": 7, "message": "Impossible stars"},
        )
        assert bad_feedback.status_code == 422

        # 2. Valid issue, feature suggestion, and feedback are persisted to SQL DB
        iss_resp = await client.post(
            "/api/issues",
            json={
                "userId": "usr_test_1",
                "category": "Wrong Platform",
                "description": "12951 showed PF 2 instead of PF 1 at Borivali.",
                "contact": "traveler@example.com",
                "clientRequestId": "iss_dedup_1",
            },
        )
        assert iss_resp.status_code == 201
        iss_data = iss_resp.json()
        assert iss_data["saved"] is True
        assert iss_data["deduplicated"] is False
        issue_id = iss_data["record"]["id"]

        # Duplicate retry with same clientRequestId must deduplicate without extra row
        iss_retry = await client.post(
            "/api/issues",
            json={
                "userId": "usr_test_1",
                "category": "Wrong Platform",
                "description": "12951 showed PF 2 instead of PF 1 at Borivali.",
                "contact": "traveler@example.com",
                "clientRequestId": "iss_dedup_1",
            },
        )
        assert iss_retry.status_code == 201
        assert iss_retry.json()["deduplicated"] is True
        assert iss_retry.json()["record"]["id"] == issue_id

        sug_resp = await client.post(
            "/api/suggestions",
            json={
                "userId": "usr_test_1",
                "title": "Add coach position alert",
                "description": "Notify me 2 minutes before train reaches my boarding station.",
                "clientRequestId": "sug_dedup_1",
            },
        )
        assert sug_resp.status_code == 201
        sug_id = sug_resp.json()["record"]["id"]

        fb_resp = await client.post(
            "/api/feedback",
            json={
                "userId": "usr_test_1",
                "rating": 5,
                "message": "=Great offline timetable app!",
                "clientRequestId": "fb_dedup_1",
            },
        )
        assert fb_resp.status_code == 201
        fb_id = fb_resp.json()["record"]["id"]

        # 3. Verify records physically exist inside SQLite on disk across new connection
        with sqlite3.connect(str(db_file)) as conn:
            assert conn.execute("SELECT COUNT(*) FROM issue_reports").fetchone()[0] == 1
            assert (
                conn.execute("SELECT description FROM issue_reports WHERE id=?", (issue_id,))
                .fetchone()[0]
                == "12951 showed PF 2 instead of PF 1 at Borivali."
            )
            assert conn.execute("SELECT COUNT(*) FROM feature_suggestions").fetchone()[0] == 1
            assert conn.execute("SELECT title FROM feature_suggestions WHERE id=?", (sug_id,)).fetchone()[0] == "Add coach position alert"
            assert conn.execute("SELECT COUNT(*) FROM user_feedback").fetchone()[0] == 1
            assert conn.execute("SELECT rating FROM user_feedback WHERE id=?", (fb_id,)).fetchone()[0] == 5

        # 4. Admin endpoints require ADMIN_API_KEY (503 unconfigured, 401 wrong/missing key)
        monkeypatch.delenv("ADMIN_API_KEY", raising=False)
        unconfigured = await client.get("/api/admin/submissions")
        assert unconfigured.status_code == 503

        monkeypatch.setenv("ADMIN_API_KEY", "super-secret-admin-key")
        unauth = await client.get("/api/admin/submissions")
        assert unauth.status_code == 401
        wrong_auth = await client.get(
            "/api/admin/submissions",
            headers={"X-Admin-Key": "wrong-key"},
        )
        assert wrong_auth.status_code == 401

        # 5. Authorized Admin retrieves all 3 types, searches, updates status, and exports CSV
        admin_hdrs = {"Authorization": "Bearer super-secret-admin-key"}
        all_sub = await client.get("/api/admin/submissions", headers=admin_hdrs)
        assert all_sub.status_code == 200
        body = all_sub.json()
        assert body["counts"] == {"issues": 1, "suggestions": 1, "feedback": 1}

        filtered = await client.get(
            "/api/admin/submissions",
            params={"type": "issues", "search": "Borivali"},
            headers=admin_hdrs,
        )
        assert filtered.status_code == 200
        assert len(filtered.json()["items"]) == 1

        patch_issue = await client.patch(
            f"/api/admin/issues/{issue_id}",
            json={"status": "Resolved"},
            headers=admin_hdrs,
        )
        assert patch_issue.status_code == 200
        assert patch_issue.json()["record"]["status"] == "Resolved"

        patch_sug = await client.patch(
            f"/api/admin/suggestions/{sug_id}",
            json={"status": "Planned"},
            headers=admin_hdrs,
        )
        assert patch_sug.status_code == 200
        assert patch_sug.json()["record"]["status"] == "Planned"

        csv_resp = await client.get("/api/admin/export.csv", headers=admin_hdrs)
        assert csv_resp.status_code == 200
        assert "text/csv" in csv_resp.headers.get("content-type", "")
        assert "Borivali" in csv_resp.text
        # CSV formula injection neutralized ('=Great...)
        assert "'=Great offline timetable app!" in csv_resp.text

        html_dash = await client.get("/admin")
        assert html_dash.status_code == 200
        assert "Find My Train" in html_dash.text

    # 6. Simulate Supabase failure when Supabase IS configured -> returns 503 (never fake 200)
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-key")

    class _ErrClient:
        async def get(self, *_args: Any, **_kwargs: Any) -> Any:
            return type("R", (), {"status_code": 404, "text": "table missing"})()

        async def post(self, *_args: Any, **_kwargs: Any) -> Any:
            return type("R", (), {"status_code": 404, "text": "table missing"})()

    monkeypatch.setattr(feedback_store, "get_http_client", lambda: _ErrClient())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        fail_iss = await client.post(
            "/api/issues",
            json={
                "category": "App Bug",
                "description": "Real DB failure should never pretend success.",
            },
        )
        assert fail_iss.status_code == 503


@pytest.mark.anyio
async def test_full_database_integrity_slip_days_aliases_and_specific_reasons(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import re
    from routers import express as express_router
    from scrapers import sources as sources_mod
    from scrapers.sources import SourceProbeResult

    store.ensure_loaded()

    # 1. All 5,218 Express trains match schedules cleanly (0 -Slip case mismatches)
    missing = [tn for tn in store.trains_by_no if tn not in store.schedules]
    assert missing == []
    assert "12925-SLIP" in store.schedules

    # 2. Audited corrupted schedules now have monotonic day sequences & verified routes
    for tn in ("40523", "40051", "43001", "43921", "41112", "53017", "55812", "14259"):
        rows = store.schedules[tn]
        days = [r[3] for r in rows]
        assert days == sorted(days)
        assert all(1 <= d <= 5 for d in days), f"{tn} bad days: {days}"
    assert store.trains_by_no["12051"]["fr"] == "CSMT"
    assert store.schedules["14259"][0][0] == "GAYA"
    assert store.schedules["14259"][-1][0] == "LKO"

    # 3. All 6 verified station spelling aliases resolve local platform configs cleanly
    for st in ("Kanjur Marg", "Ambarnath", "Vangni", "Palasdari", "Dolavali", "Shemtikhar"):
        cfg = store.get_station_platform_config(st)
        assert cfg["platformCount"] > 0, f"Missing platform config for {st}"

    # 4. Specific failure reasons replace generic unavailable error:
    #    - 0xxxx Discontinued Special -> discontinued_special_train
    #    - HTTP 429 across providers -> rate_limited
    def _fake_spec_404(
        train_no: str,
        _dt: Any = None,
        *,
        for_debug: bool = False,
    ) -> list[tuple[str, Any]]:
        async def _nr():
            return SourceProbeResult(
                source="railradar",
                ok=False,
                status_code=404,
                latency_ms=10.0,
                error="HTTP 404",
            )

        return [("railradar", _nr)]

    monkeypatch.setattr(sources_mod, "_adapter_specs", _fake_spec_404)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_spec = await client.get("/api/express/live/09562?date=Today")
        assert r_spec.status_code == 200
        b_spec = r_spec.json()
        assert b_spec["liveAvailable"] is False
        assert b_spec["liveStatusReason"] == "discontinued_special_train"
        assert "discontinued" in (b_spec.get("statusMessage") or "").lower()

    live_cache.clear()

    def _fake_spec_429(
        train_no: str,
        _dt: Any = None,
        *,
        for_debug: bool = False,
    ) -> list[tuple[str, Any]]:
        async def _rl():
            return SourceProbeResult(
                source="railradar",
                ok=False,
                status_code=429,
                latency_ms=10.0,
                error="HTTP 429",
            )

        return [("railradar", _rl)]

    monkeypatch.setattr(sources_mod, "_adapter_specs", _fake_spec_429)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_rl = await client.get("/api/express/live/59460?date=Tomorrow")
        assert r_rl.status_code == 200
        b_rl = r_rl.json()
        assert b_rl["liveAvailable"] is False
        assert b_rl["liveStatusReason"] == "rate_limited"
        assert "rate-limited" in (b_rl.get("statusMessage") or "").lower()


@pytest.mark.anyio
async def test_privacy_and_app_ads_endpoints(monkeypatch):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_priv = await client.get("/privacy")
        assert r_priv.status_code == 200
        assert "text/html" in r_priv.headers.get("content-type", "")
        html = r_priv.text
        assert "ACCESS_FINE_LOCATION" in html
        assert "READ_PHONE_STATE" in html
        assert "Google AdMob" in html
        assert "OpenStreetMap" in html
        assert "OpenCelliD" in html
        assert "CC BY-SA 4.0" in html
        assert "BeaconDB" in html
        assert "not affiliated with" in html.lower()
        assert "Indian Railways" in html

        r_ads_default = await client.get("/app-ads.txt")
        assert r_ads_default.status_code == 200
        assert (
            r_ads_default.text.strip()
            == "google.com, pub-4273069133834149, DIRECT, f08c47fec0942fa0"
        )

        monkeypatch.setenv(
            "ADMOB_APP_ADS_TXT",
            "google.com, pub-1234567890123456, DIRECT, f08c47fec0942fa0",
        )
        r_ads_custom = await client.get("/app-ads.txt")
        assert r_ads_custom.status_code == 200
        assert "pub-1234567890123456" in r_ads_custom.text


@pytest.mark.anyio
async def test_play_store_legal_pages():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for path in ("/site", "/terms", "/data-deletion", "/contact"):
            resp = await client.get(path)
            assert resp.status_code == 200
            assert "text/html" in resp.headers.get("content-type", "")
            assert "Find My Train" in resp.text
            assert "NOT affiliated" in resp.text


@pytest.mark.anyio
async def test_ahmedabad_station_search_and_vasai_between_trains():
    from services.store import store

    stations = store.search_stations("ahmedabad", limit=10)
    assert stations
    assert stations[0]["code"] == "ADI"

    adi_trains = store.find_trains_between("ADI", "BSR")
    adij_trains = store.find_trains_between("ADIJ", "BSR")
    assert len(adi_trains) >= 20
    assert len(adij_trains) == len(adi_trains)
    train_nos = {t["tn"] for t in adi_trains}
    assert "11049" in train_nos
    assert "19418" in train_nos


def test_local_endpoint_validator_rejects_mismatched_origin_or_terminus():
    from scrapers.sources import _is_valid_payload_for_train

    # RailYatri stale 90084 (Nallasopara 05:33 -> Bandra) must NOT replace Virar 05:30 -> Andheri
    stale_90084 = {
        "tn": "90084",
        "nm": "BANDRA Slow",
        "liveAvailable": True,
        "stops": [
            {"s": "NSP", "n": "Nallasopara", "sd": "05:33"},
            {"s": "BSR", "n": "Vasai Road", "sd": "05:38"},
            {"s": "BVI", "n": "Borivali", "sd": "06:06"},
            {"s": "ADH", "n": "Andheri", "sd": "06:28"},
            {"s": "BA", "n": "Bandra", "sd": "06:45"},
        ],
    }
    assert _is_valid_payload_for_train("90084", stale_90084) is False

    # RailYatri truncated origin 90440 (Borivali -> Churchgate) must NOT replace Virar -> Churchgate
    stale_90440 = {
        "tn": "90440",
        "liveAvailable": True,
        "stops": [
            {"s": "BVI", "n": "Borivali", "sd": "11:13"},
            {"s": "CCG", "n": "Churchgate", "sd": "12:15"},
        ],
    }
    assert _is_valid_payload_for_train("90440", stale_90440) is False

    # Valid Virar 05:30 -> Andheri payload passes cleanly
    valid_90084 = {
        "tn": "90084",
        "liveAvailable": True,
        "stops": [
            {"s": "VR", "n": "Virar", "sd": "05:30"},
            {"s": "NSP", "n": "Nallasopara", "sd": "05:37"},
            {"s": "ADH", "n": "Andheri", "sd": "06:31"},
        ],
    }
    assert _is_valid_payload_for_train("90084", valid_90084) is True

    # Valid Harbour local alias CSTM -> PNVL passes cleanly for 98001
    valid_98001 = {
        "tn": "98001",
        "liveAvailable": True,
        "stops": [
            {"s": "CSTM", "n": "Mumbai CSMT", "sd": "00:13"},
            {"s": "PNVL", "n": "Panvel", "sd": "01:33"},
        ],
    }
    assert _is_valid_payload_for_train("98001", valid_98001) is True


@pytest.mark.anyio
async def test_cross_verify_beats_stuck_feed_and_source_health_demotes_broken_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from scrapers import sources
    from services.source_health import source_health

    # 1. Cross-verify beats a fast but frozen early-stop feed (20ms stuck at VR vs fresher BVI consensus)
    stuck_ry = {
        "tn": "12951",
        "nm": "Rajdhani Express",
        "cs": "VR",
        "lu": "2026-12-16T10:00:00+05:30",
        "dl": "Right Time",
        "liveAvailable": True,
        "source": "railyatri",
        "stops": [
            {"s": "MMCT", "n": "Mumbai Central", "sd": "17:00", "p": "departed"},
            {"s": "VR", "n": "Virar", "sa": "17:45", "aa": "17:45", "p": "arrived"},
            {"s": "BVI", "n": "Borivali", "sa": "17:30", "p": "upcoming"},
            {"s": "BRC", "n": "Vadodara", "sa": "21:00", "p": "upcoming"},
        ],
    }
    fresh_rr = {
        "tn": "12951",
        "nm": "Rajdhani Express",
        "cs": "BVI",
        "lu": "2026-12-16T10:25:00+05:30",
        "dl": "5 min late",
        "statusMessage": "2 km to Borivali",
        "liveAvailable": True,
        "source": "railradar",
        "stops": [
            {"s": "MMCT", "n": "Mumbai Central", "sd": "17:00", "ad": "17:00", "p": "departed"},
            {"s": "VR", "n": "Virar", "sa": "17:45", "aa": "17:46", "p": "departed"},
            {"s": "BVI", "n": "Borivali", "sa": "17:30", "aa": "17:35", "p": "arrived"},
            {"s": "BRC", "n": "Vadodara", "sa": "21:00", "p": "upcoming"},
        ],
    }

    async def _fast_stuck_ry() -> sources.SourceProbeResult:
        await asyncio.sleep(0.01)
        return sources.SourceProbeResult(
            source="railyatri",
            ok=True,
            status_code=200,
            latency_ms=10.0,
            stops_count=4,
            live_detected=True,
            current_station="VR",
            payload=stuck_ry,
        )

    async def _fresh_rr() -> sources.SourceProbeResult:
        await asyncio.sleep(0.06)
        return sources.SourceProbeResult(
            source="railradar",
            ok=True,
            status_code=200,
            latency_ms=60.0,
            stops_count=4,
            live_detected=True,
            current_station="BVI",
            payload=fresh_rr,
        )

    monkeypatch.setattr(
        sources,
        "_adapter_specs",
        lambda tn, dt, for_debug=False: [("railyatri", _fast_stuck_ry), ("railradar", _fresh_rr)],
    )
    chosen = await sources.fetch_live_raced("12951")
    assert chosen is not None
    assert chosen["source"] == "railradar"
    assert chosen["cs"] == "BVI"
    assert set(chosen.get("verifiedSources") or []) == {"railyatri", "railradar"}

    # 2. Contradicted stale 'not_started_yet' loses to active running peer
    false_not_started = {
        "tn": "12952",
        "nm": "Rajdhani Express",
        "cs": "NDLS",
        "dl": "Right Time",
        "liveAvailable": True,
        "liveStatusReason": "not_started_yet",
        "source": "railradar",
        "stops": [{"s": f"S{i}", "p": "not_departed" if i == 0 else "upcoming"} for i in range(12)],
    }
    active_ctkt = {
        "tn": "12952",
        "nm": "Rajdhani Express",
        "cs": "KOTA",
        "dl": "12 min late",
        "liveAvailable": True,
        "source": "confirmtkt_ssr",
        "stops": [
            {"s": f"S{i}", "aa": "18:00" if i <= 4 else None, "p": "departed" if i < 4 else ("arrived" if i == 4 else "upcoming")}
            for i in range(12)
        ],
    }

    async def _rr_ns() -> sources.SourceProbeResult:
        await asyncio.sleep(0.01)
        return sources.SourceProbeResult(
            source="railradar",
            ok=True,
            status_code=200,
            latency_ms=10.0,
            stops_count=12,
            live_detected=True,
            current_station="NDLS",
            payload=false_not_started,
        )

    async def _ct_active() -> sources.SourceProbeResult:
        await asyncio.sleep(0.05)
        return sources.SourceProbeResult(
            source="confirmtkt_ssr",
            ok=True,
            status_code=200,
            latency_ms=50.0,
            stops_count=12,
            live_detected=True,
            current_station="KOTA",
            payload=active_ctkt,
        )

    monkeypatch.setattr(
        sources,
        "_adapter_specs",
        lambda tn, dt, for_debug=False: [("railradar", _rr_ns), ("confirmtkt_ssr", _ct_active)],
    )
    res_active = await sources.fetch_live_raced("12952")
    assert res_active is not None
    assert res_active["source"] == "confirmtkt_ssr"
    assert res_active["cs"] == "KOTA"

    # 3. Local-only mismatches must NOT demote Express priority for railyatri
    source_health.reset()
    for _ in range(4):
        source_health.record(
            "railyatri",
            outcome="mismatched",
            category="local",
            latency_ms=300.0,
            status_code=200,
        )
    source_health.record("railyatri", outcome="ok", category="express", latency_ms=200.0, status_code=200)
    exp_delays_after_loc_mismatch = source_health.compute_race_delays(
        is_local=False,
        available_sources=["railyatri", "railradar", "confirmtkt_ssr", "runningstatus_in"],
    )
    loc_delays_after_loc_mismatch = source_health.compute_race_delays(
        is_local=True,
        available_sources=["railradar", "railyatri", "confirmtkt_ssr", "runningstatus_in"],
    )
    assert exp_delays_after_loc_mismatch["railradar"] == 0.0
    assert exp_delays_after_loc_mismatch["railyatri"] == 0.25
    assert loc_delays_after_loc_mismatch["railradar"] == 0.0
    assert loc_delays_after_loc_mismatch["railyatri"] >= 1.8

    # 4. Repeated Express errors automatically demote broken provider below healthy backups + /api/debug/sources reports it
    source_health.reset()
    for _ in range(3):
        source_health.record("railyatri", outcome="error", category="express", latency_ms=250.0, status_code=503, error="HTTP 503")
    source_health.record("railradar", outcome="ok", category="express", latency_ms=110.0, status_code=200)

    delays = source_health.compute_race_delays(
        is_local=False,
        available_sources=["railyatri", "railradar", "confirmtkt_ssr", "runningstatus_in"],
    )
    assert delays["railradar"] == 0.0
    assert delays["confirmtkt_ssr"] == 0.25
    assert delays["railyatri"] >= 1.8

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/debug/sources")
    assert resp.status_code == 200
    health_body = resp.json()
    assert health_body["expressPriority"][0] == "railradar"
    assert health_body["expressPriority"][-1] == "railyatri"
    assert health_body["sources"]["railyatri"]["status"] == "down"
    assert health_body["sources"]["railradar"]["status"] == "healthy"


@pytest.mark.anyio
async def test_local_board_surfaces_cancelled_status_when_live_available_is_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from routers import stations as stations_router

    stations_router._BOARD_CACHE.clear()

    async def _fake_board_live(train_no: str, today_ist: str) -> Optional[Dict[str, Any]]:
        if train_no == "92114":
            return {
                "tn": "92114",
                "nm": "Virar - Andheri",
                "dl": "Cancelled",
                "status": "cancelled",
                "liveAvailable": False,
                "liveStatusReason": "cancelled",
                "statusMessage": "Train service cancelled",
                "stops": [
                    {"s": "VR", "n": "Virar", "sd": "12:05", "pf": "2", "p": "upcoming"},
                    {"s": "ADH", "n": "Andheri", "sa": "13:03", "pf": "4", "p": "upcoming"},
                ],
            }
        return None

    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _fake_board_live)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "92114", "include_live": "true"},
        )
    assert resp.status_code == 200
    body = resp.json()
    entry = body["entries"]["92114"]
    assert entry["status"] == "cancelled"
    assert entry["delayText"] == "Cancelled"
    assert entry["liveLocationText"] == "Train service cancelled"
    assert entry["liveAvailable"] is False


@pytest.mark.anyio
async def test_local_board_keeps_completed_trains_when_another_probe_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from routers import stations as stations_router

    stations_router._BOARD_CACHE.clear()
    stations_router.live_cache.clear()
    real_wait = asyncio.wait

    async def _fast_timeout_wait(tasks, timeout=None, **kwargs):
        return await real_wait(tasks, timeout=0.12 if timeout in (4.5, 7.0) else timeout, **kwargs)

    async def _fake_board_live(train_no: str, today_ist: str) -> Optional[Dict[str, Any]]:
        if train_no == "90440":
            await asyncio.sleep(0.6)
            return None
        if train_no == "92102":
            return {
                "tn": "92102",
                "nm": "Virar - Churchgate",
                "dl": "4 min Late",
                "cs": "BA",
                "currentStationName": "Bandra",
                "liveAvailable": True,
                "stops": [
                    {"s": "VR", "n": "Virar", "sd": "11:11", "pf": "1", "p": "departed"},
                    {"s": "BA", "n": "Bandra", "sa": "12:04", "sd": "12:05", "pf": "2", "p": "departed"},
                    {"s": "CCG", "n": "Churchgate", "sa": "12:34", "pf": "1", "p": "upcoming"},
                ],
            }
        if train_no == "90422":
            # Also verify fallback to `cs` when upstream omits per-stop `p` flags
            return {
                "tn": "90422",
                "nm": "Virar - Churchgate",
                "dl": "On Time",
                "cs": "ADH",
                "currentStationName": "Andheri",
                "liveAvailable": True,
                "stops": [
                    {"s": "VR", "n": "Virar", "sd": "11:22", "pf": "5"},
                    {"s": "ADH", "n": "Andheri", "sa": "12:10"},
                    {"s": "CCG", "n": "Churchgate", "sa": "12:48"},
                ],
            }
        return None

    monkeypatch.setattr(stations_router.asyncio, "wait", _fast_timeout_wait)
    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _fake_board_live)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "92102,90422,90440", "include_live": "true"},
        )
    assert resp.status_code == 200
    body = resp.json()
    entries = body["entries"]
    assert entries["92102"]["liveLocationText"] == "Between Bandra - Churchgate, 4 min Late"
    assert entries["90422"]["liveLocationText"] == "At Andheri"
    assert entries["90422"]["liveAvailable"] is True
    # Partial timeout responses must NOT be cached so the next request retries the timed-out train
    assert len(stations_router._BOARD_CACHE) == 0


@pytest.mark.anyio
async def test_fetch_live_raced_fast_board_returns_immediately_on_first_healthy_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    import time
    from scrapers import sources
    from services.source_health import source_health

    source_health.reset()
    slow_peer_finished = False

    fast_rr = {
        "tn": "92150",
        "nm": "Virar - Churchgate",
        "cs": "BYR",
        "dl": "On Time",
        "liveAvailable": True,
        "source": "railradar",
        "stops": [
            {"s": "VR", "n": "Virar", "p": "departed"},
            {"s": "BSR", "n": "Vasai Road", "p": "departed"},
            {"s": "BYR", "n": "Bhayandar", "p": "arrived"},
            {"s": "BVI", "n": "Borivali", "p": "upcoming"},
            {"s": "CCG", "n": "Churchgate", "p": "upcoming"},
        ],
    }

    async def _fast_rr():
        return sources.SourceProbeResult(
            source="railradar",
            ok=True,
            status_code=200,
            latency_ms=40.0,
            stops_count=5,
            live_detected=True,
            current_station="BYR",
            delay="On Time",
            payload=fast_rr,
        )

    async def _slow_peer():
        nonlocal slow_peer_finished
        await asyncio.sleep(0.55)
        slow_peer_finished = True
        return sources.SourceProbeResult(
            source="confirmtkt_ssr",
            ok=True,
            status_code=200,
            latency_ms=550.0,
            stops_count=5,
            live_detected=True,
            current_station="BYR",
            delay="On Time",
            payload={**fast_rr, "source": "confirmtkt_ssr"},
        )

    monkeypatch.setattr(
        sources,
        "_adapter_specs",
        lambda tn, dt, for_debug=False: [("railradar", _fast_rr), ("confirmtkt_ssr", _slow_peer)],
    )

    t0 = time.monotonic()
    res = await sources.fetch_live_raced("92150", fast_board=True)
    elapsed = time.monotonic() - t0
    assert res is not None
    assert res["source"] == "railradar"
    assert res["cs"] == "BYR"
    # Must NOT wait 0.55s–0.65s for the 2nd peer in fast_board mode
    assert elapsed < 0.35
    assert slow_peer_finished is False


@pytest.mark.anyio
async def test_railradar_not_started_refreshes_stale_timestamp_and_retries_429(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    from datetime import datetime
    from scrapers import sources

    today_key = datetime.now(sources._IST).strftime("%Y-%m-%d")
    stale_rr_json = json.dumps(
        {
            "success": True,
            "data": {
                "trainName": "91024 Virar - Borivali Local",
                "startDate": today_key,
                "status": "not-started",
                "trackingMode": "none",
                "isLive": False,
                "lastUpdatedAt": "2026-12-10T00:05:00+05:30",
                "route": [
                    {
                        "sequence": 1,
                        "stationCode": "VR",
                        "stationName": "Virar",
                        "isHalt": True,
                        "scheduledDeparture": f"{today_key}T23:57:00+05:30",
                        "distance": 0,
                        "status": "upcoming",
                    },
                    {
                        "sequence": 2,
                        "stationCode": "NSP",
                        "stationName": "Nalla Sopara",
                        "isHalt": True,
                        "scheduledArrival": f"{today_key}T23:58:00+05:30",
                        "scheduledDeparture": f"{today_key}T23:59:00+05:30",
                        "distance": 4,
                        "status": "upcoming",
                    },
                    {
                        "sequence": 3,
                        "stationCode": "BVI",
                        "stationName": "Borivali",
                        "isHalt": True,
                        "scheduledArrival": f"{today_key}T23:59:00+05:30",
                        "distance": 26,
                        "status": "upcoming",
                    },
                ],
            },
        }
    )
    parsed = sources._parse_railradar_live(stale_rr_json, "91024", expected_date_key=today_key)
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    assert parsed["liveStatusReason"] == "not_started_yet"
    # Stale 2026-12-10 metadata timestamp must be refreshed to current date/time
    assert parsed["lu"].startswith(today_key)

    # Single-train RailRadar fetch must retry on transient HTTP 429 without 60s blackout
    sources._RAILRADAR_BLOCKED_UNTIL = 0.0
    call_count = 0

    class _FakeResp:
        def __init__(self, code: int, text: str) -> None:
            self.status_code = code
            self.text = text

    class _FakeClient:
        async def get(self, *args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return _FakeResp(429, "rate limited")
            return _FakeResp(200, stale_rr_json)

    monkeypatch.setattr(sources, "get_http_client", lambda: _FakeClient())
    probe = await sources._run_source(
        "railradar",
        f"https://railradar.in/api/v1/trains/91024/live?date={today_key}",
        lambda txt, tn: sources._parse_railradar_live(txt, tn, expected_date_key=today_key),
        "91024",
        retry_on_timeout=True,
    )
    assert call_count == 2
    assert probe.ok is True
    assert sources._RAILRADAR_BLOCKED_UNTIL == 0.0


@pytest.mark.anyio
async def test_shared_cache_stale_backup_and_train_crowd_live_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import datetime
    from routers import stations as stations_router
    from scrapers import sources as sources_mod
    from services.live_cache import SingleflightLiveCache
    from crowd_live_store import crowd_live_store

    # 1. SingleflightLiveCache rescues transient provider outages via recent stale backup
    cache = SingleflightLiveCache(maxsize=32, ttl_seconds=1, stale_backup_seconds=180)
    live_sample = {
        "tn": "90382",
        "nm": "Virar - Bandra Local",
        "cs": "BVI",
        "dl": "2 min late",
        "lu": "2026-12-17T11:00:00+05:30",
        "liveAvailable": True,
        "stops": [
            {"s": "VR", "n": "Virar", "p": "departed"},
            {"s": "BVI", "n": "Borivali", "p": "arrived"},
            {"s": "BA", "n": "Bandra", "p": "upcoming"},
        ],
    }
    res1, hit1 = await cache.get_or_fetch(("90382", "2026-12-17"), lambda: asyncio.sleep(0, result=live_sample))
    assert hit1 is False
    assert res1["cs"] == "BVI"

    # Simulate L1 expiry while transient upstream outage hits
    cache._cache.clear()
    outage_stub = {
        "tn": "90382",
        "liveAvailable": False,
        "liveStatusReason": "rate_limited",
        "stops": live_sample["stops"],
    }
    res2, hit2 = await cache.get_or_fetch(("90382", "2026-12-17"), lambda: asyncio.sleep(0, result=outage_stub))
    assert hit2 is False
    assert res2["liveAvailable"] is True
    assert res2["cs"] == "BVI"

    # 2. Crowd-Live ("train") serves live location when upstream feeds are down (never overrides cancelled)
    live_cache.clear()
    stations_router._BOARD_CACHE.clear()
    today_key = datetime.now(sources_mod._IST).strftime("%Y-%m-%d")

    async def _upstream_none(*args, **kwargs):
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _upstream_none)
    monkeypatch.setattr(stations_router, "fetch_live_raced", _upstream_none)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        post_resp = await client.post(
            "/api/live/crowd/train/90388",
            json={
                "user_id": "rider_test_virar",
                "stop_name": "Bhayandar",
                "stop_index": 4,
                "next_stop_name": "Mira Road",
                "distance_meters": 2200,
                "trip_id": today_key,
                "speed_kmph": 64.0,
            },
        )
        assert post_resp.status_code == 200
        assert post_resp.json()["live_available"] is True

        exp_resp = await client.get("/api/express/live/90388", params={"date": "Today"})
        assert exp_resp.status_code == 200
        exp_body = exp_resp.json()
        assert exp_body["liveAvailable"] is True
        assert exp_body["source"] == "crowd_onboard"
        assert exp_body["cs"] == "BYR"
        assert exp_body["statusMessage"] == "2.2 km to Mira Road"

        board_resp = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "90388", "include_live": "true"},
        )
        assert board_resp.status_code == 200
        board_entry = board_resp.json()["entries"]["90388"]
        assert board_entry["liveAvailable"] is True
        assert "Between Bhayandar" in board_entry["liveLocationText"]

    crowd_live_store._memory.clear()


@pytest.mark.anyio
async def test_railradar_partial_cancellation_and_live_search_between_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from scrapers import sources
    from routers import express as express_router
    from services.live_cache import live_cache

    # 1. Partial cancellation preserves live tracking while flagging exception + cancelled stops
    rr_partial_payload = {
        "success": True,
        "data": {
            "trainNumber": "22955",
            "trainName": "Kutch SF Express",
            "startDate": "2026-12-18",
            "status": "running",
            "isLive": True,
            "trackingMode": "real-time",
            "delayMinutes": 8,
            "lastUpdatedAt": "2026-12-18T18:15:00+05:30",
            "exceptions": [
                {
                    "type": "PARTIALLY_CANCELLED",
                    "message": "[Train is Partially Cancelled from: BANDRA TERMINUS(BDTS) to SANTA CRUZ(STC)]",
                }
            ],
            "currentLocation": {"sequence": 4, "stationCode": "BVI", "status": "at-station"},
            "route": [
                {"sequence": 1, "stationCode": "BDTS", "stationName": "Bandra Terminus", "isHalt": True, "status": "cancelled", "scheduledDeparture": "17:45", "distance": 0},
                {"sequence": 2, "stationCode": "ADH", "stationName": "Andheri", "isHalt": True, "status": "cancelled", "scheduledArrival": "17:58", "scheduledDeparture": "18:00", "distance": 10},
                {"sequence": 3, "stationCode": "VLP", "stationName": "Vile Parle", "isHalt": True, "status": "departed", "provenance": "observed", "scheduledArrival": "18:04", "scheduledDeparture": "18:05", "actualArrival": "18:06", "actualDeparture": "18:07", "distance": 13},
                {"sequence": 4, "stationCode": "BVI", "stationName": "Borivali", "isHalt": True, "status": "at-station", "provenance": "observed", "scheduledArrival": "18:10", "scheduledDeparture": "18:12", "actualArrival": "18:18", "distance": 19},
                {"sequence": 5, "stationCode": "BRC", "stationName": "Vadodara Jn", "isHalt": True, "status": "upcoming", "scheduledArrival": "23:28", "distance": 365},
            ],
        },
    }
    import json
    parsed = sources._parse_railradar_live(
        json.dumps(rr_partial_payload),
        "22955",
        expected_date_key="2026-12-18",
    )
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    assert parsed["cs"] == "BVI"
    assert parsed["partialCancelled"] is True
    assert parsed["exceptionMessage"] == "This train is partially cancelled between BDTS and STC."
    assert parsed["stops"][0]["p"] == "cancelled"
    assert parsed["stops"][1]["p"] == "cancelled"
    assert parsed["stops"][3]["p"] == "arrived"

    # 2. Express search finds backfilled 22955 offline AND falls back to RailRadar for missing numbers
    live_cache.clear()

    async def _fake_rr_search(q: str, limit: int = 30):
        if q == "99991":
            return [{
                "tn": "99991",
                "nm": "Special Live SF",
                "fr": "BVI",
                "to": "BRC",
                "dy": "Daily",
                "dl": "Scheduled",
                "status": "upcoming",
                "liveAvailable": False,
                "source": "railradar_search",
            }]
        return []

    async def _fake_rr_between(fr: str, to: str, limit: int = 80):
        if fr == "BVI" and to == "BRC":
            return {
                "trains": [{"tn": "99991", "nm": "Special Live SF", "fr": "BVI", "to": "BRC", "dy": "Daily"}],
                "routes": [{
                    "trainNo": "99991",
                    "trainName": "Special Live SF",
                    "originCode": "BVI",
                    "originName": "Borivali",
                    "destinationCode": "BRC",
                    "destinationName": "Vadodara Jn",
                    "boardingCode": "BVI",
                    "boardingName": "Borivali",
                    "alightingCode": "BRC",
                    "alightingName": "Vadodara Jn",
                    "boardingDeparture": "22:15",
                    "alightingArrival": "03:05",
                    "boardingDay": 1,
                    "alightingDay": 2,
                    "durationMinutes": 290,
                    "scheduleNote": "Daily",
                }],
            }
        return {"trains": [], "routes": []}

    monkeypatch.setattr(express_router, "fetch_railradar_search_trains", _fake_rr_search)
    monkeypatch.setattr(express_router, "fetch_railradar_between_stations", _fake_rr_between)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r22955 = await client.get("/api/express/search", params={"q": "22955"})
        assert r22955.status_code == 200
        tns_22955 = [t["tn"] for t in r22955.json()["trains"]]
        assert "22955" in tns_22955

        r99991 = await client.get("/api/express/search", params={"q": "99991"})
        assert r99991.status_code == 200
        assert [t["tn"] for t in r99991.json()["trains"]] == ["99991"]

        r_btw = await client.get("/api/express/between", params={"from": "BVI", "to": "BRC"})
        assert r_btw.status_code == 200
        body_btw = r_btw.json()
        btw_tns = {t["tn"] for t in body_btw["trains"]}
        assert "22955" in btw_tns
        assert "99991" in btw_tns
        assert any(rt["trainNo"] == "99991" for rt in body_btw["routes"])

    live_cache.clear()


@pytest.mark.anyio
async def test_between_stations_keeps_memu_and_skips_suburban_emu(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import scrapers.sources as sources_mod

    class _FakeResp:
        def __init__(self, payload: Dict[str, Any]) -> None:
            self.status_code = 200
            self._payload = payload

        def json(self) -> Dict[str, Any]:
            return self._payload

    class _FakeClient:
        async def get(self, url: str, **_kw: Any) -> _FakeResp:
            if "/stations/BRC/" in url:
                return _FakeResp({
                    "data": {
                        "station": {"name": "Vadodara Jn"},
                        "trains": [
                            {
                                "train": {
                                    "number": "69115",
                                    "name": "Vadodara - Vatva MEMU",
                                    "type": "MEMU",
                                    "runDays": [1, 1, 1, 1, 1, 1, 1],
                                    "source": {"code": "BRC", "name": "Vadodara Jn"},
                                    "destination": {"code": "VTA", "name": "Vatva"},
                                },
                                "stop": {
                                    "stopType": "source",
                                    "sequence": 1,
                                    "departure": "10:45",
                                    "departureDay": 1,
                                },
                            },
                            {
                                "train": {
                                    "number": "90001",
                                    "name": "Suburban EMU",
                                    "type": "EMU",
                                    "runDays": [1, 1, 1, 1, 1, 1, 1],
                                    "source": {"code": "BRC", "name": "Vadodara Jn"},
                                    "destination": {"code": "ND", "name": "Nadiad Jn"},
                                },
                                "stop": {
                                    "stopType": "source",
                                    "sequence": 1,
                                    "departure": "10:50",
                                    "departureDay": 1,
                                },
                            },
                        ],
                    }
                })
            return _FakeResp({
                "data": {
                    "station": {"name": "Nadiad Jn"},
                    "trains": [
                        {
                            "train": {
                                "number": "69115",
                                "name": "Vadodara - Vatva MEMU",
                                "type": "MEMU",
                            },
                            "stop": {
                                "stopType": "halt",
                                "sequence": 7,
                                "arrival": "12:12",
                                "arrivalDay": 1,
                            },
                        },
                        {
                            "train": {
                                "number": "90001",
                                "name": "Suburban EMU",
                                "type": "EMU",
                            },
                            "stop": {
                                "stopType": "halt",
                                "sequence": 4,
                                "arrival": "11:40",
                                "arrivalDay": 1,
                            },
                        },
                    ],
                }
            })

    monkeypatch.setattr(sources_mod, "get_http_client", lambda: _FakeClient())
    res = await sources_mod.fetch_railradar_between_stations("BRC", "ND")
    tns = [r["trainNo"] for r in res["routes"]]
    assert "69115" in tns
    assert "90001" not in tns


@pytest.mark.anyio
async def test_express_coaches_endpoint_returns_real_rake_and_caches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import scrapers.sources as sources_mod
    from routers import express as express_router

    live_cache.clear()
    express_router._COACH_CACHE.clear()
    calls = 0

    async def _fake_coaches(tn: str) -> Optional[Dict[str, Any]]:
        nonlocal calls
        calls += 1
        if tn == "12934":
            return {
                "trainNo": "12934",
                "trainName": "Karnavati Express",
                "coachPosition": "ENG-LPR-GEN-GEN-C1-C2-PC-D1-D9-GEN-SLRD",
                "totalCoaches": 11,
                "source": "railradar",
                "coaches": [
                    {"position": 1, "code": "ENG", "classType": "LOCO", "totalBerths": 0, "hasSeats": False},
                    {"position": 5, "code": "C1", "classType": "CC", "className": "AC Chair Car", "totalBerths": 78, "hasSeats": True},
                    {"position": 9, "code": "D9", "classType": "2S", "className": "Second Seating (2S)", "totalBerths": 108, "hasSeats": True},
                ],
                "coachAvailable": True,
            }
        return None

    monkeypatch.setattr(express_router, "fetch_railradar_coach_composition", _fake_coaches)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/api/express/coaches/12934")
        r2 = await client.get("/api/express/coaches/12934")
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert calls == 1
        body = r1.json()
        assert body["coachAvailable"] is True
        assert any(c["code"] == "D9" and c["classType"] == "2S" for c in body["coaches"])

        miss = await client.get("/api/express/coaches/99999")
        assert miss.status_code == 200
        assert miss.json()["coachAvailable"] is False
        assert miss.json()["coaches"] == []

    live_cache.clear()


@pytest.mark.anyio
async def test_cancelled_trains_alert_feed_returns_full_and_partial_cancellations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services import alerts_store
    from services.live_cache import live_cache
    import scrapers.sources as sources_mod

    live_cache.clear()
    alerts_store._ALERTS_CACHE.clear()

    async def _fake_get_alerts(**kwargs):
        from datetime import datetime, timedelta, timezone
        ist_now = datetime.now(timezone(timedelta(hours=5, minutes=30)))
        return {
            "alerts": [
                {
                    "id": "al_cancel_1",
                    "title": "Train 19015 Saurashtra Express cancelled today",
                    "summary": "19015 Saurashtra Express cancelled due to track maintenance block.",
                    "published_at": (ist_now - timedelta(hours=2)).isoformat(),
                    "is_outdated": False,
                },
                {
                    "id": "rss_block_42",
                    "title": "Mumbai Local Trains: 6-Hour Harbour Line Block",
                    "summary": "Harbour line services cancelled during 6-hour block.",
                    "published_at": (ist_now - timedelta(hours=4)).isoformat(),
                    "is_outdated": False,
                },
                {
                    "id": "rss_airport_1",
                    "title": "Srinagar airport flight operations hit for second consecutive day due to snowfall",
                    "summary": "40 flights cancelled and railway train services mentioned in snowfall advisory.",
                    "published_at": (ist_now - timedelta(hours=2)).isoformat(),
                    "is_outdated": False,
                },
                {
                    "id": "rss_old_99",
                    "title": "Old 64 Trains Cancelled News",
                    "summary": "Old trains cancelled notice.",
                    "published_at": (ist_now - timedelta(hours=72)).isoformat(),
                    "is_outdated": False,
                },
            ]
        }

    async def _fake_raced(train_no: str, **kwargs):
        if train_no == "22955":
            return {
                "tn": "22955",
                "nm": "Kutch SF Express",
                "dl": "Right Time",
                "cs": "BVI",
                "lu": "2026-12-18T18:15:00+05:30",
                "status": "on_time",
                "liveAvailable": True,
                "partialCancelled": True,
                "exceptionMessage": "This train is partially cancelled between BDTS and STC.",
            }
        if train_no == "90388":
            return {
                "tn": "90388",
                "nm": "Virar - Churchgate Local",
                "dl": "Cancelled",
                "lu": "2026-12-18T18:15:00+05:30",
                "status": "cancelled",
                "liveAvailable": False,
                "liveStatusReason": "cancelled",
                "statusMessage": "Train service cancelled by Western Railway",
            }
        return None

    monkeypatch.setattr(alerts_store, "get_railway_alerts", _fake_get_alerts)
    monkeypatch.setattr(sources_mod, "fetch_live_raced", _fake_raced)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/alerts/cancelled-trains", params={"trains": "22955,90388"})
        assert resp.status_code == 200
        body = resp.json()
        events = body["events"]
        by_tn = {e["trainNo"]: e for e in events}
        assert "22955" in by_tn
        assert by_tn["22955"]["cancellationType"] == "partial_cancelled"
        assert "BDTS and STC" in by_tn["22955"]["message"]
        assert "90388" in by_tn
        assert by_tn["90388"]["cancellationType"] == "cancelled"
        assert "19015" in by_tn
        # Non-train RSS alert uses date-independent stable key & >48h old alert is excluded
        rss_events = [e for e in events if not e.get("trainNo")]
        assert len(rss_events) == 1
        assert rss_events[0]["eventKey"] == "alert:rss_block_42:alert_cancelled"

    live_cache.clear()
    alerts_store._ALERTS_CACHE.clear()


def test_crowd_relay_fresh_ping_expiry_off_route_and_express_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """1-Passenger Live Relay resolves valid <=5m on-route pings, rejects stale/off-route, and powers express fallback."""
    import asyncio
    from datetime import datetime, timedelta, timezone
    import routers.express as express_router
    from services import celltower_store
    from services.live_cache import live_cache

    monkeypatch.delenv("SUPABASE_URL", raising=False)
    monkeypatch.delenv("SUPABASE_SERVICE_ROLE_KEY", raising=False)
    monkeypatch.delenv("SUPABASE_KEY", raising=False)
    monkeypatch.delenv("SUPABASE_ANON_KEY", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    celltower_store._RECENT_TRAIN_PINGS.clear()
    live_cache.clear()

    now_dt = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)

    async def _run() -> None:
        # 1. Fresh valid pings between BCT (18.97067, 72.81938) and MX (18.98210, 72.82391)
        await celltower_store.upload_reports(
            [
                {
                    "mcc": 404,
                    "mnc": 20,
                    "lac": 1001,
                    "cellId": 77001,
                    "lat": 18.9708,
                    "lon": 72.8194,
                    "trainNo": "12951",
                    "ts": (now_dt - timedelta(seconds=90)).isoformat(),
                },
                {
                    "mcc": 404,
                    "mnc": 20,
                    "lac": 1001,
                    "cellId": 77002,
                    "lat": 18.9772,
                    "lon": 72.8219,
                    "trainNo": "12951",
                    "ts": (now_dt - timedelta(seconds=30)).isoformat(),
                },
            ]
        )
        ping = await celltower_store.get_fresh_train_ping(
            "12951",
            max_age_seconds=300,
            now=now_dt,
        )
        assert ping is not None
        assert ping["current_station_code"] == "BCT"
        assert ping["next_station_code"] == "MX"
        assert ping["distance_to_next_km"] is not None and ping["distance_to_next_km"] > 0
        assert ping["is_at_station"] is False
        assert ping["updated_seconds_ago"] == 30
        assert ping["speed_kmph"] is not None and ping["speed_kmph"] > 0

        # 2. > 5 minutes old -> expired (must return None)
        assert (
            await celltower_store.get_fresh_train_ping(
                "12951",
                max_age_seconds=300,
                now=now_dt + timedelta(seconds=360),
            )
            is None
        )

        # 3. Off-route > 5 km (Kolkata coords for Mumbai-Delhi 12951) -> rejected
        celltower_store._RECENT_TRAIN_PINGS.clear()
        await celltower_store.upload_reports(
            [
                {
                    "mcc": 404,
                    "mnc": 20,
                    "lac": 2002,
                    "cellId": 88001,
                    "lat": 22.5726,
                    "lon": 88.3639,
                    "trainNo": "12951",
                    "ts": now_dt.isoformat(),
                }
            ]
        )
        assert (
            await celltower_store.get_fresh_train_ping(
                "12951",
                max_age_seconds=300,
                now=now_dt,
            )
            is None
        )

        # 4. Supabase REST fresh ping + Express endpoint fallback when official feed lags (>5m stale)
        monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
        monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "eyJ_test_key")
        fresh_real_ts = (datetime.now(timezone.utc) - timedelta(seconds=35)).isoformat()

        class _MockRelaySbClient:
            async def get(self, url: str, **kwargs):
                if "cell_tower_reports" in url:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "lat": 18.9707,
                                "lon": 72.8194,
                                "ts": fresh_real_ts,
                                "train_no": "12951",
                            }
                        ],
                    )
                return httpx.Response(404)

        async def _stale_official_raced(train_no: str, *args, **kwargs):
            return {
                "tn": train_no,
                "nm": "Tejas Rajdhani Express",
                "dl": "5 min late",
                "cs": "MMCT",
                "lu": "12 mins ago",
                "status": "late",
                "liveAvailable": True,
                "source": "railyatri",
                "stops": [],
            }

        monkeypatch.setattr(celltower_store, "get_http_client", lambda: _MockRelaySbClient())
        monkeypatch.setattr(express_router, "fetch_live_raced", _stale_official_raced)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.get("/api/express/live/12951", params={"refresh": "true"})
            assert resp.status_code == 200
            data = resp.json()
            assert data["liveAvailable"] is True
            assert data["source"] == "crowd_relay"
            assert data["isCrowdVerified"] is True
            assert data["isAtStation"] is True
            assert "Verified by passenger inside" in (data.get("statusMessage") or "")

    asyncio.run(_run())
    live_cache.clear()

    celltower_store._RECENT_TRAIN_PINGS.clear()


def test_live_cache_blocks_backward_station_oscillation_on_refresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When one feed reports Passing Khar Road and refresh hits a lagging feed (7 km to Bandra at VLP), prevent snapping backwards."""
    import asyncio
    from datetime import datetime, timezone
    import routers.express as express_router
    from services.live_cache import live_cache

    live_cache.clear()
    base_stops = [
        {"s": "ADH", "n": "Andheri", "sa": "12:12", "sd": "12:13", "km": 38, "p": "departed"},
        {"s": "VLP", "n": "Vile Parle", "sa": "12:16", "sd": "12:16", "km": 40, "p": "departed", "ns": True},
        {"s": "STC", "n": "Santacruz", "sa": "12:18", "sd": "12:18", "km": 42, "p": "departed", "ns": True},
        {"s": "KHAR", "n": "Khar Road", "sa": "12:20", "sd": "12:20", "km": 44, "p": "passing", "ns": True},
        {"s": "BA", "n": "Bandra", "sa": "12:22", "sd": "12:23", "km": 46, "p": "upcoming"},
    ]
    now_iso = datetime.now(timezone.utc).isoformat()
    sequence = [
        {
            "tn": "90422",
            "nm": "Virar - Churchgate Fast",
            "dl": "1 min late",
            "cs": "KHAR",
            "currentStationName": "Khar Road",
            "statusMessage": "Passing Khar Road",
            "lu": now_iso,
            "status": "late",
            "liveAvailable": True,
            "source": "railradar",
            "stops": [dict(s) for s in base_stops],
        },
        {
            "tn": "90422",
            "nm": "Virar - Churchgate Fast",
            "dl": "Right Time",
            "cs": "VLP",
            "currentStationName": "Vile Parle",
            "statusMessage": "7 km to Bandra",
            "lu": now_iso,
            "status": "on_time",
            "liveAvailable": True,
            "source": "railyatri",
            "stops": [
                {**base_stops[0], "p": "departed"},
                {**base_stops[1], "p": "passing"},
                {**base_stops[2], "p": "upcoming"},
                {**base_stops[3], "p": "upcoming"},
                {**base_stops[4], "p": "upcoming"},
            ],
        },
        {
            "tn": "90422",
            "nm": "Virar - Churchgate Fast",
            "dl": "1 min late",
            "cs": "BA",
            "currentStationName": "Bandra",
            "statusMessage": "Arrived Bandra",
            "lu": now_iso,
            "status": "late",
            "liveAvailable": True,
            "source": "railradar",
            "stops": [
                {**base_stops[0], "p": "departed"},
                {**base_stops[1], "p": "departed"},
                {**base_stops[2], "p": "departed"},
                {**base_stops[3], "p": "departed"},
                {**base_stops[4], "p": "arrived"},
            ],
        },
    ]
    calls = {"idx": 0}

    async def _mock_raced(train_no: str, *args, **kwargs):
        i = calls["idx"]
        calls["idx"] += 1
        return sequence[i]

    monkeypatch.setattr(express_router, "fetch_live_raced", _mock_raced)

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r1 = await client.get("/api/express/live/90422", params={"refresh": "true"})
            assert r1.status_code == 200
            assert r1.json()["cs"] == "KHAR"
            assert r1.json()["statusMessage"] == "Passing Khar Road"

            # Refresh hits lagging Vile Parle ("7 km to Bandra") -> stays monotonically at Passing Khar Road
            r2 = await client.get("/api/express/live/90422", params={"refresh": "true"})
            assert r2.status_code == 200
            assert r2.json()["cs"] == "KHAR"
            assert r2.json()["statusMessage"] == "Passing Khar Road"

            # Genuine forward update to Bandra proceeds cleanly
            r3 = await client.get("/api/express/live/90422", params={"refresh": "true"})
            assert r3.status_code == 200
            assert r3.json()["cs"] == "BA"
            assert r3.json()["statusMessage"] == "Arrived Bandra"

    asyncio.run(_run())
    live_cache.clear()


@pytest.mark.anyio
async def test_local_not_on_sunday_returns_not_running_status_and_board_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import datetime, timedelta, timezone
    from routers import stations as stations_router

    store.ensure_loaded()
    runs_sun, label_sun, _ = store.check_local_running_day("92094", 6)
    assert runs_sun is False
    assert label_sun == "Not on Sunday"

    runs_mon, _, _ = store.check_local_running_day("92094", 0)
    assert runs_mon is True

    live_cache.clear()
    stations_router._BOARD_CACHE.clear()

    async def _no_live(*args, **kwargs):
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _no_live)
    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _no_live)

    ist = timezone(timedelta(hours=5, minutes=30))

    class _SundayDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 20, 10, 55, tzinfo=tz or ist)

    monkeypatch.setattr(stations_router, "datetime", _SundayDatetime)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_live = await client.get("/api/express/live/92094", params={"date": "2026-12-20"})
        assert r_live.status_code == 200
        j_live = r_live.json()
        assert j_live["liveAvailable"] is False
        assert j_live["liveStatusReason"] == "not_running_on_date"
        assert j_live["dl"] == "Not on Sunday"
        assert "Does not run on Sunday" in j_live["statusMessage"]

        r_board = await client.get(
            "/api/stations/local-board",
            params={"station": "Virar", "trains": "92094"},
        )
        assert r_board.status_code == 200
        entry = r_board.json()["entries"]["92094"]
        assert entry["status"] == "cancelled"
        assert entry["delayText"] == "Not on Sunday"
        assert "Not on Sunday" in entry["liveLocationText"]


@pytest.mark.anyio
async def test_express_and_bus_not_running_or_cancelled_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from routers import bus as bus_router

    store.ensure_loaded()
    runs_sun, label_sun, msg_sun = store.check_express_running_day("01101", 6)
    assert runs_sun is False
    assert label_sun == "Not on Sunday"
    assert "MON" in (msg_sun or "")

    runs_mon, _, _ = store.check_express_running_day("01101", 0)
    assert runs_mon is True

    live_cache.clear()

    async def _no_live(*args, **kwargs):
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _no_live)

    bus_router._bus_store.ensure_loaded()
    sample_route = next(iter(bus_router._bus_store.routes_by_id.values()))
    orig_cancel = sample_route.get("is_cancelled")
    sample_route["is_cancelled"] = True
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_exp_sun = await client.get(
                "/api/express/live/01101", params={"date": "2026-12-20"}
            )
            assert r_exp_sun.status_code == 200
            j_sun = r_exp_sun.json()
            assert j_sun["liveAvailable"] is False
            assert j_sun["liveStatusReason"] == "not_running_on_date"
            assert j_sun["dl"] == "Not on Sunday"
            assert "Does not run on Sunday" in j_sun["statusMessage"]

            r_bus = await client.get(f"/api/bus/live/{sample_route['route_id']}")
            assert r_bus.status_code == 200
            j_bus = r_bus.json()
            assert j_bus["state"] == "CANCELLED"
            assert j_bus["is_cancelled"] is True
            assert j_bus["live_available"] is False
    finally:
        if orig_cancel is None:
            sample_route.pop("is_cancelled", None)
        else:
            sample_route["is_cancelled"] = orig_cancel
        live_cache.clear()


@pytest.mark.anyio
async def test_local_fast_cache_headers_and_ahead_crowd_relay_merge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services import celltower_store
    from services.live_cache import LOCAL_LIVE_CACHE_HEADERS

    store.ensure_loaded()
    live_cache.clear()

    async def _lagged_official(train_no: str, *args, **kwargs):
        return {
            "tn": train_no,
            "nm": "Virar - Dadar Western",
            "dl": "4 min late",
            "cs": "BSR",
            "currentStationName": "Vasai Road",
            "lu": "2026-12-20T14:43:30+05:30",
            "status": "delayed",
            "liveAvailable": True,
            "source": "railradar",
            "statusMessage": "Arrived Vasai Road",
            "stops": [
                {"s": "VR", "n": "Virar", "sd": "14:27", "ad": "14:31", "p": "departed"},
                {"s": "NSP", "n": "Nallasopara", "sa": "14:34", "sd": "14:35", "aa": "14:31", "ad": "14:31", "p": "departed"},
                {"s": "BSR", "n": "Vasai Road", "sa": "14:39", "sd": "14:40", "aa": "14:37", "pf": "3", "p": "arrived"},
                {"s": "NIG", "n": "Naigaon", "sa": "14:45", "sd": "14:46", "p": "upcoming"},
                {"s": "BYR", "n": "Bhayandar", "sa": "14:51", "sd": "14:52", "p": "upcoming"},
            ],
        }

    async def _ahead_ping(train_no: str, max_age_seconds: int = 300):
        return {
            "train_no": train_no,
            "lat": 19.365,
            "lon": 72.839,
            "ts": "2026-12-20T14:44:05+05:30",
            "updated_seconds_ago": 20,
            "current_station_code": "BSR",
            "current_station_name": "Vasai Road",
            "current_route_idx": 2,
            "next_station_code": "NIG",
            "next_station_name": "Naigaon",
            "distance_to_next_km": 2.2,
            "is_at_station": False,
            "speed_kmph": 54.0,
        }

    monkeypatch.setattr(express_router, "fetch_live_raced", _lagged_official)
    monkeypatch.setattr(celltower_store, "get_fresh_train_ping", _ahead_ping)

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r = await client.get("/api/express/live/92144", params={"refresh": "true"})
            assert r.status_code == 200
            assert r.headers["Cache-Control"] == LOCAL_LIVE_CACHE_HEADERS["Cache-Control"]
            data = r.json()
            assert data["source"] == "crowd_relay"
            assert data["isCrowdVerified"] is True
            assert data["isAtStation"] is False
            assert data["nextStationCode"] == "NIG"
            assert data["distanceToNextKm"] == pytest.approx(2.2)
            assert "Naigaon" in (data.get("statusMessage") or "")
            assert "Verified by passenger inside" in (data.get("statusMessage") or "")
            bsr_stop = next(s for s in data["stops"] if s["s"] == "BSR")
            assert bsr_stop["p"] == "departed"
            assert bsr_stop["pf"] == "3"
    finally:
        live_cache.clear()


@pytest.mark.anyio
async def test_station_exit_side_consensus_and_auto_fetch(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services import platform_store

    monkeypatch.setenv("PLATFORM_SQLITE_PATH", str(tmp_path / "pf_exits.db"))
    platform_store.reset_state_for_tests()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1st vote keeps exit side pending only for the submitting user
        r1 = await client.post(
            "/api/platforms/contribute",
            json={
                "trainNo": "92202",
                "stationCode": "ADH",
                "userId": "u1",
                "direction": "UP",
                "vote": "correct",
                "suggestedPlatform": "5",
                "exitSide": "right",
            },
        )
        assert r1.status_code == 200
        assert r1.json().get("verifiedExitSide") is None
        assert r1.json().get("userPendingExitSide") == "right"

        s1 = await client.get("/api/platforms/92202", params={"userId": "u1", "direction": "UP"})
        assert s1.status_code == 200
        assert s1.json()["verifiedExits"] == {}
        assert s1.json()["userPendingExits"].get("ADH|5") == "right"

        # 4 more unique users confirm on a different train (90388) -> promotes across all trains
        for idx in range(2, 6):
            r_more = await client.post(
                "/api/platforms/contribute",
                json={
                    "trainNo": "90388",
                    "stationCode": "ADH",
                    "userId": f"u{idx}",
                    "direction": "UP",
                    "vote": "confirm",
                    "suggestedPlatform": "5",
                    "exitSide": "right",
                },
            )
            assert r_more.status_code == 200

        s_all = await client.get("/api/platforms/92202", params={"direction": "UP"})
        assert s_all.status_code == 200
        assert s_all.json()["verifiedExits"].get("ADH|5") == "right"

        m_res = await client.get("/api/platforms/exits/map", params={"direction": "UP"})
        assert m_res.status_code == 200
        assert m_res.json()["entries"].get("ADH|5") == "right"
    platform_store.reset_state_for_tests()


@pytest.mark.anyio
async def test_active_local_92241_never_returns_or_caches_train_not_supported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from routers import express as express_router
    from scrapers import sources
    from services.live_cache import live_cache

    live_cache.clear()
    fake_ry_expired = {
        "tn": "92241",
        "nm": "Andheri - Bhayandar Local",
        "dl": "Train Discontinued",
        "cs": None,
        "lu": "",
        "status": "scheduled",
        "liveAvailable": False,
        "liveStatusReason": "train_not_supported",
        "source": "railyatri",
        "stops": [{"s": "ADH", "n": "Andheri", "p": "upcoming"}],
    }

    async def _fake_fetch_live_raced(train_no: str, journey_dt=None, *, fast_board: bool = False):
        return sources.SourceProbeResult(
            source="railyatri",
            ok=False,
            status_code=200,
            latency_ms=12.0,
            payload=fake_ry_expired,
            authoritative=False,
        )

    # Test real _refine_unavailable path inside fetch_live_raced via _adapter_specs stub
    monkeypatch.setattr(
        sources,
        "_adapter_specs",
        lambda tn, dt, for_debug=False: [
            ("railyatri", lambda: _fake_fetch_live_raced(tn, dt)),
        ],
    )
    res = await sources.fetch_live_raced("92241")
    assert res is not None
    assert res["liveAvailable"] is False
    assert res["liveStatusReason"] == "provider_temporarily_unavailable"

    # Route response must set CDN-Cache-Control / Cloudflare-CDN-Cache-Control: no-store
    from services import celltower_store
    monkeypatch.setattr(express_router, "fetch_live_raced", lambda *a, **kw: _async_val(res))
    monkeypatch.setattr(celltower_store, "get_fresh_train_ping", lambda *a, **kw: _async_val(None))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r = await client.get("/api/express/live/92241?date=today")
        assert r.status_code == 200
        body = r.json()
        assert body["liveStatusReason"] == "provider_temporarily_unavailable"
        assert "no-store" in (r.headers.get("cdn-cache-control") or "").lower()
        assert "no-store" in (r.headers.get("cloudflare-cdn-cache-control") or "").lower()
    live_cache.clear()


async def _async_val(val):
    return val


def test_http_pool_uses_http11_and_self_heals_on_wedged_transport():
    import asyncio
    from services import http_pool

    async def _run():
        await http_pool.close_http_client()
        try:
            c1 = http_pool.get_http_client()
            c2 = http_pool.get_http_client()
            assert c1 is c2
            # HTTP/2 multiplexed single-socket hangs must be disabled
            assert c1._transport._pool._http2 is False
            assert http_pool.schedule_http_pool_reset(force=True) is True
            c3 = http_pool.get_http_client()
            assert c3 is not c1
        finally:
            await http_pool.close_http_client()

    asyncio.run(_run())


def test_local_board_does_not_cache_transient_failed_trains_and_fast_board_delays_html(monkeypatch):
    from fastapi.testclient import TestClient
    from main import app
    from routers import stations as stations_router
    from services.live_cache import live_cache
    from services.source_health import source_health

    live_cache.clear()
    stations_router._BOARD_CACHE.clear()
    source_health.reset()

    delays = source_health.compute_race_delays(
        is_local=True,
        available_sources=["railradar", "railyatri", "confirmtkt_ssr"],
        min_secondary_delay=1.6,
    )
    assert delays["railradar"] == 0.0
    assert delays["railyatri"] >= 1.6
    assert delays["confirmtkt_ssr"] >= 1.85

    async def _fail_probe(tn, today_ist):
        return {
            "tn": tn,
            "liveAvailable": False,
            "liveStatusReason": "provider_temporarily_unavailable",
            "stops": [],
        }

    monkeypatch.setattr(stations_router, "_fetch_live_for_board", _fail_probe)
    client = TestClient(app)
    resp = client.get("/api/stations/local-board?station=Virar&trains=90364,90382")
    assert resp.status_code == 200
    assert "no-store" in (resp.headers.get("cache-control") or "").lower()
    assert "no-store" in (resp.headers.get("cdn-cache-control") or "").lower()
    assert len(stations_router._BOARD_CACHE) == 0


def test_data_sync_exposes_local_fares_hash_and_ota_endpoint():
    from fastapi.testclient import TestClient
    from main import app

    client = TestClient(app)
    sync_resp = client.get("/api/data/sync")
    assert sync_resp.status_code == 200
    sync_body = sync_resp.json()
    assert sync_body.get("local_fares_hash")

    fares_resp = client.get("/api/data/local-fares")
    assert fares_resp.status_code == 200
    fares_body = fares_resp.json()
    assert fares_body["hash"] == sync_body["local_fares_hash"]
    slabs = fares_body["data"]["slabs"]
    slab_71 = next(s for s in slabs if s["minKm"] == 71 and s["maxKm"] == 75)
    assert slab_71["secondClass"] == {
        "single": 20,
        "monthly": 400,
        "quarterly": 1095,
        "halfYearly": 2190,
        "yearly": 4375,
    }
    assert slab_71["firstClass"] == {
        "single": 115,
        "monthly": 1360,
        "quarterly": 3705,
        "halfYearly": 7400,
        "yearly": 14800,
    }
    assert slab_71["acLocal"] == {
        "single": 125,
        "weekly": 1310,
        "fortnightly": 1920,
        "monthly": 2520,
        "quarterly": 6835,
        "halfYearly": 13665,
        "yearly": 27330,
    }


def test_local_line_snapshot_returns_cached_entries_and_stop_platforms():
    from datetime import datetime
    from fastapi.testclient import TestClient
    from main import app
    from routers import stations as stations_router
    from services.live_cache import live_cache
    from services.store import store

    store.ensure_loaded()
    live_cache.clear()
    stations_router._LINE_SNAPSHOT_CACHE.clear()
    stations_router._LINE_LAST_WARMED_MONO.clear()

    today_dt = datetime.now(stations_router._IST)
    today_ist = today_dt.strftime("%Y-%m-%d")
    active_western, _ = stations_router._collect_active_line_trains("western", today_dt)
    if not active_western:
        return
    sample_tn = active_western[0]
    meta = store.local_trains_by_no[sample_tn]
    stops = list(meta.get("stops") or [])[:3]
    live_cache.set_cached(
        (sample_tn, today_ist),
        {
            "tn": sample_tn,
            "liveAvailable": True,
            "dl": "4 min Late",
            "status": "delayed",
            "stops": [
                {
                    "s": "VR" if idx == 0 else f"ST{idx}",
                    "n": st_name,
                    "p": "departed" if idx == 0 else "upcoming",
                    "pf": "5" if idx == 0 else "",
                }
                for idx, st_name in enumerate(stops)
            ],
        },
    )
    stations_router._LINE_LAST_WARMED_MONO["western"] = 1e18

    client = TestClient(app)
    resp = client.get("/api/stations/line-snapshot/western")
    assert resp.status_code == 200
    assert "s-maxage=15" in (resp.headers.get("cdn-cache-control") or "")
    body = resp.json()
    assert body["line"] == "western"
    assert sample_tn in body["entries"]
    entry = body["entries"][sample_tn]
    assert entry["liveAvailable"] is True
    assert entry["stopPlatforms"].get("VR") == "5"
    assert "min Late" in (entry["liveLocationText"] or "")
    stations_router._LINE_SNAPSHOT_CACHE.clear()
    stations_router._LINE_LAST_WARMED_MONO.clear()
    live_cache.clear()


def test_parse_railradar_live_handles_cancelled_train_with_empty_route():
    import json

    from scrapers.sources import _parse_railradar_live

    store.ensure_loaded()
    raw = json.dumps(
        {
            "success": True,
            "data": {
                "trainNumber": "92202",
                "trainName": "Virar - Borivali Local",
                "startDate": "2026-12-27",
                "lastUpdatedAt": "2026-12-27T02:30:14+05:30",
                "status": "cancelled",
                "isLive": True,
                "trackingMode": "none",
                "route": [],
                "exceptions": [
                    {
                        "type": "CANCELLED",
                        "message": "06:39 PM Borivali(S) local from Virar : Cancelled",
                    }
                ],
            },
        }
    )
    parsed = _parse_railradar_live(raw, "92202", expected_date_key="2026-12-27")
    assert parsed is not None
    assert parsed["liveAvailable"] is False
    assert parsed["status"] == "cancelled"
    assert parsed["liveStatusReason"] == "cancelled"
    assert parsed["dl"] == "Cancelled"
    assert "Cancelled" in (parsed["statusMessage"] or "")
    assert len(parsed["stops"]) >= 2


def test_data_sync_exposes_all_ota_bundles_and_matching_hashes():
    from fastapi.testclient import TestClient
    from main import app

    client = TestClient(app)
    sync_resp = client.get("/api/data/sync")
    assert sync_resp.status_code == 200
    sync_body = sync_resp.json()

    for key in (
        "local_timetable_hash",
        "local_fares_hash",
        "metro_fares_hash",
        "metro_networks_hash",
        "bus_bundle_hash",
        "stations_bundle_hash",
    ):
        assert sync_body.get(key), f"Missing {key} in /api/data/sync"

    mf = client.get("/api/data/metro-fares")
    assert mf.status_code == 200
    mf_body = mf.json()
    assert mf_body["hash"] == sync_body["metro_fares_hash"]
    assert "mumbai" in (mf_body["data"].get("cities") or {})

    mn = client.get("/api/data/metro-networks")
    assert mn.status_code == 200
    mn_body = mn.json()
    assert mn_body["hash"] == sync_body["metro_networks_hash"]
    assert mn_body["count"] == 18
    assert len(mn_body["cities"]) == 18

    bb = client.get("/api/data/bus-bundle")
    assert bb.status_code == 200
    bb_body = bb.json()
    assert bb_body["hash"] == sync_body["bus_bundle_hash"]
    assert bb_body["stops_count"] > 100
    assert bb_body["routes_count"] > 100

    sb = client.get("/api/data/stations-bundle")
    assert sb.status_code == 200
    sb_body = sb.json()
    assert sb_body["hash"] == sync_body["stations_bundle_hash"]
    assert sb_body["stations_count"] > 1000
    assert sb_body["popular_count"] >= 5


def test_railradar_stamps_fresh_fetch_time_on_live_update():
    import json
    from datetime import datetime, timedelta, timezone

    from scrapers.sources import _parse_railradar_live

    store.ensure_loaded()
    today_ist = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")

    stale_obs = {
        "success": True,
        "data": {
            "trainNumber": "90440",
            "trainName": "Virar - Churchgate Local",
            "startDate": today_ist,
            "lastUpdatedAt": f"{today_ist}T00:05:10+05:30",
            "status": "running",
            "isLive": True,
            "trackingMode": "real-time",
            "delayMinutes": 10,
            "currentLocation": {
                "stationCode": "VLP",
                "stationName": "Vile Parle",
                "sequence": 14,
                "status": "departed",
                "distanceFromOriginKm": 39.2,
            },
            "nextHalt": {"stationCode": "BA", "stationName": "Bandra", "distance": 46.0},
            "route": [
                {
                    "sequence": 13,
                    "stationCode": "ADH",
                    "stationName": "Andheri",
                    "isHalt": True,
                    "status": "departed",
                    "scheduledArrival": f"{today_ist}T12:40:00+05:30",
                    "scheduledDeparture": f"{today_ist}T12:41:00+05:30",
                    "actualArrival": f"{today_ist}T12:50:45+05:30",
                    "provenance": "observed",
                    "distance": 38.3,
                },
                {
                    "sequence": 14,
                    "stationCode": "VLP",
                    "stationName": "Vile Parle",
                    "isHalt": False,
                    "status": "departed",
                    "scheduledArrival": f"{today_ist}T12:43:00+05:30",
                    "scheduledDeparture": f"{today_ist}T12:43:00+05:30",
                    "provenance": "predicted",
                    "distance": 40.0,
                },
                {
                    "sequence": 17,
                    "stationCode": "BA",
                    "stationName": "Bandra",
                    "isHalt": True,
                    "status": "upcoming",
                    "scheduledArrival": f"{today_ist}T12:49:00+05:30",
                    "scheduledDeparture": f"{today_ist}T12:50:00+05:30",
                    "actualArrival": f"{today_ist}T13:06:00+05:30",
                    "provenance": "predicted",
                    "distance": 46.0,
                },
            ],
        },
    }
    parsed = _parse_railradar_live(
        json.dumps(stale_obs), "90440", expected_date_key=today_ist
    )
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    # Every fresh upstream live fetch stamps current IST fetch time ("Updated few seconds ago")
    lu_dt = datetime.fromisoformat(parsed["lu"])
    assert abs((datetime.now(timezone(timedelta(hours=5, minutes=30))) - lu_dt).total_seconds()) < 10


def test_diagnostics_timeout_guard_and_snapshot_canary_throttle(monkeypatch):
    import asyncio
    from fastapi.testclient import TestClient

    from main import app
    from routers import stations as stations_router
    from services import celltower_store
    from services.source_health import source_health

    # 1. celltower_store.get_diagnostics must fail fast and reset pool on timeout
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_KEY", "test-key")

    class _HangingClient:
        async def get(self, *args, **kwargs):
            await asyncio.sleep(30)

    reset_called = []
    monkeypatch.setattr(celltower_store, "get_http_client", lambda: _HangingClient())
    monkeypatch.setattr(
        celltower_store,
        "schedule_http_pool_reset",
        lambda **kw: reset_called.append(True) or True,
    )

    async def _fast_diag():
        # Verify inner wait_for triggers cleanly even with shorter timeout patched
        orig_wait_for = asyncio.wait_for

        async def _short_wait_for(aw, timeout=None):
            return await orig_wait_for(aw, timeout=0.05)

        monkeypatch.setattr(asyncio, "wait_for", _short_wait_for)
        return await celltower_store.get_diagnostics()

    diag = asyncio.run(_fast_diag())
    assert reset_called == [True]
    assert "timed out" in (diag.get("last_error") or "").lower()

    # 2. When both local sources are down, line-snapshot throttles bg warm to <=2 canary trains
    captured_batches = []

    async def _fake_bg(line_slug, today_ist, train_nos):
        captured_batches.append(list(train_nos))
        stations_router._LINE_REFRESH_TASKS.pop(line_slug, None)

    monkeypatch.setattr(stations_router, "_refresh_line_snapshot_bg", _fake_bg)
    monkeypatch.setattr(
        source_health,
        "get_status",
        lambda name, category=None: "down" if name in ("railradar", "railyatri") else "healthy",
    )
    stations_router._LINE_SNAPSHOT_CACHE.clear()
    stations_router._LINE_SNAPSHOT_STALE.clear()
    stations_router._LINE_LAST_WARMED_MONO.clear()

    client = TestClient(app)
    resp = client.get("/api/stations/line-snapshot/western")
    assert resp.status_code == 200
    assert captured_batches and len(captured_batches[0]) <= 2


def test_http_pool_rotates_on_clustered_timeouts_and_idle(monkeypatch):
    from services import http_pool

    fake_now = [1000.0]
    monkeypatch.setattr(http_pool.time, "monotonic", lambda: fake_now[0])
    resets = []
    monkeypatch.setattr(
        http_pool,
        "schedule_http_pool_reset",
        lambda **kw: resets.append(kw.get("force", False)) or True,
    )

    # First timeout arms window without immediate reset; 2nd within 8s triggers reset
    http_pool._timeout_window_start = 0.0
    http_pool._timeout_hits = 0
    assert http_pool.record_client_timeout() is False
    fake_now[0] += 3.0
    assert http_pool.record_client_timeout() is True
    assert len(resets) == 1

    # Idle pool (>90s unused) rotates proactively before reuse
    class _DummyClient:
        is_closed = False

    http_pool._client = _DummyClient()  # type: ignore[assignment]
    http_pool._last_used_mono = fake_now[0]
    fake_now[0] += 95.0
    http_pool.get_http_client()
    assert resets[-1] is True
    http_pool._client = None


@pytest.mark.anyio
async def test_single_train_railradar_retries_only_when_healthy(monkeypatch):
    from datetime import datetime
    from scrapers import sources
    from services.source_health import source_health

    sources._RAILRADAR_BLOCKED_UNTIL = 0.0
    retry_flags = []

    async def _fake_run_source(source_name, url, parser, train_no, **kw):
        if source_name == "railradar":
            retry_flags.append(bool(kw.get("retry_on_timeout")))
        return sources.SourceProbeResult(source=source_name, ok=False, error="stub")

    monkeypatch.setattr(sources, "_run_source", _fake_run_source)
    monkeypatch.setattr(source_health, "get_status", lambda name, category=None: "healthy")

    dt = datetime.now(sources._IST)
    # Single-train view while healthy -> retries enabled
    await sources.fetch_live_raced("92114", dt, fast_board=False)
    # Fast background board sweep -> retries disabled (zero extra load)
    await sources.fetch_live_raced("92114", dt, fast_board=True)
    # While RailRadar is down -> retries disabled even on single-train view
    monkeypatch.setattr(source_health, "get_status", lambda name, category=None: "down")
    await sources.fetch_live_raced("92114", dt, fast_board=False)

    assert retry_flags == [True, False, False]


def test_backward_regression_blocks_km_to_next_snapping_back_to_departed():
    from datetime import datetime, timedelta, timezone
    from services.live_cache import is_backward_live_regression

    now = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    stops = [
        {"s": "VR", "n": "Virar", "p": "departed"},
        {"s": "BYR", "n": "Bhayandar", "p": "departed"},
        {"s": "MIRA", "n": "Mira Road", "p": "upcoming"},
    ]
    prev_km = {
        "tn": "92114",
        "liveAvailable": True,
        "cs": "BYR",
        "lu": now.isoformat(),
        "journeyDate": now.strftime("%Y-%m-%d"),
        "statusMessage": "2 km to Mira Road",
        "stops": stops,
    }
    cand_dep = {
        **prev_km,
        "lu": (now + timedelta(seconds=60)).isoformat(),
        "statusMessage": "Departed Bhayandar",
    }
    cand_farther = {
        **prev_km,
        "lu": (now + timedelta(seconds=60)).isoformat(),
        "statusMessage": "3 km to Mira Road",
    }
    cand_closer = {
        **prev_km,
        "lu": (now + timedelta(seconds=60)).isoformat(),
        "statusMessage": "1 km to Mira Road",
    }
    assert is_backward_live_regression(prev_km, cand_dep) is True
    assert is_backward_live_regression(prev_km, cand_farther) is True
    assert is_backward_live_regression(prev_km, cand_closer) is False


def test_railradar_emits_sub_1km_meters_instead_of_reverting_to_departed():
    import json
    from datetime import datetime, timedelta, timezone
    from scrapers.sources import _parse_railradar_live

    store.ensure_loaded()
    today_ist = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")
    payload = {
        "success": True,
        "data": {
            "trainNumber": "92114",
            "trainName": "Virar - Andheri Local",
            "startDate": today_ist,
            "lastUpdatedAt": f"{today_ist}T12:35:30+05:30",
            "status": "running",
            "isLive": True,
            "trackingMode": "real-time",
            "delayMinutes": 0,
            "currentLocation": {
                "stationCode": "BYR",
                "stationName": "Bhayandar",
                "sequence": 1,
                "status": "departed",
                "distanceFromOriginKm": 19.3,
            },
            "nextHalt": {"stationCode": "MIRA", "stationName": "Mira Road", "distance": 20.0},
            "route": [
                {
                    "sequence": 1,
                    "stationCode": "BYR",
                    "stationName": "Bhayandar",
                    "isHalt": True,
                    "status": "departed",
                    "scheduledDeparture": f"{today_ist}T12:28:00+05:30",
                    "actualDeparture": f"{today_ist}T12:28:00+05:30",
                    "provenance": "observed",
                    "distance": 16.8,
                },
                {
                    "sequence": 2,
                    "stationCode": "MIRA",
                    "stationName": "Mira Road",
                    "isHalt": True,
                    "status": "upcoming",
                    "scheduledArrival": f"{today_ist}T12:32:00+05:30",
                    "distance": 20.0,
                },
            ],
        },
    }
    parsed = _parse_railradar_live(json.dumps(payload), "92114", expected_date_key=today_ist)
    assert parsed is not None
    assert parsed["statusMessage"] == "700 m to Mira Road"


@pytest.mark.anyio
async def test_memu_61001_chaining_and_unbundled_express_20685_yesterday_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import datetime, timedelta
    from routers import express as express_router
    from scrapers import sources as sources_mod
    from services.store import store

    store._loaded = False
    store.ensure_loaded()
    t61001 = store.local_trains_by_no.get("61001")
    assert t61001 is not None
    assert "Virar" in (t61001.get("stops") or [])
    assert "Diva" in (t61001.get("stops") or [])

    live_cache.clear()
    now_ist = datetime.now(sources_mod._IST)
    today_ymd = now_ist.strftime("%Y-%m-%d")
    yest_ymd = (now_ist - timedelta(days=1)).strftime("%Y-%m-%d")

    async def _fake_fetch_live(clean_no: str, journey_dt=None, **kwargs):
        d = (journey_dt or now_ist).strftime("%Y-%m-%d")
        if clean_no == "61001":
            return {
                "tn": "61001",
                "nm": "Boisar - Vasai Road MEMU",
                "dl": "12 min late",
                "cs": "BSR",
                "lu": f"{today_ymd}T09:56:49+05:30",
                "status": "late",
                "liveAvailable": True,
                "journeyCompleted": True,
                "journeyDate": today_ymd,
                "stops": [
                    {"s": "BOR", "n": "Boisar", "sd": "08:35", "p": "departed"},
                    {"s": "VR", "n": "Virar", "sa": "09:24", "sd": "09:25", "p": "departed"},
                    {"s": "BSR", "n": "Vasai Road", "sa": "09:45", "p": "destination_reached"},
                ],
            }
        if clean_no == "61003":
            return {
                "tn": "61003",
                "nm": "Vasai Road - Diva Local",
                "dl": "21 min late",
                "cs": "BIRD",
                "currentStationName": "Bhivandi Road",
                "lu": f"{today_ymd}T10:37:00+05:30",
                "status": "very_late",
                "liveAvailable": True,
                "journeyCompleted": False,
                "journeyDate": today_ymd,
                "statusMessage": "Arriving Bhivandi Road",
                "stops": [
                    {"s": "BSR", "n": "Vasai Road", "sd": "09:40", "p": "departed"},
                    {"s": "BIRD", "n": "Bhivandi Road", "sa": "10:18", "sd": "10:19", "p": "upcoming"},
                    {"s": "DIVA", "n": "Diva", "sa": "10:50", "p": "upcoming"},
                ],
            }
        if clean_no == "20685":
            if d == today_ymd:
                return {
                    "tn": "20685",
                    "nm": "Gandhidham - KSR Bengaluru SF Express",
                    "dl": "Not Running Today",
                    "liveAvailable": False,
                    "liveStatusReason": "not_running_on_date",
                    "journeyDate": today_ymd,
                    "stops": [
                        {"s": "GIMB", "n": "Gandhidham Bg", "sd": "09:15", "p": "upcoming"},
                        {"s": "SBC", "n": "KSR Bengaluru", "sa": "06:40", "p": "upcoming"},
                    ],
                }
            if d == yest_ymd:
                return {
                    "tn": "20685",
                    "nm": "Gandhidham - KSR Bengaluru SF Express",
                    "dl": "7 min late",
                    "cs": "NAG",
                    "currentStationName": "Nagargali",
                    "lu": f"{today_ymd}T10:45:00+05:30",
                    "status": "late",
                    "liveAvailable": True,
                    "journeyCompleted": False,
                    "journeyDate": yest_ymd,
                    "statusMessage": "Passing Nagargali",
                    "stops": [
                        {"s": "GIMB", "n": "Gandhidham Bg", "sd": "09:15", "p": "departed"},
                        {"s": "NAG", "n": "Nagargali", "sa": "10:38", "p": "passing"},
                        {"s": "SBC", "n": "KSR Bengaluru", "sa": "06:40", "p": "upcoming"},
                    ],
                }
        return None

    monkeypatch.setattr(express_router, "fetch_live_raced", _fake_fetch_live)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r61001 = await client.get("/api/express/live/61001")
        assert r61001.status_code == 200
        b61001 = r61001.json()
        assert b61001["tn"] == "61001"
        assert b61001["nm"] == "Boisar - Diva"
        assert b61001["cs"] == "BIRD"
        assert b61001["journeyCompleted"] is False

        r20685 = await client.get("/api/express/live/20685")
        assert r20685.status_code == 200
        b20685 = r20685.json()
        assert b20685["liveAvailable"] is True
        assert b20685["journeyDate"] == yest_ymd
        assert b20685["cs"] == "NAG"

        live_cache.clear()
        s20685 = await client.get("/api/express/schedule/20685")
        assert s20685.status_code == 200
        assert len(s20685.json()["stops"]) >= 2


def test_l2_live_cache_disabled_by_default_on_single_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services.live_cache import _SharedLiveBackend

    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.delenv("LIVE_CACHE_L2_ENABLED", raising=False)
    assert _SharedLiveBackend._l2_enabled() is False

    monkeypatch.setenv("VERCEL", "1")
    assert _SharedLiveBackend._l2_enabled() is True

    monkeypatch.setenv("LIVE_CACHE_L2_ENABLED", "0")
    assert _SharedLiveBackend._l2_enabled() is False

    monkeypatch.setenv("LIVE_CACHE_L2_ENABLED", "1")
    assert _SharedLiveBackend._l2_enabled() is True


def test_railradar_delayed_overnight_not_started_propagates_delay_and_fresh_lu() -> None:
    import json
    from scrapers.sources import _parse_railradar_live

    payload = {
        "success": True,
        "data": {
            "trainNumber": "91024",
            "trainName": "Virar - Borivali Local",
            "status": "not-started",
            "trackingMode": "real-time",
            "isLive": True,
            "startDate": "2026-12-30",
            "lastUpdatedAt": "2026-12-30T23:57:00+05:30",
            "route": [
                {
                    "sequence": 1,
                    "stationCode": "VR",
                    "stationName": "Virar",
                    "isHalt": True,
                    "status": "at-station",
                    "scheduledDeparture": "2026-12-30T23:57:00+05:30",
                    "actualDeparture": "2026-12-31T00:40:00+05:30",
                    "distance": 0,
                },
                {
                    "sequence": 2,
                    "stationCode": "NSP",
                    "stationName": "Nallasopara",
                    "isHalt": True,
                    "status": "upcoming",
                    "scheduledArrival": "2026-12-31T00:03:00+05:30",
                    "scheduledDeparture": "2026-12-31T00:04:00+05:30",
                    "distance": 4,
                },
                {
                    "sequence": 3,
                    "stationCode": "BVI",
                    "stationName": "Borivali",
                    "isHalt": True,
                    "status": "upcoming",
                    "scheduledArrival": "2026-12-31T00:32:00+05:30",
                    "distance": 26,
                },
            ],
        },
    }
    parsed = _parse_railradar_live(
        json.dumps(payload),
        "91024",
        expected_date_key="2026-12-30",
    )
    assert parsed is not None
    assert parsed["dl"] == "Right Time"
    assert parsed["liveStatusReason"] == "not_started_yet"
    assert "12:40 AM" in parsed["statusMessage"]
    assert "43 min late" in parsed["statusMessage"]
    assert parsed["stops"][1]["aa"] == "00:46"
    assert parsed["stops"][1]["ad"] == "00:47"
    assert parsed["stops"][2]["aa"] == "01:15"
    assert parsed["stops"][2]["ad"] is None
    assert parsed["lu"] != "2026-12-30T23:57:00+05:30"


def test_delayed_not_started_90299_with_tracking_none_and_mumbai_9xxxx_skips_railyatri() -> None:
    import json
    from datetime import datetime
    from scrapers.sources import _IST, _adapter_specs, _parse_railradar_live

    today_key = datetime.now(_IST).strftime("%Y-%m-%d")
    payload_90299 = {
        "success": True,
        "data": {
            "trainNumber": "90299",
            "trainName": "Churchgate - Borivali Slow",
            "status": "not-started",
            "trackingMode": "none",
            "isLive": True,
            "delayMinutes": 38,
            "startDate": today_key,
            "route": [
                {
                    "sequence": 1,
                    "stationCode": "CCG",
                    "stationName": "Churchgate",
                    "isHalt": True,
                    "status": "at-station",
                    "scheduledDeparture": f"{today_key}T00:05:00+05:30",
                    "distance": 0,
                },
                {
                    "sequence": 2,
                    "stationCode": "MEL",
                    "stationName": "Marine Lines",
                    "isHalt": True,
                    "status": "upcoming",
                    "scheduledArrival": f"{today_key}T00:08:00+05:30",
                    "scheduledDeparture": f"{today_key}T00:09:00+05:30",
                    "distance": 2,
                },
            ],
        },
    }
    parsed = _parse_railradar_live(
        json.dumps(payload_90299),
        "90299",
        expected_date_key=today_key,
    )
    assert parsed is not None
    assert parsed["liveAvailable"] is True
    assert parsed["liveStatusReason"] == "not_started_yet"
    assert parsed["dl"] == "Right Time"
    assert "38 min late" in parsed["statusMessage"]
    assert parsed["stops"][1]["aa"] == "00:46"

    local_specs = [name for name, _ in _adapter_specs("90301", datetime.now(_IST))]
    assert local_specs == ["railradar"]
    exp_specs = [name for name, _ in _adapter_specs("12951", datetime.now(_IST))]
    assert exp_specs[0] == "railradar"
    assert exp_specs[1] == "railyatri"


def test_root_serves_html_for_browsers_and_json_for_api() -> None:
    from fastapi.testclient import TestClient
    from main import app

    client = TestClient(app)
    r_json = client.get("/", headers={"Accept": "application/json"})
    assert r_json.status_code == 200
    assert r_json.json()["service"] == "find-my-train-api"

    r_html = client.get("/", headers={"Accept": "text/html,application/xhtml+xml"})
    assert r_html.status_code == 200
    assert "text/html" in (r_html.headers.get("content-type") or "")
    assert "Find My Train" in r_html.text


def test_station_master_includes_srinagar_kashmir_usbrl_and_major_hubs() -> None:
    from fastapi.testclient import TestClient
    from main import app

    client = TestClient(app)
    r_srinagar = client.get("/api/stations/search", params={"q": "srinagar"})
    assert r_srinagar.status_code == 200
    codes = {s["code"] for s in r_srinagar.json()["stations"]}
    assert {"SINA", "SNAR"}.issubset(codes)

    r_bundle = client.get("/api/data/stations-bundle")
    assert r_bundle.status_code == 200
    all_codes = {s["code"] for s in r_bundle.json()["stations"]}
    for expected in ("SINA", "BRML", "BDGM", "BAHL", "REAI", "QG", "AYC", "PRYJ", "RKMP", "EKNR", "CSMT", "URAN"):
        assert expected in all_codes


def test_line_snapshot_merges_live_cache_from_other_users_and_origin_ranking() -> None:
    from datetime import datetime
    from fastapi.testclient import TestClient
    from main import app
    from routers import stations as stations_router
    from services.live_cache import live_cache
    from services.store import store

    store.ensure_loaded()
    today_dt = datetime.now(stations_router._IST)
    today_ist = today_dt.strftime("%Y-%m-%d")
    active_trains, _ = stations_router._collect_active_line_trains("western", today_dt)
    assert active_trains, "Expected active western line trains in current IST window"
    target_tn = active_trains[0]
    meta = store.local_trains_by_no[target_tn]

    saved_cache = stations_router._LINE_SNAPSHOT_CACHE.get("western")
    saved_stale = stations_router._LINE_SNAPSHOT_STALE.get("western")
    saved_last_warmed = stations_router._LINE_LAST_WARMED_MONO.get("western")
    try:
        # Simulate User 1 having seeded a cached snapshot WITHOUT target_tn,
        # then User 1's /local-board probe warming live_cache for target_tn.
        stations_router._LINE_SNAPSHOT_CACHE["western"] = {
            "line": "western",
            "updatedAt": today_dt.isoformat(),
            "scheduleVersion": "1.0.0",
            "activeCount": len(active_trains),
            "liveCount": 0,
            "inactiveToday": [],
            "entries": {},
        }
        stations_router._LINE_LAST_WARMED_MONO["western"] = 9e12
        live_cache._cache[(target_tn, today_ist)] = {
            "tn": target_tn,
            "liveAvailable": True,
            "dl": "5 min Late",
            "cs": meta.get("from_code") or "VR",
            "stops": [
                {"s": meta.get("from_code") or "VR", "n": meta.get("from_station") or "Virar", "p": "departed", "pf": "2"},
                {"s": meta.get("to_code") or "DR", "n": meta.get("to_station") or "Dadar", "p": "upcoming", "pf": "3"},
            ],
        }

        client = TestClient(app)
        resp = client.get("/api/stations/line-snapshot/western")
        assert resp.status_code == 200
        body = resp.json()
        assert target_tn in body["entries"]
        assert body["entries"][target_tn]["liveAvailable"] is True
        assert body["entries"][target_tn]["delayMinutes"] == 5
        assert body["liveCount"] >= 1
    finally:
        live_cache._cache.pop((target_tn, today_ist), None)
        if saved_cache is not None:
            stations_router._LINE_SNAPSHOT_CACHE["western"] = saved_cache
        else:
            stations_router._LINE_SNAPSHOT_CACHE.pop("western", None)
        if saved_stale is not None:
            stations_router._LINE_SNAPSHOT_STALE["western"] = saved_stale
        else:
            stations_router._LINE_SNAPSHOT_STALE.pop("western", None)
        if saved_last_warmed is not None:
            stations_router._LINE_LAST_WARMED_MONO["western"] = saved_last_warmed
        else:
            stations_router._LINE_LAST_WARMED_MONO.pop("western", None)


def test_not_started_yet_delayed_red_text_preserves_ontime_none() -> None:
    from routers.stations import _build_local_live_location_text

    stops = [
        {"s": "CCG", "n": "Churchgate", "p": "not_departed"},
        {"s": "VR", "n": "Virar", "p": "not_departed"},
    ]
    assert _build_local_live_location_text(
        {"liveAvailable": True, "liveStatusReason": "not_started_yet"},
        stops,
        None,
    ) is None
    assert _build_local_live_location_text(
        {"liveAvailable": True, "liveStatusReason": "not_started_yet"},
        stops,
        2,
    ) is None
    delayed_text = _build_local_live_location_text(
        {
            "liveAvailable": True,
            "liveStatusReason": "not_started_yet",
            "statusMessage": "Yet to start from Churchgate (12 min late)",
        },
        stops,
        12,
    )
    assert delayed_text == "Starts Churchgate • 12 min Late"



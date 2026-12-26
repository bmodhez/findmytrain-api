from fastapi.testclient import TestClient

from main import app

client = TestClient(app)


def test_bus_routes_search_321_vvmt():
    resp = client.get("/api/bus/routes", params={"q": "321"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] >= 2
    ops = {r["operator"] for r in data["routes"]}
    assert "VVMT" in ops
    assert "BEST" in ops


def test_bus_nearby_stops_virar():
    # Near Virar / Arnala
    resp = client.get("/api/bus/stops/nearby", params={"lat": 19.4559, "lng": 72.8114, "radius_km": 3.0})
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] >= 1
    first = data["stops"][0]
    assert first["distance_m"] >= 0
    assert first["walking_minutes"] >= 1


def test_bus_route_detail_and_honest_live():
    routes_resp = client.get("/api/bus/routes", params={"q": "321", "operator": "VVMT"})
    assert routes_resp.status_code == 200
    rid = routes_resp.json()["routes"][0]["route_id"]

    detail_resp = client.get(f"/api/bus/route/{rid}")
    assert detail_resp.status_code == 200
    detail = detail_resp.json()
    assert detail["bus_no"] == "321"
    assert detail["operator"] == "VVMT"
    assert len(detail["stops"]) >= 5
    assert detail["stops"][0]["sequence"] == 1

    live_resp = client.get(f"/api/bus/live/{rid}")
    assert live_resp.status_code == 200
    live = live_resp.json()
    assert live["live_available"] is False
    assert live["state"] == "UNAVAILABLE"


def test_expanded_operators_best_and_msrtc_mmr():
    msrtc = client.get("/api/bus/routes", params={"operator": "MSRTC", "limit": 200})
    assert msrtc.status_code == 200
    assert msrtc.json()["total_matched"] >= 170

    best = client.get("/api/bus/routes", params={"operator": "BEST", "limit": 50})
    assert best.status_code == 200
    assert best.json()["total_matched"] >= 1500


def test_umc_routes_and_stops():
    umc = client.get("/api/bus/routes", params={"operator": "UMC", "limit": 50})
    assert umc.status_code == 200
    data = umc.json()
    assert data["total_matched"] == 6
    bus_nos = {r["bus_no"] for r in data["routes"]}
    assert bus_nos == {"101", "102", "201A"}

    detail = client.get("/api/bus/route/umc_101_0")
    assert detail.status_code == 200
    d = detail.json()
    assert d["operator"] == "UMC"
    assert len(d["stops"]) == 26
    assert d["stops"][0]["name"] == "Shahad Railway Station"
    assert d["stops"][-1]["name"] == "Shiv Mandir"


def test_bus_journey_plan_direct_and_invalid():
    resp = client.get(
        "/api/bus/plan",
        params={"from_q": "Arnala", "to_q": "Virar", "departure_min": 600, "direct_only": True},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["schedule_type"] == "SCHEDULED"
    assert data["count"] >= 1
    assert data["journeys"][0]["is_direct"] is True
    assert data["journeys"][0]["fare_inr"] is None

    empty = client.get("/api/bus/plan", params={"from_q": "Arnala", "to_q": "NonExistentStopXYZ"})
    assert empty.status_code == 200
    assert empty.json()["count"] == 0


def test_crowd_live_bus_and_metro():
    routes_resp = client.get("/api/bus/routes", params={"q": "321", "operator": "VVMT"})
    assert routes_resp.status_code == 200
    rid = routes_resp.json()["routes"][0]["route_id"]

    # Initially empty
    empty_crowd = client.get(f"/api/live/crowd/bus/{rid}")
    assert empty_crowd.status_code == 200
    assert empty_crowd.json()["live_available"] is False

    # Report active onboard bus rider position
    post_bus = client.post(
        f"/api/live/crowd/bus/{rid}",
        json={
            "user_id": "test_bus_rider_1",
            "stop_name": "Jakat Naka",
            "stop_index": 2,
            "next_stop_name": "Virat Nagar",
            "distance_meters": 120,
            "lat": 19.4559,
            "lng": 72.8114,
        },
    )
    assert post_bus.status_code == 200
    bus_data = post_bus.json()
    assert bus_data["live_available"] is True
    assert bus_data["stop_name"] == "Jakat Naka"
    assert bus_data["stop_index"] == 2
    assert bus_data["active_riders"] >= 1

    # Official /api/bus/live endpoint surfaces crowd-live location automatically
    live_bus = client.get(f"/api/bus/live/{rid}")
    assert live_bus.status_code == 200
    live_json = live_bus.json()
    assert live_json["live_available"] is True
    assert live_json["state"] == "LIVE_CROWD"
    assert live_json["stop_name"] == "Jakat Naka"
    assert "Jakat Naka" in live_json["message"]

    # Report active onboard metro rider position (route key with pipes/spaces + trip_id/speed)
    metro_key = "mumbai|Aqua|Aarey JVLR"
    post_metro = client.post(
        f"/api/live/crowd/metro/{metro_key}",
        json={
            "user_id": "test_metro_rider_1",
            "stop_name": "BKC",
            "stop_index": 17,
            "next_stop_name": "Bandra Colony",
            "distance_meters": 380,
            "trip_id": "mumbai|Aqua|Cuffe Parade|Aarey JVLR|22:20",
            "speed_kmph": 44.5,
        },
    )
    assert post_metro.status_code == 200
    metro_data = post_metro.json()
    assert metro_data["live_available"] is True
    assert metro_data["mode"] == "metro"
    assert metro_data["stop_name"] == "BKC"
    assert metro_data["stop_index"] == 17
    assert metro_data["trip_id"] == "mumbai|Aqua|Cuffe Parade|Aarey JVLR|22:20"
    assert metro_data["speed_kmph"] == 44.5
    assert len(metro_data["active_trips"]) == 1
    assert metro_data["active_trips"][0]["trip_id"] == "mumbai|Aqua|Cuffe Parade|Aarey JVLR|22:20"

    get_metro = client.get(f"/api/live/crowd/metro/{metro_key}")
    assert get_metro.status_code == 200
    assert get_metro.json()["stop_name"] == "BKC"
    assert get_metro.json()["active_trips"][0]["speed_kmph"] == 44.5


def test_line_chat_train_scoped_filter():
    # Post message scoped to train 92154 on western line
    post_resp = client.post(
        "/api/chat/western/messages",
        json={
            "sender_id": "test_sender_92154",
            "sender_name": "Modh Bhavin",
            "message_text": "Hi",
            "sent_from_station": "Virar",
            "train_number": "92154",
            "journey_time": "14:51",
            "from_station": "Virar",
            "to_station": "Andheri",
        },
    )
    assert post_resp.status_code == 200

    # Also post a general message without train_number
    post_gen = client.post(
        "/api/chat/western/messages",
        json={
            "sender_id": "test_sender_gen",
            "sender_name": "Nafisa",
            "message_text": "Which slow next?",
        },
    )
    assert post_gen.status_code == 200

    # Filtered fetch for train 92154 shows ONLY 92154 messages
    scoped = client.get("/api/chat/western/messages", params={"train_number": "92154"})
    assert scoped.status_code == 200
    scoped_msgs = scoped.json()["messages"]
    assert any(m["message_text"] == "Hi" and m["train_number"] == "92154" for m in scoped_msgs)
    assert all(m["train_number"] == "92154" for m in scoped_msgs)

    # Unfiltered Western Line discussion shows BOTH train-specific and general messages
    all_line = client.get("/api/chat/western/messages")
    assert all_line.status_code == 200
    texts = {m["message_text"] for m in all_line.json()["messages"]}
    assert "Hi" in texts
    assert "Which slow next?" in texts


def test_bus_ping_route_and_accuracy_validation_and_expiry():
    from datetime import datetime, timedelta, timezone
    from crowd_live_store import crowd_live_store

    routes_resp = client.get("/api/bus/routes", params={"q": "321", "operator": "VVMT"})
    assert routes_resp.status_code == 200
    rid = routes_resp.json()["routes"][0]["route_id"]

    detail_resp = client.get(f"/api/bus/route/{rid}")
    assert detail_resp.status_code == 200
    first_stop = detail_resp.json()["stops"][0]
    slat, slng = first_stop["lat"], first_stop["lng"]

    # Reject poor GPS accuracy > 100m
    bad_acc = client.post(
        "/api/bus/ping",
        json={
            "route_id": rid,
            "lat": slat,
            "lng": slng,
            "accuracy": 140.0,
            "user_id": "test_bus_ping_user",
        },
    )
    assert bad_acc.status_code == 400

    # Reject off-route GPS > 500m away
    off_route = client.post(
        "/api/bus/ping",
        json={
            "route_id": rid,
            "lat": slat + 0.05,
            "lng": slng + 0.05,
            "accuracy": 18.0,
            "user_id": "test_bus_ping_user",
        },
    )
    assert off_route.status_code == 400

    # Accept valid onboard GPS within 500m & <= 100m accuracy
    good = client.post(
        "/api/bus/ping",
        json={
            "route_id": rid,
            "lat": slat,
            "lng": slng,
            "accuracy": 16.0,
            "user_id": "test_bus_ping_user",
        },
    )
    assert good.status_code == 200
    g_body = good.json()
    assert g_body["is_crowd_verified"] is True
    assert g_body["distance_meters"] <= 50

    live_resp = client.get(f"/api/bus/live/{rid}")
    assert live_resp.status_code == 200
    live_body = live_resp.json()
    assert live_body["live_available"] is True
    assert live_body["is_crowd_verified"] is True
    assert live_body["updated_seconds_ago"] <= 5

    # Simulate > 300s staleness in memory bucket -> must expire cleanly
    channel = crowd_live_store._channel("bus", rid)
    for doc in crowd_live_store._memory.get(channel, {}).values():
        doc["updated_at_dt"] = datetime.now(timezone.utc) - timedelta(seconds=360)

    expired_resp = client.get(f"/api/bus/live/{rid}")
    assert expired_resp.status_code == 200
    assert expired_resp.json()["live_available"] is False
    assert expired_resp.json()["state"] == "UNAVAILABLE"

import fakeredis

from busstream import demo
from busstream.bustime import to_pings
from busstream.report import excess_wait_s, summarize
from busstream.simulator import simulate
from busstream.state import InMemoryState, RedisState


def test_simulated_feed_is_imperfect_like_a_real_one():
    feed = simulate(duration_s=3600, seed=1)
    ids = [p.message_id for _, p in feed]
    assert len(ids) > len(set(ids))                                   # duplicates exist
    arrivals = [a for a, _ in feed]
    events = [p.event_time for _, p in feed]
    assert arrivals == sorted(arrivals) and events != sorted(events)  # out of order by event time


def test_demo_accounts_for_every_message_and_finds_bunching():
    out = demo.run(duration_s=5400, seed=2)
    s = out["stats"]
    assert s["received"] == s["processed"] + s["duplicates"] + s["late"] + s["invalid"] + s["off_route"]
    assert out["alerts"]["bunching"] > 0
    for r in out["report"]:
        # Bunching compounds along a route.
        assert r["bunching_last_third_pct"] >= r["bunching_first_third_pct"]


def test_excess_wait_time():
    assert excess_wait_s([360] * 10, 360) == 0                        # perfectly even service
    # Same number of buses, but paired up: riders wait much longer on average.
    assert excess_wait_s([60, 660] * 5, 360) > 100


def test_summary_rates():
    recs = [{"route": "R", "stop_index": i, "headway_s": h, "scheduled_s": 300, "ratio": h / 300}
            for i, h in enumerate([300, 300, 30, 900, 300, 300])]
    row = summarize(recs)[0]
    assert row["bunching_rate_pct"] == round(100 / 6, 1) and row["big_gap_rate_pct"] == round(100 / 6, 1)


def test_redis_state_geo_queries_and_expiry():
    r = fakeredis.FakeRedis(decode_responses=True)
    state = RedisState(client=r, ttl_s=60)
    state.update_vehicle("bus1", "M15-SBS:N", -73.9718, 40.7465, 2100.0, 1.0)
    state.update_vehicle("bus2", "M15-SBS:N", -73.9445, 40.7880, 7000.0, 1.0)
    assert state.nearby(-73.9720, 40.7466, 300) == ["bus1"]
    assert state.vehicle("bus1")["distance_m"] == 2100.0
    r.delete("bus:bus1")                       # simulate the TTL expiring
    assert state.nearby(-73.9720, 40.7466, 300) == []


def test_in_memory_and_redis_state_agree():
    mem, red = InMemoryState(), RedisState(client=fakeredis.FakeRedis(decode_responses=True))
    for s in (mem, red):
        s.update_vehicle("a", "R", -73.98, 40.75, 0, 0)
        s.update_vehicle("b", "R", -73.90, 40.70, 0, 0)
    assert mem.nearby(-73.98, 40.75, 1000) == red.nearby(-73.98, 40.75, 1000) == ["a"]


def test_bustime_siri_adapter():
    siri = {"Siri": {"ServiceDelivery": {"VehicleMonitoringDelivery": [{"VehicleActivity": [
        {"RecordedAtTime": "2026-12-14T08:15:30.000-05:00",
         "MonitoredVehicleJourney": {"LineRef": "MTA NYCT_M15+", "DirectionRef": "0",
                                     "VehicleRef": "MTA NYCT_6066",
                                     "VehicleLocation": {"Longitude": -73.9718, "Latitude": 40.7465}}},
        {"RecordedAtTime": "bad-time", "MonitoredVehicleJourney": {}},
    ]}]}}}
    pings = to_pings(siri)
    assert len(pings) == 1
    p = pings[0]
    assert (p.route_id, p.direction, p.vehicle_id) == ("M15-SBS", "N", "6066")
    assert p.message_id == "MTA NYCT_6066@2026-12-14T08:15:30.000-05:00"

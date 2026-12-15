import json

import pytest

from busstream.broker import InMemoryBroker
from busstream.messages import InvalidMessage, Ping, parse_ping
from busstream.processor import (TOPIC_ALERTS, TOPIC_DLQ, TOPIC_HEADWAYS, TOPIC_LATE,
                                 TOPIC_METRICS, TOPIC_PINGS, Config, Processor)
from busstream.routes import ROUTES, to_lonlat, to_meters

ROUTE = ROUTES["M15-SBS:N"]
T0 = 1_780_000_000.0
_msg = 0


def ping_at(vehicle: str, distance_m: float, t: float, offset_m: float = 0.0, mid: str | None = None) -> str:
    """A ping for `vehicle` at a distance along M15 northbound, optionally pushed off the line."""
    global _msg
    _msg += 1
    lon, lat = ROUTE.point_at(distance_m)
    if offset_m:
        x, y = to_meters(lon, lat)
        lon, lat = to_lonlat(x + offset_m, y)
    return Ping(mid or f"t{_msg}", vehicle, "M15-SBS", "N", T0 + t, lat, lon).to_json()


def run(*raws: str, config: Config | None = None) -> tuple[Processor, InMemoryBroker]:
    broker = InMemoryBroker()
    proc = Processor(broker, config=config or Config(allowed_lateness_s=60))
    for r in raws:
        proc.ingest(r)
    proc.flush()
    return proc, broker


def records(broker: InMemoryBroker, topic: str) -> list[dict]:
    return [json.loads(v) for v in broker.read_all(topic)]


def test_map_matching_recovers_distance_and_offset():
    lon, lat = ROUTE.point_at(1234.0)
    d, off = ROUTE.locate(lon, lat)
    assert abs(d - 1234.0) < 1 and off < 1
    x, y = to_meters(lon, lat)
    _, off = ROUTE.locate(*to_lonlat(x + 50, y))
    assert 20 < off < 55          # 50 m east of a line running north-northeast


def test_stop_passage_time_is_interpolated():
    # Stop 2 is at 1200 m. The bus is at 1100 m at t=0 and 1300 m at t=40 -> passes at t=20.
    _, broker = run(ping_at("A", 1100, 0), ping_at("A", 1300, 40),
                    ping_at("B", 1100, 300), ping_at("B", 1300, 340))
    h = [r for r in records(broker, TOPIC_HEADWAYS) if r["stop_index"] == 2]
    assert len(h) == 1
    assert h[0]["leader_id"] == "A" and h[0]["vehicle_id"] == "B"
    assert h[0]["headway_s"] == pytest.approx(300, abs=0.5)


def test_bunching_and_big_gap_alerts():
    sched = ROUTE.scheduled_headway_s     # 360 s
    _, broker = run(
        ping_at("A", 500, 0), ping_at("A", 700, 30),
        ping_at("B", 500, 40), ping_at("B", 700, 70),               # 40 s behind A: bunched
        ping_at("C", 500, 40 + 2.5 * sched), ping_at("C", 700, 70 + 2.5 * sched),  # big gap
    )
    kinds = [a["type"] for a in records(broker, TOPIC_ALERTS)]
    assert kinds == ["bunching", "big_gap"]


def test_duplicates_are_dropped():
    raw = ping_at("A", 500, 0, mid="same")
    proc, _ = run(raw, raw, raw)
    assert proc.stats.duplicates == 2 and proc.stats.processed == 1


def test_out_of_order_within_lateness_is_reordered():
    # Arrives in the wrong order but within the 60 s allowance: still yields one clean passage.
    proc, _ = run(ping_at("A", 1300, 40), ping_at("A", 1100, 0),
                  config=Config(allowed_lateness_s=60))
    assert proc.stats.late == 0 and proc.stats.processed == 2
    passed_at, vehicle = proc._last_passage[("M15-SBS:N", 2)]   # stop 2 is at 1200 m
    assert vehicle == "A" and passed_at - T0 == pytest.approx(20, abs=0.5)


def test_too_late_events_go_to_side_output():
    proc, broker = run(ping_at("A", 500, 0), ping_at("A", 2000, 300), ping_at("A", 600, 10),
                       config=Config(allowed_lateness_s=60))
    assert proc.stats.late == 1
    assert len(list(broker.read_all(TOPIC_LATE))) == 1


def test_invalid_and_unknown_route_go_to_dead_letter():
    bad_json = "{not json"
    outside = json.dumps({"message_id": "x", "vehicle_id": "A", "route_id": "M15-SBS", "direction": "N",
                          "event_time": T0, "lat": 0.0, "lon": 0.0})
    unknown = json.dumps({"message_id": "y", "vehicle_id": "A", "route_id": "X99", "direction": "N",
                          "event_time": T0, "lat": 40.75, "lon": -73.97})
    proc, broker = run(bad_json, outside, unknown)
    assert proc.stats.invalid == 3
    errors = [r["error"] for r in records(broker, TOPIC_DLQ)]
    assert "unparseable" in errors[0] and "outside NYC" in errors[1] and "unknown route" in errors[2]


def test_off_route_alert():
    proc, broker = run(ping_at("A", 800, 0, offset_m=400))
    assert proc.stats.off_route == 1
    assert records(broker, TOPIC_ALERTS)[0]["type"] == "off_route"


def test_gps_jitter_while_dwelling_does_not_double_count_a_stop():
    # Bus sits at stop 1 (600 m) with fixes wobbling across it.
    raws = [ping_at("A", d, t) for d, t in [(590, 0), (603, 30), (597, 60), (605, 90), (700, 120)]]
    proc, _ = run(*raws)
    assert proc.stats.stop_passages == 1


def test_minute_metrics_are_emitted():
    _, broker = run(*[ping_at(v, 300 + 10 * i, 5 * i) for i in range(20) for v in ("A", "B")])
    m = records(broker, TOPIC_METRICS)
    assert m and all(r["route"] == "M15-SBS:N" for r in m)
    assert max(r["active_vehicles"] for r in m) == 2


def test_offsets_commit_per_batch_and_replay_is_harmless():
    broker = InMemoryBroker()
    for i in range(10):
        broker.publish(TOPIC_PINGS, "A", ping_at("A", 300 + 50 * i, 30 * i, mid=f"r{i}"))
    proc = Processor(broker)
    proc.run_once(max_records=4)                  # processes and commits records 0-3
    broker.poll(TOPIC_PINGS, proc.group, 3)       # reads 4-6, then "crashes" before commit
    broker.restart_consumer(proc.group)
    proc.run_until_empty()                        # resumes at 4
    assert proc.stats.received == 10 and proc.stats.duplicates == 0
    proc.ingest(list(broker.read_all(TOPIC_PINGS))[0])   # an extra replay of record 0
    assert proc.stats.duplicates == 1


def test_parse_ping_validation():
    with pytest.raises(InvalidMessage):
        parse_ping({"message_id": "1"})
    p = parse_ping({"message_id": "1", "vehicle_id": "v", "route_id": "M15-SBS", "direction": "N",
                    "event_time": "2026-06-01T08:00:00", "lat": "40.75", "lon": "-73.97"})
    assert p.lat == 40.75 and p.route_key == "M15-SBS:N"

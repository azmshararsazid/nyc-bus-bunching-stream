"""The stream processor: GPS pings in, headways and bunching alerts out.

For every ping it:
  1. validates it (bad messages go to the dead-letter topic with the reason)
  2. drops redelivered duplicates (bounded memory of recent message ids)
  3. buffers it by EVENT time and releases pings in order once the watermark passes them
     (watermark = latest event time seen - allowed lateness). Pings that arrive after the
     watermark has moved past them go to the late topic instead of corrupting results.
  4. map-matches it to the route line: distance along the route and distance off it
  5. detects when the bus passed each stop, interpolating the exact time between two fixes
  6. computes the headway at that stop (time since the previous bus passed it) and raises an
     alert when buses are bunched (headway under 25% of scheduled) or there's a big gap
     (over 200% of scheduled)
  7. updates live vehicle state (Redis GEO in production) and per-minute route metrics

Offsets are committed only after a batch is fully processed, so a crash replays at most one
batch, and step 2 makes that replay harmless.
"""

from __future__ import annotations

import heapq
import json
from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field

from .broker import Broker
from .messages import InvalidMessage, Ping, parse_ping
from .routes import ROUTES, RouteDirection
from .state import InMemoryState, StateStore

TOPIC_PINGS = "bus.pings"
TOPIC_HEADWAYS = "bus.headways"
TOPIC_ALERTS = "bus.alerts"
TOPIC_METRICS = "bus.metrics"
TOPIC_LATE = "bus.pings.late"
TOPIC_DLQ = "bus.pings.dlq"


@dataclass
class Config:
    allowed_lateness_s: float = 120.0
    off_route_m: float = 75.0
    bunching_ratio: float = 0.25
    gap_ratio: float = 2.0
    dedupe_capacity: int = 100_000
    max_jump_back_m: float = 30.0   # GPS jitter tolerance before treating a fix as bogus


@dataclass
class Stats:
    received: int = 0
    duplicates: int = 0
    invalid: int = 0
    late: int = 0
    off_route: int = 0
    processed: int = 0
    stop_passages: int = 0
    alerts: int = 0


@dataclass
class _Vehicle:
    route_key: str
    last_dist: float
    last_time: float
    max_dist: float     # furthest point reached; stops are only "passed" once, going forward
    max_time: float


@dataclass(order=True)
class _Buffered:
    event_time: float
    seq: int
    ping: Ping = field(compare=False)


class Processor:
    def __init__(self, broker: Broker, state: StateStore | None = None,
                 config: Config | None = None, routes: dict[str, RouteDirection] | None = None,
                 group: str = "bunching-detector"):
        self.broker = broker
        self.state = state or InMemoryState()
        self.cfg = config or Config()
        self.routes = routes or ROUTES
        self.group = group
        self.stats = Stats()
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._buffer: list[_Buffered] = []
        self._seq = 0
        self._max_event = float("-inf")
        self._vehicles: dict[str, _Vehicle] = {}
        self._last_passage: dict[tuple[str, int], tuple[float, str]] = {}
        self._minute: dict[tuple[str, int], dict] = defaultdict(lambda: {"pings": 0, "vehicles": set()})
        self._open_minutes: set[int] = set()

    # ---------- intake ----------

    @property
    def watermark(self) -> float:
        return self._max_event - self.cfg.allowed_lateness_s

    def _is_duplicate(self, message_id: str) -> bool:
        if message_id in self._seen:
            self._seen.move_to_end(message_id)
            return True
        self._seen[message_id] = None
        if len(self._seen) > self.cfg.dedupe_capacity:
            self._seen.popitem(last=False)
        return False

    def ingest(self, raw: str) -> None:
        self.stats.received += 1
        try:
            ping = parse_ping(raw)
        except InvalidMessage as exc:
            self.stats.invalid += 1
            self.broker.publish(TOPIC_DLQ, "invalid", json.dumps({"error": str(exc), "raw": str(raw)[:500]}))
            return
        if ping.route_key not in self.routes:
            self.stats.invalid += 1
            self.broker.publish(TOPIC_DLQ, ping.vehicle_id,
                                json.dumps({"error": f"unknown route {ping.route_key}", "raw": raw}))
            return
        if self._is_duplicate(ping.message_id):
            self.stats.duplicates += 1
            return
        if ping.event_time < self.watermark:
            self.stats.late += 1
            self.broker.publish(TOPIC_LATE, ping.vehicle_id, raw)
            return
        self._max_event = max(self._max_event, ping.event_time)
        self._seq += 1
        heapq.heappush(self._buffer, _Buffered(ping.event_time, self._seq, ping))
        self._release(self.watermark)

    def _release(self, upto: float) -> None:
        while self._buffer and self._buffer[0].event_time <= upto:
            self._process(heapq.heappop(self._buffer).ping)
        self._close_minutes(upto)

    def flush(self) -> None:
        """End of stream: release everything still buffered and close all windows."""
        self._release(float("inf"))

    # ---------- core logic ----------

    def _process(self, p: Ping) -> None:
        route = self.routes[p.route_key]
        dist, offset = route.locate(p.lon, p.lat)
        if offset > self.cfg.off_route_m:
            self.stats.off_route += 1
            self._emit(TOPIC_ALERTS, p.vehicle_id, {
                "type": "off_route", "vehicle_id": p.vehicle_id, "route": p.route_key,
                "event_time": p.event_time, "offset_m": round(offset, 1)})
            return
        self.stats.processed += 1
        self.state.update_vehicle(p.vehicle_id, p.route_key, p.lon, p.lat, dist, p.event_time)
        minute = int(p.event_time // 60)
        bucket = self._minute[(p.route_key, minute)]
        bucket["pings"] += 1
        bucket["vehicles"].add(p.vehicle_id)
        self._open_minutes.add(minute)

        prev = self._vehicles.get(p.vehicle_id)
        if prev is None or prev.route_key != p.route_key:
            self._vehicles[p.vehicle_id] = _Vehicle(p.route_key, dist, p.event_time, dist, p.event_time)
            return
        if dist < prev.last_dist - self.cfg.max_jump_back_m:
            return  # a fix far behind the last one is GPS error; ignore it
        v = _Vehicle(p.route_key, dist, p.event_time, prev.max_dist, prev.max_time)
        if dist > prev.max_dist:
            # Small backward jitter (e.g. while dwelling) never re-triggers a stop: only
            # progress beyond the furthest point reached can cross a stop.
            for i, stop_d in enumerate(route.stops_m):
                if prev.max_dist < stop_d <= dist:
                    frac = (stop_d - prev.max_dist) / (dist - prev.max_dist)
                    passed_at = prev.max_time + frac * (p.event_time - prev.max_time)
                    self._stop_passage(route, i, p.vehicle_id, passed_at)
            v.max_dist, v.max_time = dist, p.event_time
        self._vehicles[p.vehicle_id] = v

    def _stop_passage(self, route: RouteDirection, stop_i: int, vehicle_id: str, t: float) -> None:
        self.stats.stop_passages += 1
        key = (route.key, stop_i)
        prev = self._last_passage.get(key)
        self._last_passage[key] = (t, vehicle_id)
        if prev is None:
            return
        headway = t - prev[0]
        ratio = headway / route.scheduled_headway_s
        record = {
            "route": route.key, "stop_index": stop_i, "vehicle_id": vehicle_id,
            "leader_id": prev[1], "passed_at": round(t, 1), "headway_s": round(headway, 1),
            "scheduled_s": route.scheduled_headway_s, "ratio": round(ratio, 3),
        }
        self._emit(TOPIC_HEADWAYS, route.key, record)
        if ratio < self.cfg.bunching_ratio:
            self._alert("bunching", record)
        elif ratio > self.cfg.gap_ratio:
            self._alert("big_gap", record)

    def _alert(self, kind: str, record: dict) -> None:
        self.stats.alerts += 1
        self._emit(TOPIC_ALERTS, record["route"], {"type": kind, **record})

    def _close_minutes(self, upto: float) -> None:
        for minute in sorted(m for m in self._open_minutes if (m + 1) * 60 <= upto):
            for (route_key, m) in [k for k in self._minute if k[1] == minute]:
                b = self._minute.pop((route_key, m))
                self._emit(TOPIC_METRICS, route_key, {
                    "route": route_key, "minute_start": minute * 60, "pings": b["pings"],
                    "active_vehicles": len(b["vehicles"])})
            self._open_minutes.discard(minute)

    def _emit(self, topic: str, key: str, value: dict) -> None:
        self.broker.publish(topic, key, json.dumps(value))

    # ---------- run loop ----------

    def run_once(self, max_records: int = 500) -> int:
        """Process one batch from the pings topic, then commit. Returns records read."""
        batch = self.broker.poll(TOPIC_PINGS, self.group, max_records)
        for _, _, value in batch:
            self.ingest(value)
        if batch:
            self.broker.commit(TOPIC_PINGS, self.group, batch[-1][0])
        return len(batch)

    def run_until_empty(self) -> None:
        while self.run_once():
            pass
        self.flush()

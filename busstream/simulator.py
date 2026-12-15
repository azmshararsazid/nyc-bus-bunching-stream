"""Simulate buses on the routes and emit GPS pings the way a real AVL feed would.

The physics produce bunching on their own, the way it happens in real life: a bus that falls
behind finds more riders waiting at each stop, so it dwells longer and falls further behind,
while the bus behind it finds fewer riders and catches up.

The feed is deliberately imperfect:
  * GPS noise of a few meters on every fix
  * about 1% of pings delivered twice (at-least-once delivery)
  * network delay: most pings arrive within seconds, some up to a minute and a half late,
    and a few far too late to use
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .messages import Ping
from .routes import ROUTES, RouteDirection, to_lonlat, to_meters

PING_EVERY_S = 30
CRUISE_MPS = 5.0              # about 11 mph between stops
BOARD_S_PER_RIDER = 3.0
BASE_DWELL_S = 12.0
RIDERS_PER_S_PER_STOP = 0.02   # about 1.2 riders a minute arrive at each stop


@dataclass
class _Bus:
    vehicle_id: str
    route: RouteDirection
    start_s: float
    pos_m: float = 0.0
    dwell_left_s: float = 0.0
    next_stop_i: int = 1
    done: bool = False


def simulate(duration_s: int = 7200, start_epoch: float = 1_780_000_000.0, seed: int = 3,
             routes: list[RouteDirection] | None = None) -> list[tuple[float, Ping]]:
    """Return (arrival_time, ping) pairs sorted by when they reach the stream."""
    rng = random.Random(seed)
    routes = routes or list(ROUTES.values())
    buses: list[_Bus] = []
    last_departure: dict[tuple[str, int], float] = {}
    n = 0
    for r in routes:
        t = 0.0
        while t < duration_s - 600:
            n += 1
            buses.append(_Bus(f"{r.route_id[:3]}-{n:04d}", r, t))
            t += r.scheduled_headway_s * rng.uniform(0.8, 1.2)

    out: list[tuple[float, Ping]] = []
    msg = 0
    for step in range(0, duration_s, 1):
        now = float(step)
        for b in buses:
            if b.done or now < b.start_s:
                continue
            if b.dwell_left_s > 0:
                b.dwell_left_s -= 1
            else:
                b.pos_m += CRUISE_MPS * rng.uniform(0.75, 1.15)
                stops = b.route.stops_m
                if b.next_stop_i < len(stops) and b.pos_m >= stops[b.next_stop_i]:
                    b.pos_m = stops[b.next_stop_i]
                    key = (b.route.key, b.next_stop_i)
                    waited = now - last_departure.get(key, b.start_s - b.route.scheduled_headway_s)
                    riders = rng.gauss(waited * RIDERS_PER_S_PER_STOP, 1.0)
                    b.dwell_left_s = BASE_DWELL_S + max(riders, 0) * BOARD_S_PER_RIDER
                    last_departure[key] = now + b.dwell_left_s
                    b.next_stop_i += 1
                if b.pos_m >= b.route.length_m:
                    b.done = True
                    continue
            if (step - int(b.start_s)) % PING_EVERY_S == 0:
                lon, lat = b.route.point_at(b.pos_m)
                x, y = to_meters(lon, lat)
                lon, lat = to_lonlat(x + rng.gauss(0, 4), y + rng.gauss(0, 4))
                msg += 1
                ping = Ping(f"m{msg:07d}", b.vehicle_id, b.route.route_id, b.route.direction,
                            start_epoch + now, round(lat, 6), round(lon, 6))
                r = rng.random()
                delay = rng.uniform(0.5, 4) if r < 0.9 else rng.uniform(5, 90) if r < 0.99 else rng.uniform(400, 900)
                out.append((start_epoch + now + delay, ping))
                if rng.random() < 0.01:
                    out.append((start_epoch + now + delay + rng.uniform(1, 20), ping))
    out.sort(key=lambda x: x[0])
    return out

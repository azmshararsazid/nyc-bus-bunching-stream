"""Message schema for vehicle pings, with validation at the edge of the stream."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime

NYC = (-74.30, 40.45, -73.65, 40.95)  # min_lon, min_lat, max_lon, max_lat


class InvalidMessage(ValueError):
    pass


@dataclass(frozen=True)
class Ping:
    message_id: str
    vehicle_id: str
    route_id: str
    direction: str
    event_time: float  # epoch seconds, when the GPS fix was taken
    lat: float
    lon: float

    @property
    def route_key(self) -> str:
        return f"{self.route_id}:{self.direction}"

    def to_json(self) -> str:
        d = asdict(self)
        d["event_time"] = datetime.fromtimestamp(self.event_time).isoformat()
        return json.dumps(d)


def parse_ping(raw: str | bytes | dict) -> Ping:
    try:
        d = raw if isinstance(raw, dict) else json.loads(raw)
        t = d["event_time"]
        event_time = datetime.fromisoformat(t).timestamp() if isinstance(t, str) else float(t)
        ping = Ping(
            message_id=str(d["message_id"]), vehicle_id=str(d["vehicle_id"]),
            route_id=str(d["route_id"]), direction=str(d["direction"]),
            event_time=event_time, lat=float(d["lat"]), lon=float(d["lon"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise InvalidMessage(f"unparseable ping: {exc}") from exc
    min_lon, min_lat, max_lon, max_lat = NYC
    if not (min_lon <= ping.lon <= max_lon and min_lat <= ping.lat <= max_lat):
        raise InvalidMessage(f"coordinates outside NYC: {ping.lat}, {ping.lon}")
    return ping

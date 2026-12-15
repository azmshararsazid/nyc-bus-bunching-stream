"""Live vehicle state, readable by apps while the stream runs.

RedisState keeps the latest position of every bus in a Redis GEO set (so an app can ask
"which buses are within 500 m of me?" with GEOSEARCH) and each bus's details in a hash.
InMemoryState is the same interface for tests and the offline demo.
"""

from __future__ import annotations

from typing import Protocol


class StateStore(Protocol):
    def update_vehicle(self, vehicle_id: str, route_key: str, lon: float, lat: float,
                       distance_m: float, event_time: float) -> None: ...
    def nearby(self, lon: float, lat: float, radius_m: float) -> list[str]: ...
    def vehicle(self, vehicle_id: str) -> dict | None: ...


class InMemoryState:
    def __init__(self) -> None:
        self.vehicles: dict[str, dict] = {}

    def update_vehicle(self, vehicle_id, route_key, lon, lat, distance_m, event_time) -> None:
        self.vehicles[vehicle_id] = {"route": route_key, "lon": lon, "lat": lat,
                                     "distance_m": distance_m, "event_time": event_time}

    def nearby(self, lon: float, lat: float, radius_m: float) -> list[str]:
        from .routes import to_meters
        x0, y0 = to_meters(lon, lat)
        out = []
        for vid, v in self.vehicles.items():
            x, y = to_meters(v["lon"], v["lat"])
            if ((x - x0) ** 2 + (y - y0) ** 2) ** 0.5 <= radius_m:
                out.append(vid)
        return sorted(out)

    def vehicle(self, vehicle_id: str) -> dict | None:
        return self.vehicles.get(vehicle_id)


class RedisState:
    GEO_KEY = "buses:live"

    def __init__(self, client=None, url: str = "redis://localhost:6379/0", ttl_s: int = 600):
        if client is None:
            import redis
            client = redis.Redis.from_url(url, decode_responses=True)
        self.r = client
        self.ttl_s = ttl_s

    def update_vehicle(self, vehicle_id, route_key, lon, lat, distance_m, event_time) -> None:
        pipe = self.r.pipeline()
        pipe.geoadd(self.GEO_KEY, (lon, lat, vehicle_id))
        pipe.hset(f"bus:{vehicle_id}", mapping={
            "route": route_key, "lon": lon, "lat": lat,
            "distance_m": round(distance_m, 1), "event_time": event_time})
        pipe.expire(f"bus:{vehicle_id}", self.ttl_s)  # buses that stop reporting age out
        pipe.execute()

    def nearby(self, lon: float, lat: float, radius_m: float) -> list[str]:
        found = self.r.geosearch(self.GEO_KEY, longitude=lon, latitude=lat,
                                 radius=radius_m, unit="m")
        return sorted(v for v in found if self.r.exists(f"bus:{v}"))

    def vehicle(self, vehicle_id: str) -> dict | None:
        d = self.r.hgetall(f"bus:{vehicle_id}")
        if not d:
            return None
        return {"route": d["route"], "lon": float(d["lon"]), "lat": float(d["lat"]),
                "distance_m": float(d["distance_m"]), "event_time": float(d["event_time"])}

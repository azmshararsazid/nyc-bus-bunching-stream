"""Route geometry: each route direction is a line in UTM zone 18N (EPSG:32618, meters) with
stops placed along it. Map matching and distances all happen in meters.

The two routes are simplified versions of real Select Bus Service corridors (M15 on First and
Second Avenues, B44 on Nostrand Avenue). Lines and stops are approximate, for simulation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property

from pyproj import Transformer
from shapely.geometry import LineString, Point

_TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32618", always_xy=True)
_TO_LL = Transformer.from_crs("EPSG:32618", "EPSG:4326", always_xy=True)


def to_meters(lon: float, lat: float) -> tuple[float, float]:
    return _TO_M.transform(lon, lat)


def to_lonlat(x: float, y: float) -> tuple[float, float]:
    return _TO_LL.transform(x, y)


@dataclass(frozen=True)
class RouteDirection:
    route_id: str
    direction: str
    vertices_lonlat: tuple[tuple[float, float], ...]
    scheduled_headway_s: int
    stop_spacing_m: float = 600.0
    name: str = ""

    @cached_property
    def line(self) -> LineString:
        return LineString([to_meters(lon, lat) for lon, lat in self.vertices_lonlat])

    @cached_property
    def length_m(self) -> float:
        return self.line.length

    @cached_property
    def stops_m(self) -> tuple[float, ...]:
        """Distance along the line of each stop, the first at the terminal."""
        n = int(self.length_m // self.stop_spacing_m)
        return tuple(round(i * self.stop_spacing_m, 1) for i in range(n + 1))

    @property
    def key(self) -> str:
        return f"{self.route_id}:{self.direction}"

    def locate(self, lon: float, lat: float) -> tuple[float, float]:
        """Map-match a GPS point: (distance along route in m, distance off route in m)."""
        p = Point(to_meters(lon, lat))
        return self.line.project(p), self.line.distance(p)

    def point_at(self, distance_m: float) -> tuple[float, float]:
        pt = self.line.interpolate(distance_m)
        return to_lonlat(pt.x, pt.y)


_M15_NB = ((-73.9842, 40.7212), (-73.9784, 40.7330), (-73.9718, 40.7465), (-73.9637, 40.7610),
           (-73.9553, 40.7745), (-73.9445, 40.7880), (-73.9340, 40.7975))
_M15_SB = ((-73.9358, 40.7985), (-73.9466, 40.7890), (-73.9572, 40.7752), (-73.9655, 40.7617),
           (-73.9737, 40.7472), (-73.9803, 40.7337), (-73.9862, 40.7220))
_B44_SB = ((-73.9516, 40.6959), (-73.9502, 40.6800), (-73.9488, 40.6620), (-73.9472, 40.6440),
           (-73.9455, 40.6250), (-73.9420, 40.6050), (-73.9389, 40.5874))

ROUTES: dict[str, RouteDirection] = {
    r.key: r for r in (
        RouteDirection("M15-SBS", "N", _M15_NB, scheduled_headway_s=360, name="M15 SBS First Av uptown"),
        RouteDirection("M15-SBS", "S", _M15_SB, scheduled_headway_s=360, name="M15 SBS Second Av downtown"),
        RouteDirection("B44-SBS", "S", _B44_SB, scheduled_headway_s=480, name="B44 SBS Nostrand Av south"),
        RouteDirection("B44-SBS", "N", tuple(reversed(_B44_SB)), scheduled_headway_s=480,
                       name="B44 SBS Nostrand Av north"),
    )
}

"""Adapter for the real feed: MTA Bus Time SIRI VehicleMonitoring -> Ping messages.

Get a free API key from the MTA Bus Time developer portal, then:

    set MTA_BUSTIME_KEY=...
    python -m busstream.bustime --line MTA%20NYCT_M15%2B     # prints pings as JSON lines

`to_pings` is a pure function so it can be tested without network access. Field names follow
the SIRI VehicleMonitoring structure that Bus Time returns.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime

from .messages import InvalidMessage, Ping, parse_ping

DIRECTION = {"0": "N", "1": "S"}  # route-specific in reality; configure per line
ROUTE_ALIASES = {"M15+": "M15-SBS", "B44+": "B44-SBS"}


def _route_id(line_ref: str) -> str:
    short = line_ref.split("_", 1)[-1]  # "MTA NYCT_M15+" -> "M15+"
    return ROUTE_ALIASES.get(short, short)


def to_pings(siri: dict) -> list[Ping]:
    activities = (siri.get("Siri", {}).get("ServiceDelivery", {})
                  .get("VehicleMonitoringDelivery", [{}])[0].get("VehicleActivity", []))
    pings = []
    for act in activities:
        mvj = act.get("MonitoredVehicleJourney", {})
        loc = mvj.get("VehicleLocation", {})
        recorded = act.get("RecordedAtTime")
        vehicle = mvj.get("VehicleRef", "")
        try:
            ts = datetime.fromisoformat(recorded.replace("Z", "+00:00")).timestamp()
            pings.append(parse_ping({
                "message_id": f"{vehicle}@{recorded}",   # same fix polled twice = same id
                "vehicle_id": vehicle.split("_", 1)[-1],
                "route_id": _route_id(mvj.get("LineRef", "")),
                "direction": DIRECTION.get(str(mvj.get("DirectionRef")), "?"),
                "event_time": ts,
                "lat": loc.get("Latitude"),
                "lon": loc.get("Longitude"),
            }))
        except (InvalidMessage, AttributeError, TypeError, ValueError):
            continue  # skip malformed activities; real feeds have a few
    return pings


def main() -> None:  # pragma: no cover - needs network and an API key
    import requests

    p = argparse.ArgumentParser()
    p.add_argument("--line", required=True)
    p.add_argument("--every", type=int, default=30)
    a = p.parse_args()
    key = os.environ["MTA_BUSTIME_KEY"]
    url = "https://bustime.mta.info/api/siri/vehicle-monitoring.json"
    while True:
        resp = requests.get(url, params={"key": key, "LineRef": a.line, "version": 2}, timeout=30)
        resp.raise_for_status()
        for ping in to_pings(resp.json()):
            print(ping.to_json(), flush=True)
        time.sleep(a.every)


if __name__ == "__main__":
    main()

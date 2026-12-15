"""Turn the headway stream into the service metrics transit agencies actually report.

* Bunching rate: share of stop passages with headway under 25% of scheduled
* Big-gap rate: share over 200% of scheduled
* Excess wait time (EWT): how much longer riders wait than the schedule promises.
  For riders arriving at random, average wait = sum(h^2) / (2 * sum(h)); the scheduled wait is
  half the scheduled headway; EWT is the difference. Perfectly even service has EWT = 0, and
  bunching raises it even when the number of buses stays the same.
* Bunching by route segment: early stops vs late stops. Bunching compounds along a route, so
  the last third is usually much worse than the first, which tells planners where to
  intervene (holding points, extra layover, signal priority).
"""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Iterable


def average_wait_s(headways: list[float]) -> float:
    total = sum(headways)
    return sum(h * h for h in headways) / (2 * total) if total else 0.0


def excess_wait_s(headways: list[float], scheduled_s: float) -> float:
    return average_wait_s(headways) - scheduled_s / 2


def summarize(headway_records: Iterable[str | dict]) -> list[dict]:
    by_route: dict[str, list[dict]] = defaultdict(list)
    for r in headway_records:
        rec = json.loads(r) if isinstance(r, str) else r
        by_route[rec["route"]].append(rec)
    out = []
    for route, recs in sorted(by_route.items()):
        sched = recs[0]["scheduled_s"]
        hs = [r["headway_s"] for r in recs]
        last_stop = max(r["stop_index"] for r in recs)
        first = [r for r in recs if r["stop_index"] <= last_stop / 3]
        last = [r for r in recs if r["stop_index"] > 2 * last_stop / 3]

        def rate(rs):
            return round(100 * sum(r["ratio"] < 0.25 for r in rs) / len(rs), 1) if rs else 0.0

        out.append({
            "route": route,
            "stop_passages": len(recs),
            "scheduled_headway_min": round(sched / 60, 1),
            "bunching_rate_pct": round(100 * sum(r["ratio"] < 0.25 for r in recs) / len(recs), 1),
            "big_gap_rate_pct": round(100 * sum(r["ratio"] > 2.0 for r in recs) / len(recs), 1),
            "avg_wait_min": round(average_wait_s(hs) / 60, 2),
            "excess_wait_min": round(excess_wait_s(hs, sched) / 60, 2),
            "bunching_first_third_pct": rate(first),
            "bunching_last_third_pct": rate(last),
        })
    return out

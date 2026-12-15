"""Offline end-to-end demo: simulate two hours of buses, stream them through the processor,
and print the service report.

    python -m busstream.demo

Same code path as production, with the in-memory broker and state store in place of
Redpanda and Redis.
"""

from __future__ import annotations

import json

from .broker import InMemoryBroker
from .processor import TOPIC_ALERTS, TOPIC_HEADWAYS, TOPIC_PINGS, Processor
from .report import summarize
from .simulator import simulate


def run(duration_s: int = 7200, seed: int = 3) -> dict:
    broker = InMemoryBroker()
    feed = simulate(duration_s=duration_s, seed=seed)
    for _, ping in feed:
        broker.publish(TOPIC_PINGS, ping.vehicle_id, ping.to_json())
    proc = Processor(broker)
    proc.run_until_empty()
    alerts = [json.loads(a) for a in broker.read_all(TOPIC_ALERTS)]
    return {
        "stats": proc.stats.__dict__,
        "report": summarize(broker.read_all(TOPIC_HEADWAYS)),
        "alerts": {k: sum(a["type"] == k for a in alerts) for k in ("bunching", "big_gap", "off_route")},
        "example_alert": next((a for a in alerts if a["type"] == "bunching"), None),
    }


def main() -> None:
    out = run()
    s = out["stats"]
    print(f"Pings received {s['received']:,}  processed {s['processed']:,}  duplicates {s['duplicates']}"
          f"  late {s['late']}  invalid {s['invalid']}  off-route {s['off_route']}")
    print(f"Stop passages {s['stop_passages']:,}  alerts {out['alerts']}\n")
    print(f"{'route':10} {'passages':>8} {'sched':>6} {'bunched':>8} {'1st third':>10} "
          f"{'last third':>11} {'avg wait':>9} {'excess':>7}")
    for r in out["report"]:
        print(f"{r['route']:10} {r['stop_passages']:>8} {r['scheduled_headway_min']:>5}m "
              f"{r['bunching_rate_pct']:>7}% {r['bunching_first_third_pct']:>9}% "
              f"{r['bunching_last_third_pct']:>10}% {r['avg_wait_min']:>8}m {r['excess_wait_min']:>6}m")
    if out["example_alert"]:
        print("\nExample alert:", json.dumps(out["example_alert"]))


if __name__ == "__main__":
    main()

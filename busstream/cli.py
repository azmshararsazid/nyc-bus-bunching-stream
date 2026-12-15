"""Long-running services for the Docker Compose stack (Redpanda + Redis).

    python -m busstream.cli produce  --speedup 20     # replay the simulator into Kafka
    python -m busstream.cli process                   # the bunching detector
    python -m busstream.cli report                    # read bus.headways, print the service report
    python -m busstream.cli nearby --lat 40.75 --lon -73.97 --radius 400   # query live Redis state
"""

from __future__ import annotations

import argparse
import json
import os
import time

from .broker import KafkaBroker
from .processor import TOPIC_HEADWAYS, TOPIC_PINGS, Processor
from .report import summarize
from .simulator import simulate
from .state import RedisState

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


def produce(speedup: float, duration_s: int) -> None:
    broker = KafkaBroker(BOOTSTRAP)
    feed = simulate(duration_s=duration_s, start_epoch=time.time())
    t0_wall, t0_feed = time.time(), feed[0][0]
    for arrival, ping in feed:
        wait = (arrival - t0_feed) / speedup - (time.time() - t0_wall)
        if wait > 0:
            time.sleep(wait)
        broker.publish(TOPIC_PINGS, ping.vehicle_id, ping.to_json())
    broker.flush()
    print(f"Published {len(feed)} pings")


def process() -> None:
    proc = Processor(KafkaBroker(BOOTSTRAP), RedisState(url=REDIS_URL))
    last_log = time.time()
    while True:
        proc.run_once()
        if time.time() - last_log > 10:
            print(json.dumps(proc.stats.__dict__), flush=True)
            last_log = time.time()


def report() -> None:
    broker = KafkaBroker(BOOTSTRAP)
    records = []
    while batch := broker.poll(TOPIC_HEADWAYS, "report-" + str(os.getpid())):
        records += [v for _, _, v in batch]
    for row in summarize(records):
        print(json.dumps(row))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("produce")
    pr.add_argument("--speedup", type=float, default=20.0)
    pr.add_argument("--duration", type=int, default=7200)
    sub.add_parser("process")
    sub.add_parser("report")
    nb = sub.add_parser("nearby")
    nb.add_argument("--lat", type=float, required=True)
    nb.add_argument("--lon", type=float, required=True)
    nb.add_argument("--radius", type=float, default=400)
    a = p.parse_args()
    if a.cmd == "produce":
        produce(a.speedup, a.duration)
    elif a.cmd == "process":
        process()
    elif a.cmd == "report":
        report()
    else:
        state = RedisState(url=REDIS_URL)
        for vid in state.nearby(a.lon, a.lat, a.radius):
            print(vid, state.vehicle(vid))


if __name__ == "__main__":
    main()

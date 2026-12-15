# NYC Bus Bunching Detector (Streaming)

A real-time stream processor that watches bus GPS pings, works out when each bus passes each stop, and raises an alert the moment buses bunch up. It handles the problems real vehicle feeds have: duplicate messages, pings that arrive out of order, pings that arrive far too late, bad GPS fixes, and buses that leave the route.

Runs offline in one command, or as a full streaming stack with **Redpanda (Kafka)**, **Redis**, and **Docker Compose**. A Bus Time adapter connects it to the MTA's live feed.

Part of a portfolio on NYC transit data, alongside the [subway ridership lakehouse](../nyc-subway-ridership-lakehouse) and [entrance change pipeline](../subway-entrance-pipeline).

```
python -m busstream.demo
```

```
Pings received 5,564  processed 5,445  duplicates 66  late 53  invalid 0  off-route 0
Stop passages 951  alerts {'bunching': 47, 'big_gap': 0, 'off_route': 0}

route      passages  sched  bunched  1st third  last third  avg wait  excess
B44-SBS:N       195   8.0m     5.6%       0.0%       11.3%     4.43m   0.43m
B44-SBS:S       219   8.0m     9.1%       0.0%       21.0%     4.27m   0.27m
M15-SBS:N       240   6.0m     3.8%       0.0%        7.1%     3.13m   0.13m
M15-SBS:S       227   6.0m     3.1%       0.0%        6.1%      3.2m    0.2m
```

Bunching is zero near the start of each route and climbs toward the end. That compounding is exactly how bunching works in real life, and it tells planners where to intervene.

## Why buses bunch

A bus that falls a little behind finds more people waiting at each stop, so it takes longer to load and falls further behind. The bus behind it finds fewer people and catches up. Eventually they travel as a pair, and riders get a long wait followed by two buses at once. The simulator models exactly this feedback loop, so bunching emerges from the physics rather than being scripted.

## Architecture

```
Bus GPS (simulator or MTA Bus Time SIRI feed)
      │  at-least-once, out of order, some very late
      ▼
 topic: bus.pings  (Redpanda / Kafka, keyed by vehicle)
      │
      ▼
 ┌──────────────────────── Processor ────────────────────────┐
 │ validate ─► dedupe ─► event-time buffer + watermark        │──► bus.pings.dlq   (invalid, with reason)
 │                         │                                  │──► bus.pings.late  (past the watermark)
 │                         ▼                                  │
 │ map-match to route (distance along / off route)            │──► bus.alerts      (off_route)
 │                         ▼                                  │
 │ stop passage (interpolated between two fixes)              │
 │                         ▼                                  │
 │ headway at stop vs schedule ─► bunching / big gap          │──► bus.headways, bus.alerts
 │ per-minute event-time windows                              │──► bus.metrics
 └─────────────────────────┬──────────────────────────────────┘
                           ▼
                Redis: GEO set of live buses + hash per bus (TTL)
                "which buses are within 400 m of me?"  →  GEOSEARCH
```

## Stream processing concepts it demonstrates

| Concept | How it's handled |
|---|---|
| **Event time vs processing time** | Every calculation uses when the GPS fix was taken, not when the message arrived. |
| **Watermarks and allowed lateness** | Pings are buffered and released in event-time order once the watermark (latest event time minus 2 minutes) passes them. Out-of-order pings inside that window are fixed silently. Later ones go to a **side output** (`bus.pings.late`) instead of corrupting headways. |
| **At-least-once delivery and idempotency** | A bounded memory of recent message IDs drops redeliveries. Offsets are committed only after a batch is processed, so a crash replays at most one batch, and the dedupe makes that replay harmless (tested by simulating a crash mid-batch). |
| **Dead-letter queue** | Unparseable messages, coordinates outside NYC, and unknown routes go to `bus.pings.dlq` with the reason attached. |
| **Windowed aggregation** | Tumbling one-minute event-time windows per route (pings, active vehicles), closed by the watermark. |
| **Stateful processing** | Per-vehicle progress and per-stop last passage; live state in Redis with TTLs so buses that stop reporting age out. |
| **Partitioning** | Pings are keyed by vehicle, so one vehicle's pings stay in order on one partition. |

## The spatial logic

* **Map matching**: each fix is projected onto the route line in UTM meters, giving distance along the route and distance off it. A fix more than 75 m off the line raises an `off_route` alert.
* **Stop passage**: GPS fixes come every 30 seconds, not at stops. When a bus's progress crosses a stop between two fixes, the passage time is **interpolated** from the two fixes.
* **GPS jitter**: a bus dwelling at a stop produces fixes that wobble back and forth across it. Only progress beyond the furthest point the bus has reached can cross a stop, so a stop is never counted twice, and fixes far behind the bus are treated as GPS errors.
* **Headway**: the time between consecutive buses passing the same stop, compared with the scheduled headway. Under 25% of scheduled is bunching; over 200% is a big gap.

## The service metrics

`busstream/report.py` turns the headway stream into the numbers transit agencies report:

* **Bunching and big-gap rates**, overall and for the first vs last third of the route
* **Excess wait time**: how much longer riders wait than the schedule promises. For riders arriving at random, average wait = Σh² / (2·Σh); scheduled wait is half the scheduled headway; the difference is excess wait. Perfectly even service has zero, and bunching raises it even with the same number of buses (the tests show [60, 660, 60, 660…] seconds is far worse than a steady 360).

## Run it

**Offline (no Docker):**

```bash
python -m venv .venv
.venv\Scripts\activate          # macOS / Linux: source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                       # 19 tests
python -m busstream.demo
```

**Full streaming stack:**

```bash
docker compose up --build
# Redpanda Console: http://localhost:8080   (watch bus.alerts fill up)
pip install -e ".[kafka,redis]"
python -m busstream.cli nearby --lat 40.7465 --lon -73.9718 --radius 400
python -m busstream.cli report
```

The producer replays two hours of buses at 20x speed. The processor logs its counters every 10 seconds.

**Live MTA data:** get a free Bus Time API key, then `python -m busstream.bustime --line "MTA NYCT_M15+"` prints real pings in the same message format. Route lines in `routes.py` are simplified, so for production use load the real shapes from the MTA's GTFS feed.

## Tests

19 tests: map-matching accuracy, interpolated passage times, bunching and big-gap alerts, duplicate dropping, out-of-order reordering, late events going to the side output, dead-letter routing, off-route alerts, jitter not double-counting stops, minute windows, crash-and-replay with offset commits, Redis GEO queries and expiry (with fakeredis), excess wait math, the Bus Time SIRI adapter, and an end-to-end run that accounts for every message.

## Layout

```
busstream/
  routes.py      route lines and stops (UTM meters), map matching
  messages.py    ping schema and validation
  simulator.py   bus physics that produce bunching, plus a realistically messy feed
  broker.py      broker interface: in-memory (tests) and Kafka/Redpanda
  state.py       live state: in-memory and Redis GEO
  processor.py   the stream processor
  report.py      bunching rates and excess wait time
  bustime.py     MTA Bus Time SIRI adapter
  cli.py         produce / process / report / nearby for the Docker stack
  demo.py        offline end-to-end run
docker-compose.yml, Dockerfile
tests/
```

## Note on the data

The routes are simplified versions of real Select Bus Service corridors, and the buses, riders, and pings are simulated. The Kafka and Redis adapters run in the Docker stack; the test suite covers them with an in-memory broker and fakeredis.

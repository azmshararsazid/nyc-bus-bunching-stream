"""Message broker interface with two implementations:

* InMemoryBroker: an append-only log per topic with committed offsets per consumer group,
  the same model as Kafka, used by tests and the offline demo.
* KafkaBroker: real Kafka or Redpanda via confluent-kafka (see docker-compose.yml).

The processor only talks to the interface, so the same code runs against either.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Iterator, Protocol


class Broker(Protocol):
    def publish(self, topic: str, key: str, value: str) -> None: ...
    def poll(self, topic: str, group: str, max_records: int = 500) -> list[tuple[int, str, str]]: ...
    def commit(self, topic: str, group: str, offset: int) -> None: ...
    def flush(self) -> None: ...


class InMemoryBroker:
    def __init__(self) -> None:
        self.topics: dict[str, list[tuple[str, str]]] = defaultdict(list)
        self.committed: dict[tuple[str, str], int] = {}
        self._cursor: dict[tuple[str, str], int] = {}

    def publish(self, topic: str, key: str, value: str) -> None:
        self.topics[topic].append((key, value))

    def poll(self, topic: str, group: str, max_records: int = 500) -> list[tuple[int, str, str]]:
        start = self._cursor.get((topic, group), self.committed.get((topic, group), 0))
        records = self.topics[topic][start:start + max_records]
        self._cursor[(topic, group)] = start + len(records)
        return [(start + i, k, v) for i, (k, v) in enumerate(records)]

    def commit(self, topic: str, group: str, offset: int) -> None:
        self.committed[(topic, group)] = offset + 1

    def restart_consumer(self, group: str) -> None:
        """Simulate a crash: uncommitted progress is lost, reading resumes at the commit."""
        for key in [k for k in self._cursor if k[1] == group]:
            del self._cursor[key]

    def flush(self) -> None:
        pass

    def read_all(self, topic: str) -> Iterator[str]:
        return (v for _, v in self.topics[topic])


class KafkaBroker:  # pragma: no cover - needs a running Kafka/Redpanda
    def __init__(self, bootstrap: str = "localhost:19092") -> None:
        from confluent_kafka import Consumer, Producer

        self._Consumer = Consumer
        self.bootstrap = bootstrap
        self.producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                                  "linger.ms": 20})
        self.consumers: dict[tuple[str, str], object] = {}

    def publish(self, topic: str, key: str, value: str) -> None:
        self.producer.produce(topic, key=key.encode(), value=value.encode())
        self.producer.poll(0)

    def _consumer(self, topic: str, group: str):
        if (topic, group) not in self.consumers:
            c = self._Consumer({"bootstrap.servers": self.bootstrap, "group.id": group,
                                "enable.auto.commit": False, "auto.offset.reset": "earliest"})
            c.subscribe([topic])
            self.consumers[(topic, group)] = c
        return self.consumers[(topic, group)]

    def poll(self, topic: str, group: str, max_records: int = 500) -> list[tuple[int, str, str]]:
        msgs = self._consumer(topic, group).consume(num_messages=max_records, timeout=1.0)
        out = []
        for m in msgs:
            if m.error():
                continue
            out.append((m.offset(), (m.key() or b"").decode(), m.value().decode()))
        return out

    def commit(self, topic: str, group: str, offset: int) -> None:
        self._consumer(topic, group).commit(asynchronous=False)

    def flush(self) -> None:
        self.producer.flush(10)

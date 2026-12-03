"""Thin wrappers around confluent-kafka with delivery accounting."""
from __future__ import annotations

import json
import time

from t4a import config


class Emitter:
    """JSON producer that counts delivered and failed messages and survives a full local queue."""

    def __init__(self, bootstrap: str | None = None, **overrides):
        from confluent_kafka import Producer

        conf = {
            "bootstrap.servers": bootstrap or config.load()["kafka"]["bootstrap"],
            "linger.ms": 20,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
            "acks": "all",
            "enable.idempotence": True,
            "queue.buffering.max.messages": 500000,
        }
        conf.update(overrides)
        self._producer = Producer(conf)
        self.sent = self.delivered = self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1

    def emit(self, topic: str, key: str | None, value: dict) -> None:
        payload = json.dumps(value, separators=(",", ":"), default=str).encode()
        while True:
            try:
                self._producer.produce(topic, key=key.encode() if key else None, value=payload,
                                       on_delivery=self._on_delivery)
                break
            except BufferError:
                self._producer.poll(0.05)   # local queue full: wait for deliveries (backpressure)
        self.sent += 1
        if self.sent % 1000 == 0:
            self._producer.poll(0)

    def flush(self, timeout: float = 30) -> None:
        self._producer.flush(timeout)


def wait_for_kafka(bootstrap: str | None = None, timeout: float = 120) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap or config.load()["kafka"]["bootstrap"]})
    deadline = time.time() + timeout
    while True:
        try:
            admin.list_topics(timeout=5)
            return
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(2)


def consumer(group: str, topics: list[str], bootstrap: str | None = None, from_beginning: bool = False):
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap or config.load()["kafka"]["bootstrap"], "group.id": group,
                  "auto.offset.reset": "earliest" if from_beginning else "latest", "enable.auto.commit": True})
    c.subscribe(topics)
    return c

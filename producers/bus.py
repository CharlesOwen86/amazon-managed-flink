"""In-memory and file buses. Optional Kafka producer if kafka-python is installed."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol


class EventBus(Protocol):
    def publish(self, topic: str, payload: dict) -> None: ...


@dataclass
class MemoryBus:
    records: list[tuple[str, dict]] = field(default_factory=list)

    def publish(self, topic: str, payload: dict) -> None:
        self.records.append((topic, payload))


@dataclass
class FileBus:
    path: Path
    topic: str = "msf-events"

    def publish(self, topic: str, payload: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as handle:
            row = dict(payload)
            row.setdefault("topic", topic or self.topic)
            handle.write(json.dumps(row) + "\n")


class KafkaBus:
    """Thin wrapper; import is local so tests never need kafka-python."""

    def __init__(self, bootstrap: str, topic: str) -> None:
        try:
            from kafka import KafkaProducer
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("kafka-python is not installed; use FileBus or MemoryBus") from exc
        self.topic = topic
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

    def publish(self, topic: str, payload: dict) -> None:
        self._producer.send(topic or self.topic, payload)
        self._producer.flush()

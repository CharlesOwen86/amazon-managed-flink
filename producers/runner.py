"""Generate sample events onto a bus (file, memory, or Kafka)."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from producers.bus import FileBus, MemoryBus
from producers.clickstream import generate_clickstream
from producers.iot import generate_iot
from streaming.settings import load_settings


def produce(
    *,
    clickstream_count: int = 12,
    iot_count: int = 9,
    start: datetime | None = None,
    bus=None,
    topic: str = "msf-events",
) -> list[dict]:
    start = start or datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc)
    events = generate_clickstream(count=clickstream_count, start=start) + generate_iot(
        count=iot_count, start=start
    )
    events.sort(key=lambda row: row["ts"])
    target = bus or MemoryBus()
    for payload in events:
        target.publish(topic, payload)
    return events


def main(argv: list[str] | None = None) -> int:
    settings = load_settings()
    parser = argparse.ArgumentParser(description="Write sample clickstream + IoT JSONL")
    parser.add_argument("--out", default=str(Path(settings.events_dir) / "generated.jsonl"))
    parser.add_argument("--clickstream", type=int, default=12)
    parser.add_argument("--iot", type=int, default=9)
    parser.add_argument("--topic", default=settings.kafka_topic)
    args = parser.parse_args(argv)
    path = Path(args.out)
    if path.exists():
        path.unlink()
    bus = FileBus(path=path, topic=args.topic)
    rows = produce(clickstream_count=args.clickstream, iot_count=args.iot, bus=bus, topic=args.topic)
    print(f"wrote {len(rows)} events -> {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

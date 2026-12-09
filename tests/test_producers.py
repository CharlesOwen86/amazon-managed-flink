from __future__ import annotations

from pathlib import Path

from producers.bus import FileBus, MemoryBus
from producers.clickstream import generate_clickstream
from producers.iot import generate_iot
from producers.runner import produce
from streaming.parse import parse_event


def test_generators_are_parseable_and_deterministic() -> None:
    first = generate_clickstream(count=6, seed=7)
    second = generate_clickstream(count=6, seed=7)
    assert first == second
    for row in first + generate_iot(count=3, seed=11):
        parse_event(row)


def test_produce_writes_file(tmp_path: Path) -> None:
    path = tmp_path / "out.jsonl"
    bus = FileBus(path=path, topic="msf-events")
    rows = produce(clickstream_count=4, iot_count=2, bus=bus)
    assert len(rows) == 6
    text = path.read_text(encoding="utf-8").strip().splitlines()
    assert len(text) == 6
    memory = MemoryBus()
    produce(clickstream_count=1, iot_count=1, bus=memory)
    assert len(memory.records) == 2
    assert memory.records[0][0] == "msf-events"

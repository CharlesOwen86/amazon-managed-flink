"""Warehouse / city IoT telemetry events."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from random import Random

from streaming.contract import IOT_STREAM

SITES = ("baltimore-dock", "seattle-yard", "newark-gate")
DEVICES = ("sensor-a1", "sensor-b2", "sensor-c3")


def generate_iot(
    *,
    count: int = 9,
    start: datetime | None = None,
    seed: int = 11,
    interval_seconds: int = 15,
) -> list[dict]:
    rng = Random(seed)
    cursor = start or datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc)
    rows: list[dict] = []
    for index in range(count):
        ts = cursor + timedelta(seconds=index * interval_seconds)
        rows.append(
            {
                "event_id": f"iot-{index:04d}",
                "stream": IOT_STREAM,
                "device_id": DEVICES[index % len(DEVICES)],
                "site": SITES[index % len(SITES)],
                "temperature_c": round(12.0 + rng.random() * 18.0, 2),
                "humidity_pct": round(30.0 + rng.random() * 40.0, 1),
                "battery_pct": round(55.0 + rng.random() * 40.0, 1),
                "status": "ok" if index % 7 else "warn",
                "ts": ts.isoformat().replace("+00:00", "Z"),
            }
        )
    return rows

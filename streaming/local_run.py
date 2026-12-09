"""File-source demo: JSONL events -> Flink-like windows -> local sinks. No JVM, Kafka, or AWS."""

from __future__ import annotations

import json
import logging
from pathlib import Path

from streaming.io_util import load_events
from streaming.parse import ParseError, parse_event
from streaming.settings import load_settings
from streaming.sinks import write_sinks
from streaming.windows import run_event_time_pipeline

LOGGER = logging.getLogger("msf.local")


def run(
    events_dir: Path | None = None,
    output_dir: Path | None = None,
    window_seconds: int | None = None,
    watermark_delay_seconds: int | None = None,
) -> dict[str, int | str | dict[str, str]]:
    settings = load_settings()
    source = Path(events_dir or settings.events_dir)
    dest = Path(output_dir or settings.output_dir)
    window = settings.window_seconds if window_seconds is None else window_seconds
    delay = settings.watermark_delay_seconds if watermark_delay_seconds is None else watermark_delay_seconds

    raw = load_events(source)
    parsed = []
    dropped: list[tuple[str, str]] = []
    for payload in raw:
        try:
            parsed.append(parse_event(payload))
        except ParseError as exc:
            dropped.append((str(payload.get("event_id") or ""), str(exc)))

    # Bounded file replay: order by event time so clickstream + IoT share windows.
    parsed.sort(key=lambda event: (event.ts, event.event_id))
    result = run_event_time_pipeline(
        parsed,
        window_seconds=window,
        watermark_delay_seconds=delay,
    )
    result.dropped.extend(dropped)
    written = write_sinks(
        output_dir=dest,
        accepted=result.accepted,
        category_sales=result.category_sales,
        page_views=result.page_views,
        device_metrics=result.device_metrics,
    )
    stats: dict[str, int | str | dict[str, str]] = {
        "input_rows": len(raw),
        "accepted": len(result.accepted),
        "dropped": len(result.dropped),
        "late": len(result.late),
        "category_sales": len(result.category_sales),
        "page_views": len(result.page_views),
        "device_metrics": len(result.device_metrics),
        "output_dir": str(dest),
        "paths": written,
    }
    LOGGER.info("%s", json.dumps({k: v for k, v in stats.items() if k != "paths"}))
    return stats


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    stats = run()
    print(
        "local_run: "
        f"{stats['accepted']} accepted, {stats['dropped']} dropped, {stats['late']} late, "
        f"{stats['category_sales']} category windows -> {stats['output_dir']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Write pipeline outputs to local stand-ins for S3, OpenSearch, Postgres, Delta, Druid."""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from streaming.parse import ClickEvent, IotEvent, ParsedEvent

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover
    pa = None
    pq = None


def _dt_part(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d")


def _write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = list(rows)
    with path.open("w", encoding="utf-8") as handle:
        for row in payload:
            handle.write(json.dumps(row, default=str) + "\n")
    return path


def _write_json(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def _write_parquet(path: Path, rows: list[dict[str, Any]]) -> Path | None:
    if not rows or pa is None or pq is None:
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)
    return path


def event_to_row(event: ParsedEvent) -> dict[str, Any]:
    if isinstance(event, ClickEvent):
        return {
            "event_id": event.event_id,
            "stream": event.stream,
            "user_id": event.user_id,
            "session_id": event.session_id,
            "event_type": event.event_type,
            "page": event.page,
            "category": event.category,
            "product_id": event.product_id,
            "price_usd": event.price_usd,
            "quantity": event.quantity,
            "country": event.country,
            "device": event.device,
            "ts": event.ts.isoformat().replace("+00:00", "Z"),
        }
    if isinstance(event, IotEvent):
        return {
            "event_id": event.event_id,
            "stream": event.stream,
            "device_id": event.device_id,
            "site": event.site,
            "temperature_c": event.temperature_c,
            "humidity_pct": event.humidity_pct,
            "battery_pct": event.battery_pct,
            "status": event.status,
            "ts": event.ts.isoformat().replace("+00:00", "Z"),
        }
    raise TypeError(f"unsupported event {type(event)}")


def search_docs(events: Iterable[ParsedEvent]) -> list[dict[str, Any]]:
    """OpenSearch / Elasticsearch bulk-shaped documents (video sink)."""
    docs = []
    for event in events:
        row = event_to_row(event)
        index = "purchases" if isinstance(event, ClickEvent) and event.event_type == "purchase" else event.stream
        docs.append(
            {
                "_index": index,
                "_id": event.event_id,
                "_source": row,
            }
        )
    return docs


def postgres_tables(
    category_sales: list[dict[str, Any]],
    page_views: list[dict[str, Any]],
    device_metrics: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Relational tables the video sinks to PostgreSQL."""
    return {
        "category_sales": category_sales,
        "page_views": page_views,
        "device_metrics": device_metrics,
    }


def druid_rollups(category_sales: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Druid-style datasource rows (timestamp + dimensions + metrics)."""
    rows = []
    for item in category_sales:
        rows.append(
            {
                "timestamp": item["window_start"],
                "datasource": "category_sales",
                "category": item["category"],
                "purchase_count": item["purchase_count"],
                "units": item["units"],
                "gmv_usd": item["gmv_usd"],
            }
        )
    return rows


def write_sinks(
    *,
    output_dir: Path,
    accepted: list[ParsedEvent],
    category_sales: list[dict[str, Any]],
    page_views: list[dict[str, Any]],
    device_metrics: list[dict[str, Any]],
) -> dict[str, str]:
    root = Path(output_dir)
    click_rows = [event_to_row(e) for e in accepted if isinstance(e, ClickEvent)]
    iot_rows = [event_to_row(e) for e in accepted if isinstance(e, IotEvent)]
    written: dict[str, str] = {}

    click_dates = {_dt_part(e.ts) for e in accepted if isinstance(e, ClickEvent)}
    iot_dates = {_dt_part(e.ts) for e in accepted if isinstance(e, IotEvent)}
    dt = next(iter(click_dates | iot_dates), datetime.now(timezone.utc).strftime("%Y-%m-%d"))

    written["lake_clickstream"] = str(
        _write_jsonl(root / "lake" / "raw" / "clickstream" / f"dt={dt}" / "part-000.jsonl", click_rows)
    )
    written["lake_iot"] = str(_write_jsonl(root / "lake" / "raw" / "iot" / f"dt={dt}" / "part-000.jsonl", iot_rows))
    written["lake_category_sales"] = str(
        _write_jsonl(root / "lake" / "aggregates" / "category_sales" / f"dt={dt}" / "part-000.jsonl", category_sales)
    )
    written["lake_page_views"] = str(
        _write_jsonl(root / "lake" / "aggregates" / "page_views" / f"dt={dt}" / "part-000.jsonl", page_views)
    )
    written["lake_device_metrics"] = str(
        _write_jsonl(root / "lake" / "aggregates" / "device_metrics" / f"dt={dt}" / "part-000.jsonl", device_metrics)
    )

    docs = search_docs(accepted)
    written["search"] = str(_write_json(root / "search" / "documents.json", docs))

    tables = postgres_tables(category_sales, page_views, device_metrics)
    for name, rows in tables.items():
        written[f"postgres_{name}"] = str(_write_json(root / "postgres" / f"{name}.json", rows))

    parquet_click = _write_parquet(root / "delta" / "clickstream" / f"dt={dt}" / "part-000.parquet", click_rows)
    parquet_iot = _write_parquet(root / "delta" / "iot" / f"dt={dt}" / "part-000.parquet", iot_rows)
    if parquet_click:
        written["delta_clickstream"] = str(parquet_click)
    if parquet_iot:
        written["delta_iot"] = str(parquet_iot)

    written["druid_category_sales"] = str(
        _write_json(root / "druid" / "category_sales.json", druid_rollups(category_sales))
    )
    return written

from __future__ import annotations

import json
from pathlib import Path

from streaming.local_run import run


def test_sample_events_end_to_end(events_dir: Path, tmp_path: Path) -> None:
    stats = run(events_dir=events_dir, output_dir=tmp_path)
    assert stats["input_rows"] == 18
    assert stats["accepted"] == 13
    assert stats["dropped"] == 5
    assert stats["late"] == 0
    assert stats["category_sales"] == 3
    assert stats["page_views"] == 4
    assert stats["device_metrics"] == 5
    paths = stats["paths"]
    assert (tmp_path / "search" / "documents.json").is_file()
    assert (tmp_path / "postgres" / "category_sales.json").is_file()
    assert (tmp_path / "druid" / "category_sales.json").is_file()
    assert "lake_clickstream" in paths
    delta = tmp_path / "delta" / "clickstream"
    assert any(delta.rglob("*.parquet"))


def test_gmv_from_committed_samples(events_dir: Path, tmp_path: Path) -> None:
    run(events_dir=events_dir, output_dir=tmp_path)
    sales = json.loads((tmp_path / "postgres" / "category_sales.json").read_text(encoding="utf-8"))
    by_key = {(row["window_start"], row["category"]): row for row in sales}
    shoes_noon = by_key[("2026-03-02T12:00:00Z", "shoes")]
    assert shoes_noon["gmv_usd"] == 80.0
    assert shoes_noon["units"] == 2
    electronics = by_key[("2026-03-02T12:01:00Z", "electronics")]
    assert electronics["gmv_usd"] == 100.0
    shoes_two = by_key[("2026-03-02T12:02:00Z", "shoes")]
    assert shoes_two["gmv_usd"] == 25.0

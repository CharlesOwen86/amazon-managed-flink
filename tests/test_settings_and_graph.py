from __future__ import annotations

import json
from pathlib import Path

import pytest

from streaming.parse import parse_event
from streaming.pyflink_job import job_graph, main, source_kind
from streaming.settings import load_settings
from streaming.sinks import druid_rollups, search_docs


def test_source_kind_aliases() -> None:
    assert source_kind("file") == "file"
    assert source_kind("kinesis") == "kinesis"
    assert source_kind("msk") == "kafka"
    with pytest.raises(ValueError, match="unsupported"):
        source_kind("pulsar")


def test_job_graph_lists_video_sinks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLINK_SOURCE", "kinesis")
    graph = job_graph("kinesis")
    assert graph["runtime"] == "FLINK-1_18"
    names = [sink["name"] for sink in graph["sinks"]]
    assert names == ["s3_lake", "elasticsearch", "postgres", "delta_lake", "druid"]
    assert "tumble_event_time_window" in graph["operators"]


def test_dry_run_prints_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--dry-run", "--source", "file"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["source"] == "file"


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("S3_BUCKET", raising=False)
    monkeypatch.setenv("WINDOW_SECONDS", "120")
    settings = load_settings()
    assert settings.window_seconds == 120
    assert settings.uses_aws is False


def test_search_and_druid_shapes() -> None:
    event = parse_event(
        {
            "event_id": "p1",
            "stream": "clickstream",
            "user_id": "u",
            "session_id": "s",
            "event_type": "purchase",
            "page": "/c",
            "category": "shoes",
            "product_id": "1",
            "price_usd": 10,
            "quantity": 1,
            "country": "US",
            "device": "web",
            "ts": "2026-03-02T12:00:00Z",
        }
    )
    docs = search_docs([event])
    assert docs[0]["_index"] == "purchases"
    rollup = druid_rollups(
        [
            {
                "window_start": "2026-03-02T12:00:00Z",
                "window_end": "2026-03-02T12:01:00Z",
                "category": "shoes",
                "purchase_count": 1,
                "units": 1,
                "gmv_usd": 10.0,
            }
        ]
    )
    assert rollup[0]["datasource"] == "category_sales"


def test_java_skeleton_mentions_kinesis(project_root: Path) -> None:
    java = (project_root / "flink-job" / "src" / "main" / "java" / "com" / "msf" / "job" / "StreamingJob.java").read_text(
        encoding="utf-8"
    )
    pom = (project_root / "flink-job" / "pom.xml").read_text(encoding="utf-8")
    assert "kinesis" in java.lower()
    assert "FileSource" in java
    assert "flink-streaming-java" in pom

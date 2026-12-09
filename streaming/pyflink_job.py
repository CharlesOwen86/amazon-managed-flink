"""PyFlink job skeleton for Amazon Managed Service for Apache Flink.

This module is the AWS-shaped twin of ``flink-job`` (Java). It does **not** import
``pyflink`` at module load so unit tests stay Java-free. Deploy as a zip to MSF
(``FLINK-1_18`` + Python) or run locally if Apache Flink + PyFlink are installed.

Sources (``FLINK_SOURCE``):
  * ``file`` — JSONL directory (local demo)
  * ``kinesis`` — Kinesis Data Streams (video default)
  * ``kafka`` / ``msk`` — Kafka / Amazon MSK

Sinks match the CodeWithYu description: S3 (FileSystem), Elasticsearch/OpenSearch,
PostgreSQL JDBC, plus Delta / Druid as additional connectors you enable in MSF.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from typing import Any

from streaming.contract import DEFAULT_WATERMARK_DELAY_SECONDS, DEFAULT_WINDOW_SECONDS
from streaming.settings import load_settings


def source_kind(value: str | None = None) -> str:
    kind = (value or load_settings().source or "file").lower()
    if kind in {"file", "kinesis", "kafka", "msk"}:
        return "kafka" if kind == "msk" else kind
    raise ValueError(f"unsupported FLINK_SOURCE: {kind}")


def job_graph(source: str | None = None) -> dict[str, Any]:
    """Declarative graph the Java job and the Python simulator both implement."""
    settings = load_settings()
    kind = source_kind(source)
    return {
        "app_name": settings.app_name,
        "runtime": "FLINK-1_18",
        "source": kind,
        "watermark_delay_seconds": settings.watermark_delay_seconds or DEFAULT_WATERMARK_DELAY_SECONDS,
        "window_seconds": settings.window_seconds or DEFAULT_WINDOW_SECONDS,
        "operators": [
            "source",
            "json_map",
            "filter_invalid",
            "assign_timestamps_and_watermarks",
            "key_by_category_or_device",
            "tumble_event_time_window",
            "aggregate",
        ],
        "sinks": [
            {"name": "s3_lake", "connector": "filesystem", "format": "json"},
            {"name": "elasticsearch", "connector": "opensearch", "format": "json"},
            {"name": "postgres", "connector": "jdbc", "format": "row"},
            {"name": "delta_lake", "connector": "delta", "format": "parquet"},
            {"name": "druid", "connector": "http_or_file", "format": "json"},
        ],
        "kinesis_stream": settings.kinesis_stream,
        "kafka_bootstrap": settings.kafka_bootstrap,
        "kafka_topic": settings.kafka_topic,
        "events_dir": settings.events_dir,
    }


def _require_pyflink():
    try:
        from pyflink.common import WatermarkStrategy
        from pyflink.datastream import StreamExecutionEnvironment
    except ImportError as exc:  # pragma: no cover - optional
        raise RuntimeError(
            "PyFlink is not installed. Local demo: python -m streaming.local_run. "
            "MSF: package this file with apache-flink and upload the zip."
        ) from exc
    return StreamExecutionEnvironment, WatermarkStrategy


def build_file_source(env: Any, path: str) -> Any:
    """Bounded text source used on this PC. Swap for Kinesis/Kafka on MSF."""
    return env.read_text_file(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="PyFlink MSF job skeleton")
    parser.add_argument("--source", default=None, help="file | kinesis | kafka")
    parser.add_argument("--dry-run", action="store_true", help="print job graph and exit")
    args = parser.parse_args(argv)
    graph = job_graph(args.source)
    if args.dry_run:
        print(json.dumps(graph, indent=2))
        return 0
    if graph["source"] != "file":
        raise RuntimeError(
            f"source={graph['source']} needs Flink connectors on the MSF classpath. "
            "Use --dry-run or python -m streaming.local_run for this PC."
        )
    StreamExecutionEnvironment, _watermark = _require_pyflink()
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    source_stream = build_file_source(env, graph["events_dir"])
    source_stream.print()
    env.execute(graph["app_name"])
    return 0


# Hook MSF / tests can patch.
SOURCE_FACTORIES: dict[str, Callable[..., Any]] = {
    "file": build_file_source,
}


if __name__ == "__main__":
    raise SystemExit(main())

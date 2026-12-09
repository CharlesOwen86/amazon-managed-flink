# Amazon Managed Service for Apache Flink (MSF)

Streaming job that reads **clickstream** and **IoT** JSON events, drops bots / bad readings, assigns **event-time tumbling windows**, and writes aggregations to **S3-shaped**, **OpenSearch/Elasticsearch-shaped**, **PostgreSQL-shaped**, **Delta-shaped**, and **Druid-shaped** sinks. The same graph runs on this PC (`python -m streaming.local_run`, file source) or as an **Amazon Managed Service for Apache Flink** application (`FLINK-1_18` JAR or PyFlink zip) reading **Kinesis** or **MSK**.

This repository recreates the architecture from CodeWithYu’s [Working with Amazon Managed Service for Apache Flink (MSF) - End to End Data Engineering Project](https://www.youtube.com/watch?v=4uSChfH85bY) (`4uSChfH85bY`, **2:47:03**, published 2024-08-04) on the playlist [AWS End to End Data Engineering Projects](https://www.youtube.com/watch?v=LSlt6iVI_9Y&list=PL_Ct8Cox2p8WjETeFftZePYTvuTRDx5h-). It is **original code**, not a copy of paid/buymeacoffee sources.

YouTube did not publish chapter markers. The official description (fetched 2026-12-09) says the recording also walks **Decodable vs MSF** and sinks to **PostgreSQL, S3, Apache Druid, Delta Lake, and Elasticsearch** from **Kinesis Streams**. Decodable is **not** scaffolded here — keep that bake-off as a later sibling (often cited as [zfK3mJ_bkSc](https://www.youtube.com/watch?v=zfK3mJ_bkSc)).

Sibling of `C:\Users\thoma\OneDrive\Documents\data-projects\smart-city-realtime-pipeline` (Kafka + Spark) and `emr-spark-processing`. Do not mix the trees.

## Architecture

```mermaid
flowchart LR
  subgraph Producers
    CS[Clickstream JSON]
    IoT[IoT telemetry JSON]
  end

  subgraph Ingest["Ingest"]
    Files[File JSONL demo]
    Kafka[Kafka / MSK]
    KDS[Kinesis Data Streams]
  end

  subgraph Process["Apache Flink"]
    Local[Python simulator on this PC]
    MSF[Amazon Managed Service for Apache Flink]
  end

  subgraph Sinks["Sinks from the video"]
    S3[S3 lake]
    ES[Elasticsearch / OpenSearch]
    PG[PostgreSQL]
    Delta[Delta Lake]
    Druid[Apache Druid]
  end

  CS --> Files
  IoT --> Files
  CS --> Kafka
  IoT --> Kafka
  CS --> KDS
  IoT --> KDS
  Files --> Local
  Kafka --> Local
  Kafka --> MSF
  KDS --> MSF
  Local --> S3
  Local --> ES
  Local --> PG
  Local --> Delta
  Local --> Druid
  MSF --> S3
  MSF --> ES
  MSF --> PG
  MSF --> Delta
  MSF --> Druid
```

Local stand-ins: `data/lake` (S3), `data/search` (Elasticsearch/OpenSearch), `data/postgres`, `data/delta` (parquet), `data/druid`.

## How to run locally without AWS

Unit tests and the file-source demo need only Python 3.11 (3.10 works on this machine). **No Flink cluster, no Java, no Kafka, no keys.**

```powershell
cd C:\Users\thoma\OneDrive\Documents\data-projects\amazon-managed-flink
python -m venv .venv
.\.venv\Scripts\activate
python -m pip install -r requirements-dev.txt
copy .env.example .env
python -m pytest
python -m streaming.local_run
```

That reads `data/events/clickstream.jsonl` + `data/events/iot.jsonl`, drops bots / negative prices / out-of-range sensors, applies 60s event-time windows with a 30s watermark, and writes the five sink trees under `data/`.

Optional Kafka (same protocol as MSK):

```powershell
docker compose up -d kafka kafka-init
python -m producers.runner --out data/events/generated.jsonl
```

Optional Java job (JDK 11+ and Maven):

```powershell
mvn -f flink-job/pom.xml -DskipTests package
```

PyFlink graph without running Flink:

```powershell
python -m streaming.pyflink_job --dry-run --source file
```

## Playlist coverage

| Source (video description, 2026-12-09) | What this repo implements |
| --- | --- |
| Amazon Managed Service for Apache Flink | Terraform `aws_kinesisanalyticsv2_application` (`FLINK-1_18`, default **off**), Java shade JAR, PyFlink zip |
| Kinesis Streams | Optional `aws_kinesis_stream` ON_DEMAND; file JSONL locally |
| Transformations + aggregations | Filter, event-time tumble 60s, category GMV, page views, IoT device metrics |
| S3 | Lake prefixes + filesystem FileSink |
| Elasticsearch | `data/search` documents; optional OpenSearch domain |
| PostgreSQL | `data/postgres/*.json` tables (JDBC named on the Flink graph) |
| Delta Lake | Partitioned parquet under `data/delta` |
| Apache Druid | Rollup JSON under `data/druid` |
| Decodable vs MSF | **Later** — not a fifth folder in this drop |
| Kafka / MSK (assignment) | Compose Kafka + optional `aws_msk_cluster` (default **off**) |

## Repository layout

```
producers/     clickstream + IoT generators, file/memory/Kafka bus
streaming/     parse, watermarks, windows, sinks, local_run, PyFlink skeleton
flink-job/     Java Flink 1.18 FileSource job (Kinesis/Kafka stubs)
data/events    committed JSONL samples
terraform/     S3, IAM, optional Kinesis, MSK, MSF, OpenSearch
notes/MSF.md   package JAR, upload, start application
tests/         no live Flink / AWS
```

## AWS (optional)

S3 + the Managed Flink IAM role always; streams and the application stay off until you flip flags.

```powershell
cd terraform
copy terraform.tfvars.example terraform.tfvars
terraform init
terraform plan
terraform apply
```

**Always created:** lake bucket (`artifacts/`, `checkpoints/`, `lake/`, `logs/`), IAM role trusted by `kinesisanalytics.amazonaws.com`.

**Parameterized (default off):**

| Variable | Default | Meaning |
| --- | --- | --- |
| `enable_kinesis` | `false` | Kinesis Data Stream (video source) |
| `enable_msk` | `false` | Small MSK cluster (`kafka.t3.small` × 2) |
| `enable_msf` | `false` | Managed Flink application |
| `enable_opensearch` | `false` | OpenSearch domain (Elasticsearch sink) |

Upload the JAR before `enable_msf = true` or application create fails on a missing `artifacts/streaming-job.jar`. See [notes/MSF.md](notes/MSF.md).

## Configuration

| File | Purpose |
| --- | --- |
| `.env.example` | Local paths and optional AWS. Copy to `.env` (gitignored) |
| `terraform/terraform.tfvars.example` | Region, enable flags, VPC. Copy to `terraform.tfvars` |

## License

MIT — see [LICENSE](LICENSE).

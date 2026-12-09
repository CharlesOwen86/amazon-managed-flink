# Amazon Managed Service for Apache Flink

Formerly **Kinesis Data Analytics**. Runtime in this repo: `FLINK-1_18`.

## Package and deploy (video path)

1. `mvn -f flink-job/pom.xml -DskipTests package` (Java) **or** `python scripts/package_pyflink.py` (Python zip).
2. Upload `flink-job/target/streaming-job-1.0.0.jar` to `s3://$BUCKET/artifacts/streaming-job.jar`.
3. `enable_msf = true` (and usually `enable_kinesis = true`) in `terraform.tfvars`.
4. `terraform apply`. Create fails until the JAR key exists.
5. Start the application in the console. CloudWatch log group: `/aws/kinesis-analytics/<name>`.
6. Producers write JSON to the Kinesis stream (or MSK topic). Flink windows land under `s3://$BUCKET/lake/`.

IAM trust is `kinesisanalytics.amazonaws.com` (`terraform/main.tf`). The role can read Kinesis, write the lake bucket, and put CloudWatch logs. OpenSearch permissions attach only when `enable_opensearch` is true.

## Local stand-ins

| Video / AWS | This PC |
| --- | --- |
| Kinesis Data Streams | `data/events/*.jsonl` or Compose Kafka topic `msf-events` |
| MSF Flink application | `python -m streaming.local_run` (or Maven job with `--source file`) |
| S3 | `data/lake/` |
| Elasticsearch | `data/search/documents.json` (OpenSearch on AWS) |
| PostgreSQL | `data/postgres/*.json` |
| Delta Lake | `data/delta/**/*.parquet` |
| Apache Druid | `data/druid/category_sales.json` |

Decodable is **not** in this folder. The YouTube description for [4uSChfH85bY](https://www.youtube.com/watch?v=4uSChfH85bY) also mentions Decodable vs MSF; keep that bake-off as a later sibling after this project is used.

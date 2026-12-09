# Flink Java job (MSF package)

Maven skeleton for Amazon Managed Service for Apache Flink (`FLINK-1_18`). The same windowed GMV logic runs on this PC without Java via `python -m streaming.local_run`.

```bash
mvn -f flink-job/pom.xml -DskipTests package
# Upload target/streaming-job-1.0.0.jar to s3://$BUCKET/artifacts/streaming-job.jar
```

| `--source` | When |
| --- | --- |
| `file` | JSONL under `data/events` (default, this PC) |
| `kinesis` | Video path — Kinesis Data Streams on MSF |
| `kafka` / `msk` | Local Kafka (Compose) or Amazon MSK |

Kinesis and Kafka constructors throw until you add the optional connectors on the MSF classpath (see `pom.xml`). File source uses `FileSource` + event-time tumbling windows + filesystem sink (S3 on AWS).

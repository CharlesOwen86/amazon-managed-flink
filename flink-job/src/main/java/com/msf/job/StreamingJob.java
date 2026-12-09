package com.msf.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Objects;

/**
 * Apache Flink job skeleton that matches the Python simulator.
 *
 * <p>Local demo uses a {@link FileSource} of JSON lines (same files as {@code
 * python -m streaming.local_run}). On Amazon Managed Service for Apache Flink, switch {@code
 * --source kinesis} (video default) or {@code --source kafka} for MSK. Connector jars are optional
 * in {@code pom.xml}; add them to the MSF application classpath when you deploy.
 *
 * <p>Sinks described in the CodeWithYu video: filesystem / S3, Elasticsearch (OpenSearch on AWS),
 * PostgreSQL JDBC, Delta Lake, Apache Druid. This skeleton writes the S3/file sink; the others are
 * named operators you attach with the matching connectors.
 */
public final class StreamingJob {

    public static void main(String[] args) throws Exception {
        String source = property(args, "source", "file");
        String input = property(args, "input.path", "data/events");
        String output = property(args, "output.path", "data/lake/aggregates");
        long windowSeconds = Long.parseLong(property(args, "window.seconds", "60"));
        long watermarkDelay = Long.parseLong(property(args, "watermark.delay.seconds", "30"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> lines = sourceStream(env, source, input, args);
        DataStream<ClickRecord> purchases =
                lines.map(new JsonPurchaseMap())
                        .filter(new ValidPurchaseFilter())
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<ClickRecord>forBoundedOutOfOrderness(
                                                Duration.ofSeconds(watermarkDelay))
                                        .withTimestampAssigner((event, ts) -> event.eventTimeMillis));

        DataStream<String> categorySales =
                purchases
                        .keyBy(event -> event.category)
                        .window(TumblingEventTimeWindows.of(Time.seconds(windowSeconds)))
                        .process(new CategoryGmvWindow());

        FileSink<String> sink =
                FileSink.forRowFormat(new Path(output), new SimpleStringEncoder<String>("UTF-8"))
                        .withRollingPolicy(DefaultRollingPolicy.builder().build())
                        .build();
        categorySales.sinkTo(sink).name("s3_lake");
        // Attach on MSF: Elasticsearch/OpenSearch, JDBC PostgreSQL, Delta, Druid.
        categorySales.print().name("debug");

        env.execute("amazon-managed-flink");
    }

    static DataStream<String> sourceStream(
            StreamExecutionEnvironment env, String source, String input, String[] args) {
        if ("kinesis".equalsIgnoreCase(source)) {
            String stream = property(args, "kinesis.stream", "msf-events");
            throw new UnsupportedOperationException(
                    "Wire FlinkKinesisConsumer for stream " + stream + " when deploying to MSF.");
        }
        if ("kafka".equalsIgnoreCase(source) || "msk".equalsIgnoreCase(source)) {
            String topic = property(args, "kafka.topic", "msf-events");
            throw new UnsupportedOperationException(
                    "Wire KafkaSource for topic " + topic + " (local Kafka or Amazon MSK).");
        }
        FileSource<String> files =
                FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(input)).build();
        return env.fromSource(files, WatermarkStrategy.noWatermarks(), "file");
    }

    static String property(String[] args, String key, String fallback) {
        String dashed = "--" + key;
        for (int i = 0; i < args.length - 1; i++) {
            if (dashed.equals(args[i]) || key.equals(args[i])) {
                return args[i + 1];
            }
        }
        String envName = key.toUpperCase().replace('.', '_');
        String fromEnv = System.getenv(envName);
        return fromEnv == null || fromEnv.isEmpty() ? fallback : fromEnv;
    }

    static final class ClickRecord {
        final String eventId;
        final String category;
        final double gmv;
        final long eventTimeMillis;

        ClickRecord(String eventId, String category, double gmv, long eventTimeMillis) {
            this.eventId = eventId;
            this.category = category;
            this.gmv = gmv;
            this.eventTimeMillis = eventTimeMillis;
        }
    }

    static final class JsonPurchaseMap implements MapFunction<String, ClickRecord> {
        @Override
        public ClickRecord map(String value) {
            if (value == null || value.isBlank() || !value.contains("purchase")) {
                return null;
            }
            String eventId = extract(value, "event_id");
            String category = extract(value, "category");
            String ts = extract(value, "ts");
            double price = parseDouble(extract(value, "price_usd"));
            double qty = parseDouble(extract(value, "quantity"));
            long millis = parseIsoMillis(ts);
            return new ClickRecord(eventId, category, price * qty, millis);
        }
    }

    static final class ValidPurchaseFilter implements FilterFunction<ClickRecord> {
        @Override
        public boolean filter(ClickRecord value) {
            return value != null
                    && value.eventId != null
                    && !value.eventId.isBlank()
                    && value.category != null
                    && value.gmv >= 0
                    && value.eventTimeMillis > 0;
        }
    }

    static final class CategoryGmvWindow
            extends ProcessWindowFunction<ClickRecord, String, String, TimeWindow> {
        @Override
        public void process(
                String category,
                Context context,
                Iterable<ClickRecord> elements,
                Collector<String> out) {
            double gmv = 0;
            int count = 0;
            for (ClickRecord event : elements) {
                gmv += event.gmv;
                count++;
            }
            TimeWindow window = context.window();
            out.collect(
                    "{\"category\":\""
                            + category
                            + "\",\"purchase_count\":"
                            + count
                            + ",\"gmv_usd\":"
                            + gmv
                            + ",\"window_start\":"
                            + window.getStart()
                            + ",\"window_end\":"
                            + window.getEnd()
                            + "}");
        }
    }

    static String extract(String json, String key) {
        String needle = "\"" + key + "\"";
        int keyAt = json.indexOf(needle);
        if (keyAt < 0) {
            return "";
        }
        int colon = json.indexOf(':', keyAt + needle.length());
        if (colon < 0) {
            return "";
        }
        int start = colon + 1;
        while (start < json.length() && json.charAt(start) == ' ') {
            start++;
        }
        if (start < json.length() && json.charAt(start) == '"') {
            int end = json.indexOf('"', start + 1);
            return end < 0 ? "" : json.substring(start + 1, end);
        }
        int end = start;
        while (end < json.length() && ",}]".indexOf(json.charAt(end)) < 0) {
            end++;
        }
        return json.substring(start, end).trim();
    }

    static double parseDouble(String raw) {
        try {
            return Double.parseDouble(raw);
        } catch (NumberFormatException ex) {
            return 0.0;
        }
    }

    static long parseIsoMillis(String ts) {
        if (ts == null || ts.isBlank()) {
            return 0L;
        }
        String normalized = ts.replace("Z", "+00:00");
        try {
            return java.time.OffsetDateTime.parse(normalized).toInstant().toEpochMilli();
        } catch (java.time.format.DateTimeParseException ex) {
            return 0L;
        }
    }

    private StreamingJob() {
        Objects.requireNonNull(StreamingJob.class);
    }
}

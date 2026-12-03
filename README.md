# Weather Streaming Platform for Apache Flink Training

A Docker-based Kafka data source for practicing Apache Flink. A Java producer polls the free
[Open-Meteo](https://open-meteo.com/) API for five cities and publishes the responses to a Redpanda
(Kafka-compatible) broker, with Prometheus and Grafana for monitoring and Redpanda Console for
inspecting records. One command starts everything:

```bash
docker compose up -d
```

## Project status

| Phase | Scope | Status |
|------|-------|--------|
| **1** | Infrastructure, raw JSON ingestion, topic management, timestamp policies, metrics, dashboards, Flink examples for `weather.raw` | **This delivery** |
| 2 | Validation + normalization stage, Avro schemas, Schema Registry compatibility experiments, DLQ, data-quality metrics | Planned |
| 3 | Flink example project (DataStream + SQL, all 12 scenarios), Avro examples, latency exporter for Flink-side metrics | Planned |

Phase 1 is written to be extended. Redpanda's built-in Schema Registry is already running, and the topics
`weather.normalized` and `weather.dlq` are already created (empty until Phase 2).

> **Verification status.** The Java sources passed a syntax-only `javac` check and the YAML/JSON files were
> parsed, but the project has **not yet been built or run**: the authoring environment had no Maven, Docker or
> network access. Run `mvn verify` and `docker compose up -d --build` first and treat any failure as a bug to
> fix. Image and library versions are pinned in `docker-compose.yml` and `pom.xml`; if a tag cannot be pulled, bump it.

---

## 1. Architecture

```mermaid
flowchart LR
    API[(Open-Meteo API)] -->|HTTP, rate limited, retried| POLL

    subgraph PRODUCER[weather-producer container]
        POLL[WeatherPoller\npoll interval] --> DEDUP[ObservationDeduplicator]
        DEDUP --> Q[(Bounded queue)]
        Q --> PUB[WeatherPublisher\npublish interval]
        PUB --> KP[Kafka producer]
        MET[Micrometer /metrics]
    end

    KP -->|JSON, key=city_id| RAW[[weather.raw\nor weather.city topics]]

    subgraph BROKER[Redpanda]
        RAW
        NORM[[weather.normalized\nAvro]]
        DLQ[[weather.dlq]]
        SR[Schema Registry]
    end

    RAW -.->|Phase 2| VAL[Validator / Normalizer]
    VAL -.-> NORM
    VAL -.-> DLQ
    VAL -.-> SR

    RAW --> FLINK[Apache Flink\nseparate or future compose service]
    NORM -.-> FLINK

    MET --> PROM[Prometheus]
    BROKER -->|":9644/public_metrics"| PROM
    PROM --> GRAF[Grafana]
    BROKER --> CONSOLE[Redpanda Console]
```

Dashed lines are Phase 2/3.

### Components

| Component | Role |
|-----------|------|
| `WeatherPoller` | Calls the API for every city every `poll-interval-ms` through a rate limiter and retry policy. Knows nothing about Kafka. |
| `ObservationDeduplicator` | Compares the API's observation time with the previous one per city. Unchanged data is either dropped or flagged `REPEATED`. |
| Bounded queue | Decouples polling from publishing. If it fills up, the oldest entry is dropped (and counted). |
| `WeatherPublisher` | Drains the queue, stamps `produced_at`, and sends one record every `publish-interval-ms`. |
| `TopicInitializer` | Creates missing topics at startup with the configured partitions, replication factor and `message.timestamp.type`. |
| Redpanda | Single-node Kafka-compatible broker with built-in Schema Registry and Prometheus endpoint. |
| Redpanda Console | Browse topics, keys, offsets, timestamps and payloads. |
| Prometheus / Grafana | Aggregated metrics and the provisioned **Weather Streaming Pipeline** dashboard. |

### Polling vs. publishing, and not faking observations

Open-Meteo's `current` block changes every 15 minutes. Polling and publishing are therefore separate loops, and
every record carries `observation_status`:

* `NEW`: the API observation time differs from the previous response for that city.
* `REPEATED`: same observation time as before, so the data is a replay, not a new observation.

By default (`DEDUPLICATE_UNCHANGED=true`) repeats are not published at all. Set it to `false` for a steadier stream
and filter `observation_status = 'NEW'` in Flink wherever "real" observations matter.

**Consequence for training:** with the default settings each city emits roughly one new observation per 15 minutes
(about 20 events/hour in total). Event-time windows only advance when new observations arrive, so use 30-60 minute
windows and be patient, or run a longer session. A history backfill mode (replaying `past_days` data as late/out-of-order
events) is a good Phase 3 addition.

---

## 2. Prerequisites

| Tool | Version | Needed for |
|------|---------|-----------|
| Docker Engine | 24+ | running the stack |
| Docker Compose | v2 (`docker compose`) | running the stack |
| JDK | 21 | local build and tests only |
| Maven | 3.9+ | local build and tests only |
| Apache Flink | 1.20.x with JDK 17 (optional) | the examples in section 9 |

Free RAM: about 4 GB for the stack.

## 3. Quick start

```bash
git clone <your-repo-url> weather-streaming-platform
cd weather-streaming-platform
cp .env.example .env          # optional: edit values
docker compose up -d --build
```

Verify:

```bash
docker compose ps                                   # all services "healthy"
curl -s localhost:8089/health                       # UP
curl -s localhost:8089/metrics | grep weather_      # application metrics
docker exec redpanda rpk topic list                 # weather.raw, weather.normalized, weather.dlq
docker exec redpanda rpk topic consume weather.raw -n 5 -f '%k  %d  %v\n'
```

Then open Grafana at <http://localhost:3000> (default `admin` / `admin`, change it in `.env`) and Console at
<http://localhost:8080>.

Lifecycle:

```bash
docker compose stop            # pause, keep data
docker compose start
docker compose down            # remove containers, keep volumes
docker compose down -v         # reset everything (topics, metrics history, dashboards state)
docker compose up -d --build   # after changing Java code
docker compose logs -f weather-producer
```

## 4. Service ports

| Port | Service | Purpose | Access |
|------|---------|---------|--------|
| 19092 | Redpanda | Kafka API for clients **on the host** | `localhost:19092` |
| 9092 | Redpanda | Kafka API **inside Docker** (not published) | `redpanda:9092` |
| 18081 | Redpanda | Schema Registry for the host | <http://localhost:18081/subjects> |
| 8081 | Redpanda | Schema Registry inside Docker (not published) | `http://redpanda:8081` |
| 9644 | Redpanda | Admin API, `/public_metrics` | <http://localhost:9644/public_metrics> |
| 8080 | Redpanda Console | Topic/record browser | <http://localhost:8080> |
| 8089 | weather-producer | `/metrics`, `/health` | <http://localhost:8089/metrics> |
| 9090 | Prometheus | Metrics store and query UI | <http://localhost:9090> |
| 3000 | Grafana | Dashboards | <http://localhost:3000> |

Containers talk to each other by service name on the `weather-net` network; a Flink cluster started with
`networks: [weather-net]` (the network is declared `external`-compatible via its fixed name) uses `redpanda:9092`.

## 5. Kafka documentation

* **Brokers:** `localhost:19092` (host) or `redpanda:9092` (containers).
* **Topics** (created automatically at startup unless `TOPIC_CREATION_ENABLED=false`):

| Topic | Content | Format | Phase |
|-------|---------|--------|-------|
| `weather.raw` | Raw API payload + ingestion metadata (strategy `SINGLE`) | JSON | 1 |
| `weather.<city_id>` (`berlin`, `london`, `tokyo`, `new_york`, `tehran`) | Same, one topic per city (strategy `PER_CITY`) | JSON | 1 |
| `weather.normalized` | Validated, unit-normalized records | Avro | 2 |
| `weather.dlq` | Invalid records | JSON | 2 |

* **Topic strategy:** `TOPIC_STRATEGY=SINGLE|PER_CITY`. The strategy applies to the *raw* stage; the normalized and DLQ
  topics are always single topics. Switching strategy creates the other set of topics; old topics stay.
* **Message key:** `city_id` (UTF-8 string). All records of a city land in one partition, so per-city ordering holds
  and Flink keyed state by `city_id` needs no reshuffle with matching parallelism.
* **Partitions / replication:** `TOPIC_PARTITIONS` (default 3), `TOPIC_REPLICATION_FACTOR` (default 1; use 3 on a
  multi-broker cluster, never more than the broker count). Topics are only created if missing; existing topics are never altered.
* **Timestamp policy** per topic kind: `RAW_TIMESTAMP_TYPE`, `NORMALIZED_TIMESTAMP_TYPE`, `DLQ_TIMESTAMP_TYPE`, each
  `CreateTime` or `LogAppendTime`. It is applied at topic creation. To switch an existing topic:
  `docker exec redpanda rpk topic delete weather.raw` and restart the producer (or `docker compose down -v`).
  The producer logs a warning when an existing topic's policy differs from the configuration.
  Check with `docker exec redpanda rpk topic describe weather.raw -c | grep timestamp`.
* **Producer properties:** `kafka.producer` in `application.yml`, or `KAFKA_PRODUCER_<KEY>` environment variables
  (`KAFKA_PRODUCER_LINGER_MS=5` becomes `linger.ms=5`). Defaults: `acks=all`, idempotence on, `lz4` compression.
* **Serialization:** raw = UTF-8 JSON strings. Normalized = Avro + Schema Registry (Phase 2).
* **Schema Registry:** available now at `localhost:18081`; the Avro subjects and compatibility modes arrive in Phase 2.

## 6. Data model

### Raw record (`weather.raw`) - key: `city_id`

Full example: [`docs/examples/raw-event.json`](docs/examples/raw-event.json).

| Field | Type | Meaning |
|-------|------|---------|
| `schema_version` | string | Version of this envelope (`1.0`). |
| `source_api` | string | `open-meteo`. |
| `city_id`, `city_name`, `latitude`, `longitude` | string / number | The configured city that was requested. |
| `observation_status` | `NEW` \| `REPEATED` | See "Polling vs. publishing" above. |
| `request_id` | UUID string | Identifies the HTTP request that produced this payload. |
| `api_response_timestamp` | ISO-8601 UTC or null | HTTP `Date` header of the API response. |
| `observation_time` | ISO-8601 UTC or null | **Event time**: validity time reported by the API (`current.time` converted to UTC). |
| `retrieved_at` | ISO-8601 UTC | When the producer received the response. |
| `produced_at` | ISO-8601 UTC | When the producer prepared this record for Kafka. |
| `payload` | object | The original Open-Meteo response, unmodified. |

### Timestamp semantics

| Timestamp | Where it lives | Set by | Meaning |
|-----------|---------------|--------|---------|
| Event time (`observation_time`) | record **value** | weather API | Validity time of the data. Not the exact physical measurement time of a station. |
| `api_response_timestamp`, `retrieved_at` | record value | API / producer | Transport metadata. |
| Producer time (`produced_at`) | record value | producer | Record prepared for publication. |
| Kafka timestamp | record **metadata** (`ConsumerRecord.timestamp()`, SQL `METADATA FROM 'timestamp'`) | producer on `CreateTime` (= `produced_at`), broker on `LogAppendTime` | Kafka's own record time. |
| Flink processing time | **inside Flink only** | Flink | Never generated by the producer. |

Latency definitions (computed per record; the producer exports the first one, the others require Flink):

```
ProducerLatency   = KafkaTimestamp   - produced_at
ProcessingLatency = ProcessingTime   - KafkaTimestamp
EventLag          = ProcessingTime   - observation_time
```

`ProducerLatency` is about 0 on `CreateTime` topics and equals the broker append delay on `LogAppendTime` topics, so
switching `RAW_TIMESTAMP_TYPE` is the way to see the difference. Flink-side metrics are delivered in Phase 3.

## 7. Prometheus and Grafana

Dashboard: Grafana -> *Weather Streaming* folder -> **Weather Streaming Pipeline** (auto-provisioned, 5 s refresh).
Prometheus scrapes aggregated metrics only; use Redpanda Console to look at individual records.

| Metric | Type | Labels |
|--------|------|--------|
| `weather_records_produced_total` | counter | `city`, `topic` |
| `weather_api_requests_total` | counter | `city`, `outcome` (success/failure; each HTTP attempt) |
| `weather_api_request_duration_seconds` | histogram | `city`, `outcome` |
| `weather_api_retries_total` | counter | `city` |
| `weather_observations_total` | counter | `city`, `status` (`new`, `repeated`, `skipped_duplicate`) |
| `weather_producer_errors_total` | counter | `city`, `stage` (`serialize`, `send`, `ack`) |
| `weather_producer_latency_seconds` | histogram | `city` (ProducerLatency) |
| `weather_observation_age_seconds` | histogram | `city` (`produced_at - observation_time`; producer-side share of event lag) |
| `weather_publish_queue_size`, `weather_publish_queue_dropped_total` | gauge / counter | |
| `jvm_*`, `process_*` | JVM and process metrics | |
| `redpanda_kafka_max_offset`, `redpanda_kafka_request_bytes_total`, `redpanda_cluster_brokers`, ... | broker metrics | topic, partition |

Rates: *records produced per second* = `sum(rate(weather_records_produced_total[5m]))`; *Kafka ingestion per topic* =
`sum by (redpanda_topic)(rate(redpanda_kafka_max_offset[5m]))`. Data-quality metrics arrive with Phase 2;
Flink-side processing latency / event lag with Phase 3. Some Redpanda metric names vary by version; if a broker panel is
empty, check <http://localhost:9644/public_metrics> and adjust the query.

## 8. Configuration reference

Source of truth: [`src/main/resources/application.yml`](src/main/resources/application.yml) (commented). Replace the
whole file by mounting your own and setting `CONFIG_FILE`. Common environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `WEATHER_API_BASE_URL` | Open-Meteo forecast URL | API endpoint |
| `WEATHER_CITIES` | five default cities | `id:name:lat:lon;...` replaces the list |
| `POLL_INTERVAL_MS` | `300000` | API polling interval (min 1000) |
| `PUBLISH_INTERVAL_MS` | `200` | Minimum spacing between Kafka records |
| `DEDUPLICATE_UNCHANGED` | `true` | Drop unchanged observations (`false`: publish as `REPEATED`) |
| `QUEUE_CAPACITY` | `1000` | Publish queue size |
| `SHUTDOWN_TIMEOUT_MS` | `15000` | Max time to drain the queue on shutdown |
| `API_MAX_REQUESTS_PER_MINUTE` / `_PER_DAY` | `30` / `8000` | Rate limiting (Open-Meteo free tier: 600/min, 10000/day) |
| `API_RETRY_MAX_ATTEMPTS`, `API_RETRY_INITIAL_BACKOFF_MS`, `API_RETRY_MULTIPLIER`, `API_RETRY_MAX_BACKOFF_MS` | `4`, `1000`, `2.0`, `30000` | Retry policy (timeouts, I/O errors, 429, 5xx) |
| `API_CONNECT_TIMEOUT_MS`, `API_REQUEST_TIMEOUT_MS` | `5000`, `10000` | HTTP timeouts |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` (compose: `redpanda:9092`) | Brokers |
| `TOPIC_STRATEGY` | `SINGLE` | `SINGLE` or `PER_CITY` |
| `RAW_TOPIC`, `PER_CITY_TOPIC_PATTERN`, `NORMALIZED_TOPIC`, `DLQ_TOPIC` | `weather.raw`, `weather.<city_id>`, `weather.normalized`, `weather.dlq` | Topic names |
| `TOPIC_CREATION_ENABLED`, `TOPIC_PARTITIONS`, `TOPIC_REPLICATION_FACTOR`, `TOPIC_RETENTION_MS` | `true`, `3`, `1`, 7 days | Topic creation |
| `RAW_TIMESTAMP_TYPE`, `NORMALIZED_TIMESTAMP_TYPE`, `DLQ_TIMESTAMP_TYPE` | `CreateTime` | `message.timestamp.type` per topic kind |
| `KAFKA_PRODUCER_<KEY>` | | Any producer property, `_` becomes `.` |
| `METRICS_PORT`, `METRICS_PATH` | `8089`, `/metrics` | Prometheus endpoint |
| `LOG_FORMAT`, `LOG_LEVEL`, `KAFKA_LOG_LEVEL` | `JSON`, `INFO`, `WARN` | Logging |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | `admin`, `admin` | Grafana login |

## 9. Apache Flink integration

Flink is not part of the compose file yet. Run it locally (host, connect to `localhost:19092`) or add a Flink
cluster to the `weather-net` network later (connect to `redpanda:9092`).

### Versions and Maven dependencies

Flink 1.20.x, Kafka connector `3.3.0-1.20`, JDK 17 for the Flink job.

```xml
<properties>
  <flink.version>1.20.1</flink.version>
  <kafka.connector.version>3.3.0-1.20</kafka.connector.version>
</properties>

<dependencies>
  <dependency>
    <groupId>org.apache.flink</groupId><artifactId>flink-streaming-java</artifactId>
    <version>${flink.version}</version><scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>org.apache.flink</groupId><artifactId>flink-clients</artifactId>
    <version>${flink.version}</version><scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>org.apache.flink</groupId><artifactId>flink-connector-kafka</artifactId>
    <version>${kafka.connector.version}</version>
  </dependency>
  <!-- JSON parsing in your own deserializer -->
  <dependency>
    <groupId>com.fasterxml.jackson.core</groupId><artifactId>jackson-databind</artifactId>
    <version>2.17.2</version>
  </dependency>
  <!-- Flink SQL / Table API with the 'json' format (add flink-table-planner-loader and flink-table-runtime if running from the IDE) -->
  <dependency>
    <groupId>org.apache.flink</groupId><artifactId>flink-table-api-java-bridge</artifactId>
    <version>${flink.version}</version><scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>org.apache.flink</groupId><artifactId>flink-json</artifactId>
    <version>${flink.version}</version>
  </dependency>
</dependencies>
```

For Flink SQL in the SQL Client, put `flink-sql-connector-kafka-3.3.0-1.20.jar` into Flink's `lib/` directory.
Avro (`flink-avro`, `flink-avro-confluent-registry`) is added in Phase 3.

### Example 1 - consume raw JSON, event time, watermarks, tumbling window, late data (DataStream, Java)

```java
public record WeatherReading(String cityId, String status, long eventTimeMs, long producedAtMs,
                             long kafkaTimestampMs, double temperature) {}

/** Reads the envelope and exposes the Kafka record timestamp next to the payload fields. */
public class RawWeatherDeserializer implements KafkaRecordDeserializationSchema<WeatherReading> {
    private transient ObjectMapper mapper;

    @Override
    public void open(DeserializationSchema.InitializationContext context) { mapper = new ObjectMapper(); }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<WeatherReading> out) throws IOException {
        JsonNode n = mapper.readTree(record.value());
        out.collect(new WeatherReading(
                n.get("city_id").asText(),
                n.get("observation_status").asText(),
                Instant.parse(n.get("observation_time").asText()).toEpochMilli(),
                Instant.parse(n.get("produced_at").asText()).toEpochMilli(),
                record.timestamp(),                                     // Kafka timestamp (CreateTime or LogAppendTime)
                n.path("payload").path("current").path("temperature_2m").asDouble()));
    }

    @Override
    public TypeInformation<WeatherReading> getProducedType() { return TypeInformation.of(WeatherReading.class); }
}

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

KafkaSource<WeatherReading> source = KafkaSource.<WeatherReading>builder()
        .setBootstrapServers("localhost:19092")
        .setTopics("weather.raw")                      // or setTopicPattern(Pattern.compile("weather\\.(?!raw|normalized|dlq).*")) for PER_CITY
        .setGroupId("flink-raw-demo")
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setDeserializer(new RawWeatherDeserializer())
        .build();

// Event time = observation_time from the payload. Partitions are sparse (one event per ~15 min),
// so mark idle partitions or the watermark will stall.
WatermarkStrategy<WeatherReading> watermarks = WatermarkStrategy
        .<WeatherReading>forBoundedOutOfOrderness(Duration.ofMinutes(5))
        .withTimestampAssigner((r, previous) -> r.eventTimeMs())
        .withIdleness(Duration.ofMinutes(20));

DataStream<WeatherReading> readings = env
        .fromSource(source, watermarks, "weather-raw")
        .filter(r -> r.status().equals("NEW"));        // ignore REPEATED records

OutputTag<WeatherReading> late = new OutputTag<>("late-readings") {};

SingleOutputStreamOperator<Tuple3<String, Long, Double>> hourlyAvg = readings
        .keyBy(WeatherReading::cityId)
        .window(TumblingEventTimeWindows.of(Time.hours(1)))
        .allowedLateness(Time.minutes(30))             // late but within 30 min: window fires again
        .sideOutputLateData(late)                      // later than that: goes to the side output
        .aggregate(new AverageTemperature(), new AttachWindowEnd());

hourlyAvg.print();
hourlyAvg.getSideOutput(late).print("LATE");
env.execute("weather-hourly-average");
```

`AverageTemperature` is a standard `AggregateFunction<WeatherReading, Tuple2<Double,Long>, Double>` and
`AttachWindowEnd` a `ProcessWindowFunction` that emits `(cityId, window.getEnd(), avg)`.

Sliding window: replace the assigner with `SlidingEventTimeWindows.of(Time.hours(1), Time.minutes(15))`.

### Example 2 - processing time, Kafka timestamp and the three latencies

```java
public class LatencyFunction extends KeyedProcessFunction<String, WeatherReading, String> {
    @Override
    public void processElement(WeatherReading r, Context ctx, Collector<String> out) {
        long processingTime = ctx.timerService().currentProcessingTime();   // Flink processing time, measured here
        long eventTime = ctx.timestamp();                                   // from the WatermarkStrategy (observation_time)

        long producerLatency   = r.kafkaTimestampMs() - r.producedAtMs();
        long processingLatency = processingTime - r.kafkaTimestampMs();
        long eventLag          = processingTime - eventTime;

        out.collect(String.format("%s producer=%dms processing=%dms eventLag=%dms",
                r.cityId(), producerLatency, processingLatency, eventLag));
    }
}
// readings.keyBy(WeatherReading::cityId).process(new LatencyFunction()).print();
```

### Example 3 - keyed state (last reading per city, temperature change)

```java
public class TemperatureDelta extends KeyedProcessFunction<String, WeatherReading, String> {
    private transient ValueState<Double> last;

    @Override
    public void open(OpenContext ctx) {
        last = getRuntimeContext().getState(new ValueStateDescriptor<>("last-temp", Types.DOUBLE));
    }

    @Override
    public void processElement(WeatherReading r, Context ctx, Collector<String> out) throws Exception {
        Double previous = last.value();
        if (previous != null) {
            out.collect(r.cityId() + " changed by " + (r.temperature() - previous) + " C");
        }
        last.update(r.temperature());
    }
}
```

(On Flink 1.x versions before 1.19 use `open(Configuration parameters)`.)

### Example 4 - Kafka-to-Kafka pipeline with `KafkaSink`

```java
KafkaSink<String> sink = KafkaSink.<String>builder()
        .setBootstrapServers("localhost:19092")
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic("weather.hourly_avg")
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)   // EXACTLY_ONCE needs checkpointing + transactional.id.prefix
        .build();

hourlyAvg.map(t -> t.f0 + "," + t.f1 + "," + t.f2).sinkTo(sink);
```

### Example 5 - Flink SQL on `weather.raw`

```sql
CREATE TABLE weather_raw (
  city_id            STRING,
  observation_status STRING,
  observation_time   TIMESTAMP_LTZ(3),
  produced_at        TIMESTAMP_LTZ(3),
  payload ROW<`current` ROW<temperature_2m DOUBLE, wind_speed_10m DOUBLE, relative_humidity_2m DOUBLE>>,
  kafka_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',         -- Kafka record timestamp
  proc_time AS PROCTIME(),                                      -- Flink processing time
  WATERMARK FOR observation_time AS observation_time - INTERVAL '5' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'weather.raw',
  'properties.bootstrap.servers' = 'localhost:19092',
  'properties.group.id' = 'sql-raw-demo',
  'scan.startup.mode' = 'earliest-offset',
  'scan.watermark.idle-timeout' = '20 min',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

-- Hourly tumbling window across all cities (aggregation across cities)
SELECT window_start, window_end,
       COUNT(*) AS readings,
       AVG(payload.`current`.temperature_2m) AS avg_temp,
       MAX(payload.`current`.wind_speed_10m) AS max_wind
FROM TABLE(TUMBLE(TABLE weather_raw, DESCRIPTOR(observation_time), INTERVAL '1' HOUR))
WHERE observation_status = 'NEW'
GROUP BY window_start, window_end;

-- Sliding (HOP) window per city
SELECT city_id, window_start, window_end, AVG(payload.`current`.temperature_2m) AS avg_temp
FROM TABLE(HOP(TABLE weather_raw, DESCRIPTOR(observation_time), INTERVAL '15' MINUTE, INTERVAL '1' HOUR))
WHERE observation_status = 'NEW'
GROUP BY city_id, window_start, window_end;

-- All three latencies in SQL (milliseconds)
SELECT city_id,
       TIMESTAMPDIFF(SECOND, produced_at, kafka_ts)       AS producer_latency_s,
       TIMESTAMPDIFF(SECOND, kafka_ts, proc_time)         AS processing_latency_s,
       TIMESTAMPDIFF(SECOND, observation_time, proc_time) AS event_lag_s
FROM weather_raw;
```

The remaining scenarios (Avro source with Schema Registry, Kafka-to-Kafka SQL pipeline, a runnable Maven project
under `flink-examples/`) ship with Phase 3.

## 10. Troubleshooting

| Symptom | Likely cause and fix |
|---------|----------------------|
| `docker compose up` waits on `redpanda` unhealthy | Not enough memory (needs ~2 GB). Check `docker compose logs redpanda`. On Docker Desktop raise the memory limit. |
| Port already in use | Another service uses 3000, 8080, 9090, 8089, 9644, 18081 or 19092. Change the host side of the mapping in `docker-compose.yml`. |
| Host client cannot connect to `redpanda:9092` | Use `localhost:19092` from the host; `redpanda:9092` only works inside the Docker network. |
| Client connects, then fails with "unknown host redpanda" | The client used the internal listener. Make sure the host client uses port 19092, whose advertised address is `localhost:19092`. |
| Producer restarts in a loop | `docker compose logs weather-producer`. Common: invalid configuration (message names the property) or broker unreachable. |
| `weather_api_requests_total{outcome="failure"}` rising, HTTP 429 | Lower `API_MAX_REQUESTS_PER_MINUTE`/`PER_DAY` or raise `POLL_INTERVAL_MS`. The client already backs off and honours `Retry-After`. "Daily API request budget exhausted" means the cap in `API_MAX_REQUESTS_PER_DAY` was reached; it resets at 00:00 UTC. |
| No records for 15+ minutes after startup | Expected with `DEDUPLICATE_UNCHANGED=true` once the first observation of each city was published. Check `weather_observations_total`. |
| Timestamp policy change has no effect | Topics are only configured on creation; delete the topic and restart the producer. |
| Console shows no schemas | Normal in Phase 1; subjects appear in Phase 2. |
| Flink: no output from windows | The watermark did not advance: sparse partitions need `withIdleness`, and windows only close when newer observations arrive (see "Polling vs. publishing"). |
| Flink: deserialization errors | Make sure you read `weather.raw` with a JSON deserializer (not Avro) and the right field names (`snake_case`). Use `json.ignore-parse-errors` in SQL while exploring. |
| Flink: `ClassNotFoundException` for Kafka classes | The Kafka connector must be bundled in your job jar (or `lib/` for SQL). Keep Flink and connector versions matched (`3.3.0-1.20`). |

## 11. Development and extension

* **Build and test locally:** `mvn verify` (unit tests run in `test`; `KafkaPublishingIT` needs Docker and is skipped
  automatically without it). `mvn -DskipTests package` builds `target/weather-producer.jar`.
* **Run without Docker for the producer:** start only the infrastructure (`docker compose up -d redpanda console prometheus grafana`),
  then `java -jar target/weather-producer.jar` (defaults to `localhost:19092`; set `LOG_FORMAT=PLAIN` for readable logs).
* **Add a city:** add an entry to `cities` in `application.yml`, or set `WEATHER_CITIES`. The `id` must match `[a-z0-9_]+`.
  With `PER_CITY`, its topic is created at the next start. Check the API budget: 1 request per city per poll.
* **Add weather fields:** append the Open-Meteo variable name to `weather-api.current-variables`. The raw payload
  carries it automatically. Phase 2 adds the mapping into the Avro schema.
* **Add a topic:** extend `TopicResolver.topicsToCreate()`.
* **Evolve Avro schemas:** Phase 2 (`schemas/`): add fields with defaults, register under the chosen compatibility mode
  (`BACKWARD`, `FORWARD`, `FULL`) via the Schema Registry API.
* **Extend monitoring:** add counters/timers in `PipelineMetrics`, add queries to
  `monitoring/grafana/dashboards/weather-pipeline.json` (editable in the UI) and, for new scrape targets, to
  `monitoring/prometheus/prometheus.yml`.
* **Multi-broker:** point `KAFKA_BOOTSTRAP_SERVERS` at your cluster and set `TOPIC_REPLICATION_FACTOR=3`.

## 12. Source layout

```
src/main/java/io/weatherstream/
  Application.java            composition root, graceful shutdown
  config/                     typed configuration, YAML + env loading, validation
  api/                        Open-Meteo client, rate limiter, retry decorator
  ingestion/                  poller, dedup, queue, publisher, raw event model
  kafka/                      producer factory, topic resolver + initializer, raw event publisher
  metrics/                    Micrometer metrics, /metrics + /health server
  serialization/              JSON mapper
src/test/java/...             unit tests + Testcontainers integration test
monitoring/                   Prometheus config, Grafana provisioning + dashboard
redpanda-console/             Console config
schemas/, flink-examples/     reserved for Phase 2 / Phase 3
```

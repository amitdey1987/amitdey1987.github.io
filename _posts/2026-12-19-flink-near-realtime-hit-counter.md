---
title: "A small Flink demo: counting page hits in near real time"
tags: [flink, architecture]
---

This is a small demo showing how to use Apache Flink for near real-time streaming. It counts page hits as they arrive in Kafka and publishes an updated count for each page within moments.

## The setup

It uses 1 Kafka broker, a Flink JobManager and TaskManager, and a short SQL job. Each hit is a JSON message like `{"page":"/home"}`. The job keeps a running count per page and writes every new count to the `hitcount` topic.

### 1. Make a folder and download the Kafka connector

```bash
mkdir hits-demo && cd hits-demo
curl -O https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar
```

### 2. `docker-compose.yml`

```yaml
x-flink: &flink
  image: flink:2.2.2-java17
  environment:
    FLINK_PROPERTIES: |
      jobmanager.rpc.address: jobmanager
      rest.address: jobmanager
      taskmanager.numberOfTaskSlots: 4
  volumes:
    - ./flink-sql-connector-kafka-5.1.0-2.2.jar:/opt/flink/lib/kafka.jar
    - ./job.sql:/opt/job.sql
services:
  kafka:
    image: apache/kafka:4.1.2
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
  jobmanager:  { <<: *flink, command: jobmanager, ports: ["8081:8081"] }
  taskmanager: { <<: *flink, command: taskmanager, depends_on: [jobmanager] }
  sql-client:  { <<: *flink, command: bin/sql-client.sh -f /opt/job.sql, depends_on: [jobmanager], profiles: [job] }
```

### 3. `job.sql` (the Flink job)

```sql
CREATE TABLE hits (page STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'hits',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'hit-counter',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE hitcount (page STRING, hit_count BIGINT, PRIMARY KEY (page) NOT ENFORCED) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'hitcount',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO hitcount SELECT page, COUNT(*) FROM hits GROUP BY page;
```

`hitcount` uses `upsert-kafka` because the count keeps changing. Each message replaces the previous count for that page. A plain `kafka` sink only accepts rows that never change, so it would reject this query.

### 4. Start everything and submit the job

```bash
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic hits
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic hitcount
docker compose run --rm sql-client
```

The last command submits the job and exits. The job keeps running in Flink, and you can see it at <http://localhost:8081>.

### 5. Terminal A: watch `hitcount`

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic hitcount --from-beginning --property print.key=true
```

### 6. Terminal B: send hits

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic hits
```

Paste these one at a time:

```json
{"page":"/home"}
{"page":"/home"}
{"page":"/about"}
```

Terminal A should show:

```
{"page":"/home"}   {"page":"/home","hit_count":1}
{"page":"/home"}   {"page":"/home","hit_count":2}
{"page":"/about"}  {"page":"/about","hit_count":1}
```

### Clean up

```bash
docker compose down
```

## Variations

- To count all hits together instead of per page, send messages like `{"page":"all"}`.
- If you'd rather get a count every 10 seconds instead of a running total, use a tumbling window. The steps are below.

### Counting hits per 10-second window (tumbling window)

A tumbling window cuts time into fixed 10-second slots that don't overlap. When a slot ends, Flink sends one message per page with the number of hits in that slot. This runs as a second job next to the first one and reads the same `hits` topic.

#### 1. Create `job-tumbling.sql` in the `hits-demo` folder

```sql
CREATE TABLE hits (
  page STRING,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'hits',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'hit-counter-10s',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json'
);

CREATE TABLE hitcount_10s (
  page STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  hit_count BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'hitcount-10s',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO hitcount_10s
SELECT page, window_start, window_end, COUNT(*) AS hit_count
FROM TABLE(TUMBLE(TABLE hits, DESCRIPTOR(proc_time), INTERVAL '10' SECOND))
GROUP BY page, window_start, window_end;
```

What changed from `job.sql`:

- `proc_time AS PROCTIME()` gives each hit a timestamp: the time Flink reads it. The window uses this time.
- `TUMBLE(..., INTERVAL '10' SECOND)` puts each hit into its 10-second slot, and `GROUP BY page, window_start, window_end` counts hits per page per slot.
- The sink is a plain `kafka` table, not `upsert-kafka`. A finished window's count never changes, so each result is a new message, not an update.
- `'scan.startup.mode' = 'latest-offset'` counts only hits sent after the job starts. Otherwise, older hits already in the topic would all land in the first window.

#### 2. Mount the new file into the Flink containers

In `docker-compose.yml`, add one line under `volumes:` in the `x-flink` block:

```yaml
  volumes:
    - ./flink-sql-connector-kafka-5.1.0-2.2.jar:/opt/flink/lib/kafka.jar
    - ./job.sql:/opt/job.sql
    - ./job-tumbling.sql:/opt/job-tumbling.sql
```

#### 3. Create the output topic and submit the job

With everything from step 4 still running:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic hitcount-10s
docker compose run --rm sql-client bin/sql-client.sh -f /opt/job-tumbling.sql
```

If you ran `docker compose down` before this, start again from step 4 first. The `hits` and `hitcount` topics are gone after a `down`.

<http://localhost:8081> should now show two running jobs.

#### 4. Terminal A: watch `hitcount-10s`

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic hitcount-10s --from-beginning
```

#### 5. Terminal B: send hits

Use the same producer command as in step 6 and paste these quickly, within a few seconds of each other:

```json
{"page":"/home"}
{"page":"/home"}
{"page":"/about"}
```

Nothing appears straight away. When the current 10-second window ends, Terminal A shows one line per page:

```
{"page":"/home","window_start":"2026-12-24 12:16:50","window_end":"2026-12-24 12:17:00","hit_count":2}
{"page":"/about","window_start":"2026-12-24 12:16:50","window_end":"2026-12-24 12:17:00","hit_count":1}
```

Your timestamps will differ. They're in UTC, the containers' time zone. If your pastes fall into two different windows, you'll see two lines for `/home` with counts that add up to 2. A window with no hits sends nothing.

To change the window size, change `INTERVAL '10' SECOND`, for example to `INTERVAL '1' MINUTE`, and submit the job again.

This version groups hits by when Flink reads them, which is fine for a demo. To group them by when they actually happened, use event time: give each hit a timestamp column and a `WATERMARK` in the `hits` table, and pass that column to `DESCRIPTOR(...)` instead of `proc_time`. With event time, a window closes only once a later hit arrives, so the last window waits until more traffic comes in.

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

A tumbling window splits time into fixed 10-second slots and sends one count per page when each slot ends. You can run it as a second SQL job next to the first one, reading the same `hits` topic. Three changes to `job.sql` are needed:

- In the `hits` table, add a time column with `proc_time AS PROCTIME()`, and set `'scan.startup.mode' = 'latest-offset'` so that old hits don't all land in the first window.
- Change the query to `SELECT page, window_start, window_end, COUNT(*) FROM TABLE(TUMBLE(TABLE hits, DESCRIPTOR(proc_time), INTERVAL '10' SECOND)) GROUP BY page, window_start, window_end`.
- Write to a plain `kafka` sink with `window_start` and `window_end` columns, for example on a `hitcount-10s` topic. A finished window's count never changes, so `upsert-kafka` isn't needed.

Mount the new SQL file in `docker-compose.yml`, create the topic, and submit the job with `docker compose run --rm sql-client bin/sql-client.sh -f /opt/<your-file>.sql`. Results show up only when a window ends, and a window with no hits sends nothing.

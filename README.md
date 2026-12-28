# Pulse · Real-time fraud detection with Kafka Streams

[Open the interactive map](https://wbdevkz.github.io/fraud-streams/) · [Inspect the topology](src/main/java/demo/Detector.java) · [See the measurement harness](src/test/java/demo/StreamTest.java)

Choose a city, switch to **velocity**, and select an alert to inspect the evidence. Drag the timeline to the first batch and select p95 to see the startup cost. The hosted dashboard replays real measurements from a local run on fictional transfers. It needs no credentials or external map service.

## Architecture

```mermaid
flowchart LR
   P[Seeded producer] --> T[Transfers / 3 partitions]
   T --> S[Kafka Streams / 2 threads]
   S <--> H[Account history / changelog]
   S --> O[Assessments]
   O --> C[Monitoring consumer]
   C --> L[Loopback dashboard]
   C --> R[Static replay]
```

Java 17–21, Kafka Streams 3.9.2, one embedded KRaft broker. Accounts are Kafka keys. Each task owns its partition's history. Values are synthetic CSV tuples of event ID, event time in ms, city index, amount in demo units and unfamiliar-device flag. Event time advances by 300 ms per generated transfer independently of wall time.

| Signal | Inclusive condition |
|---|---|
| Device | Unfamiliar device and amount at least 5,000 |
| Location | Another city on the same account within 60 seconds |
| Velocity | At least four transfers on the same account within 60 seconds |

The processor preserves simultaneous reasons. A repeated ID with different data produces a conflict. Duplicates, conflicts and out-of-order events do not contribute to velocity. The dashboard generator only emits well-formed, ordered, unique transfers. The geography is schematic. Alerts are review candidates, never payment decisions.

## Run locally

Use Maven 3.9 and JDK 17 or 21. The integration harness starts and closes an isolated broker, producer, topology, monitoring consumer and optional loopback server in one process.

```sh
mvn test
mvn -Dlive=true -Drounds=300 -Dtest=StreamTest test
```

Open http://127.0.0.1:8078 while the second command runs. Live mode retains the last 60 batches and pauses a second between batches. Stop with Ctrl+C or wait for the configured rounds. The public replay retains 48 batches. City filters scope counts and the queue. Rule filters affect alert counts and markers. Pipeline charts always report the full batch.

```sh
# Replace the static recording with a fresh benchmark
mvn -Drecord=true -Dtest=StreamTest test
npm install --ignore-scripts --no-save jsdom@24
node ui.cjs
# With the live server in another terminal
node ui.cjs --live
```

## Reading the numbers

The published recording contains 6,872 transfers in 7.16 seconds, including startup and consumer assignment. 387 unique transfers triggered one or more rules. The median of 48 batch p95 values was 105 ms. This statistic differs from a global p95.

* Rate divides batch size by elapsed time from generation through output consumption. Live pacing sleeps are excluded.
* Latency spans the producer call through the first poll returning that assessment, measured with the same JVM clock. Each batch reports nearest-rank p95.
* Pending counts records still outstanding after the first nonempty poll. It is not broker offset lag.

The generator waits for each batch before submitting the next. These figures describe a single-machine experiment. The workload has no labeled fraud outcomes, so it cannot establish precision or recall.

## Limits and failure modes

The in-memory changelog-backed store keeps at most 64 observations per key and prunes old history on new arrivals. It has no idle-key expiry. Deduplication is bounded by that retained state. Default at-least-once delivery permits output replays on restart. A deployed system would need retention controls, unique downstream keys, event-time grace, replicated brokers, authentication, separate quarantines and independent lag monitoring.

Independent portfolio exercise developed with Codex. No bank integrations, client records or real transaction locations.

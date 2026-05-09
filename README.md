# Real-Time Banking Fraud Detection Pipeline

A production-style streaming pipeline that ingests synthetic banking transactions, applies fraud-detection rules in real time using **Apache Beam on Apache Flink**, and surfaces alerts via **Redis** and a live **Grafana** dashboard.

This repo demonstrates the same stack I work with daily at Emirates NBD: **Kafka → Beam (Flink runner) → Postgres / Redis → Grafana**, fully containerised so it runs end-to-end with one command.

---

## Why this project exists

Most "streaming demo" repos stop at a Kafka producer and a print-statement consumer. Real banks need:

- **Stateful, windowed analysis** — velocity rules ("more than 5 card-not-present transactions in 60 seconds")
- **Cross-event correlation** — geo-impossibility ("two countries within 10 minutes")
- **Per-customer baselines** — anomaly detection vs. rolling averages
- **Sub-second alerting** with at-least-once delivery guarantees
- **Operational visibility** — pipeline lag, throughput, alert rate

This pipeline implements all five.

---

## Architecture

```mermaid
flowchart LR
    G[Transaction Generator<br/>Python] -->|produce| K[(Kafka<br/>topic: transactions)]
    K -->|consume| B[Apache Beam Pipeline<br/>Flink Runner]
    B -->|aggregates| PG[(PostgreSQL<br/>fraud_metrics)]
    B -->|alerts pub/sub| R[(Redis<br/>channel: alerts)]
    PG --> GR[Grafana Dashboard]
    R --> GR

    subgraph Rules
      direction TB
      V[Velocity check<br/>sliding window 60s]
      H[Geo-impossibility<br/>session window]
      A[Amount anomaly<br/>per-customer baseline]
      M[Multi-factor mismatch<br/>SmartPass-style]
    end

    B -.applies.-> Rules
```

### Stream-processing topology

1. **Source** — Kafka topic `transactions` (JSON). Generator emits ~50 events/sec, with ~3% deliberately fraudulent patterns mixed in.
2. **Parse + key-by-customer** — events are routed by `customer_id` so all rules run on the same partition for stateful operators.
3. **Rule operators (parallel branches)**
   - **Velocity** — sliding window `60s`, slide `10s`. Emits alert if `count > 5`.
   - **Geo-impossibility** — session window with `10m` gap, computes haversine distance vs. previous event location. Alert if >500 km in <10 min.
   - **Amount anomaly** — maintains a per-customer rolling mean/stddev (last 100 events). Alert if `amount > mean + 4·stddev`.
   - **Auth-factor mismatch** — alerts if `device_trust=low` AND `smartpass_verified=false` AND `amount > 5000 AED`.
4. **Sinks**
   - **Postgres** — every alert + 1-minute aggregates (txn count, alert count, by-channel breakdown).
   - **Redis pub/sub** — real-time `alerts` channel for downstream notification services.

### Why Beam on Flink (and not just Flink)?

| Concern | Choice | Reason |
|---|---|---|
| Portability | Beam | Same pipeline can run on Dataflow / Spark / Direct runner without rewrites — useful when banks migrate between clouds |
| State + event time | Flink runner | Best-in-class watermarking, large-state RocksDB backend, exactly-once with Kafka |
| Operability | OpenShift-friendly Flink session cluster | Mirrors how this is deployed in production at ENBD |

---

## Quickstart

```bash
make up            # boots the entire stack (~90s on first run)
make submit        # submits the Beam pipeline to the Flink cluster
make logs          # tail the generator + pipeline
make dashboard     # opens Grafana at http://localhost:3000 (admin / admin)
make down          # stop and clean
```

You should see:
- **Flink UI** — http://localhost:8081 — running job, throughput, watermarks
- **Grafana** — http://localhost:3000 — live dashboards: alert rate, top risky customers, geo-impossibility map, pipeline lag
- **Kafka UI** — http://localhost:8080 — inspect topics

---

## Project layout

```
.
├── docker-compose.yml          # full stack (Kafka, Flink, Postgres, Redis, Grafana, Kafka UI)
├── Makefile                    # one-command operations
├── generator/                  # Python transaction generator
│   ├── transaction_generator.py
│   └── Dockerfile
├── pipeline/                   # Apache Beam pipeline
│   ├── fraud_pipeline.py       # main pipeline DAG
│   ├── rules.py                # rule DoFns (velocity, geo, anomaly, auth)
│   └── Dockerfile
├── postgres/
│   └── init.sql                # schema for alerts + aggregates
└── grafana/
    ├── provisioning/           # auto-provisioned datasource + dashboard loader
    └── dashboards/
        └── fraud-dashboard.json
```

---

## Design decisions & trade-offs

### State backend
Using Flink's **RocksDB state backend** (vs. heap) — slightly higher latency but supports the large per-customer baseline state without OOM. For this demo the volume is small but the config matches production.

### Windowing
- **Sliding window** for velocity — chosen over tumbling because tumbling misses bursts that straddle window boundaries.
- **Session window** for geo-impossibility — natural fit: a "session" of transactions ends when the customer goes idle, and we only care about consecutive events.

### Delivery semantics
**At-least-once** between Kafka and Postgres (idempotent upserts on alert ID). Exactly-once is achievable with Flink's two-phase-commit Kafka sink but adds complexity not warranted for an alerting use case where duplicates are tolerable but losses are not.

### Schema evolution
Transactions are emitted as JSON (not Avro) deliberately — keeps the demo simple. In production this would be Avro + Schema Registry; the Beam pipeline would use `ConfluentSchemaRegistryDeserializerProvider`.

### Why Redis pub/sub for alerts and Postgres for metrics?
Different consumers, different needs:
- A downstream notification service wants **push-based, low-latency** delivery → pub/sub.
- A dashboard wants **historical queryability** → Postgres.

---

## Interview talking points

These are the questions I'd expect a senior data engineer interviewer to ask, and how this repo answers them:

**"How do you handle late-arriving events?"**
The pipeline configures `withAllowedLateness(Duration.standardMinutes(2))` on the velocity windows and uses `AfterWatermark.pastEndOfWindow().withLateFirings(AfterPane.elementCountAtLeast(1))`. Late events update the aggregate; the alert sink is idempotent on `(customer_id, window_end, rule_id)`.

**"What about backpressure?"**
Beam/Flink propagate backpressure from sink upstream via the network buffers. The Kafka consumer slows down naturally if Postgres can't keep up. We monitor `numRecordsInPerSecond` vs. `numRecordsOutPerSecond` in Grafana to spot it.

**"How do you exactly-once into Kafka?"**
This pipeline is at-least-once. For exactly-once we'd enable Flink checkpointing with `EXACTLY_ONCE` semantic and use Kafka's transactional producer (`KafkaIO.write().withEOS(...)`). The trade-off is checkpoint duration, which for a high-throughput pipeline can become the bottleneck.

**"How do you test stream pipelines?"**
- **Unit tests** on individual `DoFn`s using `TestPipeline` and `TestStream` (Beam ships these).
- **Integration tests** with embedded Kafka (Testcontainers).
- The `pipeline/tests/` folder has examples (TODO in this repo).

**"How would this scale to 1M events/sec?"**
- Increase Kafka partitions on `transactions` topic (currently 3, would go to 64+).
- Scale Flink TaskManagers horizontally; ensure the pipeline parallelism matches partition count.
- Move per-customer baseline state to RocksDB on local NVMe.
- For the geo-impossibility rule, consider pre-aggregation with a CEP library to cut state size.

---

## What's next

- [ ] Add Avro + Schema Registry
- [ ] Add Beam unit tests with `TestStream`
- [ ] Add OpenShift manifests (Flink Operator)
- [ ] Add a second pipeline that reads from `alerts` and produces a daily fraud report

---

## License
MIT — see [LICENSE](LICENSE).
# realtime-fraud-detection

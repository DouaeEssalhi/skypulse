# SkyPulse: a CDC lakehouse for real-time air traffic analytics

**CSC5355: Project 1, building a data platform**

> **DRAFT TO REWRITE.** This is a structured starting point. Before submitting:
> - Rewrite it in your own words.
> - Replace every `[TODO]` with your **own measurements**, taken on your machines.
> - Add screenshots.
> - Keep the whole report at 10 pages or less.
>
> Disclose AI assistance if your course policy requires it.

---

## 1. Project team

| Member | Responsibilities | Components | Report sections | Demo part |
|---|---|---|---|---|
| [Name A] | Ingestion and streaming | PostgreSQL (primary + 2 standbys), OpenSky poller, Kafka cluster, schema registry, Debezium, Iceberg sink | 3.1–3.4, 4.1–4.5 | Deployment, live ingestion, failover |
| [Name B] | Lakehouse and analytics | MinIO cluster, Iceberg REST catalog and tables, Trino, dbt, Airflow, dashboard, observability | 3.5–3.7, 4.6–4.11 | Medallion layers, Airflow, analytics, dashboard |
| Both | Business case, integration tests, limitations | | 2, 4.12, 5 | Introduction and conclusion |

---

## 2. Project definition

### 2.1 Business case

*SkyPulse* is an airspace analytics service for airports, airlines and aviation authorities in
**Morocco and the Euro-Mediterranean region**.

Operational systems need the *current* position of each aircraft. Analysts need the *history*:
- traffic peaks
- busiest routes and airports
- airline activity
- the share of Moroccan carriers
- emergency events

They need it at different time scales (last hour, day, week, month), without loading the
operational database.

**Data source:** the OpenSky Network REST API (`/states/all`). It returns ADS-B state vectors:
transponder id, callsign, position, altitude, speed, heading, squawk code and on-ground flag.
- **Bounding box:** latitude 20°–60°, longitude −20°–40° (Europe and North Africa).
- **Volume:** about 3–6k aircraft per snapshot `[TODO: measure]`.
- **Polling interval:** 90 s, within the 4000 API credits per day of a registered account.

### 2.2 Functional requirements

- **FR1:** Ingest live aircraft states into a transactional database: current position per
  aircraft, and a derived flight lifecycle AIRBORNE → LANDED / LOST.
- **FR2:** Capture **every** insert, update and delete in that database (CDC) and deliver it to
  the lakehouse.
- **FR3:** Keep the full change history (Bronze), cleaned and deduplicated entities (Silver),
  and analytics tables (Gold).
- **FR4:** Answer analytics questions over different periods: 1 h, 6 h, 24 h, 7 d, 30 d, a
  custom period, and past states (time travel).
- **FR5:** Run, test and monitor the pipelines automatically.

### 2.3 Non-functional requirements

| NFR | Target | How it's met |
|---|---|---|
| Reliability | No data loss if any single node fails | Replication in every system (section 3) |
| Delivery guarantee | Each change counted exactly once in the analytics | Iceberg sink exactly-once commits, plus LSN deduplication in Silver |
| Latency | Change visible in Bronze in about 1–2 min | 60 s sink commit interval `[TODO: measured end-to-end latency]` |
| Scalability | Scale out by adding nodes or partitions | Kafka partitions, Connect tasks, Trino workers, Celery workers |
| Storage efficiency | Columnar, compressed, few small files | Parquet + zstd, partitioning, daily compaction |
| Ease of deployment | One command on one machine | Docker Compose, README |

### 2.4 Architecture requirements

The project follows the reference architecture:

PostgreSQL (CDC) → Kafka → Iceberg Kafka sink → Iceberg on MinIO (S3) → medallion layers → Trino;
orchestrated by Airflow and transformed with dbt.

**Deviations:**
1. A REST catalog instead of Hive Metastore. It's the standard Iceberg catalog API, and its
   metadata is stored in PostgreSQL.
2. A community build of MinIO (`pgsty/minio`). Official MinIO images are no longer published
   on Docker Hub.
3. Apicurio Registry as the schema registry (open source, speaks the same Avro/Kafka
   conventions as Confluent Schema Registry, fully available from Maven Central and Docker Hub).
   Its schemas are stored in PostgreSQL.
4. Additions beyond the reference: a live Streamlit dashboard over Gold (map of aircraft over
   Morocco, KPIs) and a guided demo script.

---

## 3. Project design

### 3.1 Data models

**OLTP model (PostgreSQL, normalized):**
- `airports` and `airlines`: reference data.
- `aircraft`: optional reference data.
- `live_positions`: **current state only**, one row per visible aircraft.
- `flights`: lifecycle rows, at most one open flight per aircraft, enforced by a partial unique index.

This is a deliberate design choice. The database stores only the current state, and the
**history exists only in the change log**. This illustrates the idea that a database is a
cached view of its log, and that a change stream can rebuild derived views
(Kleppmann, *DDIA*, ch. 11, "Change Data Capture" and "State, Streams, and Immutability").

**Lakehouse model:**
- **Bronze:** append-only event tables. Each row is one change event plus metadata
  (`__op`, `__lsn`, `__source_ts_ms`, `__deleted`).
- **Silver:** reconstructs entities:
  - `flights` is the latest version per key, ordered by LSN
  - `positions` is the trajectory history, deduplicated on `(icao24, position_ts)`
- **Gold:** denormalized, aggregated tables (a star-schema style of facts by day or hour, with
  airport, airline and region dimensions) (*DDIA* ch. 3, "Stars and Snowflakes").

### 3.2 Encoding

| Hop | Encoding | Reason |
|---|---|---|
| OpenSky → poller | JSON (REST) | API format; archived raw as gzip JSON for replay |
| Debezium → Kafka | **Avro** (binary), schemas in the Apicurio registry (default). Switchable to JSON with an embedded schema via `CDC_ENCODING=json`. | Avro sends only the field values plus a schema id; the schema is stored once in the registry (10 schemas: key + value per topic). JSON repeats field names and the whole schema in every message. The registry gives writer's/reader's schema resolution and compatibility checks when a column is added (*DDIA* ch. 4, "Avro", "The writer's schema and the reader's schema"). |
| Lakehouse | Parquet + zstd | Columnar layout: queries read only the columns they need. Per-column encodings (dictionary, RLE) and min/max statistics allow skipping data (*DDIA* ch. 3, "Column-Oriented Storage"). |

Schema evolution: the registry versions each topic's schema, and the sink setting
`evolve-schema-enabled` adds new columns to Iceberg tables automatically (Iceberg tracks
columns by ID, so renames are safe).

**Encoding measurement** (`scripts/measure-encoding.sh`, bytes on disk per CDC event; Kafka
topics also use zstd compression). Example from our test run with simulated traffic; replace
with your own runs:

| Encoding | Kafka bytes/event (positions) | Kafka bytes/event (flights) | Parquet bytes/row (positions) |
|---|---|---|---|
| Avro | 79 | 46 | 86 |
| JSON | 185 | 149 | 73 |

JSON costs 2.3× (positions) to 6× (airports: 1768 vs 282 bytes) more in Kafka, because every
message repeats field names and the full schema. At rest the difference disappears: Parquet
re-encodes the values column by column, whatever the wire format was (small runs, so
row-group overheads dominate; `[TODO: re-measure after an hour of live data]`).

### 3.3 Partitioning

| System | Partitioning | Rationale |
|---|---|---|
| PostgreSQL | none (small OLTP tables); indexes on keys and `first_seen` | OLTP point lookups |
| Kafka | 6 partitions per CDC topic; **key = primary key** | All changes of one aircraft or flight go to the same partition, so their order is preserved (*DDIA* ch. 11, "Partitioned logs"). 6 partitions allow up to 6 sink tasks in parallel. |
| Iceberg Bronze | `hour(last_contact)` for positions, `day(first_seen)` for flights | **Hidden partitioning**: queries filter on the timestamp itself and Iceberg prunes partitions |
| Iceberg Silver | `day(position_ts)` + `bucket(icao24, 8)` | Time pruning, plus spreading files per aircraft inside a day (hash partitioning, *DDIA* ch. 6) |
| Iceberg Gold | `day` / `month(day)` | Matches the period filters of the analytics |
| MinIO | erasure coding over 6 drives | Object-level striping |

`[TODO: EXPLAIN ANALYZE output showing partition pruning (queries/02_iceberg_features.sql)]`

### 3.4 Replication

| System | Configuration | Guarantee |
|---|---|---|
| PostgreSQL | 1 primary, 2 hot standbys, asynchronous physical streaming replication, one replication slot per standby | Standbys are read replicas and failover candidates. Asynchronous means a failover can lose the last few changes (*DDIA* ch. 5, synchronous vs. asynchronous). |
| Kafka | 3 KRaft nodes; RF=3; `min.insync.replicas=2`; producers `acks=all` + idempotence; `unclean.leader.election=false` | A write is acknowledged once 2 of 3 replicas have it, so it survives one broker loss (leader-based replication, ISR) |
| Kafka Connect | 2 workers in one group; configs, offsets and status in RF=3 topics; `scheduled.rebalance.max.delay.ms=30000` | Tasks of a failed worker move to the survivor. With the 5-minute default, Debezium stopped for 5 minutes; with 30 s we measured a 33 s failover `[TODO: your measurement]` |
| MinIO | 3 nodes × 2 drives, EC:3, bucket versioning | Tolerates losing 3 drives (one whole node) |
| Iceberg catalog | Metadata in PostgreSQL; table state is immutable files on MinIO | The catalog only holds a pointer to the current metadata file (atomic swap) |
| Trino | 1 coordinator, 2 workers | Query fragments run in parallel; the coordinator is a single point of failure (see limitations) |
| Airflow | Celery executor, 2 workers, Redis broker | Tasks are distributed across workers |

### 3.5 Delivery guarantees: `flush.size` vs. time-based rotation

The Iceberg sink has no `flush.size` setting (that belongs to the Confluent S3 sink). Instead:
- Each task writes Parquet files continuously, rolling a file at `write.target-file-size-bytes`
  (128 MB).
- Every `iceberg.control.commit.interval-ms` (60 s), a **coordinator** asks all tasks for their
  files over a control topic.
- It then commits them as **one Iceberg snapshot**, storing the Kafka offsets in the snapshot
  summary.

On restart, consumption resumes from the offsets stored in the last snapshot. So data is
committed **exactly once**: there are no duplicates and no gaps from the sink (*DDIA* ch. 11,
"atomic commit revisited" and "idempotence").

Upstream, Debezium is **at-least-once**: after a crash it can re-send events since the last
committed source offset. Silver therefore deduplicates by `(key, __lsn)`. End to end, that gives
an **effectively-once** result.

**Trade-off** `[TODO: fill with your experiment, 10 s / 60 s / 300 s]`:

| commit interval | median latency to Bronze | data files / hour | avg file size |
|---|---|---|---|
| 10 s | | | |
| 60 s | | | |
| 300 s | | | |

Shorter intervals mean fresher data but many small files, which slows queries and increases
metadata. The daily `optimize` job compacts small files.

### 3.6 Querying

- **Trino** runs distributed SQL on Iceberg: partition pruning, column projection, and snapshot
  time travel (`FOR TIMESTAMP AS OF`).
- **dbt** builds the layers as **incremental** models:
  - `merge` (upsert) for Silver
  - `delete+insert` for recent hours in Gold
  - with a 2-hour look-back to absorb late events
- Data tests (unique, not null, accepted values, non-negative, reconciliation Bronze ↔ Silver)
  and a unit test check correctness.

### 3.7 Observability: which metrics and why

Every component exposes Prometheus metrics: the poller (own metrics), PostgreSQL (postgres-exporter with
custom queries), Kafka (kafka-exporter), MinIO (built-in endpoint) and Trino (`/metrics`). Grafana shows
them on one dashboard. 11 alert rules turn each failure mode into an alert. We chose the metrics by asking
one question per pipeline stage:

| Question | Metric | Alert |
|---|---|---|
| Is data still arriving? | seconds since the last applied snapshot | `PollerStalled` > 5 min |
| How much change traffic? | CDC events/s by kind (upsert, delete, flight open/close); Kafka messages/s per topic | |
| Is CDC keeping up with the database? | WAL bytes retained by the Debezium slot; slot active | `CdcSlotInactive`, `CdcSlotRetainingWal` |
| Are the read replicas usable? | replay lag (bytes) per standby; number of streaming standbys | `PostgresStandbyMissing`, `PostgresStandbyLagging` |
| Is Kafka still fully replicated? | brokers in the cluster; under-replicated partitions | `KafkaBrokerMissing`, `KafkaUnderReplicatedPartitions` |
| How stale is the lakehouse? | consumer lag of the Iceberg sink group = events captured but not yet committed to Iceberg (saw-tooth with the commit interval) | `LakehouseIngestionLag` |
| Is storage still redundant? | MinIO nodes / drives offline; warehouse size | `MinioNodeOffline` |
| Is every component up? | `up` per scrape target | `ScrapeTargetDown` |

The lakehouse lag metric is the most useful one: because the sink stores its offsets with each Iceberg
commit, the consumer lag measures exactly how much captured data is not yet queryable (the
latency side of the commit-interval trade-off in 3.5). `[TODO: Grafana screenshot]`

---

## 4. Project implementation

> One subsection per component: dependencies, key configuration, libraries, code snippets,
> tests. Use the files listed below.

### 4.1 Deployment overview

- About 36 containers on one Docker network (`skypulse`), with startup ordered by health checks.
- **One script** (`./skypulse.sh up`) checks the prerequisites, builds, starts everything, waits until CDC data reaches Iceberg, triggers the first dbt run and runs the 21 end-to-end checks; `status`, `test`, `fault-test`, `demo` and `down` cover the rest of the lifecycle.
- One-shot init containers create the topics, the bucket and the namespaces, and register the
  connectors.
- `[TODO: screenshot of docker compose ps]`

### 4.2 PostgreSQL cluster (`postgres/`)
`wal_level=logical`; standbys bootstrap with `pg_basebackup -R -C -S replicaN` (own physical slot);
`REPLICA IDENTITY FULL` on operational tables; publication `skypulse_pub`. Snippet: `replica-entrypoint.sh`.

### 4.3 Poller (`poller/`)
Python (`requests`, `psycopg 3`, `prometheus-client`); OAuth2 to OpenSky; `Tracker.apply()` turns each
snapshot into one transaction; raw responses archived for replay; 12 pytest unit tests. Snippet: `tracker.py`.

### 4.4 Kafka cluster
`apache/kafka:4.1.1`, 3 combined KRaft nodes configured through `KAFKA_*` variables (section 3.4).

### 4.5 Kafka Connect, Debezium and Iceberg sink (`kafka-connect/`, `connectors/`)
Custom image: Iceberg sink 1.10.1 resolved from Maven Central (`pom.xml`), Debezium 3.3.2 and the Apicurio
3.3.6 Avro converter. Routing `__table` → `bronze.<table>`; partition specs in `connectors/*.json`.

### 4.6 MinIO (`minio/`)
`server http://minio{1...3}/data{1...2}` behind an nginx load balancer; bucket versioning.
`[TODO: screenshot of mc admin info: 6 drives, EC:3]`

### 4.7 Iceberg REST catalog and Trino (`iceberg-rest/`, `trino/`)
REST catalog extended with the PostgreSQL JDBC driver; namespaces `bronze`, `silver`, `gold`. Trino reads
Iceberg (native S3) and PostgreSQL through a **standby** for reconciliation queries.

### 4.8 dbt (`dbt/`)
dbt-core 1.11 + dbt-trino: 4 Silver models (2 incremental merges), 7 Gold models, 22 data tests,
1 unit test. Snippet: `silver_flights.sql`.

### 4.9 Airflow (`airflow/`)
Airflow 3.4, Celery: medallion (15 min), analytics report (triggered by the Gold asset), platform
health (self-healing), Iceberg maintenance (dynamic task mapping); DAG tests. `[TODO: DAG screenshot]`

### 4.10 Dashboard (`dashboard/`)
Streamlit + Plotly over Silver/Gold: live map (Morocco highlighted), KPIs, hourly traffic by region,
airports, airlines, routes, emergencies. `[TODO: screenshot]`

### 4.11 Observability (`observability/`)
Prometheus (7 scrape jobs, 11 alert rules), Grafana dashboard provisioned from JSON, postgres-exporter
with custom queries, kafka-exporter, poller metrics on `:8000` (section 3.7).

### 4.12 Test dataset, unit tests and integration tests

- **Datasets:**
  - live OpenSky data
  - archived replay files `[TODO: hours recorded]`
  - the deterministic simulator (seeded), used for unit tests and offline runs
- **Unit tests:** poller (pytest), dbt unit test, DAG integrity tests.
- **Integration tests:**
  - `scripts/smoke-test.sh`: about 20 end-to-end checks across all layers
  - the dbt reconciliation test
  - **automated fault-tolerance tests** (`./skypulse.sh fault-test`, see below)

**Fault tolerance: implemented *and* tested.** The test script injects one failure at a time into the
running platform, checks that the pipeline keeps working, times detection / failover / recovery,
restores the component and writes a report. Results of our run (simulated traffic, 60 s commit
interval; `[TODO: replace with the report generated on your machine]`):

| Fault injected | Expected | Observed | Result |
|---|---|---|---|
| Stop 1 of 3 Kafka brokers | writes continue (RF=3, min ISR 2) | ISR shrink detected after 3 s; next Iceberg commit 18 s later; ISR full 9 s after restart | PASS |
| Stop the Connect worker running Debezium | task moves to the other worker | Debezium running on the other worker after 33 s; commits continue | PASS |
| Stop 1 of 3 MinIO nodes (2 of 6 drives) | reads + writes continue (EC:3) | offline node reported after 70 s; Parquet commit and Trino query succeed; node back after 3 s | PASS |
| Stop a PostgreSQL standby | primary unaffected | new writes committed on the primary; standby re-streams immediately after restart | PASS |
| Stop 1 of 2 Trino workers | queries still answered | analytics query answered in 3 s | PASS |
| Stop 1 of 2 Airflow workers | tasks run on the other worker | DAG run succeeded | PASS |
| `kill -9` both Connect workers | sink resumes from the offsets in the last Iceberg snapshot | first commit 123 s after the crash; 0 duplicate events in Bronze | PASS |
| Same crash: Silver layer | no duplicates, Bronze = Silver | dbt 21/21 tests pass; 0 duplicates in Silver | PASS |

Not tested (limitation): loss of the PostgreSQL primary, the Trino coordinator or the Iceberg REST catalog
(single instances).

---

## 5. Implementation limitations

- **OpenSky coverage:** sparse over most of Africa. Morocco has partial coverage, mostly near
  the coast and the main airports.
- **Rate limit:** 90 s polling means landing and takeoff times have about ±90 s precision.
- **Flight detection is heuristic:** the departure is unknown when an aircraft is first seen in
  the air; a "LOST" flight may have landed outside coverage.
- **Region assignment uses bounding boxes,** not real flight information region (FIR) polygons.
- **The Postgres failover is not automatic** (no Patroni). The Trino coordinator, the Iceberg
  REST catalog and the Airflow scheduler are single instances.
- **The schema registry, Iceberg REST catalog and their database are single instances.**
- **Everything runs on a single host:** the replication shows the configuration and the failure
  behaviour, not true hardware fault tolerance.
- **Credentials:** the defaults in `.env` are for development only.
- `[TODO: anything else you hit]`

---

## 6. Project demo and codebase

- Video: `[YouTube link]`
- Code: `skypulse.zip` (submitted with this report), repository `[link]`

## 7. References

1. M. Kleppmann, *Designing Data-Intensive Applications*, O'Reilly, 2017.
   - ch. 3: storage, column-oriented storage, star schemas
   - ch. 4: encoding and evolution
   - ch. 5: replication
   - ch. 6: partitioning
   - ch. 7: transactions
   - ch. 10: batch processing
   - ch. 11: stream processing, CDC, exactly-once
2. Apache Iceberg documentation: table spec, Kafka Connect sink. https://iceberg.apache.org/docs/latest/
3. Debezium PostgreSQL connector documentation. https://debezium.io/documentation/
4. Apache Kafka documentation: replication, KRaft. https://kafka.apache.org/documentation/
5. Trino Iceberg connector. https://trino.io/docs/current/connector/iceberg.html
6. dbt documentation, dbt-trino adapter. https://docs.getdbt.com/
7. Apache Airflow 3 documentation. https://airflow.apache.org/docs/
8. MinIO erasure coding. https://min.io/docs/
9. Apache Parquet format. https://parquet.apache.org/docs/
10. M. Schäfer et al., "Bringing up OpenSky: A large-scale ADS-B sensor network for research," IPSN 2014.
11. OurAirports data; OpenFlights airline database.

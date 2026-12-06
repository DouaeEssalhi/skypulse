# SkyPulse: A Change-Data-Capture Lakehouse for Real-Time Air Traffic Analytics

::subtitle CSC5355 Data-Intensive Applications. Project 1: Building a Data Platform
::subtitle Douae Essalhi and Oumaima Rtal. December 2026

## Abstract

SkyPulse ingests live ADS-B aircraft states over Europe and North Africa from the OpenSky Network into a transactional PostgreSQL database, and turns every change in that database into analytics-ready data. Debezium captures the changes from the write-ahead log, Kafka carries them, and the Apache Iceberg Kafka Connect sink commits them as Parquet files on a MinIO object store. dbt models running on Trino refine the raw change log into Bronze, Silver and Gold layers, while Apache Airflow schedules, tests and monitors the pipeline. Every stateful component is replicated. Running as 36 containers on a single laptop with live data, the platform tracked about 2,960 aircraft per snapshot, made a database change queryable in Iceberg after a median of 46 s, and passed all eleven automated fault-injection scenarios without losing or duplicating a single event.

## 1. Project team

Table: Division of work between the team members.

| Member | Responsibilities | Components | Report sections | Demo part |
|---|---|---|---|---|
| Douae Essalhi | Ingestion and streaming | PostgreSQL cluster, OpenSky poller, Kafka, schema registry, Debezium, Iceberg sink | 2, 3.1–3.5, 4.1–4.3 | Deployment, live ingestion, failover |
| Oumaima Rtal | Lakehouse and analytics | MinIO, Iceberg catalog, Trino, dbt, Airflow, dashboard, observability | 3.6–3.7, 4.2, 4.4 | Medallion layers, Airflow, analytics |
| Both | Integration, testing, limitations | | Abstract, 4.4, 5 | Introduction, fault tolerance, conclusion |

## 2. Project definition

### 2.1 Business case

Airports, airlines and civil aviation authorities around Morocco and the western Mediterranean need two kinds of information about the airspace, and the two pull in different directions. Operational tools need the current position of every aircraft, refreshed within minutes. Analysts need the history behind those positions: when traffic peaks, which airports and routes are busiest, how active each airline is, how much traffic touches Moroccan airports, and when aircraft declare an emergency. They want these answers over several horizons (the last hour, day, week and month), and they should not have to query the operational database to get them.

SkyPulse resolves the tension with a clear division of labour. A small transactional database holds only the current state of the airspace, and a lakehouse derived from its change log holds the full history. The data come from the OpenSky Network REST API (`/states/all`), which returns ADS-B state vectors: transponder address, callsign, position, barometric altitude, ground speed, heading, squawk code and an on-ground flag. We poll a bounding box from latitude 20° to 60° and longitude −20° to 40°, which covers Europe and North Africa, Morocco included. With a registered OpenSky account we poll every 90 s, which fits the budget of 4,000 API credits per day since one request for this area costs 4 credits. During our measurement run each snapshot contained between 2,882 and 3,023 aircraft, with a median of 2,977.

### 2.2 Requirements

The functional requirements were as follows. FR1: ingest live aircraft states into a transactional database that keeps the current position of each aircraft and derives a flight lifecycle (AIRBORNE, then LANDED or LOST). FR2: capture every insert, update and delete in that database and deliver it to the lakehouse. FR3: keep the full change history (Bronze), cleaned and deduplicated entities (Silver) and analytical aggregates (Gold). FR4: answer analytical questions over 1 h, 6 h, 24 h, 7 d and 30 d, over custom periods, and about past states through time travel. FR5: run, test and monitor the pipelines automatically. Table 2 lists the non-functional requirements next to the values we actually measured.

Table: Non-functional requirements, the mechanism used for each, and the measured outcome.

| Requirement | Target | Mechanism | Measured |
|---|---|---|---|
| Reliability | No data loss when any single node fails | Replication in every tier (Section 3.4) | 11 of 11 fault scenarios passed |
| Delivery | Each change counted exactly once in the analytics | Exactly-once sink commits, LSN deduplication in Silver | 0 duplicates in Bronze and Silver after a crash |
| Freshness | Change queryable in Bronze within about 2 min | 60 s commit interval | Median 46 s, 95th percentile 79 s |
| Scalability | Scale out by adding nodes or partitions | Kafka partitions, Connect tasks, Trino and Celery workers | 6 partitions, 3 sink tasks, 2 + 2 workers |
| Storage | Columnar, compressed, few small files | Parquet with zstd, partitioning, daily compaction | 32 KiB average file before compaction |
| Deployment | One command on one machine | Docker Compose and `skypulse.sh` | 9 min from empty volumes |

### 2.3 Architecture

We followed the reference architecture of the course: PostgreSQL with change data capture, Kafka, the Iceberg Kafka sink, Iceberg tables on S3-compatible storage, medallion layers queried through Trino, transformations in dbt and orchestration in Airflow. Data move through the platform in four steps:

- The poller writes each OpenSky snapshot to the PostgreSQL primary in a single transaction, and two hot standbys replicate the primary physically.
- Debezium reads a logical replication slot and publishes Avro-encoded change events to a three-broker Kafka cluster, with the schemas held in a registry.
- The Iceberg sink, running three tasks on a two-worker Connect cluster, commits the events every 60 s as one Iceberg snapshot of Parquet files on a three-node MinIO cluster.
- Trino (one coordinator, two workers) reads the tables through an Iceberg REST catalog, and dbt rebuilds Silver and Gold every 15 minutes under Airflow.

We departed from the reference in four places, each for a practical reason. The catalog is an Iceberg REST catalog backed by PostgreSQL instead of a Hive Metastore, since REST has become the standard catalog interface for Iceberg. MinIO runs from a community build (`pgsty/minio`), because official images are no longer published on Docker Hub. The schema registry is Apicurio Registry, which is fully open source and follows the same Avro conventions as Confluent Schema Registry. Finally, we added a Streamlit dashboard and a Prometheus and Grafana monitoring stack, which the reference does not require.

## 3. Project design

### 3.1 Data models

The operational schema in PostgreSQL is normalized and deliberately small. `airports` and `airlines` hold reference data, `live_positions` holds exactly one row per aircraft currently in view, and `flights` holds lifecycle rows, with a partial unique index that allows at most one open flight per aircraft. The database never stores history. History exists only in the change log, in line with Kleppmann's view of a database as a cached view of its log, from which derived views can always be rebuilt [1, ch. 11].

The lakehouse inverts this arrangement. Bronze tables are append-only: each row is one change event, carrying the CDC metadata `__op`, `__lsn`, `__source_ts_ms` and `__deleted`. Silver reconstructs entities from those events. `silver.flights` keeps the latest version of each flight in LSN order, and `silver.positions` keeps the trajectory history, deduplicated on `(icao24, position_ts)`. Gold holds denormalized aggregates in a star-schema style, with facts by hour or day and airports, airlines and regions as dimensions [1, ch. 3].

### 3.2 Encoding

Table: Encoding used at each hop of the pipeline.

| Hop | Encoding | Reason |
|---|---|---|
| OpenSky → poller | JSON over HTTPS; raw responses archived as gzip | Format of the API; the archive allows replay |
| Debezium → Kafka | Avro with schemas in Apicurio (JSON with embedded schema as an option) | Only values plus a schema id travel; writer and reader schemas are resolved [1, ch. 4] |
| Lakehouse | Parquet with zstd compression | Column projection, dictionary and run-length encoding, min/max statistics [1, ch. 3] |

The registry versions the schema of every topic, and the sink option `evolve-schema-enabled` adds new columns to the Iceberg tables as they appear. Because Iceberg identifies columns by id rather than by name, renames are safe. To quantify the cost of the wire format, we measured the bytes stored per event in an earlier run on simulated traffic (`scripts/measure-encoding.sh`, with zstd compression on the Kafka topics). JSON needed 185 bytes per position event against 79 for Avro, and 149 against 46 per flight event; for reference data the ratio reached six to one (1,768 against 282 bytes per airport). At rest the gap disappears, since Parquet re-encodes the values column by column whatever the wire format was (86 bytes per row for the Avro run and 73 for the JSON run).

### 3.3 Partitioning

The CDC topics have six partitions, and the message key is the primary key of the source row. All changes to one aircraft or one flight therefore land in the same partition and keep their order [1, ch. 11], while six partitions let up to six sink tasks work in parallel. In Iceberg, Bronze positions are partitioned by `hour(last_contact)` and flights by `day(first_seen)`. Thanks to hidden partitioning, queries simply filter on the timestamp and the engine works out which partitions to read. Silver positions use `day(position_ts)` together with `bucket(icao24, 8)`, which combines time pruning with hash partitioning across aircraft [1, ch. 6], and Gold tables are partitioned by day or month to match the period filters of the analytics. Below this, MinIO stripes every object across its six drives with erasure coding.

We verified pruning with `EXPLAIN ANALYZE` in Trino. After about 70 minutes of live data, the Bronze position table held 137,365 rows in 220 data files. A count restricted to the last ten minutes read 25 of these files (14,131 rows, 0.77 MB), whereas the unrestricted count read all 220. At that point the table spanned only two hourly partitions, so most of the skipping came from the per-file minimum and maximum statistics that Iceberg keeps in its manifests, and not from partition pruning alone.

### 3.4 Replication

Table: Replication settings and the guarantee each one provides.

| System | Configuration | Guarantee |
|---|---|---|
| PostgreSQL | 1 primary, 2 hot standbys, asynchronous streaming, one physical slot per standby | Read replicas and failover candidates; asynchronous mode can lose the last changes on failover [1, ch. 5] |
| Kafka | 3 KRaft nodes, replication factor 3, `min.insync.replicas=2`, `acks=all`, idempotent producers, no unclean election | An acknowledged write survives the loss of one broker |
| Kafka Connect | 2 workers; configs, offsets and status in replicated topics; rebalance delay 30 s | Tasks of a failed worker move to the survivor |
| MinIO | 3 nodes × 2 drives, EC:3 parity, bucket versioning | Survives the loss of a whole node (3 drives) |
| Trino, Airflow | 2 workers each; Airflow uses Celery with a Redis broker | Work continues on the remaining worker |

On the running cluster, `mc admin info` reported six drives online in a single erasure set with EC:3 parity. The Iceberg REST catalog stores only a pointer to the current metadata file of each table, and replacing that pointer is the single atomic step of every commit.

### 3.5 Delivery guarantees and the commit interval

The Iceberg sink has no `flush.size` setting; that option belongs to the Confluent S3 sink. Each sink task instead writes Parquet files continuously, and every `iceberg.control.commit.interval-ms` a coordinator collects the files of all tasks over a control topic and commits them as one Iceberg snapshot. The snapshot summary also records the Kafka offsets that the commit covers. After a restart, consumption resumes from the offsets stored in the last snapshot, so the sink neither duplicates nor skips data, and delivery from Kafka to Iceberg is exactly once [1, ch. 11]. Debezium, further upstream, is only at-least-once: after a crash it may resend the events produced since its last committed source offset. Silver absorbs these duplicates by deduplicating on `(key, __lsn)`, which makes the pipeline effectively-once from end to end.

The commit interval trades freshness against the number of files. We ran the platform with the default interval of 60 s and measured both sides on live data. Over 68 minutes the sink created 55 snapshots of the position table and 217 data files averaging 32 KiB, which is far below the 128 MB target file size. In steady state, the time between a row being written in PostgreSQL and the Iceberg commit that made it queryable had a median of 46 s and a 95th percentile of 79 s, over 87,374 rows. We obtained these figures by joining each Bronze row to its data file and each file to the snapshot that added it. A shorter interval would reduce latency but multiply the small files and the metadata every query must read, and a longer interval would do the reverse. We did not repeat the measurement with other intervals and leave that comparison for future work. Small files are unavoidable at this data rate, which is why a daily maintenance job compacts them with Iceberg's `optimize`.

### 3.6 Querying and transformation

Trino runs distributed SQL over the Iceberg tables, with partition pruning, column projection and time travel (`FOR TIMESTAMP AS OF`). dbt builds Silver and Gold as incremental models: Silver uses `merge` (an upsert), and Gold uses `delete+insert` over the most recent hours. Both look back two hours so that late events are absorbed. Twenty-two data tests check every run for uniqueness, nulls, accepted values, negative values and the reconciliation between Bronze and Silver, and one unit test checks the deduplication logic.

### 3.7 Observability

Every component exposes Prometheus metrics: the poller its own, PostgreSQL through postgres-exporter with custom queries, Kafka through kafka-exporter, and MinIO and Trino through built-in endpoints. We selected the metrics by asking one question about each stage of the pipeline. Is data still arriving (seconds since the last snapshot)? Is CDC keeping up (WAL retained by the Debezium slot)? Are the standbys usable (replay lag, number of streaming standbys)? Is Kafka fully replicated (brokers, under-replicated partitions)? How stale is the lakehouse? Is storage still redundant (MinIO nodes and drives offline)? Eleven alert rules turn these questions into alerts. The most informative metric turned out to be the consumer lag of the sink group. Since the sink stores its offsets inside each Iceberg commit, this lag counts exactly the events that have been captured but cannot yet be queried, and it draws a saw-tooth whose period is the commit interval (Figure 1, right).

!pair[Grafana on live data. Left: PostgreSQL replication and the CDC slot, with two standbys streaming. Right: Kafka and the Iceberg sink; the sink lag rises and falls with each 60 s commit.](figures/grafana-postgres.png|figures/grafana-kafka-sink.png)

## 4. Project implementation

### 4.1 Deployment

The platform runs as 36 containers on one Docker network and starts in dependency order through health checks. A single script, `./skypulse.sh up`, checks the prerequisites, builds the images, starts every service, waits until CDC data have reached Iceberg, triggers the first dbt run and finally runs 21 end-to-end checks. One-shot containers create the Kafka topics, the MinIO bucket and the Iceberg namespaces, and register both connectors. On our test machine (Windows 11, 12 logical CPUs, 32 GB of RAM, Docker Desktop on WSL 2 limited to 20 GB) a start from empty volumes took nine minutes, and all 21 checks passed (Figure 2).

![Output of ./skypulse.sh status after the deployment: every container is healthy and all connector tasks are RUNNING.](figures/status-terminal.png){50}

### 4.2 Components

Table: Main components, versions and key configuration.

| Component | Version | Key configuration |
|---|---|---|
| PostgreSQL | 17 | `wal_level=logical`; standbys bootstrapped with `pg_basebackup -R -C -S`; `REPLICA IDENTITY FULL`; publication `skypulse_pub` |
| Poller | Python 3.12, psycopg 3.2 | OAuth2 client credentials for OpenSky; one transaction per snapshot; raw responses archived; 12 unit tests |
| Kafka | 4.1.1 | Three combined KRaft nodes configured through environment variables |
| Kafka Connect | Debezium 3.3.2, Iceberg sink 1.10.1, Apicurio 3.3.6 | Custom image built from Maven Central; topics routed to `bronze.<table>` |
| MinIO | 2026-08-04 build | `server http://minio{1...3}/data{1...2}` behind an nginx load balancer |
| Catalog and query | Iceberg REST 1.10.1, Trino 476 | Catalog metadata in PostgreSQL; Trino reads Iceberg over native S3 and PostgreSQL through a standby |
| Transformation | dbt-core 1.11 with dbt-trino | 4 Silver and 7 Gold models, 22 data tests, 1 unit test |
| Orchestration | Airflow 3.4, Celery executor | 4 DAGs: medallion, analytics report, platform health, Iceberg maintenance |
| Presentation | Streamlit 1.45, Plotly; Prometheus 3.4, Grafana 12 | Live dashboard on Silver and Gold; 7 scrape jobs and 11 alert rules |

Figure 3 shows the Kafka layer with all three brokers in sync, and Figure 4 the warehouse bucket on MinIO with one prefix per medallion layer.

![Kafka UI. Top: three brokers, with all 411 partition replicas in sync and no under-replicated partitions. Bottom: the SkyPulse topics, with six partitions for the two change streams and three for the reference tables, all with replication factor 3.](figures/kafka-cluster.png)

!stack[MinIO console. Top: the warehouse bucket with its bronze, silver and gold prefixes. Bottom: the four Bronze tables written by the Iceberg sink.](figures/minio-warehouse.png|figures/minio-bronze.png)

Airflow runs four DAGs. `skypulse_medallion` runs every 15 minutes: it checks that Bronze is fresh, then builds and tests Silver, then Gold. `skypulse_analytics_report` is triggered whenever the Gold asset is updated and writes the period report. `skypulse_platform_health` runs every 5 minutes, restarts failed Connect tasks and checks the standbys, the replication slots and the freshness of Bronze. `skypulse_iceberg_maintenance` runs daily and uses dynamic task mapping to compact, expire snapshots and remove orphan files table by table. Figure 5 shows the medallion DAG on the first day of live data, with no failed task or run.

![The skypulse_medallion DAG in Airflow 3.4: three tasks (Bronze freshness, Silver build, Gold build), no failed task or run in the last 24 hours, and the duration of each run.](figures/airflow-runs.png){85}

The dashboard reads Silver and Gold through Trino (Figures 6 and 7). Shortly after start-up it showed 2,718 aircraft airborne, 43 of them over Morocco, and 2,926 flights, with Ryanair as the most active airline (319 flights). One aircraft broadcast the general-emergency squawk 7700 at 15:43 UTC. The Moroccan route and airport panels were still empty, because they count only flights whose take-off and landing were both observed, and no such flight had completed yet.

![Dashboard: live KPIs and the positions reported in the last five minutes, with aircraft over Morocco highlighted.](figures/dashboard-map.png)

![Dashboard: top airlines over the last 24 hours, the KPIs by period computed in Gold, and the emergency squawks detected.](figures/dashboard-analytics.png)

### 4.3 Deploying on Windows

The platform had been developed on Linux. Deploying it on Windows with Docker Desktop and Git Bash exposed four problems, which we fixed in the repository:

- **Line endings.** Git converted the files to CRLF on checkout. The `.env` file copied from `.env.example` would then have carried a carriage return in every value. A `* text=auto eol=lf` rule in `.gitattributes` now forces LF for all text files.
- **Path rewriting.** Git Bash rewrites arguments that look like POSIX paths, such as `/opt/kafka/bin/kafka-topics.sh`, before passing them to `docker.exe`. The host scripts now export `MSYS_NO_PATHCONV=1`.
- **Build deadlock.** Six Airflow services and two Connect workers inherited a `build:` entry from shared YAML anchors, so Compose built and exported the same image tag several times in parallel, which hung the Docker daemon. Each image is now built once.
- **Reserved port.** Windows reserved TCP port 8083 for its HTTP service, so the Connect REST API could not be published. The host port is now configurable through `CONNECT_HOST_PORT`.

We also observed a fault in the Iceberg sink (version 1.10.1) that we had not anticipated. When the connectors were registered a second time, the resulting rebalance left an old commit coordinator running with a closed connection pool. From then on every commit failed with `Connection pool shut down`, and Bronze received no new data for more than 15 minutes, until the Connect workers were restarted. Restarting the poller with `docker compose up --no-deps` avoids triggering the re-registration, and the Bronze freshness check in the health DAG detects the stall. A first fault-tolerance run happened to start during this stall and reported a failure that had nothing to do with the scenario under test, so we repeated the whole run on a healthy platform.

### 4.4 Testing

We used three datasets: live OpenSky data, an archive of 83 raw snapshots (about two hours, 8 MB) for replay, and a seeded simulator for unit tests and offline runs. The unit tests cover the poller (12 pytest cases), the Silver deduplication (a dbt unit test) and the integrity of the Airflow DAGs. Integration is checked by the 21-step smoke test, the dbt reconciliation test, and an automated fault-tolerance suite (`./skypulse.sh fault-test`). The suite injects one failure at a time into the running platform, checks that the pipeline keeps working, times detection, failover and recovery, restores the component and writes a report. Table 6 gives the results of our run on live data with a 60 s commit interval.

Table: Fault-tolerance results on live data (6 December 2026, 16:09 to 16:33 UTC).

| Fault injected | Expected behaviour | Observed | Result |
|---|---|---|---|
| Stop 1 of 3 Kafka brokers | Writes continue (RF 3, min ISR 2) | ISR shrink seen after 11 s; next Iceberg commit 23 s after the failure | PASS |
| Restart the broker | Replica catches up | All partitions in sync again after 20 s | PASS |
| Stop the Connect worker running Debezium | Task moves to the other worker | Debezium running on the other worker after 1 s; next commit after 98 s | PASS |
| Stop 1 of 3 MinIO nodes (2 of 6 drives) | Reads and writes continue (EC:3) | Next Parquet commit after 4 s; Bronze query answered (69,210 rows); offline node reported after 132 s | PASS |
| Restart the MinIO node | Node rejoins | 3 nodes online after 1 s | PASS |
| Stop a PostgreSQL standby | Primary unaffected | New rows committed on the primary; one standby still streaming | PASS |
| Restart the standby | Standby catches up from its slot | 2 standbys streaming after 1 s | PASS |
| Stop 1 of 2 Trino workers | Queries still answered | Analytics query answered in 5 s (74,992 rows) | PASS |
| Stop 1 of 2 Airflow workers | Tasks run on the other worker | Health DAG run succeeded after 10 s | PASS |
| `kill -9` both Connect workers, restart after 20 s | Sink resumes from the offsets in the last snapshot | First commit 171 s after the crash; 0 duplicate events in Bronze | PASS |
| Same crash, Silver layer | No duplicates; Bronze and Silver reconcile | dbt 21 of 21 tests passed; 0 duplicates in Silver | PASS |

All eleven checks passed. The timings also show how the platform behaves internally. The Connect failover took only 1 s because a stopped worker leaves its group cleanly, which triggers an immediate rebalance; the 30 s rebalance delay applies only when a worker vanishes without leaving, as in the crash scenario, where the first commit arrived 171 s after the kill. MinIO's offline-node metric needed 132 s to change, yet the next Parquet commit succeeded after 4 s. Slow detection in monitoring, in other words, did not mean any interruption of service. The latency of Bronze rose during the test (95th percentile 174 s instead of 79 s), but ingestion itself never stopped (Figure 8).

![Grafana during the fault-tolerance run (16:09 to 16:33 UTC): CDC events kept arriving at the same rate and the number of tracked aircraft stayed stable while components were stopped and restarted.](figures/grafana-fault-window.png)

The suite does not cover the loss of the PostgreSQL primary, the Trino coordinator or the Iceberg REST catalog, which are single instances (Section 5).

## 5. Limitations

- **Coverage.** OpenSky receivers are sparse over most of Africa. Morocco is covered mainly near the coast and around the major airports, so some flights are only partly observed.
- **Time resolution.** With a 90 s polling interval, take-off and landing times are known only to within about 90 s.
- **Heuristic flight detection.** When an aircraft is first seen in the air its departure is unknown, and a flight marked LOST may simply have landed outside coverage. Regions are assigned with bounding boxes, not with real flight information region boundaries.
- **Single points of failure.** PostgreSQL failover is manual (there is no Patroni), and the Trino coordinator, the Iceberg REST catalog, the schema registry and the Airflow scheduler run as single instances.
- **Single host.** All replicas share one machine, so the tests demonstrate the configuration and the failure behaviour rather than real hardware fault tolerance. The full stack also needs about 16 to 20 GB of memory: with less, Kafka heartbeats timed out under load.
- **Iceberg sink coordinator.** The fault described in Section 4.3 is a weakness of the sink, not of our configuration; we can detect it and avoid triggering it, but we cannot prevent it.
- **Commit-interval study.** We measured latency and file counts only for a 60 s interval (Section 3.5).
- **Credentials.** The default passwords in `.env` are meant for development only.

## 6. Project demo and codebase

- Video demonstration: [YouTube link]
- Source code: [repository link], also submitted as `skypulse.zip`. The guided demo script `./skypulse.sh demo` follows the scenes of the video.

## 7. References

[1] M. Kleppmann, *Designing Data-Intensive Applications*. O'Reilly Media, 2017 (ch. 3 storage and column stores; ch. 4 encoding and evolution; ch. 5 replication; ch. 6 partitioning; ch. 11 stream processing, change data capture and exactly-once semantics).

[2] Apache Iceberg documentation: table specification and Kafka Connect sink. https://iceberg.apache.org/docs/latest/

[3] Debezium PostgreSQL connector documentation. https://debezium.io/documentation/

[4] Apache Kafka documentation: replication and KRaft. https://kafka.apache.org/documentation/

[5] Trino Iceberg connector. https://trino.io/docs/current/connector/iceberg.html

[6] dbt documentation and the dbt-trino adapter. https://docs.getdbt.com/

[7] Apache Airflow 3 documentation. https://airflow.apache.org/docs/

[8] MinIO erasure coding documentation. https://min.io/docs/

[9] Apache Parquet format specification. https://parquet.apache.org/docs/

[10] M. Schäfer, M. Strohmeier, V. Lenders, I. Martinovic and M. Wilhelm, "Bringing up OpenSky: A large-scale ADS-B sensor network for research," in Proc. IPSN, 2014.

[11] OurAirports open data; OpenFlights airline database.

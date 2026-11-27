# SkyPulse: real-time air traffic CDC lakehouse

SkyPulse captures live air traffic over **Europe and North Africa (Morocco featured)** from the
[OpenSky Network](https://opensky-network.org) API into a transactional PostgreSQL database.
It streams every database change with **Debezium CDC → Kafka → Iceberg Kafka sink** into an
**Apache Iceberg lakehouse on MinIO (Parquet)**. From there, **dbt on Trino** refines the data
through a **Bronze → Silver → Gold** medallion architecture, and **Apache Airflow** orchestrates
and monitors the whole pipeline.

CSC5355 project: building a data platform.

---

## 1. Architecture

```
 OpenSky API ──► poller (Python) ──► PostgreSQL primary ──(physical streaming)──► 2 hot standbys
                  live / replay /         │ wal_level=logical
                  simulate                │ pgoutput publication + logical slot
                                          ▼
                              Kafka Connect cluster (2 workers)
                              ├─ Debezium PostgreSQL source  ──► Kafka (3 brokers, KRaft)
                              │   (Avro, schemas in Apicurio)     records in Avro (or JSON)
                              │                                   topics: 6 partitions, RF=3,
                              │                                   min.insync.replicas=2
                              └─ Iceberg sink (3 tasks) ◄──────────┘
                                          │ commit every 60 s = 1 Iceberg snapshot (exactly-once)
                                          ▼
     Iceberg REST catalog (metadata in PostgreSQL) ── Parquet files on MinIO (3 nodes x 2 drives,
                                          │            erasure coded, versioned, behind nginx LB)
                                          ▼
                       Trino (1 coordinator + 2 workers) ◄── dbt: bronze → silver → gold
                                          ▲
                       Airflow 3 (Celery executor, 2 workers): dbt runs, analytics reports,
                       health checks + self-healing, Iceberg maintenance
                       Streamlit dashboard (map, KPIs) on Silver/Gold
```

| Layer | Namespace | Content |
|---|---|---|
| Bronze | `iceberg.bronze` | Raw CDC events appended by the sink: every insert, update and delete, with `__op`, `__lsn`, `__source_ts_ms`, `__deleted` |
| Silver | `iceberg.silver` | `positions` (deduplicated trajectory history), `flights` (current state, enriched), `airports`, `airlines` |
| Gold | `iceberg.gold` | `traffic_hourly`, `airport_daily`, `route_daily`, `airline_daily`, `morocco_daily`, `emergency_events`, `kpi_periods` |

---

## 2. Prerequisites

| Requirement | Notes |
|---|---|
| **Docker Engine 24+ with Docker Compose v2** | Docker Desktop on Windows/macOS. Check with `docker compose version`. |
| **RAM: at least 16 GB allocated to Docker (20 GB recommended)** | The full stack runs about 32 containers. Docker Desktop: *Settings → Resources → Memory*. Windows (WSL2): set `memory=20GB` in `%UserProfile%\.wslconfig`, then run `wsl --shutdown`. |
| **Disk: about 15 GB free** | Images are about 6 GB, plus data volumes. |
| **CPU: 4 cores or more** | 8 recommended. |
| **Internet access** | Docker Hub and Maven Central (image builds), `raw.githubusercontent.com` (reference data), and `opensky-network.org` (live mode only). |
| **Free ports** | 5432–5434 (Postgres), 19092/29092/39092 (Kafka), 8083 (Connect), 8085 (Kafka UI), 8086 (schema registry), 9000/9001 (MinIO), 8181 (Iceberg REST), 8080 (Trino), 8088 (Airflow), 8501 (dashboard) |
| **Optional: OpenSky account** | Needed for live data with a higher rate limit (4000 API credits/day instead of 400). Create an *API client* on your account page to get a client ID and secret. |
| **Windows users** | Clone with `git config --global core.autocrlf false`. Shell scripts must keep LF line endings (`.gitattributes` enforces this). |

---

## 3. Quick start

```bash
git clone <your-repo-url> skypulse
```

```bash
cd skypulse
```

```bash
cp .env.example .env
```

Optionally edit `.env`: set `POLLER_MODE` and your OpenSky credentials (see section 4).

Build the custom images. This takes about 5–10 minutes the first time:

```bash
docker compose build
```

Start everything:

```bash
docker compose up -d
```

The first start takes about 3–5 minutes. Containers start in dependency order (see `depends_on`):
1. **Postgres:** the primary, then the 2 replicas, which clone the primary with `pg_basebackup`.
2. **Kafka:** 3 brokers, then `kafka-init` creates the control topic.
3. **MinIO:** 3 nodes, then `minio-init` creates the `warehouse` bucket with versioning.
4. **Iceberg REST catalog** and **Kafka Connect** (2 workers).
5. **`platform-init`:** creates the `bronze`, `silver` and `gold` namespaces and registers both connectors.
6. **Poller:** starts writing aircraft positions.
7. **Trino** and **Airflow**, which run dbt every 15 minutes.

Follow progress:

```bash
docker compose ps
```

```bash
docker compose logs -f poller
```

Check the whole pipeline end to end (wait about 2 minutes after startup):

```bash
./scripts/smoke-test.sh
```

### Web interfaces

| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8088 | `admin` / `admin` (from `.env`) |
| Trino UI | http://localhost:8080 | any user name |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Kafka UI | http://localhost:8085 | none |
| Kafka Connect REST | http://localhost:8083/connectors?expand=status | none |
| Schema registry (Apicurio) | http://localhost:8086 (API: `/apis/registry/v3/search/artifacts`) | none |
| **SkyPulse dashboard** | http://localhost:8501 | none |
| Iceberg REST catalog | http://localhost:8181/v1/namespaces | none |

---

## 4. Poller modes (data source)

Set `POLLER_MODE` in `.env`, then recreate the poller:

```bash
docker compose up -d --force-recreate poller
```

| Mode | What it does | When to use |
|---|---|---|
| `live` | Polls `GET /api/states/all` for the bounding box every `POLL_INTERVAL_SECONDS` (90 s fits the 4000 credits/day budget). Every raw response is archived to `data/raw/YYYY-MM-DD/<epoch>.json.gz`. | Real data. Requires `OPENSKY_CLIENT_ID` and `OPENSKY_CLIENT_SECRET`; anonymous access works but is limited to 400 credits/day. |
| `replay` | Replays the archived responses in time order, `REPLAY_SPEED` times faster. | Demos without depending on the live API. |
| `simulate` | Synthetic traffic in the exact OpenSky format, weighted towards Moroccan airports. | Offline testing only. This data is **synthetic**. |

The default bounding box (`BBOX_*`) covers latitude 20–60 and longitude −20–40: Europe plus North Africa, including Morocco.

Each snapshot is applied in **one transaction**:
- New aircraft → `INSERT live_positions`.
- Changed aircraft → `UPDATE`.
- Silent for 15 minutes → `DELETE`.
- Takeoff → `INSERT flights (AIRBORNE)`.
- Landing or signal loss → `UPDATE flights (LANDED/LOST)`.

These writes are what Debezium captures.

---

## 5. Using the platform

### Query with Trino

```bash
docker compose exec trino trino
```

```sql
SHOW TABLES FROM iceberg.gold;
SELECT * FROM iceberg.gold.kpi_periods ORDER BY sort_order;
SELECT * FROM iceberg.gold.morocco_daily ORDER BY day DESC;
-- Iceberg time travel and snapshots
SELECT snapshot_id, committed_at, operation FROM iceberg.bronze."live_positions$snapshots" ORDER BY committed_at DESC LIMIT 5;
SELECT count(*) FROM iceberg.bronze.live_positions FOR TIMESTAMP AS OF current_timestamp - INTERVAL '10' MINUTE;
```

More demo queries are in [`queries/`](queries/). To run a whole file:

```bash
docker compose exec -T trino trino < queries/01_analytics_periods.sql
```

### Run dbt manually (Airflow already does this every 15 minutes)

```bash
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && $DBT_BIN build --profiles-dir . --target-path /tmp/dbt-target'
```

```bash
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && $DBT_BIN compile --profiles-dir . --target-path /tmp/dbt-target --select period_report --vars "{start_ts: \"2026-12-01 00:00:00\", end_ts: \"2026-12-02 00:00:00\"}"'
```

### Airflow DAGs

| DAG | Schedule | Purpose |
|---|---|---|
| `skypulse_medallion` | every 15 min | Bronze freshness check, then `dbt build` for Silver (models, data tests, unit test), then Gold. Publishes the `gold` asset. |
| `skypulse_analytics_report` | when the `gold` asset updates | Runs the period analytics (1h / 6h / 24h / 7d / 30d) and writes `reports/latest.md` |
| `skypulse_platform_health` | every 5 min | Restarts failed Kafka Connect tasks automatically; checks Postgres standbys and replication slots; checks Bronze freshness |
| `skypulse_iceberg_maintenance` | daily 03:17 | Per-table `optimize` (small-file compaction), `expire_snapshots` (7 days) and `remove_orphan_files` |

---

## 6. Tests

| Level | Command |
|---|---|
| Poller unit tests (parsing, flight lifecycle, simulator) | `cd poller && pip install -r requirements-dev.txt && python -m pytest -q` |
| dbt data tests and unit test | Included in every `dbt build` (see the commands above) |
| Airflow DAG integrity | `docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests -q` |
| End-to-end integration | `./scripts/smoke-test.sh` |
| Encoding cost (Avro vs JSON) | `./scripts/measure-encoding.sh` (run once per `CDC_ENCODING`, on a fresh stack) |

### Guided demo for the video

```bash
./scripts/demo.sh
```

It runs the scenes of `docs/video-script.md` one by one (prints date, time and hostname before
each scene, pauses between steps). Start at a given scene with `./scripts/demo.sh 4`.

---

## 7. Resilience experiments

Stop one Kafka broker (topics have RF=3 and min ISR 2, so writes continue):

```bash
docker compose stop kafka2
```

```bash
./scripts/smoke-test.sh
```

```bash
docker compose start kafka2
```

Stop one MinIO node (erasure coding EC:3 over 6 drives, so reads and writes continue):

```bash
docker compose stop minio3
```

Stop one Connect worker (its tasks are rebalanced to the other worker):

```bash
docker compose stop connect2
```

```bash
curl -s localhost:8083/connectors?expand=status
```

Stop one Trino worker (queries still run on the remaining worker):

```bash
docker compose stop trino-worker2
```

---

## 8. Configuration reference (key parameters)

| Component | Parameter | Value | Why |
|---|---|---|---|
| Postgres | `wal_level` | `logical` | Debezium logical decoding (`pgoutput`) |
| Postgres | replicas | 2 hot standbys, each with its own physical slot | Read scaling and failover candidates; slots prevent WAL loss |
| Postgres | `REPLICA IDENTITY FULL` | `live_positions`, `flights` | Delete events carry the full old row |
| Kafka | brokers / controllers | 3 combined KRaft nodes | No ZooKeeper; quorum tolerates 1 failure |
| Kafka | `default.replication.factor` / `min.insync.replicas` | 3 / 2 | With `acks=all`, a write survives the loss of any one broker |
| Kafka | CDC topic partitions | 6 (reference topics: 3, compacted) | Parallelism for the sink; key = primary key keeps per-aircraft order |
| Debezium + sink | converters (`CDC_ENCODING`) | `avro` (Apicurio AvroConverter) or `json` | Avro: compact binary, schema stored once in the registry; JSON: schema embedded in every message |
| Debezium | `time.precision.mode` | `connect` | Timestamps become Iceberg `timestamp` types (time partitioning) |
| Debezium | `ExtractNewRecordState` | `add.fields=op,table,lsn,source.ts_ms`, deletes rewritten | Flat rows for Bronze; the CDC metadata enables deduplication in Silver |
| Iceberg sink | `iceberg.control.commit.interval-ms` | 60000 | Time-based rotation: one atomic snapshot per minute (the latency versus file-size trade-off) |
| Iceberg sink | `write.target-file-size-bytes` | 128 MB | Upper bound on file size; small files are compacted daily |
| Iceberg tables | partitioning | Bronze positions `hour(last_contact)`; flights `day(first_seen)`; Silver positions `day + bucket(icao24, 8)` | Partition pruning on time filters |
| Parquet | compression | zstd | Columnar storage plus compression (see report) |
| MinIO | topology | 3 nodes × 2 drives, EC:3, bucket versioning | Survives the loss of one node |
| Trino | cluster | 1 coordinator and 2 workers | Distributed query execution |
| Airflow | executor | Celery with 2 workers (Redis broker) | Horizontal scaling of tasks |

---

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| Containers exit with code 137 | Not enough memory: raise Docker's memory limit (section 2). |
| `platform-init` keeps "waiting for kafka connect" | Connect needs about 60 s to start. Check `docker compose logs connect1`. |
| Bronze tables are empty | The first sink commit happens about 60 s after data arrives. Check `docker compose logs connect1 \| grep "Commit complete"`. |
| Poller logs `rate limit reached` | OpenSky credits are exhausted. Use credentials, raise `POLL_INTERVAL_SECONDS`, or switch to `replay`. |
| `bash\r: No such file` on Windows | Scripts have CRLF line endings. Re-clone with `core.autocrlf=false`. |
| Reset everything (**deletes all data**) | `docker compose down -v` |

---

## 10. Repository layout

```
docker-compose.yml        all services (one network: skypulse)
.env.example              configuration template
postgres/                 schema, roles, replica bootstrap script
poller/                   OpenSky poller (Python) + unit tests
kafka-connect/            Connect image: Debezium + Iceberg sink (built from Maven Central)
connectors/               connector configurations (JSON)
iceberg-rest/             Iceberg REST catalog image (JDBC/PostgreSQL backed)
minio/                    nginx load balancer config for the 3 MinIO nodes
trino/                    coordinator / worker configs, Iceberg + PostgreSQL catalogs
dbt/                      dbt project: silver + gold models, tests, analyses
dashboard/                Streamlit dashboard over Silver/Gold
airflow/                  Airflow image, DAGs, DAG tests
scripts/                  init scripts + end-to-end smoke test
queries/                  demo / analytics SQL
reports/                  analytics reports written by Airflow
data/                     (git-ignored) reference data cache + archived OpenSky responses
```

## 11. Credits and data sources

- Live traffic: The OpenSky Network, https://opensky-network.org (non-commercial research use)
- Airports: OurAirports (public domain), https://ourairports.com/data/
- Airlines: OpenFlights, https://openflights.org/data (ODbL)

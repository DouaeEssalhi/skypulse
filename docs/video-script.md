# Demo video script (target: 12–14 minutes)

**Requirements from the assignment:**
- Full screen.
- Show the **date, time, machine name and shell prompt**.
- Show installation and successful execution.

**Setup:**
- Use a terminal whose prompt shows `user@hostname`.
- Run `date; hostname` at the start of every scene.
- Use a large font (16pt or more).
- Record at 1080p.
- Use a decent microphone.
- Rehearse once.

**Before recording:**
- Have the stack already built (`docker compose build`) so you don't wait 10 minutes on camera.
- Use `live` mode (or `replay` of a recorded day).
- Let it run for at least 1 hour so Gold tables have content.
- Then run `docker compose down -v` for the install scene, *or* record the install scene
  separately and cut.

| # | Time | Who | Scene | What to show / say |
|---|---|---|---|---|
| 1 | 0:00–1:00 | Both | Intro | Team, business case (airspace analytics, Morocco + Europe), architecture diagram (README) |
| 2 | 1:00–3:00 | A | Installation | `date; hostname`, `cat .env` (hide the secret), then **`./skypulse.sh up`**: one command that checks prerequisites, starts all components, waits for data in Iceberg, runs dbt and the 21 end-to-end checks. |
| 3 | 3:00–4:30 | A | OLTP + replication | `docker compose logs poller` (live snapshots). `psql` on the primary: `SELECT count(*) FROM live_positions`, `pg_stat_replication` (2 standbys), `pg_replication_slots` (Debezium slot). The same count on a replica. |
| 4 | 4:30–6:00 | A | CDC + Kafka | Kafka UI: topics (6 partitions, RF 3), a message with `__op`, `__lsn`. Connect REST: both connectors RUNNING, tasks spread over 2 workers. |
| 5 | 6:00–7:00 | A | Sink + exactly-once | `docker compose logs connect1 \| grep "Commit complete"`; Trino: `$snapshots` with one snapshot per minute. Explain the commit interval vs. file size. |
| 6 | 7:00–8:00 | A | Fault tolerance + observability | Grafana (http://localhost:3000) side by side with the terminal; run `./scripts/fault-tolerance-test.sh kafka connect`: the broker count drops to 2, under-replicated partitions appear, Debezium fails over, then everything returns to green. Show the generated `reports/fault-tolerance-*.md` table. |
| 7 | 8:00–9:00 | B | Storage | MinIO console: `warehouse/bronze/live_positions/data/last_contact_hour=.../*.parquet`, `metadata/`. `mc admin info` (6 drives, EC:3). |
| 8 | 9:00–10:30 | B | Medallion + dbt | Airflow UI: `skypulse_medallion` graph and run history; task log with dbt output (models + 22 tests + unit test passing). Trino: Bronze vs. Silver lineage for one flight (`queries/03_cdc_lineage.sql`). |
| 9 | 10:30–12:30 | B | Trino + analytics over periods | Trino web UI (http://localhost:8080): 3 active nodes, the finished-query list (dbt's queries). `system.runtime.nodes` in the terminal. Then `queries/01_analytics_periods.sql`: KPIs 1h/24h/7d/30d, Morocco daily summary, busiest Moroccan airports, routes. Time travel (`queries/02_iceberg_features.sql`). `reports/latest.md` written by the data-aware report DAG. |
| 10 | 12:30–13:30 | Both | Wrap-up | Tests (`pytest`, dbt, DAG tests, smoke test), limitations, what you'd do next |

**Tips:**
- Keep each command short. Prepare a `demo.sh` or a text file to copy from.
- If something is slow, cut it in editing. Don't fill silence on camera.
- Upload to YouTube as *Unlisted* and put the link in the report.

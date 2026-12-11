#!/usr/bin/env bash
# Guided demo for the video: runs each scene's commands and pauses in between.
# Usage: ./scripts/demo.sh            (all scenes)
#        ./scripts/demo.sh 4          (start at scene 4)
# The stack must already be running (docker compose up -d) for at least ~1 hour.
set -uo pipefail
# Git Bash on Windows: stop MSYS from rewriting container paths (/opt/...) passed to docker.exe
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
CONNECT_PORT=$(grep -E '^CONNECT_HOST_PORT=' .env 2>/dev/null | cut -d= -f2); CONNECT_PORT=${CONNECT_PORT:-8083}  # host port of Kafka Connect REST
START=${1:-1}
BOLD=$'\e[1m'; CYAN=$'\e[36m'; RESET=$'\e[0m'

scene() {  # scene <number> <title>
  SCENE=$1
  [ "$SCENE" -lt "$START" ] && return 1
  echo; echo "${BOLD}${CYAN}==================== Scene $1: $2 ====================${RESET}"
  echo "${BOLD}$(date '+%Y-%m-%d %H:%M:%S %Z')  host: $(hostname)  user: $(whoami)${RESET}"
  return 0
}
run() { echo; echo "${BOLD}\$ $*${RESET}"; eval "$@"; }
pause() { echo; read -r -p "${CYAN}-- press Enter for the next step --${RESET}" _; }
psql_p() { docker compose exec -T pg-primary psql -U skypulse -d skypulse -c "$1"; }
psql_r() { docker compose exec -T pg-replica1 psql -U skypulse -d skypulse -c "$1"; }
sql()    { docker compose exec -T trino trino --output-format ALIGNED --execute "$1" 2>/dev/null; }
# pretty-print JSON if a Python is available (Git Bash on Windows often has none), else print raw
PY=""; for c in python3 python; do if command -v "$c" >/dev/null 2>&1 && "$c" -c "" >/dev/null 2>&1; then PY=$c; break; fi; done
pretty() { if [ -n "$PY" ]; then "$PY" -m json.tool; else cat; echo; fi; }

if scene 1 "Platform overview"; then
  run "docker version --format 'Docker {{.Server.Version}}'"
  run "docker compose ps --format 'table {{.Service}}\t{{.Status}}'"
  pause
fi

if scene 2 "Live ingestion: OpenSky -> PostgreSQL"; then
  run "grep -E '^(POLLER_MODE|BBOX_|POLL_INTERVAL|CDC_ENCODING)' .env"
  run "docker compose logs --tail 5 poller"
  run "psql_p \"SELECT count(*) AS aircraft_tracked, count(*) FILTER (WHERE latitude BETWEEN 27.6 AND 35.95 AND longitude BETWEEN -13.2 AND -1) AS over_morocco FROM live_positions\""
  run "psql_p \"SELECT status, count(*) FROM flights GROUP BY status\""
  pause
fi

if scene 3 "PostgreSQL replication + CDC slot"; then
  run "psql_p \"SELECT application_name, state, sync_state, replay_lag FROM pg_stat_replication\""
  run "psql_p \"SELECT slot_name, slot_type, active FROM pg_replication_slots\""
  run "psql_r \"SELECT pg_is_in_recovery() AS is_standby, (SELECT count(*) FROM live_positions) AS rows_on_replica\""
  pause
fi

if scene 4 "Kafka topics, schemas and connectors"; then
  run "docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic skypulse.public.flights | head -4"
  run "curl -s localhost:8086/apis/registry/v3/search/artifacts | pretty | grep -oE '\"artifactId\": ?\"[^\"]+\"'"
  run "curl -s 'localhost:${CONNECT_PORT}/connectors?expand=status' | pretty | grep -oE '\"(name|state|worker_id)\": ?\"[^\"]+\"'"
  echo; echo "Also show: Kafka UI http://localhost:8085 (messages, partitions)"
  pause
fi

if scene 5 "Iceberg sink: one atomic snapshot per commit (exactly-once)"; then
  run "docker compose logs connect1 connect2 2>&1 | grep 'complete, committed to' | tail -3 | cut -c1-200"
  run "sql \"SELECT committed_at, operation, summary['added-records'] AS added_records, summary['added-data-files'] AS files FROM iceberg.bronze.\\\"live_positions\\\$snapshots\\\" ORDER BY committed_at DESC LIMIT 5\""
  pause
fi

if scene 6 "Fault tolerance (automated test) + observability"; then
  echo "Open Grafana http://localhost:3000 next to the terminal: brokers drop to 2,"
  echo "under-replicated partitions rise, then everything returns to green."
  run "./scripts/fault-tolerance-test.sh kafka connect"
  run "ls -t reports/fault-tolerance-*.md | head -1 | xargs cat"
  pause
fi

if scene 7 "Storage: Parquet files on the MinIO cluster"; then
  run "docker compose run --rm --no-deps -T --entrypoint sh minio-init -c 'mc alias set l http://minio:9000 \$MINIO_ROOT_USER \$MINIO_ROOT_PASSWORD >/dev/null; mc admin info l | tail -6; mc ls --recursive l/warehouse/bronze/flights/ | tail -5'"
  run "sql \"SELECT partition, record_count, file_count FROM iceberg.bronze.\\\"live_positions\\\$partitions\\\" ORDER BY partition DESC LIMIT 5\""
  echo; echo "Also show: MinIO console http://localhost:9001"
  pause
fi

if scene 8 "Medallion: dbt on Trino, orchestrated by Airflow"; then
  run "docker compose exec -T airflow-scheduler airflow dags list-runs skypulse_medallion -o plain 2>/dev/null | head -6"
  run "docker compose exec -T trino trino --output-format ALIGNED < queries/03_cdc_lineage.sql 2>/dev/null | head -30"
  echo; echo "Also show: Airflow http://localhost:8088 (graph of skypulse_medallion, dbt test output in the logs)"
  pause
fi

if scene 9 "Analytics over different periods (Trino)"; then
  echo "Trino is the processing engine: dbt builds Silver/Gold on it and all analytics run on it."
  run "sql \"SELECT node_id, coordinator, node_version, state FROM system.runtime.nodes\""
  echo; echo "Also show: Trino web UI http://localhost:8080 (any user name): 3 nodes, finished queries incl. dbt's"
  run "sql \"SELECT period, flights, aircraft, airlines, landed, avg_duration_min, morocco_flights FROM iceberg.gold.kpi_periods ORDER BY sort_order\""
  run "sql \"SELECT * FROM iceberg.gold.morocco_daily ORDER BY day DESC LIMIT 7\""
  run "sql \"SELECT '15 min ago' AS version, count(*) AS bronze_rows FROM iceberg.bronze.live_positions FOR TIMESTAMP AS OF current_timestamp - INTERVAL '15' MINUTE UNION ALL SELECT 'now', count(*) FROM iceberg.bronze.live_positions\""
  run "head -30 reports/latest.md"
  echo; echo "Also show: dashboard http://localhost:8501"
  pause
fi

if scene 10 "Tests"; then
  run "docker compose exec -T airflow-scheduler python -m pytest /opt/airflow/tests -q -p no:cacheprovider 2>&1 | tail -2"
  run "./scripts/smoke-test.sh | tail -3"
fi
echo; echo "${BOLD}Demo finished.${RESET}"

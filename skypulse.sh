#!/usr/bin/env bash
# SkyPulse - one script to run the whole platform.
#
#   ./skypulse.sh up [--no-build]   check prerequisites, build, start all components, wait until data
#                                   reaches the lakehouse, run the end-to-end checks, print the URLs
#   ./skypulse.sh status            containers, connectors, end-to-end checks
#   ./skypulse.sh test              all automated tests (DAG tests, dbt tests, smoke test)
#   ./skypulse.sh fault-test        automated fault-tolerance tests (writes reports/fault-tolerance-*.md)
#   ./skypulse.sh demo [scene]      guided demo for the video
#   ./skypulse.sh urls              web interfaces
#   ./skypulse.sh logs <service>    follow one component's logs
#   ./skypulse.sh down [--wipe]     stop everything (--wipe also deletes all data volumes)
set -uo pipefail
# Git Bash on Windows: stop MSYS from rewriting container paths (/opt/...) passed to docker.exe
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")"
CONNECT_PORT=$(grep -E '^CONNECT_HOST_PORT=' .env 2>/dev/null | cut -d= -f2); CONNECT_PORT=${CONNECT_PORT:-8083}  # host port of Kafka Connect REST
BOLD=$'\e[1m'; GREEN=$'\e[32m'; RED=$'\e[31m'; RESET=$'\e[0m'
say()  { echo "${BOLD}[skypulse $(date +%H:%M:%S)]${RESET} $*"; }
fail() { echo "${RED}${BOLD}ERROR:${RESET} $*" >&2; exit 1; }

wait_for() {  # wait_for <seconds> <description> <command...>
  local timeout=$1 what=$2; shift 2
  local start=$(date +%s)
  until "$@" >/dev/null 2>&1; do
    (( $(date +%s) - start > timeout )) && fail "timed out after ${timeout}s waiting for: $what"
    sleep 5
  done
  say "${GREEN}ok${RESET} $what ($(( $(date +%s) - start ))s)"
}

prereqs() {
  command -v docker >/dev/null || fail "docker is not installed"
  docker compose version >/dev/null 2>&1 || fail "Docker Compose v2 is required (docker compose ...)"
  docker info >/dev/null 2>&1 || fail "the Docker daemon is not running"
  local mem_gb=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 / 1024 ))
  say "Docker $(docker version --format '{{.Server.Version}}'), ${mem_gb} GB memory available to containers"
  (( mem_gb < 14 )) && say "${RED}warning:${RESET} less than 16 GB for Docker; containers may be killed (exit 137)"
  if [ ! -f .env ]; then cp .env.example .env; say "created .env from .env.example (edit it for live mode)"; fi
  say "poller mode: $(grep -E '^POLLER_MODE=' .env | cut -d= -f2), CDC encoding: $(grep -E '^CDC_ENCODING=' .env | cut -d= -f2)"
}

bronze_has_data() {
  docker compose exec -T trino trino --output-format TSV \
    --execute "SELECT count(*) FROM iceberg.bronze.live_positions" 2>/dev/null | grep -qE '^[1-9]'
}

urls() {
  cat <<EOF
${BOLD}SkyPulse web interfaces${RESET}
  Dashboard (analytics)     http://localhost:8501
  Grafana (observability)   http://localhost:3000     admin / admin (anonymous view enabled)
  Prometheus (+ alerts)     http://localhost:9090/alerts
  Airflow                   http://localhost:8088     $(grep -E '^AIRFLOW_ADMIN_USER=' .env | cut -d= -f2) / $(grep -E '^AIRFLOW_ADMIN_PASSWORD=' .env | cut -d= -f2)
  Trino                     http://localhost:8080
  Kafka UI                  http://localhost:8085
  Kafka Connect REST        http://localhost:${CONNECT_PORT}/connectors?expand=status
  Schema registry           http://localhost:8086
  MinIO console             http://localhost:9001
  Iceberg REST catalog      http://localhost:8181/v1/namespaces
EOF
}

case "${1:-help}" in
  up)
    prereqs
    if [ "${2:-}" != "--no-build" ]; then
      say "building custom images (first time: 5-10 min)"
      docker compose build || fail "image build failed"
    fi
    say "starting all components"
    docker compose up -d $([ "${2:-}" = "--no-build" ] && echo --no-build) || fail "docker compose up failed"
    wait_for 600 "connectors registered (platform-init)" \
      bash -c '[ "$(docker inspect -f "{{.State.Status}} {{.State.ExitCode}}" $(docker compose ps -aq platform-init))" = "exited 0" ]'
    wait_for 300 "poller writing to PostgreSQL" \
      bash -c 'docker compose logs poller 2>&1 | grep -q "snapshot t="'
    wait_for 420 "first CDC events committed to Iceberg Bronze" bronze_has_data
    wait_for 300 "Airflow scheduler ready" \
      bash -c 'docker compose exec -T airflow-scheduler airflow dags list 2>/dev/null | grep -q skypulse_medallion'
    say "triggering the medallion pipeline now (Bronze -> Silver -> Gold) instead of waiting for its schedule"
    docker compose exec -T airflow-scheduler airflow dags trigger skypulse_medallion >/dev/null 2>&1
    wait_for 900 "dbt Silver + Gold built and tested (skypulse_medallion run succeeded)" \
      bash -c 'docker compose exec -T airflow-scheduler airflow dags list-runs skypulse_medallion -o plain 2>/dev/null | grep -q success'
    say "running end-to-end checks"
    ./scripts/smoke-test.sh | tail -4
    echo; urls
    say "from now on Airflow refreshes Silver/Gold every 15 min; Grafana shows the platform metrics"
    ;;
  status)
    docker compose ps --format 'table {{.Service}}\t{{.Status}}'
    echo; curl -s "localhost:${CONNECT_PORT}/connectors?expand=status" | grep -oE '"name":"skypulse[^"]*"|"state":"[A-Z]+"' | paste - - - - | head
    echo; ./scripts/smoke-test.sh | tail -3
    ;;
  test)
    say "1/3 Airflow DAG integrity tests"
    docker compose exec -T airflow-scheduler python -m pytest /opt/airflow/tests -q -p no:cacheprovider | tail -2
    say "2/3 dbt build (models + data tests + unit test)"
    docker compose exec -T airflow-scheduler bash -c \
      'cd /opt/airflow/dbt && $DBT_BIN build --profiles-dir . --target-path /tmp/dbt-test-target --log-path /tmp/dbt-test-logs' \
      | grep -E "Done\.|ERROR|FAIL" | tail -5
    say "3/3 end-to-end smoke test"
    ./scripts/smoke-test.sh | tail -3
    say "poller unit tests: cd poller && pip install -r requirements-dev.txt && python -m pytest -q"
    ;;
  fault-test) shift; ./scripts/fault-tolerance-test.sh "$@" ;;
  demo)       shift; ./scripts/demo.sh "$@" ;;
  urls)       urls ;;
  logs)       docker compose logs -f --tail 100 "${2:?usage: ./skypulse.sh logs <service>}" ;;
  down)
    if [ "${2:-}" = "--wipe" ]; then say "stopping and DELETING all data volumes"; docker compose down -v
    else say "stopping (data volumes kept)"; docker compose down; fi
    ;;
  *) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//' ;;
esac

#!/usr/bin/env bash
# Automated fault-tolerance tests. Each scenario injects one failure into the RUNNING platform,
# checks that the pipeline keeps working, measures detection / failover / recovery times,
# restores the component and waits until the platform is healthy again.
#
# Usage: ./scripts/fault-tolerance-test.sh              all scenarios (~25 min)
#        ./scripts/fault-tolerance-test.sh kafka minio  only some: kafka connect minio replica
#                                                       trino airflow crash
# Result: reports/fault-tolerance-<timestamp>.md (+ printed summary)
set -uo pipefail
# Git Bash on Windows: stop MSYS from rewriting container paths (/opt/...) passed to docker.exe
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
CONNECT_PORT=$(grep -E '^CONNECT_HOST_PORT=' .env 2>/dev/null | cut -d= -f2); CONNECT_PORT=${CONNECT_PORT:-8083}  # host port of Kafka Connect REST
SCENARIOS=${*:-"kafka connect minio replica trino airflow crash"}
TS=$(date +%Y%m%d_%H%M%S)
REPORT=reports/fault-tolerance-$TS.md
ROWS=(); PASSED=0; FAILED=0
BOLD=$'\e[1m'; GREEN=$'\e[32m'; RED=$'\e[31m'; RESET=$'\e[0m'

log()  { echo "${BOLD}[$(date +%H:%M:%S)]${RESET} $*"; }
now()  { date +%s; }
sql()  { docker compose exec -T trino trino --output-format TSV --execute "$1" 2>/dev/null | tail -1; }
psql_p(){ docker compose exec -T pg-primary psql -U "${POSTGRES_USER:-skypulse}" -d "${POSTGRES_DB:-skypulse}" -Atc "$1" 2>/dev/null; }
kt()   { docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092,kafka3:9092 "$@" 2>/dev/null; }

# poll <timeout_s> <command...> -> prints elapsed seconds, returns 1 on timeout
poll() {
  local t=$1; shift; local s; s=$(now)
  until "$@" >/dev/null 2>&1; do (( $(now) - s > t )) && { echo "timeout"; return 1; }; sleep 3; done
  echo $(( $(now) - s ))
}
record() {  # record <scenario> <fault> <expected> <observed> <ok:0|1>
  local mark; if [ "$5" = 0 ]; then mark="PASS"; PASSED=$((PASSED+1)); else mark="FAIL"; FAILED=$((FAILED+1)); fi
  ROWS+=("| $1 | $2 | $3 | $4 | **$mark** |")
  [ "$mark" = PASS ] && log "${GREEN}PASS${RESET} $1: $4" || log "${RED}FAIL${RESET} $1: $4"
}

# --- reusable checks --------------------------------------------------------------------
latest_commit() { sql "SELECT CAST(to_unixtime(max(committed_at)) AS bigint) FROM iceberg.bronze.\"live_positions\$snapshots\""; }
new_commit_after() { local c; c=$(latest_commit); [ -n "$c" ] && [ "$c" -gt "$1" ]; }
under_replicated() { kt --describe --under-replicated-partitions | grep -c "Partition:"; }
isr_full()        { [ "$(under_replicated)" = 0 ]; }
isr_degraded()    { [ "$(under_replicated)" -gt 0 ]; }
debezium_worker() { curl -s localhost:${CONNECT_PORT}/connectors/skypulse-postgres-cdc/status 2>/dev/null \
                    | grep -oE '"tasks":\[\{"id":0,"state":"RUNNING","worker_id":"connect[12]' | grep -oE 'connect[12]$'; }
debezium_on()     { [ "$(docker compose exec -T "$1" wget -qO- localhost:8083/connectors/skypulse-postgres-cdc/status 2>/dev/null \
                    | grep -oE '"tasks":\[\{"id":0,"state":"RUNNING","worker_id":"[a-z0-9]+' | grep -oE 'connect[12]$')" = "$1" ]; }
standbys()        { psql_p "SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND application_name <> 'Debezium Streaming'"; }
two_standbys()    { [ "$(standbys)" = 2 ]; }
minio_nodes_online() { curl -s localhost:9000/minio/v2/metrics/cluster | awk '/^minio_cluster_nodes_online_total/{print $2}' | head -1; }
healthy()         { ./scripts/smoke-test.sh >/dev/null 2>&1; }
restore_and_wait() { docker compose start "$@" >/dev/null 2>&1; poll 300 healthy >/dev/null || log "warning: platform not fully healthy after restore"; }

# --- scenarios --------------------------------------------------------------------------
t_kafka() {
  log "Scenario: Kafka broker failure (stop kafka2)"
  local t0; t0=$(now); docker compose stop kafka2 >/dev/null 2>&1
  local detect commit
  detect=$(poll 120 isr_degraded); commit=$(poll 200 new_commit_after "$t0")
  local ok=1; [ "$commit" != timeout ] && ok=0
  record "Kafka broker down" "stop kafka2 (1 of 3)" "writes continue (RF=3, min ISR 2); ISR shrink detected" \
         "ISR shrink seen after ${detect}s; new Iceberg commit ${commit}s after the failure" $ok
  t0=$(now); docker compose start kafka2 >/dev/null 2>&1
  local rec; rec=$(poll 300 isr_full); local ok2=1; [ "$rec" != timeout ] && ok2=0
  record "Kafka broker recovery" "start kafka2" "replica catches up, all partitions in sync" "ISR full again after ${rec}s" $ok2
  poll 300 healthy >/dev/null
}

t_connect() {
  log "Scenario: Kafka Connect worker failure (worker running Debezium)"
  local victim survivor; victim=$(debezium_worker); [ -z "$victim" ] && victim=connect2
  survivor=$([ "$victim" = connect1 ] && echo connect2 || echo connect1)
  local t0; t0=$(now); docker compose stop "$victim" >/dev/null 2>&1
  local fo commit; fo=$(poll 240 debezium_on "$survivor"); commit=$(poll 240 new_commit_after "$t0")
  local ok=1; [ "$fo" != timeout ] && [ "$commit" != timeout ] && ok=0
  record "Connect worker down" "stop $victim (runs the Debezium task)" "task rebalanced to $survivor; data keeps flowing" \
         "Debezium RUNNING on $survivor after ${fo}s; new Iceberg commit after ${commit}s" $ok
  restore_and_wait "$victim"
}

t_minio() {
  log "Scenario: MinIO node failure (stop minio3)"
  local t0; t0=$(now); docker compose stop minio3 >/dev/null 2>&1
  local detect commit q
  detect=$(poll 120 bash -c '[ "$(curl -s localhost:9000/minio/v2/metrics/cluster | awk "/^minio_cluster_nodes_offline_total/{print \$2}" | head -1)" = 1 ]')
  commit=$(poll 200 new_commit_after "$t0")
  q=$(sql "SELECT count(*) FROM iceberg.bronze.live_positions")
  local ok=1; [ "$commit" != timeout ] && [ -n "$q" ] && ok=0
  record "MinIO node down" "stop minio3 (2 of 6 drives)" "reads and writes continue (EC:3)" \
         "offline node detected after ${detect}s; new Parquet commit after ${commit}s; Bronze query returned $q rows" $ok
  restore_and_wait minio3
  local rec; rec=$(poll 180 bash -c '[ "$(curl -s localhost:9000/minio/v2/metrics/cluster | awk "/^minio_cluster_nodes_online_total/{print \$2}" | head -1)" = 3 ]')
  record "MinIO node recovery" "start minio3" "node rejoins, 3 nodes online" "3 nodes online after ${rec}s" $([ "$rec" != timeout ] && echo 0 || echo 1)
}

t_replica() {
  log "Scenario: PostgreSQL standby failure (stop pg-replica1, which Trino reads through)"
  local t0; t0=$(now)
  docker compose stop pg-replica1 >/dev/null 2>&1
  # a write committed on the primary AFTER the standby went down
  local writes; writes=$(poll 180 bash -c "[ \$(docker compose exec -T pg-primary psql -U skypulse -d skypulse -Atc \
      'SELECT coalesce(extract(epoch FROM max(updated_at))::bigint, 0) FROM live_positions') -gt $t0 ]")
  local ok=1; [ "$writes" != timeout ] && [ "$(standbys)" = 1 ] && ok=0
  record "PostgreSQL standby down" "stop pg-replica1" "primary keeps accepting writes; CDC unaffected" \
         "new rows committed on the primary ${writes}s after the failure; 1 standby still streaming" $ok
  t0=$(now); docker compose start pg-replica1 >/dev/null 2>&1
  local rec; rec=$(poll 240 two_standbys)
  record "PostgreSQL standby recovery" "start pg-replica1" "standby reconnects and catches up from its slot" \
         "2 standbys streaming again after ${rec}s" $([ "$rec" != timeout ] && echo 0 || echo 1)
  poll 300 healthy >/dev/null
}

t_trino() {
  log "Scenario: Trino worker failure (stop trino-worker2)"
  docker compose stop trino-worker2 >/dev/null 2>&1; sleep 20
  local s r; s=$(now)
  r=$(sql "SELECT count(*) FROM iceberg.bronze.live_positions WHERE last_contact > current_timestamp - INTERVAL '1' DAY")
  local d=$(( $(now) - s ))
  local ok=1; [ -n "$r" ] && ok=0
  record "Trino worker down" "stop trino-worker2 (1 of 2)" "queries still run on the remaining worker" \
         "analytics query answered in ${d}s ($r rows)" $ok
  restore_and_wait trino-worker2
}

t_airflow() {
  log "Scenario: Airflow worker failure (stop airflow-worker2)"
  docker compose stop airflow-worker2 >/dev/null 2>&1
  local run; run=$(docker compose exec -T airflow-scheduler airflow dags trigger skypulse_platform_health -o plain 2>/dev/null \
                   | grep -oE 'manual__[^ ]+' | head -1)
  local done; done=$(poll 300 bash -c "docker compose exec -T airflow-scheduler airflow dags list-runs skypulse_platform_health -o plain 2>/dev/null | grep '$run' | grep -q success")
  record "Airflow worker down" "stop airflow-worker2 (1 of 2)" "Celery runs the tasks on airflow-worker1" \
         "health DAG run succeeded after ${done}s" $([ "$done" != timeout ] && echo 0 || echo 1)
  restore_and_wait airflow-worker2
}

t_crash() {
  log "Scenario: crash of the whole Connect cluster (kill -9 both workers) - delivery guarantees"
  local dup_before; dup_before=$(sql "SELECT count(*) - count(DISTINCT (icao24, __lsn)) FROM iceberg.bronze.live_positions")
  local t0; t0=$(now); docker compose kill connect1 connect2 >/dev/null 2>&1; sleep 20
  docker compose start connect1 connect2 >/dev/null 2>&1
  local commit; commit=$(poll 400 new_commit_after "$(( t0 + 20 ))")
  local dup_after; dup_after=$(sql "SELECT count(*) - count(DISTINCT (icao24, __lsn)) FROM iceberg.bronze.live_positions")
  record "Connect cluster crash" "kill -9 connect1 + connect2, restart after 20 s" \
         "sink resumes from offsets stored in the last Iceberg snapshot; no gap" \
         "first commit ${commit}s after the crash; duplicate events in Bronze: ${dup_before} before, ${dup_after} after (Debezium source is at-least-once)" \
         $([ "$commit" != timeout ] && echo 0 || echo 1)
  log "running dbt Silver build (deduplication + reconciliation tests)"
  docker compose exec -T airflow-scheduler airflow dags pause skypulse_medallion >/dev/null 2>&1
  local dbt; dbt=$(docker compose exec -T airflow-scheduler bash -c \
    'cd /opt/airflow/dbt && $DBT_BIN build --select path:models/silver path:tests --profiles-dir . --target-path /tmp/ft-target --log-path /tmp/ft-logs' 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -E "Done\." | sed 's/^[0-9:]* *//' | tail -1)
  docker compose exec -T airflow-scheduler airflow dags unpause skypulse_medallion >/dev/null 2>&1
  local sdup; sdup=$(sql "SELECT count(*) - count(DISTINCT (icao24, position_ts)) FROM iceberg.silver.positions")
  record "Effectively-once in Silver" "same crash" "Silver has no duplicates; Bronze and Silver reconcile" \
         "dbt: ${dbt:-no output}; duplicate positions in Silver: ${sdup}" \
         $(echo "$dbt" | grep -q "ERROR=0" && [ "$sdup" = 0 ] && echo 0 || echo 1)
  poll 300 healthy >/dev/null
}

# --- run ----------------------------------------------------------------------------------
log "checking the platform is healthy before injecting failures"
poll 300 healthy >/dev/null || { echo "platform not healthy: run ./scripts/smoke-test.sh first"; exit 1; }
for s in $SCENARIOS; do "t_$s"; done

mkdir -p reports
{
  echo "# SkyPulse fault-tolerance test - $(date '+%Y-%m-%d %H:%M %Z') on $(hostname)"
  echo
  echo "Poller mode: $(grep -E '^POLLER_MODE=' .env | cut -d= -f2), commit interval: $(grep -E '^ICEBERG_COMMIT_INTERVAL_MS=' .env | cut -d= -f2) ms, CDC encoding: $(grep -E '^CDC_ENCODING=' .env | cut -d= -f2)"
  echo
  echo "| Scenario | Fault injected | Expected behaviour | Observed | Result |"
  echo "|---|---|---|---|---|"
  printf '%s\n' "${ROWS[@]}"
  echo
  echo "**$PASSED passed, $FAILED failed.**"
} > "$REPORT"
echo; cat "$REPORT"; echo; log "report written to $REPORT"
[ "$FAILED" -eq 0 ]

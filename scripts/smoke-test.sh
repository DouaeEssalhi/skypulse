#!/usr/bin/env bash
# End-to-end integration test of a running SkyPulse stack.
# Usage: ./scripts/smoke-test.sh      (from the repository root, stack already up)
set -uo pipefail
# Git Bash on Windows: stop MSYS from rewriting container paths (/opt/...) passed to docker.exe
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
CONNECT_PORT=$(grep -E '^CONNECT_HOST_PORT=' .env 2>/dev/null | cut -d= -f2); CONNECT_PORT=${CONNECT_PORT:-8083}  # host port of Kafka Connect REST
PASS=0; FAIL=0
ok()   { echo "  [PASS] $*"; PASS=$((PASS+1)); }
ko()   { echo "  [FAIL] $*"; FAIL=$((FAIL+1)); }
check(){ local name=$1; shift; if "$@" >/dev/null 2>&1; then ok "$name"; else ko "$name"; fi; }
psql_p(){ docker compose exec -T pg-primary  psql -U skypulse -d skypulse -Atc "$1"; }
psql_r(){ docker compose exec -T pg-replica1 psql -U skypulse -d skypulse -Atc "$1"; }
trino(){ docker compose exec -T trino trino --output-format TSV --execute "$1" 2>/dev/null; }

echo "1. PostgreSQL"
check "primary accepts writes"            test "$(psql_p 'select not pg_is_in_recovery()')" = t
check "replica1 is a hot standby"         test "$(psql_r 'select pg_is_in_recovery()')" = t
check "2 standbys streaming"              test "$(psql_p "select count(*) from pg_stat_replication where state='streaming' and application_name<>'Debezium Streaming'")" = 2
check "debezium logical slot active"      test "$(psql_p "select active from pg_replication_slots where slot_name='debezium_skypulse'")" = t
check "poller is writing positions"       test "$(psql_p 'select count(*) from live_positions')" -gt 0
P=$(psql_p 'select count(*) from live_positions'); R=$(psql_r 'select count(*) from live_positions')
check "replica has the primary's data"    test "$R" -gt 0

echo "2. Kafka"
TOPICS=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic skypulse.public.live_positions 2>/dev/null)
check "CDC topic exists"                  grep -q "PartitionCount: 6" <<<"$TOPICS"
check "CDC topic replication factor 3"    grep -q "ReplicationFactor: 3" <<<"$TOPICS"
# every partition must have as many in-sync replicas as replicas
UNDER=$(awk '/Partition: /{for(i=1;i<=NF;i++){if($i=="Replicas:")r=split($(i+1),a,",");if($i=="Isr:")s=split($(i+1),b,",")} if(s<r)n++} END{print n+0}' <<<"$TOPICS")
check "all partitions fully in sync"      test "$UNDER" -eq 0
[ "$UNDER" -eq 0 ] || echo "         ($UNDER under-replicated partitions)"

echo "3. Kafka Connect"
STATUS=$(curl -s "http://localhost:${CONNECT_PORT}/connectors?expand=status")
check "debezium connector RUNNING"        grep -q '"skypulse-postgres-cdc".*"state":"RUNNING"' <<<"$STATUS"
check "iceberg sink RUNNING"              grep -q '"skypulse-iceberg-sink".*"state":"RUNNING"' <<<"$STATUS"
check "no FAILED task"                    bash -c "! grep -q FAILED <<<\"\$0\"" "$STATUS"

echo "4. MinIO / Iceberg"
check "minio cluster has write quorum"    curl -sf http://localhost:9000/minio/health/cluster
# (the MinIO image has no grep: list inside the container, filter on the host)
LISTING=$(docker compose run --rm --no-deps -T --entrypoint sh minio-init -c \
  'mc alias set l http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls l/warehouse/bronze/' 2>/dev/null)
check "warehouse bucket holds bronze"     grep -q "live_positions/" <<<"$LISTING"
B1=$(trino "select count(*) from iceberg.bronze.live_positions")
check "bronze positions not empty"        test "${B1:-0}" -gt 0
check "bronze files are Parquet"          test "$(trino "select count(*) from iceberg.bronze.\"live_positions\$files\" where file_format <> 'PARQUET'")" = 0
check "bronze partitioned by hour"        grep -q "hour(last_contact)" <<<"$(trino 'show create table iceberg.bronze.live_positions')"

echo "5. Medallion (dbt output)"
check "silver.flights exists & filled"    test "$(trino 'select count(*) from iceberg.silver.flights')" -gt 0
check "gold.kpi_periods has 6 periods"    test "$(trino 'select count(*) from iceberg.gold.kpi_periods')" = 6
check "silver.flights ids unique"         test "$(trino 'select count(*) - count(distinct flight_id) from iceberg.silver.flights')" = 0

echo "6. End-to-end latency (OLTP -> Bronze)"
NEWEST=$(trino "select date_diff('second', max(updated_at), current_timestamp) from iceberg.bronze.live_positions")
echo "  newest Bronze row is ${NEWEST}s old (expected < commit interval + poll interval)"
check "bronze fresh (< 10 min)"           test "${NEWEST:-99999}" -lt 600

echo; echo "Result: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]

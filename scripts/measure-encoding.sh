#!/usr/bin/env bash
# Measures the storage cost of one CDC event at each hop, for the report's encoding section:
#   Kafka   : bytes on disk per record (leader replicas only) for each CDC topic
#   Iceberg : Parquet bytes per row in Bronze
# Run it once with CDC_ENCODING=avro and once with CDC_ENCODING=json (fresh stack each time).
set -euo pipefail
# Git Bash on Windows: stop MSYS from rewriting container paths (/opt/...) passed to docker.exe
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
BS=kafka1:9092
echo "CDC_ENCODING=$(grep -E '^CDC_ENCODING=' .env | cut -d= -f2)"
printf "\n%-34s %12s %14s %12s\n" "Kafka topic" "records" "bytes(leader)" "bytes/rec"
for t in skypulse.public.live_positions skypulse.public.flights skypulse.public.airports skypulse.public.airlines; do
  recs=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server $BS --topic "$t" 2>/dev/null \
         | awk -F: '{s+=$3} END{print s+0}')
  # log-dirs JSON lists every replica; divide by the replication factor (3) for one copy
  bytes=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server $BS --describe --topic-list "$t" 2>/dev/null \
          | grep '^{' | grep -o '"size":[0-9]*' | awk -F: '{s+=$2} END{printf "%d", s/3}')
  per=$(awk -v b="$bytes" -v r="$recs" 'BEGIN{ if (r>0) printf "%.0f", b/r; else print "-" }')
  printf "%-34s %12s %14s %12s\n" "$t" "$recs" "$bytes" "$per"
done
echo
echo "Iceberg Bronze (Parquet, zstd):"
docker compose exec -T trino trino --output-format ALIGNED --execute "
SELECT 'live_positions' AS tbl, sum(record_count) AS rows, sum(file_size_in_bytes) AS bytes,
       round(1.0 * sum(file_size_in_bytes) / sum(record_count), 1) AS bytes_per_row, count(*) AS files
FROM iceberg.bronze.\"live_positions\$files\"
UNION ALL
SELECT 'flights', sum(record_count), sum(file_size_in_bytes),
       round(1.0 * sum(file_size_in_bytes) / sum(record_count), 1), count(*)
FROM iceberg.bronze.\"flights\$files\"" 2>/dev/null

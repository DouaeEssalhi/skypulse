-- Iceberg features: snapshots, time travel, partitions, files (useful for the report/demo).

-- Each sink commit (every 60 s) is one atomic snapshot
SELECT committed_at, snapshot_id, operation,
       summary['added-records'] AS added_records, summary['added-data-files'] AS added_files
FROM iceberg.bronze."live_positions$snapshots" ORDER BY committed_at DESC LIMIT 10;

-- Time travel: Bronze row count 15 minutes ago vs. now
SELECT '15 min ago' AS version, count(*) AS rows
FROM iceberg.bronze.live_positions FOR TIMESTAMP AS OF current_timestamp - INTERVAL '15' MINUTE
UNION ALL
SELECT 'now', count(*) FROM iceberg.bronze.live_positions;

-- Partitions (hour(last_contact)) with row and file counts
SELECT partition, record_count, file_count, total_size
FROM iceberg.bronze."live_positions$partitions" ORDER BY record_count DESC LIMIT 10;

-- Parquet data files: sizes show the small-file effect of frequent commits
SELECT count(*) AS files, round(avg(file_size_in_bytes) / 1024.0, 1) AS avg_kb,
       sum(record_count) AS records, min(file_format) AS format
FROM iceberg.bronze."live_positions$files";

-- Partition pruning: compare the plan with and without a time predicate
EXPLAIN ANALYZE
SELECT count(*) FROM iceberg.silver.positions
WHERE position_ts > current_timestamp - INTERVAL '1' HOUR;

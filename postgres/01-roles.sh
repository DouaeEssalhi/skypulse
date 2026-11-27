#!/bin/bash
# Runs once on the PRIMARY at first start (docker-entrypoint-initdb.d).
# Creates the physical-replication role (for the 2 standbys) and the CDC role (for Debezium).
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE ${REPLICATION_USER} WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
CREATE ROLE ${DEBEZIUM_USER} WITH REPLICATION LOGIN PASSWORD '${DEBEZIUM_PASSWORD}';
SQL
# Allow standbys to stream WAL from any container on the docker network.
echo "host replication ${REPLICATION_USER} all scram-sha-256" >> "$PGDATA/pg_hba.conf"

#!/bin/bash
# Entry point for the two hot-standby replicas.
# On first start it clones the primary with pg_basebackup (creating a dedicated
# physical replication slot so the primary keeps WAL until this replica got it),
# writes standby.signal + primary_conninfo (-R), then runs Postgres as a hot standby.
set -euo pipefail
: "${PRIMARY_HOST:=pg-primary}"
: "${REPLICA_SLOT:?REPLICA_SLOT must be set}"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] waiting for primary ${PRIMARY_HOST}..."
  until pg_isready -h "$PRIMARY_HOST" -U "$REPLICATION_USER" -q; do sleep 2; done
  mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
  echo "[replica] cloning primary into $PGDATA (slot ${REPLICA_SLOT})"
  gosu postgres env PGPASSWORD="$REPLICATION_PASSWORD" \
    pg_basebackup -h "$PRIMARY_HOST" -U "$REPLICATION_USER" -D "$PGDATA" \
      -X stream -R -C -S "$REPLICA_SLOT" -P
fi
exec gosu postgres postgres -c hot_standby=on -c hot_standby_feedback=on

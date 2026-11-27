#!/bin/sh
# Creates the lakehouse bucket on the MinIO cluster and enables object versioning.
set -eu
until mc alias set lake http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  echo "waiting for minio..."; sleep 3; done
mc mb --ignore-existing "lake/${WAREHOUSE_BUCKET}"
mc version enable "lake/${WAREHOUSE_BUCKET}"
mc admin info lake

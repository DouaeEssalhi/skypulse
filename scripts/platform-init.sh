#!/bin/sh
# 1) creates the Iceberg namespaces (medallion layers) in the REST catalog
# 2) registers (or updates) the two Kafka Connect connectors, substituting ${VARS} from env
set -eu
# minimal envsubst (the curl image has no gettext)
subst() {
  sed -e "s|\${DEBEZIUM_USER}|$DEBEZIUM_USER|g" -e "s|\${DEBEZIUM_PASSWORD}|$DEBEZIUM_PASSWORD|g" \
      -e "s|\${POSTGRES_DB}|$POSTGRES_DB|g" -e "s|\${WAREHOUSE_BUCKET}|$WAREHOUSE_BUCKET|g" \
      -e "s|\${MINIO_ROOT_USER}|$MINIO_ROOT_USER|g" -e "s|\${MINIO_ROOT_PASSWORD}|$MINIO_ROOT_PASSWORD|g" \
      -e "s|\${ICEBERG_COMMIT_INTERVAL_MS}|$ICEBERG_COMMIT_INTERVAL_MS|g"
}
REST=http://iceberg-rest:8181/v1
CONNECT=http://connect1:8083

until curl -sf $REST/config >/dev/null; do echo "waiting for iceberg-rest..."; sleep 3; done
for ns in bronze silver gold; do
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST $REST/namespaces \
           -H 'Content-Type: application/json' -d "{\"namespace\":[\"$ns\"]}")
  echo "namespace $ns -> HTTP $code (200 created, 409 already exists)"
done

until curl -sf $CONNECT/connector-plugins >/dev/null; do echo "waiting for kafka connect..."; sleep 3; done
for f in /connectors/*.json; do
  name=$(sed -n 's/.*"name": *"\([^"]*\)".*/\1/p' "$f" | head -1)
  # substitute ${VAR} placeholders with environment values, keep only the "config" object
  cfg=$(subst < "$f" | tr -d '\n' | sed 's/^.*"config": *\({.*}\) *} *$/\1/')
  code=$(curl -s -o /tmp/resp -w '%{http_code}' -X PUT "$CONNECT/connectors/$name/config" \
           -H 'Content-Type: application/json' -d "$cfg")
  echo "connector $name -> HTTP $code"; [ "$code" -lt 300 ] || { cat /tmp/resp; exit 1; }
done
sleep 10
curl -s "$CONNECT/connectors?expand=status"; echo

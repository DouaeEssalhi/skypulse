#!/bin/bash
# Creates the topics that are not created by Debezium: the Iceberg sink control topic.
# Debezium creates its own CDC topics using the topic.creation.* settings of the connector.
set -euo pipefail
BS=kafka1:9092,kafka2:9092,kafka3:9092
until /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server $BS >/dev/null 2>&1; do
  echo "waiting for kafka..."; sleep 3; done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --create --if-not-exists \
  --topic control-iceberg --partitions 1 --replication-factor 3 --config min.insync.replicas=2
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --describe --topic control-iceberg

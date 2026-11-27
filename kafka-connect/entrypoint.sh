#!/bin/bash
# Renders connect-distributed.properties from environment variables and starts a Connect worker.
# Several workers with the same GROUP_ID form one Connect cluster (tasks are rebalanced on failure).
set -euo pipefail
CFG=/tmp/connect-distributed.properties
cat > "$CFG" <<PROPS
bootstrap.servers=${BOOTSTRAP_SERVERS}
group.id=${GROUP_ID:-skypulse-connect}
listeners=http://0.0.0.0:8083
rest.advertised.host.name=${ADVERTISED_HOST:-$(hostname)}
plugin.path=/opt/connect-plugins

# Connect's own state is stored in compacted, replicated Kafka topics
config.storage.topic=_connect-configs
offset.storage.topic=_connect-offsets
status.storage.topic=_connect-status
config.storage.replication.factor=3
offset.storage.replication.factor=3
status.storage.replication.factor=3
offset.storage.partitions=6

# Lets source connectors create their topics with per-connector settings (topic.creation.*)
topic.creation.enable=true

key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=true
value.converter.schemas.enable=true

# Producer durability: wait for all in-sync replicas, idempotent writes
producer.acks=all
producer.enable.idempotence=true
# Sink consumers only read committed records (needed for exactly-once pipelines)
consumer.isolation.level=read_committed
offset.flush.interval.ms=10000
# When a worker dies, reassign its connectors/tasks after 30 s instead of the 5 min default
# (incremental cooperative rebalancing waits for the worker to come back first).
scheduled.rebalance.max.delay.ms=30000
PROPS
exec /opt/kafka/bin/connect-distributed.sh "$CFG"

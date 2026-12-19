#!/bin/bash
# Start Redpanda, then set it up over loopback: create the SASL user, make it the
# only superuser, turn on SASL for every Kafka listener, and create the raw topic.
#
# Why over loopback: since v26.3.1, protected mode refuses Kafka and Admin API
# requests from other hosts on listeners without authentication. Run inside the
# broker's container, these calls are local, so they're allowed, and once SASL is
# on, clients on the Docker network must log in. Every step is safe to repeat on a
# restart. Arguments are passed to `rpk redpanda start`.
set -euo pipefail

: "${KAFKA_SASL_USERNAME:?set KAFKA_SASL_USERNAME}"
: "${KAFKA_SASL_PASSWORD:?set KAFKA_SASL_PASSWORD}"
MECHANISM=SCRAM-SHA-256
READY=/tmp/pmrt-ready
rm -f "$READY"

rpk redpanda start "$@" &
broker=$!
trap 'kill -TERM "$broker" 2>/dev/null; wait "$broker"' TERM INT

until rpk cluster health 2>/dev/null | grep -Eq 'Healthy:[[:space:]]+true'; do
  kill -0 "$broker" 2>/dev/null || { echo "redpanda exited during startup" >&2; exit 1; }
  sleep 1
done

if ! rpk security user list 2>/dev/null | grep -qx "$KAFKA_SASL_USERNAME"; then
  rpk security user create "$KAFKA_SASL_USERNAME" --password "$KAFKA_SASL_PASSWORD" --mechanism "$MECHANISM" >/dev/null
fi
rpk cluster config set superusers "[\"$KAFKA_SASL_USERNAME\"]" >/dev/null
rpk cluster config set enable_sasl true >/dev/null

auth=(-X brokers=127.0.0.1:9092 -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" -X sasl.mechanism="$MECHANISM")
if ! rpk topic list "${auth[@]}" 2>/dev/null | awk '{print $1}' | grep -qx pm.raw.v1; then
  # Keyed by connection, so 8 partitions keep each connection's records in order.
  # Kept 6 hours (the replay window) or 6 GiB per partition, whichever comes first.
  rpk topic create pm.raw.v1 "${auth[@]}" -p "${RAW_PARTITIONS:-8}" -r 1 \
    -c retention.ms="${RAW_RETENTION_MS:-21600000}" \
    -c retention.bytes="${RAW_RETENTION_BYTES_PER_PARTITION:-6442450944}" \
    -c max.message.bytes=4194304 \
    -c compression.type=producer >/dev/null
fi

# Derived topics are keyed by market and kept 48 hours (ClickHouse is their store);
# the dead-letter topic is kept a week.
existing=$(rpk topic list "${auth[@]}" 2>/dev/null | awk 'NR>1 {print $1}')
for topic in pm.trades.v1 pm.tob.v1 pm.depth_1m.v1 pm.books_15m.v1 pm.gaps.v1 pm.lifecycle.v1; do
  grep -qx "$topic" <<<"$existing" || rpk topic create "$topic" "${auth[@]}" -p 4 -r 1 \
    -c retention.ms="${DERIVED_RETENTION_MS:-172800000}" -c max.message.bytes=4194304 \
    -c compression.type=producer >/dev/null
done
grep -qx pm.dlq.v1 <<<"$existing" || rpk topic create pm.dlq.v1 "${auth[@]}" -p 1 -r 1 \
  -c retention.ms=604800000 -c compression.type=producer >/dev/null

touch "$READY"
echo "redpanda ready: SASL on, raw, derived and dead-letter topics present"
wait "$broker"

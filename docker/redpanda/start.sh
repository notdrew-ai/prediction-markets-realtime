#!/bin/bash
# Start Redpanda, then set it up over loopback: create the SASL user, make it the
# only superuser, turn on SASL for every Kafka listener, and create the raw topic (one per
# lane when LANES > 1: pm.raw.v1.lane0, pm.raw.v1.lane1, ...; see src/pmrt/lanes.py).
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

until grep -Eq 'Healthy:[[:space:]]+true' <<<"$(rpk cluster health 2>/dev/null)"; do
  kill -0 "$broker" 2>/dev/null || { echo "redpanda exited during startup" >&2; exit 1; }
  sleep 1
done

if ! grep -qx "$KAFKA_SASL_USERNAME" <<<"$(rpk security user list 2>/dev/null)"; then
  rpk security user create "$KAFKA_SASL_USERNAME" --password "$KAFKA_SASL_PASSWORD" --mechanism "$MECHANISM" >/dev/null
fi
rpk cluster config set superusers "[\"$KAFKA_SASL_USERNAME\"]" >/dev/null
rpk cluster config set enable_sasl true >/dev/null
# With --unsafe-bypass-fsync=false: a message is on the disk before the broker answers (ADR 0036). In the
# development mode that the image starts in, it answers from memory
rpk cluster config set write_caching_default false >/dev/null

auth=(-X brokers=127.0.0.1:9092 -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" -X sasl.mechanism="$MECHANISM")
LANES=${LANES:-1}
[[ "$LANES" =~ ^[1-9][0-9]*$ ]] || { echo "LANES must be a whole number from 1, not '$LANES'" >&2; exit 1; }
raw_topics=(pm.raw.v1)
((LANES == 1)) || mapfile -t raw_topics < <(for ((i = 0; i < LANES; i++)); do echo "pm.raw.v1.lane$i"; done)
existing=$(rpk topic list "${auth[@]}" 2>/dev/null | awk 'NR>1 {print $1}')
for topic in "${raw_topics[@]}"; do
  # One partition: its order is the order capture received every frame in, across all
  # connections. A token moves to another connection when capture restarts, so a reader
  # needs that global order to apply its updates in sequence (the chaos test showed it).
  # Each lane's capture writes only its own markets, so each lane keeps that order.
  # Kept 6 hours (the replay window) or 40 GiB, whichever comes first, split across lanes.
  grep -qx "$topic" <<<"$existing" || rpk topic create "$topic" "${auth[@]}" -p 1 -r 1 \
    -c retention.ms="${RAW_RETENTION_MS:-21600000}" \
    -c retention.bytes="$((${RAW_RETENTION_BYTES:-42949672960} / LANES))" \
    -c max.message.bytes=4194304 \
    -c compression.type=producer >/dev/null
done

# Derived topics are keyed by market and kept 12 hours: ClickHouse is their store, and
# that covers a sink outage overnight. The dead-letter topic is kept a week. Every lane's
# normalizer writes to the same ones.
# (The normalizer and the sink check them when they start: src/pmrt/kafka.py.)
for topic in pm.trades.v1 pm.tob.v1 pm.depth_1m.v1 pm.books_15m.v1 pm.liquidity_1h.v1 \
  pm.coverage_1m.v1 pm.gaps.v1 pm.lifecycle.v1 pm.outcomes.v1; do
  grep -qx "$topic" <<<"$existing" || rpk topic create "$topic" "${auth[@]}" -p 4 -r 1 \
    -c retention.ms="${DERIVED_RETENTION_MS:-43200000}" -c max.message.bytes=4194304 \
    -c compression.type=producer >/dev/null
done
grep -qx pm.dlq.v1 <<<"$existing" || rpk topic create pm.dlq.v1 "${auth[@]}" -p 1 -r 1 \
  -c retention.ms=604800000 -c compression.type=producer >/dev/null

touch "$READY"
echo "redpanda ready: SASL on, raw (${raw_topics[*]}), derived and dead-letter topics present"
wait "$broker"

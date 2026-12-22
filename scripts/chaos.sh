#!/usr/bin/env bash
# Chaos test: run the whole platform from compose on the live market channel, break each
# part in turn, drain, then check that nothing was lost inside the platform or stored
# twice. Prometheus and Alertmanager run alongside, so the same failures also test the
# alerts (pmrt.monitoring). For CI or a throwaway host only: it kills services and cuts
# the network.
#
#   STEP_S=120 scripts/chaos.sh    # seconds between failures (default 120)
#
# Needs .env (passwords) and the image built (docker compose build). Writes out/.
set -euo pipefail

STEP_S=${STEP_S:-120}
OUT=out
COMPOSE=(docker compose --profile monitoring -f compose.yaml -f docker/chaos.compose.yaml)
mkdir -p "$OUT" && chmod 777 "$OUT" # capture runs as uid 10001 and writes its summary here

log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/chaos-events.txt"; }

lag() { # total lag of a consumer group, from rpk inside the broker container
  "${COMPOSE[@]}" exec -T redpanda bash -c 'rpk group describe "$0" -X brokers=127.0.0.1:9092 \
    -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" -X sasl.mechanism=SCRAM-SHA-256' "$1" \
    2>/dev/null | awk '$1 == "TOTAL-LAG" {print $2}'
}

wait_caught_up() { # group, timeout in seconds
  local deadline=$((SECONDS + $2)) behind="?"
  while ((SECONDS < deadline)); do
    behind=$(lag "$1" || true)
    if [[ "$behind" == "0" ]]; then log "$1 caught up"; return 0; fi
    sleep 5
  done
  log "$1 still behind after $2 s (lag ${behind:-?})"
  return 1
}

log "start"
"${COMPOSE[@]}" up -d --wait --wait-timeout 300 --scale grafana=0 # dashboards aren't needed here
log "raw topic partitions: $("${COMPOSE[@]}" exec -T redpanda bash -c 'rpk topic describe pm.raw.v1 \
  -X brokers=127.0.0.1:9092 -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" \
  -X sasl.mechanism=SCRAM-SHA-256' | awk '$1 == "PARTITIONS" {print $2}')"
deadline=$((SECONDS + 600))
until curl -fs 127.0.0.1:9108/metrics | grep -Eq '^pmrt_capture_bytes_total [1-9]'; do
  ((SECONDS < deadline)) || { log "capture never started streaming"; exit 1; }
  sleep 5
done
log "capture streaming"
started=$(date +%s)

sleep "$STEP_S"; log "kill -9 normalizer (mid-batch), back in 15 s"
"${COMPOSE[@]}" kill -s SIGKILL normalizer; sleep 15; "${COMPOSE[@]}" start normalizer

sleep "$STEP_S"
resumed=$("${COMPOSE[@]}" logs --no-color normalizer 2>&1 \
  | grep -Eo 'resumed from the checkpoint.*|starting from the beginning' | tail -n 1 || true)
log "normalizer restarted: ${resumed:-no checkpoint line in its log}"
log "kill -9 sink (mid-batch), back in 15 s"
"${COMPOSE[@]}" kill -s SIGKILL sink; sleep 15; "${COMPOSE[@]}" start sink

sleep "$STEP_S"; log "ClickHouse down for 3 minutes"
"${COMPOSE[@]}" stop clickhouse; sleep 180; "${COMPOSE[@]}" start clickhouse
log "ClickHouse back"

sleep "$STEP_S"; log "capture's network cut for 60 s (Polymarket and the broker both unreachable)"
# Reconnected with its service name, as before the cut: without --alias, "capture" stops
# resolving on the network and Prometheus can't scrape it (the first monitored run found it).
docker network disconnect pmrt_default pmrt-capture-1; sleep 60
docker network connect --alias capture pmrt_default pmrt-capture-1
log "capture's network back"

sleep "$STEP_S"; log "restart Redpanda"
"${COMPOSE[@]}" restart redpanda
log "Redpanda back"

sleep "$STEP_S"; log "kill -9 capture, back in 10 s (every connection reconnects: a snapshot storm)"
killed=$SECONDS
"${COMPOSE[@]}" kill -s SIGKILL capture; sleep 10; "${COMPOSE[@]}" start capture
# How long until frames flow again: a restart reconnects from the saved market list
# instead of listing ~16,000 markets first (that took ~2 minutes per connection).
until curl -fs 127.0.0.1:9108/metrics | grep -Eq '^pmrt_capture_bytes_total [1-9]'; do
  ((SECONDS - killed < STEP_S)) || break
  sleep 1
done
how=$("${COMPOSE[@]}" logs --no-color capture 2>&1 | grep -Eo 'reconnecting from the saved universe[^;]*' | tail -n 1 || true)
log "capture streaming again $((SECONDS - killed)) s after the kill (${how:-listed the markets first})"
sleep $((STEP_S > SECONDS - killed ? STEP_S - (SECONDS - killed) : 0))

log "check the monitoring while everything runs (targets, metrics, recording rules)"
uv run python -m pmrt.monitoring metrics --out "$OUT/monitoring-metrics.json" > /dev/null \
  || log "monitoring check failed (see monitoring-metrics.json)"
ended=$(date +%s)
printf '{"start": %s, "end": %s}\n' "$started" "$ended" > "$OUT/chaos-times.json"
"${COMPOSE[@]}" logs --no-color --no-log-prefix check > "$OUT/heartbeats.txt" # what the outside check heard

log "stop capture (graceful), then drain"
"${COMPOSE[@]}" stop capture
wait_caught_up pmrt-normalizer 1200
dropped=$(curl -fs 127.0.0.1:9109/metrics | awk '$1 == "pmrt_normalizer_books_evicted_total" {print int($2)}')
log "normalizer dropped ${dropped:-?} books since its restart (tokens capture unsubscribed, or moved)"
"${COMPOSE[@]}" stop normalizer # writes the rows still open, then commits
log "normalizer stopped"
wait_caught_up pmrt-sink 900
"${COMPOSE[@]}" stop sink
log "sink stopped; drained"

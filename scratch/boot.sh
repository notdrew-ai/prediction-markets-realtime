#!/usr/bin/env bash
# The broker comes back, answers, and doesn't know the raw topic for the first moments
set -uo pipefail
C=(docker compose --profile lanes)
say() { echo "$(date -u +%T) $*"; }
bytes() { { curl -fs "127.0.0.1:$1/metrics" || true; } | awk '$1 == "pmrt_capture_bytes_total" {n = $2} END {printf "%.0f", n}'; }
streaming() { for port in 9108 9118; do until (($(bytes $port) > 1000000)); do sleep 1; done; done; }
sink() { for port in 9108 9118; do curl -fs "127.0.0.1:$port/metrics" | grep -E '^pmrt_capture_sink\{.*stat="(sent|delivered|failed|dropped)"' | tr '\n' ' '; echo; done; }
broker() { # shellcheck disable=SC2016
  "${C[@]}" exec -T redpanda bash -c 'rpk "$@" -X brokers=127.0.0.1:9092 -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" -X sasl.mechanism=SCRAM-SHA-256' rpk "$@"
}
"${C[@]}" up -d --wait --wait-timeout 300 redpanda capture capture-lane1
timeout 600 bash -c "$(declare -f bytes streaming); streaming" || { say "never streamed"; exit 1; }
say "streaming"; sleep 20
for late in 5 35; do
  since=$(date -u +%FT%TZ)
  say "the broker comes $late s after capture, without the topics"
  "${C[@]}" stop capture capture-lane1 >/dev/null 2>&1
  broker topic delete pm.raw.v1.lane0 pm.raw.v1.lane1
  "${C[@]}" stop redpanda >/dev/null 2>&1
  docker start pmrt-capture-1 pmrt-capture-lane1-1 >/dev/null; sleep "$late"
  docker start pmrt-redpanda-1 >/dev/null
  streaming; sleep 40
  sink
  "${C[@]}" logs --no-color --since "$since" capture capture-lane1 2>&1 | grep -E 'delivery failed|send to the broker|Traceback|Exception|Error' | cut -c1-420 | head -20
  docker inspect -f '{{.Name}} {{.State.StartedAt}} restarts {{.RestartCount}}' pmrt-redpanda-1 pmrt-capture-1 pmrt-capture-lane1-1
  set -a; source ./.env; set +a
  for lane in 0 1; do timeout 60 uv run python scratch/sessions.py "pm.raw.v1.lane$lane"; done
done

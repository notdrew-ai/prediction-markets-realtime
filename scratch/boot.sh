#!/usr/bin/env bash
set -uo pipefail
C=(docker compose --profile lanes)
say() { echo "$(date -u +%T) $*"; }
bytes() { { curl -fs "127.0.0.1:$1/metrics" || true; } | awk '$1 == "pmrt_capture_bytes_total" {n = $2} END {printf "%.0f", n}'; }
streaming() { for port in 9108 9118; do until (($(bytes $port) > 1000000)); do sleep 1; done; done; }
sink() { for port in 9108 9118; do curl -fs "127.0.0.1:$port/metrics" | grep -E '^pmrt_capture_sink\{stat="(sent|delivered|failed|dropped)"' | tr '\n' ' '; echo; done; }
what() { # since: what capture said about it
  "${C[@]}" logs --no-color --since "$1" capture capture-lane1 2>&1 |
    grep -E 'delivery failed|FAIL|fatal|Fatal|send to the broker|saved universe|"sink"|Error|ERROR|WARN' | grep -v 'no PONG' | cut -c1-420 | head -30
  echo "-- the broker:"
  "${C[@]}" logs --no-color --since "$1" redpanda 2>&1 | grep -vE 'seastar|syschecks' | cut -c1-260 | tail -12
  echo "-- started at:"
  docker inspect -f '{{.Name}} {{.State.StartedAt}} restarts {{.RestartCount}}' pmrt-redpanda-1 pmrt-capture-1 pmrt-capture-lane1-1 pmrt-normalizer-1 | cut -c1-90
}
"${C[@]}" up -d --wait --wait-timeout 300 redpanda clickhouse capture capture-lane1 normalizer normalizer-lane1 sink
timeout 600 bash -c "$(declare -f bytes streaming); streaming" || { say "never streamed"; exit 1; }
say "streaming"; sleep 90
if [ "$1" = daemon ]; then
  for i in 1 2 3 4 5 6; do
    since=$(date -u +%FT%TZ)
    say "cycle $i: Docker stops"
    sudo systemctl stop docker.socket docker.service
    say "stopped"; sleep 15
    sudo systemctl start docker.service docker.socket; say "started"
    streaming; say "streaming"; sleep 45
    sink; what "$since"
  done
else
  for late in 2 10 20 28 33 40 60; do
    since=$(date -u +%FT%TZ)
    say "the broker comes $late s after capture"
    "${C[@]}" stop capture capture-lane1 normalizer normalizer-lane1 sink >/dev/null 2>&1
    "${C[@]}" stop redpanda >/dev/null 2>&1
    docker start pmrt-capture-1 pmrt-capture-lane1-1 >/dev/null; sleep "$late"
    docker start pmrt-redpanda-1 pmrt-normalizer-1 pmrt-normalizer-lane1-1 pmrt-sink-1 >/dev/null
    streaming; say "streaming"; sleep 45
    sink; what "$since"
  done
fi
"${C[@]}" stop capture capture-lane1 >/dev/null 2>&1
sleep 20

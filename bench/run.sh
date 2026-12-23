#!/usr/bin/env bash
# CPU per frame (capture) and per record (normalizer) of two versions of the code, on one
# machine: the feed is a stand-in at a steady rate, the broker librdkafka's own mock.
#   bench/run.sh <dir with the code before> <dir with it after>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
before=$1 after=$2
mkdir -p /tmp/bench
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost -keyout /tmp/bench/key.pem -out /tmp/bench/cert.pem 2>/dev/null
echo "CPU: $(lscpu | sed -n 's/^Model name: *//p') x $(nproc)"

capture() { # label, code, frames a second, pause in ms
  "$2/.venv/bin/python" "$here/market_channel.py" 8443 "$(awk "BEGIN {print $3 / 33}")" >/dev/null 2>&1 &
  local server=$!
  sleep 2
  echo "capture    $1  $("$2/.venv/bin/python" "$here/capture.py" 8443 33 30 "$4" "$2/src" 2>&1 | tail -n 1)"
  kill "$server"; wait "$server" 2>/dev/null || true
}
normalizer() { # label, code, records a second
  rm -f /tmp/bench/broker
  "$2/.venv/bin/python" "$here/feeder.py" "$3" >/dev/null 2>&1 &
  local feeder=$!
  sleep 5
  echo "normalizer $1  $("$2/.venv/bin/python" "$here/normalizer.py" "$2/src" 20 2>&1 | tail -n 1 | sed 's/lag ms.*//')"
  kill "$feeder" 2>/dev/null || true; wait "$feeder" 2>/dev/null || true
}

"$after/.venv/bin/python" "$here/norm_data.py" 7900 300000
for round in 1 2 3; do
  echo "== round $round"
  for rate in 4500 9000; do
    capture before "$before" "$rate" 0
    capture "after " "$after" "$rate" 10
    capture "after " "$after" "$rate" 20
  done
  for rate in 4500 9000; do
    normalizer before "$before" "$rate"
    normalizer "after " "$after" "$rate"
  done
done

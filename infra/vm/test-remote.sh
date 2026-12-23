#!/usr/bin/env bash
# Tests the server's scripts end to end, for a throwaway machine only (CI): the key that
# add-actions-key.sh makes can ask for what remote.sh lists, over a real sshd and sudo, and
# can't do anything else (ADR 0018); and alerts.sh asks for its settings
# without showing them. Docker is a stand-in that notes its calls, and stand_in.py poses as
# ntfy and the check outside the server.
#
#   sudo infra/vm/test-remote.sh    # needs openssh-server; changes the machine
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
WORK=$(mktemp -d)
PORT=2222
WEB=http://127.0.0.1:2080
failures=0

check() { # description, wanted exit (0, or "refused" for any other), text the output must have, then the command
  local what=$1 want=$2 text=$3 output status=0
  shift 3
  output=$("$@" 2>&1 </dev/null) || status=$?
  if { [[ $want == 0 && $status -ne 0 ]] || [[ $want == refused && $status -eq 0 ]]; } ||
    ! grep -qF -- "$text" <<<"$output"; then
    echo "FAIL: $what (exit $status)"
    awk '{print "      " $0}' <<<"$output"
    failures=$((failures + 1))
  else
    echo "ok:   $what"
  fi
}

ask() { HOST_ACCESS=$(cat "$WORK/secret") timeout 60 "$REPO/infra/ask-server.sh" "$1"; }

raw_ssh() { # the Actions key without ask-server.sh, for what a stolen key could try
  timeout 60 ssh -F none -i "$WORK/key" -p "$PORT" -o IdentitiesOnly=yes -o BatchMode=yes \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$@"
}

main() {
  [[ $EUID -eq 0 ]] || { echo "Run this as root."; exit 1; }
  [[ ! -e /opt/pmrt ]] || { echo "/opt/pmrt exists: this is for a throwaway machine."; exit 1; }

  # A checkout like the server's: /opt/pmrt, cloned from an origin whose main has two more commits
  git config --global --add safe.directory '*'
  git clone -q "$REPO" "$WORK/source"
  local git=(git -C "$WORK/source" -c user.name=test -c user.email=test@example.com)
  "${git[@]}" checkout -q -B main
  "${git[@]}" commit -q --allow-empty -m "first"
  first=$("${git[@]}" rev-parse HEAD)
  git clone -q --bare "$WORK/source" "$WORK/origin.git"
  git clone -q --branch main "$WORK/origin.git" /opt/pmrt
  (umask 077 && cp /opt/pmrt/.env.example /opt/pmrt/.env && echo "NTFY_URL=$WEB" >>/opt/pmrt/.env)
  date -u +%FT%T.%NZ >"$WORK/started" # when the stand-in containers "started"
  echo "# changed" >>"$WORK/source/docker/monitoring/alertmanager/alertmanager.yml"
  "${git[@]}" commit -q -a -m "second"
  second=$("${git[@]}" rev-parse HEAD)
  "${git[@]}" push -q "$WORK/origin.git" main
  "${git[@]}" checkout -q -b elsewhere
  "${git[@]}" commit -q --allow-empty -m "not on main"
  stray=$("${git[@]}" rev-parse HEAD)
  "${git[@]}" push -q "$WORK/origin.git" elsewhere

  cat >/usr/local/sbin/docker <<EOF
#!/bin/sh
echo "\$(date +%s) \$*" >>$WORK/docker-calls
case "\$*" in
  *--health) echo '{"ntfy": {"sent": 2, "failed": 0, "dropped": 0}, "heartbeat": {"sent": 9, "failed": 0}}' ;;
  *"pmrt.hostreport --start 2026-12-23T00:00Z --hours 5") echo '{"frames_a_second": {}}' ;;
  *py-spy*) printf '%s\n' "run (a.py:1);read (b.py:7) 30" "run (a.py:1);read (b.py:8) 10" ;;
  *"ps --services --status running") printf '%s\n' alertlog capture sink ;;
  *"ps -q "*) echo 0123456789ab ;;
  inspect*) cat $WORK/started ;;
esac
EOF
  chmod +x /usr/local/sbin/docker
  touch "$WORK/docker-calls"
  python3 "$REPO/infra/vm/stand_in.py" serve "${WEB##*:}" "$WORK/docker-calls" &
  web=$!

  ssh-keygen -A >/dev/null
  mkdir -p /run/sshd
  /usr/sbin/sshd -p "$PORT" -o PidFile="$WORK/sshd.pid" -o PasswordAuthentication=no
  trap 'kill "$web" "$(cat "$WORK/sshd.pid")"' EXIT

  export SSH_CONNECTION="127.0.0.1 50000 127.0.0.1 $PORT"
  bash /opt/pmrt/infra/vm/add-actions-key.sh >"$WORK/secret"
  (umask 077 && base64 -d "$WORK/secret" | jq -j .key >"$WORK/key")

  echo "== What the key can do"
  check "status names the deployed commit" 0 "first" ask status
  check "status counts the heartbeats" 0 "Heartbeats sent: 9, 0 failed" ask status
  check "deploy moves to the latest main" 0 "Deploying ${first:0:7}" ask deploy
  check "the checkout is at the latest main" 0 "$second" git -C /opt/pmrt rev-parse HEAD
  check "deploy started the stack" 0 "up -d --build --wait" cat "$WORK/docker-calls"
  check "it restarted Alertmanager, whose settings changed" 0 "restart alertmanager" cat "$WORK/docker-calls"
  check "and not Prometheus, whose settings didn't" refused "" grep "restart prometheus" "$WORK/docker-calls"
  check "rollback goes to an earlier commit" 0 "-> ${first:0:7}" ask "rollback $first"
  check "the checkout is at that commit" 0 "$first" git -C /opt/pmrt rev-parse HEAD

  echo "== Numbers"
  check "measure asks for the platform's own report" 0 "frames_a_second" ask "measure 2026-12-23T00:00Z 5"
  python3 "$REPO/infra/vm/stand_in.py" serve 9118 "$WORK/docker-calls" & # lane 1's capture, for its metrics
  metrics=$!
  sleep 1
  check "profile adds up what py-spy saw" 0 "100.0%  read (b.py)" ask "profile capture-lane1"
  check "and says what a frame cost" 0 "50 us of CPU a frame" ask "profile capture-lane1"
  kill "$metrics"

  echo "== Where alerts go"
  check "a drill stops nothing until both are set" refused "nothing was stopped" ask drill
  # Typed in: nothing, not a topic, a topic; then a URL the check doesn't know, and the right one
  python3 "$REPO/infra/vm/stand_in.py" type "" "not a topic" the-topic "$WEB/ping/wrong" "$WEB/ping/right" \
    -- bash /opt/pmrt/infra/vm/alerts.sh >"$WORK/typed" || true
  check "alerts.sh saved a topic and a URL that work" 0 "Saved. The check answered" cat "$WORK/typed"
  check "it said when nothing was pasted" 0 "Nothing arrived" cat "$WORK/typed"
  check "it said when the check didn't answer" 0 "trying it out failed" cat "$WORK/typed"
  check "it never showed either" refused "" grep -E "the-topic|ping/" "$WORK/typed"
  check "the topic is in .env" 0 "NTFY_TOPIC=the-topic" cat /opt/pmrt/.env
  check "the URL is in .env" 0 "HEARTBEAT_URL=$WEB/ping/right" cat /opt/pmrt/.env
  check "which only root can read" 0 "600 root" stat -c "%a %U" /opt/pmrt/.env
  check "the alert log restarted to read them" 0 "up -d alertlog" cat "$WORK/docker-calls"

  echo "== The drill"
  check "a drill passes once the phone was told, both times" 0 "Drill passed." ask drill
  check "it started what it stopped" 0 "start alertlog capture sink" tail -n 2 "$WORK/docker-calls"
  sed -i 's/^NTFY_TOPIC=.*/NTFY_TOPIC=quiet/' /opt/pmrt/.env
  : >"$WORK/docker-calls"
  check "a drill the phone never hears of fails" refused "Drill failed." \
    env WAIT_S=2 POLL_S=1 bash /opt/pmrt/infra/vm/drill.sh
  check "and still starts everything again" 0 "start alertlog capture sink" cat "$WORK/docker-calls"

  echo "== What it can't"
  check "rollback to a commit that isn't on main" refused "Not a commit of main" ask "rollback $stray"
  check "rollback to a short hash" refused "40-character" ask "rollback ${first:0:7}"
  check "measure with a command after it" refused "Measure takes" ask "measure 2026-12-23T00:00Z 5; id"
  check "a profile of something else" refused "Not allowed" ask "profile redpanda"
  check "another command" refused "Not allowed" ask "cat /opt/pmrt/.env"
  check "a command after an allowed one" refused "Not allowed" ask "status; id"
  # shellcheck disable=SC2016 # meant literally: the server must not expand it either
  check "a command inside a request" refused "Not allowed" ask 'status $(id)'
  check "a second line after a commit" refused "40-character" ask "rollback $first"$'\n'"id"
  check "no command at all (a shell)" refused "Not allowed" raw_ssh pmrt-actions@127.0.0.1
  check "a terminal" refused "PTY allocation request failed" raw_ssh -tt pmrt-actions@127.0.0.1
  check "a tunnel to a service" refused "forwarding failed" raw_ssh -W 127.0.0.1:22 pmrt-actions@127.0.0.1
  check "copying a file" refused "" scp -F none -i "$WORK/key" -P "$PORT" -o BatchMode=yes \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null pmrt-actions@127.0.0.1:/etc/passwd "$WORK/copied"
  check "nothing was copied" refused "" test -e "$WORK/copied"
  check "sudo allows the account that one script" 0 "NOPASSWD: /opt/pmrt/infra/vm/remote.sh" \
    sudo -l -U pmrt-actions
  check "the account can't change its own key" refused "" \
    sudo -u pmrt-actions sh -c 'echo x >>/home/pmrt-actions/.ssh/authorized_keys'

  echo "== A new key turns the old one off"
  cp "$WORK/secret" "$WORK/old"
  bash /opt/pmrt/infra/vm/add-actions-key.sh >"$WORK/secret"
  check "the new key works" 0 "first" ask status
  cp "$WORK/old" "$WORK/secret"
  check "the old key doesn't" refused "Permission denied" ask status

  ((failures == 0)) || { echo "$failures failed"; exit 1; }
  echo "All passed."
}

main "$@"

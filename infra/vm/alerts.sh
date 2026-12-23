#!/usr/bin/env bash
# Where alerts go, kept in /opt/pmrt/.env: your ntfy topic, and the ping URL of a check
# outside this server that rings your phone when the server goes quiet (infra/README.md,
# "Alerts to your phone"). Asks for whichever isn't set yet, tries it out, and saves it.
# Both work as passwords, so neither is ever shown. From your PC, with -t so it can ask:
#
#   ssh -t -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/alerts.sh
#   ssh -t -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/alerts.sh NTFY_TOPIC   # replace one
set -euo pipefail

DIR=/opt/pmrt

setting() { sed -n "s/^$1=//p" "$DIR/.env" | tail -n 1; }

save() { # setting, value: replaces its line in .env, which only its owner can read
  local new
  new=$(umask 077 && mktemp "$DIR/.env.XXXXXX")
  { grep -v "^$1=" "$DIR/.env" || true; printf '%s=%s\n' "$1" "$2"; } >"$new"
  mv "$new" "$DIR/.env"
}

# Both hand curl the secret on standard input: a command's arguments show up in `ps`
try_ntfy() { # sends a test message
  local ntfy
  ntfy=$(setting NTFY_URL)
  jq -cn --arg topic "$1" '{topic: $topic, title: "Test from your server",
    message: "Alerts will arrive like this one.", tags: ["white_check_mark"]}' |
    curl -fsS -m 15 -o /dev/null -H 'Content-Type: application/json' --data-binary @- "${ntfy:-https://ntfy.sh}" 2>/dev/null
}

try_heartbeat() { # healthchecks.io has answered a wrong URL with a 200, "OK (not found)"
  local answer
  answer=$(printf 'url = "%s"\n' "$1" | curl -fsS -m 15 --config - 2>/dev/null) &&
    [[ $answer != *"not found"* ]]
}

ask() { # setting, what to paste, the pattern it must match, a command that tries it, what to say then
  local name=$1 what=$2 pattern=$3 try=$4 worked=$5 value
  if [[ -n $(setting "$name") && $name != "$replace" ]]; then
    echo "$name is set already."
    return
  fi
  if [[ ! -t 0 ]]; then
    echo "$name isn't set, and there's no terminal to ask for it: run infra/vm/alerts.sh with ssh -t."
    return
  fi
  for _ in 1 2 3; do
    read -rsp "Paste $what, then press Enter (it stays hidden): " value
    echo
    if [[ -z $value ]]; then
      echo "Nothing arrived. In PowerShell, a right-click pastes."
    elif [[ ! $value =~ $pattern ]]; then
      echo "Got ${#value} characters, but that isn't $what."
    elif ! "$try" "$value"; then
      echo "Got ${#value} characters, but trying it out failed. Is it complete?"
    else
      save "$name" "$value"
      echo "Saved. $worked"
      changed=true
      return
    fi
  done
  echo "$name isn't set. Run infra/vm/alerts.sh again when you have it."
}

main() {
  [[ $(id -un) == $(stat -c %U /opt/pmrt) ]] || { echo "Run this as $(stat -c %U /opt/pmrt)."; exit 1; }
  [[ -f $DIR/.env ]] || { echo "No $DIR/.env: run setup.sh first."; exit 1; }
  replace=${1:-} changed=false
  case $replace in
    "" | NTFY_TOPIC | HEARTBEAT_URL) ;;
    *) echo "usage: alerts.sh [NTFY_TOPIC | HEARTBEAT_URL]"; exit 2 ;;
  esac
  ask NTFY_TOPIC "your ntfy topic" '^[A-Za-z0-9_-]{1,64}$' try_ntfy \
    "Your phone should have a test message now."
  ask HEARTBEAT_URL "the check's ping URL" '^https?://[A-Za-z0-9._~:/?&=%+-]+$' try_heartbeat \
    "The check answered, and will ring your phone if this server goes quiet."
  # The alert log reads both when it starts. During setup.sh it isn't running yet.
  cd "$DIR"
  if $changed && [[ -n $(docker compose --profile monitoring ps -q alertlog) ]]; then
    docker compose --profile monitoring up -d alertlog
  fi
}

main "$@"

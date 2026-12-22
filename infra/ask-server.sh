#!/usr/bin/env bash
# Send one request to the server from GitHub Actions (.github/workflows/server.yml).
#
#   HOST_ACCESS=... infra/ask-server.sh status
#
# HOST_ACCESS is what infra/vm/add-actions-key.sh printed on the server: the address, the
# server's own key (so nobody can pose as it) and a private key that can only ask for what
# infra/vm/remote.sh allows. Nothing secret is printed, and the address is masked.
set -euo pipefail

main() {
  umask 077
  tmp=$(mktemp -d "${RUNNER_TEMP:-/tmp}/server.XXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  if ! tr -d '[:space:]' <<<"${HOST_ACCESS:-}" | base64 -d >"$tmp/access.json" 2>/dev/null ||
    ! jq -e '.user and .address and .port and .known_hosts and .key' "$tmp/access.json" >/dev/null 2>&1; then
    echo "::error::the secret HOST_ACCESS isn't what infra/vm/add-actions-key.sh printed"
    exit 1
  fi
  local user address port
  user=$(jq -r .user "$tmp/access.json")
  address=$(jq -r .address "$tmp/access.json")
  port=$(jq -r .port "$tmp/access.json")
  echo "::add-mask::$address"
  jq -r .known_hosts "$tmp/access.json" >"$tmp/known_hosts"
  jq -j .key "$tmp/access.json" >"$tmp/key"
  ssh -T -F none -i "$tmp/key" -p "$port" -o IdentitiesOnly=yes -o BatchMode=yes \
    -o StrictHostKeyChecking=yes -o UserKnownHostsFile="$tmp/known_hosts" \
    -o ConnectTimeout=20 -o ServerAliveInterval=15 -o ServerAliveCountMax=8 \
    "$user@$address" "$1"
}

[[ $# -eq 1 ]] || { echo "usage: HOST_ACCESS=... $0 '<request>'"; exit 2; }
main "$1"

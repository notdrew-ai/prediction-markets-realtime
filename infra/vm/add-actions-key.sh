#!/usr/bin/env bash
# Let GitHub Actions ask this server for what infra/vm/remote.sh does, and nothing else
# (ADR 0018). Run it once as root, from your PC. It prints one line of secret text, so
# send that straight to the clipboard, never to the screen. In PowerShell:
#
#   ssh -i $HOME\.ssh\pmrt_vps root@<server-ip> bash /opt/pmrt/infra/vm/add-actions-key.sh | Set-Clipboard
#
# then paste it on GitHub as the secret HOST_ACCESS of the environment "production"
# (infra/README.md). Running it again makes a new key and turns the old one off.
#
# It makes an account, pmrt-actions, with no password. Its one key can't open a shell, a
# terminal or a tunnel: sshd runs remote.sh through sudo instead of whatever was asked,
# and sudo lets the account run that script only.
set -euo pipefail

ACCOUNT=pmrt-actions
REMOTE=/opt/pmrt/infra/vm/remote.sh

say() { echo "$*" >&2; } # the secret goes to standard output, everything else here

main() {
  [[ $EUID -eq 0 ]] || { say "Run this as root."; exit 1; }
  if [[ -t 1 ]]; then
    say "This prints a private key: send it to the clipboard (see the top of this file)."
    exit 1
  fi
  [[ -f $REMOTE ]] || { say "No $REMOTE yet: deploy the latest main first."; exit 1; }

  # The address and port this SSH session came in on are the ones Actions can use
  local address port
  read -r _ _ address port <<<"${SSH_CONNECTION:-}"
  if [[ -z ${address:-} || -z ${port:-} ]]; then
    say "Run this over SSH: it takes the server's address from the connection."
    exit 1
  fi

  tmp=$(mktemp -d /dev/shm/pmrt.XXXXXX) # memory, not disk; removed on the way out
  trap 'rm -rf "$tmp"' EXIT

  id "$ACCOUNT" >/dev/null 2>&1 ||
    useradd --system --create-home --home-dir "/home/$ACCOUNT" --shell /bin/bash "$ACCOUNT"

  printf '%s ALL=(root) NOPASSWD: %s\n' "$ACCOUNT" "$REMOTE" >"$tmp/sudoers"
  visudo -cqf "$tmp/sudoers"
  install -m 0440 -o root -g root "$tmp/sudoers" "/etc/sudoers.d/$ACCOUNT"

  ssh-keygen -q -t ed25519 -N '' -C github-actions -f "$tmp/key"
  # shellcheck disable=SC2016 # sshd's shell on the server expands SSH_ORIGINAL_COMMAND
  printf 'restrict,command="sudo -n %s \\"$SSH_ORIGINAL_COMMAND\\"" %s\n' \
    "$REMOTE" "$(cut -d' ' -f1,2 "$tmp/key.pub")" >"$tmp/authorized_keys"
  # Root owns them, so the account can't change what its own key may do
  install -d -m 0755 -o root -g root "/home/$ACCOUNT/.ssh"
  install -m 0644 -o root -g root "$tmp/authorized_keys" "/home/$ACCOUNT/.ssh/authorized_keys"

  local known=$address
  [[ $port == 22 ]] || known="[$address]:$port"
  known+=" $(cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub)"
  jq -cn --arg user "$ACCOUNT" --arg address "$address" --arg port "$port" --arg known_hosts "$known" \
    --rawfile key "$tmp/key" '{$user, $address, $port, $known_hosts, $key}' | base64 -w 0
  echo
  say "Done. The secret is in your clipboard if you sent it there: paste it on GitHub as"
  say "HOST_ACCESS (environment \"production\"), and nowhere else."
}

main "$@"

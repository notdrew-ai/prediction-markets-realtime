#!/usr/bin/env bash
# Let GitHub Actions ask this server for what infra/vm/remote.sh does, and nothing else
# (ADR 0018). Run it once, from your PC, as the account that runs the platform. It prints one
# line of secret text, so send that straight to the clipboard, never to the screen. In
# PowerShell:
#
#   ssh -i $HOME\.ssh\pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/add-actions-key.sh | Set-Clipboard
#
# then paste it on GitHub as the secret HOST_ACCESS of the environment "production"
# (infra/README.md). Running it again makes a new key and turns the old one off.
#
# It makes an account, pmrt-actions, with no password. Its one key can't open a shell, a
# terminal or a tunnel: sshd runs remote.sh through sudo instead of whatever was asked, as
# the account that owns /opt/pmrt, and sudo lets the key's account run that script only.
set -euo pipefail

ACCOUNT=pmrt-actions
REMOTE=/opt/pmrt/infra/vm/remote.sh

say() { echo "$*" >&2; } # the secret goes to standard output, everything else here

main() {
  if [[ $EUID -ne 0 ]]; then # it makes an account and sudo rules: only root can
    exec sudo -n --preserve-env=SSH_CONNECTION bash "$0"
  fi
  if [[ -t 1 ]]; then
    say "This prints a private key: send it to the clipboard (see the top of this file)."
    exit 1
  fi
  [[ -f $REMOTE ]] || { say "No $REMOTE yet: deploy the latest main first."; exit 1; }

  # The address and port this SSH session came in on are the ones Actions can use
  local address port owner
  owner=$(stat -c %U /opt/pmrt)
  read -r _ _ address port <<<"${SSH_CONNECTION:-}"
  if [[ -z ${address:-} || -z ${port:-} ]]; then
    say "Run this over SSH: it takes the server's address from the connection."
    exit 1
  fi

  tmp=$(mktemp -d /dev/shm/pmrt.XXXXXX) # memory, not disk; removed on the way out
  trap 'rm -rf "$tmp"' EXIT

  id "$ACCOUNT" >/dev/null 2>&1 ||
    useradd --system --create-home --home-dir "/home/$ACCOUNT" --shell /bin/bash "$ACCOUNT"

  printf '%s ALL=(%s) NOPASSWD: %s\n' "$ACCOUNT" "$owner" "$REMOTE" >"$tmp/sudoers"
  visudo -cqf "$tmp/sudoers"
  install -m 0440 -o root -g root "$tmp/sudoers" "/etc/sudoers.d/$ACCOUNT"

  ssh-keygen -q -t ed25519 -N '' -C github-actions -f "$tmp/key"
  # shellcheck disable=SC2016 # sshd's shell on the server expands SSH_ORIGINAL_COMMAND
  printf 'restrict,command="sudo -n -u %s %s \\"$SSH_ORIGINAL_COMMAND\\"" %s\n' \
    "$owner" "$REMOTE" "$(cut -d' ' -f1,2 "$tmp/key.pub")" >"$tmp/authorized_keys"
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

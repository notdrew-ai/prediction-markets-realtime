#!/usr/bin/env bash
# Move the server from root to an account of its own, pmrt, then turn root logins off
# (ADR 0023). Two steps from your PC, so the second one proves the new account works before
# the old door closes:
#
#   ssh -i ~/.ssh/pmrt_vps root@<server-ip> bash /opt/pmrt/infra/vm/harden.sh
#   ssh -i ~/.ssh/pmrt_vps pmrt@<server-ip> bash /opt/pmrt/infra/vm/harden.sh
#
# As root: makes the account, with root's SSH keys, sudo and Docker; gives it /opt/pmrt; and
# has GitHub Actions' key run infra/vm/remote.sh as that account instead of as root (same key,
# so its secret on GitHub stays as it is). As pmrt, over SSH: no root logins, no passwords.
# Both check that security updates install themselves. Safe to run again. The second command
# with "undo" after it lets root log in again, by key.
set -euo pipefail

ACCOUNT=pmrt
DIR=/opt/pmrt
SSHD=/etc/ssh/sshd_config.d/00-pmrt.conf # sshd keeps the first value it reads, in name order
ACTIONS=/home/pmrt-actions/.ssh/authorized_keys

security_updates() {
  local packages=()
  dpkg -s unattended-upgrades >/dev/null 2>&1 || packages+=(unattended-upgrades)
  if ((${#packages[@]})); then
    sudo DEBIAN_FRONTEND=noninteractive apt-get -q -o DPkg::Lock::Timeout=600 install -y "${packages[@]}"
  fi
  if [[ $(apt-config shell on APT::Periodic::Unattended-Upgrade) != "on='1'" ]]; then
    printf 'APT::Periodic::Update-Package-Lists "1";\nAPT::Periodic::Unattended-Upgrade "1";\n' |
      sudo tee /etc/apt/apt.conf.d/20auto-upgrades >/dev/null
  fi
  if ! grep -q 'Allowed-Origins::.*-security' <<<"$(apt-config dump Unattended-Upgrade)"; then
    echo "Security updates aren't among what unattended-upgrades installs: check"
    echo "/etc/apt/apt.conf.d/50unattended-upgrades"
    exit 1
  fi
  sudo systemctl enable --now apt-daily-upgrade.timer >/dev/null 2>&1
  echo "Security updates install themselves, every day."
}

make_account() { # as root
  [[ -d $DIR/.git ]] || { echo "No $DIR yet: run setup.sh first."; exit 1; }
  exec 9<"$DIR" # the same lock as deploy.sh: files must not change hands during a deploy
  flock -n 9 || { echo "A deploy is running: try again when it's done."; exit 1; }
  grep -qsE '^(ssh-ed25519|ssh-rsa|ecdsa-sha2-[a-z0-9-]+) ' /root/.ssh/authorized_keys ||
    { echo "Root has no SSH key to hand on (infra/README.md, step 2)."; exit 1; }
  id "$ACCOUNT" >/dev/null 2>&1 || useradd --create-home --shell /bin/bash "$ACCOUNT"
  usermod --append --groups sudo,docker "$ACCOUNT"
  local rules
  rules=$(mktemp)
  # No password: the account has none, and its SSH key is what guards it
  printf '%s ALL=(ALL) NOPASSWD: ALL\n' "$ACCOUNT" >"$rules"
  visudo -cqf "$rules"
  install -m 0440 -o root -g root "$rules" "/etc/sudoers.d/$ACCOUNT"
  if [[ ! -s /home/$ACCOUNT/.ssh/authorized_keys ]]; then # run again, it keeps the keys it has
    install -d -m 0700 -o "$ACCOUNT" -g "$ACCOUNT" "/home/$ACCOUNT/.ssh"
    install -m 0600 -o "$ACCOUNT" -g "$ACCOUNT" /root/.ssh/authorized_keys "/home/$ACCOUNT/.ssh/authorized_keys"
  fi
  chown -R "$ACCOUNT:$ACCOUNT" "$DIR"

  if [[ -f $ACTIONS ]]; then
    printf 'pmrt-actions ALL=(%s) NOPASSWD: %s\n' "$ACCOUNT" "$DIR/infra/vm/remote.sh" >"$rules"
    visudo -cqf "$rules"
    install -m 0440 -o root -g root "$rules" /etc/sudoers.d/pmrt-actions
    sed -i -E "s#command=\"sudo -n( -u [a-z-]+)? $DIR/#command=\"sudo -n -u $ACCOUNT $DIR/#" "$ACTIONS"
  fi
  rm -f "$rules"
}

root_logins() { # "no" or "prohibit-password" (by key only), as the account, over SSH
  printf '%s\n' "PermitRootLogin $1" "PasswordAuthentication no" "KbdInteractiveAuthentication no" |
    sudo tee "$SSHD" >/dev/null
  sudo sshd -t
  sudo systemctl reload ssh 2>/dev/null || sudo systemctl restart ssh
}

main() {
  case $(id -un) in
    root)
      make_account
      security_updates
      echo "The account $ACCOUNT runs $DIR now. Log in as it to finish:"
      echo "  ssh -i ~/.ssh/pmrt_vps $ACCOUNT@<server-ip> bash $DIR/infra/vm/harden.sh"
      ;;
    "$ACCOUNT")
      [[ -n ${SSH_CONNECTION:-} ]] || { echo "Run this over SSH, to prove the login works."; exit 1; }
      if [[ ${1:-} == undo ]]; then
        root_logins prohibit-password
        echo "Root can log in with your key again."
        return
      fi
      sudo -n true && docker info >/dev/null
      security_updates
      root_logins no
      grep -qx 'permitrootlogin no' <<<"$(sudo sshd -T -C user=root,host=x,addr=192.0.2.1)" ||
        { echo "sshd still lets root in: look at $SSHD"; exit 1; }
      echo "Root can't log in over SSH any more, and neither can a password. Use $ACCOUNT@ from now on."
      ;;
    *) echo "Run this as root, then as $ACCOUNT."; exit 1 ;;
  esac
}

main "$@"

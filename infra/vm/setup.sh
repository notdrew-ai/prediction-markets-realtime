#!/usr/bin/env bash
# Prepare a fresh Ubuntu 24.04 VM to run the platform, then start it.
#
# From Cloud Shell, where the VM's SSH key lives:
#   scp -i ~/.ssh/pmrt_vm setup.sh ubuntu@<public-ip>:
#   ssh -t -i ~/.ssh/pmrt_vm ubuntu@<public-ip> sudo bash setup.sh
# (-t gives it a terminal, so it can ask for the ntfy topic without showing it)
# It is safe to run again: each step checks before it changes anything.
#
#   1. packages, and the clock from Oracle's NTP service (169.254.169.254)
#   2. Docker Engine and the compose plugin from Docker's apt repository, logging
#      with the "local" driver, which rotates (100 MB per container)
#   3. a 2 GB swap file, so a memory spike slows the box instead of killing a service
#   4. the code in /opt/pmrt: an HTTPS clone if the repo is public, otherwise SSH
#      with a read-only deploy key made here (it prints the key and stops once;
#      add the key to the repo and run this again)
#   5. /opt/pmrt/.env with new random passwords, readable by root only, never printed,
#      and, if you type it, your ntfy topic for alerts to your phone (hidden as you type)
#   6. the stack with the monitoring profile, then a check that capture is streaming
#
# The firewall is left alone. Oracle's Ubuntu image rejects inbound traffic except
# SSH, and every port here is bound to 127.0.0.1. Docker adds its own iptables rules
# when it starts, so don't run `iptables-restore` while Docker runs (it would remove
# them), or restart Docker afterwards.
set -euo pipefail

REPO=notdrew-ai/prediction-markets-realtime
DIR=/opt/pmrt
KEY=/root/.ssh/pmrt_deploy
# GitHub's published Ed25519 host key (docs.github.com, "GitHub's SSH key fingerprints")
GITHUB_HOST_KEY="github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
export DEBIAN_FRONTEND=noninteractive

step() { printf '\n== %s\n' "$*"; }

main() {
  [[ $EUID -eq 0 ]] || { echo "Run this as root (sudo)."; exit 1; }
  # shellcheck disable=SC1091
  . /etc/os-release
  [[ $ID == ubuntu ]] || { echo "Expected Ubuntu, found $ID."; exit 1; }

  step "1. Packages and clock"
  apt-get update -q
  apt-get install -y -q ca-certificates curl git jq openssl chrony
  if [[ ! -f /etc/chrony/sources.d/oci.sources ]]; then
    echo "server 169.254.169.254 iburst prefer" >/etc/chrony/sources.d/oci.sources
    systemctl restart chrony
  fi

  step "2. Docker"
  if ! command -v docker >/dev/null; then
    # Ubuntu's own packages that conflict with Docker's
    local conflicting
    conflicting=$(dpkg --get-selections docker.io docker-compose docker-compose-v2 docker-doc \
      podman-docker containerd runc 2>/dev/null | awk '$2 == "install" {print $1}')
    # shellcheck disable=SC2086
    [[ -z $conflicting ]] || apt-get remove -y -q $conflicting
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    cat >/etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${UBUNTU_CODENAME:-$VERSION_CODENAME}
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
    apt-get update -q
    apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  fi
  if [[ ! -f /etc/docker/daemon.json ]]; then
    echo '{"log-driver": "local"}' >/etc/docker/daemon.json
    systemctl restart docker
  fi
  docker version --format 'Docker {{.Server.Version}}'
  docker compose version

  step "3. Swap"
  if ! swapon --show=NAME --noheadings | grep -qx /swapfile; then
    if [[ ! -f /swapfile ]]; then
      fallocate -l 2G /swapfile
      chmod 600 /swapfile
      mkswap /swapfile >/dev/null
    fi
    swapon /swapfile
    grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
  fi
  echo 'vm.swappiness=10' >/etc/sysctl.d/90-pmrt.conf
  sysctl -q -p /etc/sysctl.d/90-pmrt.conf
  free -h | head -n 3

  step "4. Code in $DIR"
  if [[ ! -d $DIR/.git ]]; then
    if GIT_TERMINAL_PROMPT=0 git clone -q "https://github.com/$REPO.git" "$DIR" 2>/dev/null; then
      echo "Cloned over HTTPS (the repo is public)."
    else
      install -d -m 700 /root/.ssh
      [[ -f $KEY ]] || ssh-keygen -q -t ed25519 -N '' -C pmrt-vm-deploy -f "$KEY"
      echo "$GITHUB_HOST_KEY" >/root/.ssh/known_hosts_github
      local ssh_cmd="ssh -i $KEY -o IdentitiesOnly=yes -o UserKnownHostsFile=/root/.ssh/known_hosts_github"
      if ! GIT_SSH_COMMAND="$ssh_cmd" git clone -q "git@github.com:$REPO.git" "$DIR"; then
        echo
        echo "The repo is private and this VM's deploy key isn't on it yet. Add this key,"
        echo "read-only, at https://github.com/$REPO/settings/keys/new and run this again:"
        echo
        cat "$KEY.pub"
        exit 2
      fi
      git -C "$DIR" config core.sshCommand "$ssh_cmd"
    fi
  fi
  git -C "$DIR" log -1 --format='At %h: %s'

  step "5. Passwords in $DIR/.env"
  if [[ ! -f $DIR/.env ]]; then
    # Every PASSWORD=change-me line in .env.example gets its own random value. printf is a
    # shell builtin, so no password ever shows up in `ps`.
    (
      umask 077
      while IFS= read -r line; do
        if [[ $line =~ ^([A-Z0-9_]+_PASSWORD)=change-me$ ]]; then
          printf '%s=%s\n' "${BASH_REMATCH[1]}" "$(openssl rand -hex 24)"
        else
          printf '%s\n' "$line"
        fi
      done <"$DIR/.env.example" >"$DIR/.env"
    )
    wanted=$(grep -cE '^[A-Z0-9_]+_PASSWORD=change-me$' "$DIR/.env.example")
    made=$(grep -cE '^[A-Z0-9_]+_PASSWORD=[0-9a-f]{48}$' "$DIR/.env")
    if ((wanted == 0 || made != wanted)); then
      rm -f "$DIR/.env"
      echo "Making the passwords failed."
      exit 1
    fi
    echo "New passwords written, readable by root only."
  else
    echo "Kept the existing .env."
  fi
  if grep -q '^NTFY_TOPIC=.' "$DIR/.env"; then
    echo "Kept the ntfy topic already in .env: alerts go to your phone."
  elif [[ -t 0 ]]; then
    read -rsp "Your ntfy topic for phone alerts (hidden as you type; Enter to skip): " topic
    echo
    if [[ -z $topic ]]; then
      echo "Skipped. Later: add NTFY_TOPIC=<topic> to $DIR/.env (see docs/runbook.md)."
    elif [[ ! $topic =~ ^[A-Za-z0-9_-]{1,64}$ ]]; then
      echo "That isn't a ntfy topic name (letters, digits, - and _, up to 64); skipped."
    else
      (umask 077 && printf 'NTFY_TOPIC=%s\n' "$topic" >>"$DIR/.env")
      echo "Saved: alerts will go to your phone."
    fi
    unset topic
  else
    echo "No terminal to ask for an ntfy topic: add NTFY_TOPIC=<topic> to $DIR/.env later."
  fi

  step "6. Start"
  cd "$DIR"
  docker compose --profile monitoring up -d --build --wait --wait-timeout 900
  docker compose --profile monitoring ps --format 'table {{.Service}}\t{{.Status}}'

  step "Check: capture is streaming"
  # Capture lists the markets (about a minute), then opens its connections.
  local metrics planned=0 open=0
  for _ in $(seq 60); do
    metrics=$(curl -fsS 127.0.0.1:9108/metrics 2>/dev/null || true)
    planned=$(awk '$1 == "pmrt_capture_connections" {print int($2)}' <<<"$metrics")
    open=$(awk '$1 == "pmrt_capture_connections_open" {print int($2)}' <<<"$metrics")
    [[ ${planned:-0} -gt 0 && ${open:-0} -eq ${planned:-0} ]] && break
    sleep 5
  done
  echo "Capture: ${open:-0} of ${planned:-0} connections open."
  if [[ ${planned:-0} -eq 0 || ${open:-0} -ne ${planned:-0} ]]; then
    echo "Not streaming yet. Look at: sudo docker compose -f $DIR/compose.yaml logs capture"
    exit 1
  fi

  step "Done"
  df -h / | awk 'NR == 2 {print "Disk: " $4 " free of " $2}'
  chronyc tracking | grep -E '^(Reference ID|System time)'
  echo "Dashboards: ssh -L 3000:127.0.0.1:3000 ubuntu@<public-ip>, then http://localhost:3000"
  echo "(user admin; password: sudo grep GRAFANA_ADMIN_PASSWORD $DIR/.env)"
}

# The whole file is read before main runs, so nothing that reads standard input
# can swallow the rest of the script.
main "$@"

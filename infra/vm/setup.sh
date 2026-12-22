#!/usr/bin/env bash
# Prepare a fresh Ubuntu 24.04 server to run the platform, then start it.
#
# Run it as root over SSH, with -t so it can ask for your ntfy topic without showing it:
#   ssh -t -i ~/.ssh/pmrt_vps root@<server-ip> \
#     'bash <(curl -fsSL https://raw.githubusercontent.com/notdrew-ai/prediction-markets-realtime/main/infra/vm/setup.sh)'
# It is safe to run again: each step checks before it changes anything.
#
#   1. packages, and the clock from Ubuntu's NTP pool through chrony
#   2. SSH keys only (once root has a key, so it can't lock you out), and a firewall
#      that lets in SSH and nothing else
#   3. Docker Engine and the compose plugin from Docker's apt repository, logging with
#      the "local" driver, which rotates (100 MB per container)
#   4. a 2 GB swap file, so a memory spike slows the box instead of killing a service
#   5. the code in /opt/pmrt, cloned over HTTPS (the repo is public)
#   6. /opt/pmrt/.env with new random passwords, readable by root only, never printed,
#      and, if you type it, your ntfy topic for alerts to your phone (hidden as you type)
#   7. the stack with the monitoring profile, then a check that capture is streaming
#
# Every port in compose.yaml is bound to 127.0.0.1, so the firewall is a second layer:
# reach the dashboards through an SSH tunnel.
set -euo pipefail

REPO=notdrew-ai/prediction-markets-realtime
DIR=/opt/pmrt
export DEBIAN_FRONTEND=noninteractive
# A new server may still be installing updates: wait for apt's lock instead of failing
APT=(apt-get -q -o DPkg::Lock::Timeout=600)

step() { printf '\n== %s\n' "$*"; }

main() {
  [[ $EUID -eq 0 ]] || { echo "Run this as root."; exit 1; }
  # shellcheck disable=SC1091
  . /etc/os-release
  [[ $ID == ubuntu ]] || { echo "Expected Ubuntu, found $ID."; exit 1; }

  step "1. Packages and clock"
  "${APT[@]}" update
  "${APT[@]}" install -y ca-certificates curl git jq openssl chrony ufw
  systemctl enable --now chrony >/dev/null

  step "2. SSH keys only, and a firewall"
  if grep -qsE '^(ssh-ed25519|ssh-rsa|ecdsa-sha2-[a-z0-9-]+) ' /root/.ssh/authorized_keys; then
    # sshd keeps the first value it reads for each setting, and reads sshd_config.d in
    # name order, so 00- wins over the image's own files (50-cloud-init.conf and others)
    local conf=/etc/ssh/sshd_config.d/00-pmrt.conf
    if [[ ! -f $conf ]]; then
      printf '%s\n' "PasswordAuthentication no" "KbdInteractiveAuthentication no" \
        "PermitRootLogin prohibit-password" >"$conf"
      sshd -t
      systemctl reload ssh 2>/dev/null || systemctl restart ssh
    fi
    echo "SSH: keys only."
  else
    echo "Root has no SSH key yet, so password logins stay on. Add your key"
    echo "(infra/README.md, step 2) and run this again."
  fi
  ufw allow OpenSSH >/dev/null
  ufw --force enable >/dev/null
  ufw status | sed -n 1p

  step "3. Docker"
  if ! command -v docker >/dev/null; then
    # Ubuntu's own packages that conflict with Docker's
    local conflicting
    conflicting=$(dpkg --get-selections docker.io docker-compose docker-compose-v2 docker-doc \
      podman-docker containerd runc 2>/dev/null | awk '$2 == "install" {print $1}')
    # shellcheck disable=SC2086
    [[ -z $conflicting ]] || "${APT[@]}" remove -y $conflicting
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
    "${APT[@]}" update
    "${APT[@]}" install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  fi
  if [[ ! -f /etc/docker/daemon.json ]]; then
    echo '{"log-driver": "local"}' >/etc/docker/daemon.json
    systemctl restart docker
  fi
  docker version --format 'Docker {{.Server.Version}}'
  docker compose version

  step "4. Swap"
  if ! grep -qx /swapfile < <(swapon --show=NAME --noheadings); then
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
  free -h | sed -n 1,3p

  step "5. Code in $DIR"
  [[ -d $DIR/.git ]] || git clone -q "https://github.com/$REPO.git" "$DIR"
  git -C "$DIR" log -1 --format='At %h: %s'

  step "6. Passwords in $DIR/.env"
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

  step "7. Start"
  cd "$DIR"
  local lanes
  lanes=$(sed -n 's/^LANES=\([0-9]*\)$/\1/p' .env | tail -n 1)
  local -a profiles=(--profile monitoring) ports=(9108) # capture's metrics port, per lane
  case ${lanes:-1} in
    1) ;;
    2) profiles+=(--profile lanes) ports+=(9118) ;;
    *) echo "LANES in .env must be 1 or 2, not ${lanes}"; exit 1 ;;
  esac
  docker compose "${profiles[@]}" up -d --build --wait --wait-timeout 900
  docker compose "${profiles[@]}" ps --format 'table {{.Service}}\t{{.Status}}'

  step "Check: capture is streaming (${lanes:-1} lane(s))"
  # Capture lists the markets (about a minute), then opens its connections.
  local metrics port planned open
  for port in "${ports[@]}"; do
    planned=0 open=0
    for _ in $(seq 60); do
      metrics=$(curl -fsS "127.0.0.1:$port/metrics" 2>/dev/null || true)
      planned=$(awk '$1 == "pmrt_capture_connections" {print int($2)}' <<<"$metrics")
      open=$(awk '$1 == "pmrt_capture_connections_open" {print int($2)}' <<<"$metrics")
      [[ ${planned:-0} -gt 0 && ${open:-0} -eq ${planned:-0} ]] && break
      sleep 5
    done
    echo "Capture on :$port: ${open:-0} of ${planned:-0} connections open."
    if [[ ${planned:-0} -eq 0 || ${open:-0} -ne ${planned:-0} ]]; then
      echo "Not streaming yet. Look at: docker compose -f $DIR/compose.yaml ${profiles[*]} logs"
      exit 1
    fi
  done

  step "Done"
  df -h / | awk 'NR == 2 {print "Disk: " $4 " free of " $2}'
  chronyc tracking | grep -E '^(Reference ID|System time)'
  echo "Dashboards: ssh -L 3000:127.0.0.1:3000 root@<server-ip>, then http://localhost:3000"
  echo "(user admin; password: grep GRAFANA_ADMIN_PASSWORD $DIR/.env)"
}

# The whole file is read before main runs, so nothing that reads standard input
# can swallow the rest of the script.
main "$@"

#!/usr/bin/env bash
# Try once to launch the platform's VM on Oracle's Always Free Arm shape.
#
# The "Oracle VM retry" workflow runs this every 15 minutes until the VM exists. Oracle's
# free Arm capacity in Chicago comes and goes, and retrying from Cloud Shell only worked
# while someone kept the console signed in and typed at least once an hour.
#
# It uses the OCI CLI with the API key in ~/.oci/config (the workflow writes it from the
# repo's secrets) and needs OCI_TENANCY. It makes nothing but the VM: the network was made
# by create-vm.sh in Cloud Shell, and so was the SSH key, whose private half stays there;
# its public half waits in the private bucket "pmrt-vm". The logs are public, so this
# prints no addresses or ids.
#
# Exit 0 when the VM exists (made now or before), or there was no capacity or Oracle asked
# to slow down ("too many requests"); anything else is an error worth looking at. Writes
# state=created|exists|no-capacity to $GITHUB_OUTPUT when it's set.
set -euo pipefail

NAME=pmrt
COMPARTMENT="${OCI_TENANCY:?set OCI_TENANCY}" # the root compartment, as create-vm.sh used
BOOT_GB=200
SIZES=("2 12" "1 6") # OCPUs and GB: the Always Free allowance, then half of it
ATTEMPTS="${ATTEMPTS:-3}" # passes per run, PAUSE seconds apart: with a run every 15 minutes,
PAUSE="${PAUSE:-240}"     # that's a try about every 5 minutes
GAP="${GAP:-10}"          # seconds between two launches in one pass (Oracle limits their rate)

output() { if [[ -n "${GITHUB_OUTPUT:-}" ]]; then echo "$1" >>"$GITHUB_OUTPUT"; fi; }
first() { jq -r '.data[0].id // empty'; }
# Hide an id from the rest of the log (GitHub already hides the secrets themselves).
mask() { if [[ -n "${GITHUB_ACTIONS:-}" && -n "$1" ]]; then echo "::add-mask::$1"; fi; }

live=$(oci compute instance list -c "$COMPARTMENT" --display-name "$NAME-vm" --all |
  jq -r '[.data[] | select(."lifecycle-state" != "TERMINATED" and ."lifecycle-state" != "TERMINATING")][0].id // empty')
if [[ -n "$live" ]]; then
  echo "The VM already exists. Nothing to do."
  output "state=exists"
  exit 0
fi

VCN=$(oci network vcn list -c "$COMPARTMENT" --display-name "$NAME-vcn" | first)
[[ -n "$VCN" ]] || { echo "::error::no $NAME-vcn: run create-vm.sh in Cloud Shell first"; exit 1; }
mask "$VCN"
SUBNET=$(oci network subnet list -c "$COMPARTMENT" --vcn-id "$VCN" --display-name "$NAME-public" | first)
[[ -n "$SUBNET" ]] || { echo "::error::no $NAME-public subnet"; exit 1; }
mask "$SUBNET"
IMAGE=$(oci compute image list -c "$COMPARTMENT" --operating-system "Canonical Ubuntu" \
  --operating-system-version "24.04" --shape VM.Standard.A1.Flex \
  --sort-by TIMECREATED --sort-order DESC | first)
KEY=$(mktemp)
oci os object get -bn "$NAME-vm" --name "${NAME}_vm.pub" --file "$KEY" >/dev/null
ssh-keygen -lf "$KEY" | awk '{print "SSH key:", $2, $NF}' # the fingerprint Cloud Shell shows too
mapfile -t ADS < <(oci iam availability-domain list -c "$COMPARTMENT" | jq -r '.data[].name')

# One pass over the sizes and availability domains, a few seconds between launches.
# Returns 0 when the VM was launched, 1 when Oracle had no capacity or asked us to slow
# down, 2 on any other error.
try_once() {
  local size ocpus memory ad result
  for size in "${SIZES[@]}"; do
    read -r ocpus memory <<<"$size"
    for ad in "${ADS[@]}"; do
      echo "Trying $ocpus OCPU / $memory GB in ${ad##*:}"
      if result=$(oci --no-retry compute instance launch -c "$COMPARTMENT" --availability-domain "$ad" \
        --display-name "$NAME-vm" --shape VM.Standard.A1.Flex \
        --shape-config "{\"ocpus\": $ocpus, \"memoryInGBs\": $memory}" \
        --image-id "$IMAGE" --boot-volume-size-in-gbs "$BOOT_GB" \
        --subnet-id "$SUBNET" --assign-public-ip true \
        --ssh-authorized-keys-file "$KEY" --query 'data."lifecycle-state"' --raw-output 2>&1); then
        echo "Launched: $ocpus OCPU / $memory GB, $result"
        output "state=created"
        output "shape=$ocpus OCPU / $memory GB"
        return 0
      fi
      if grep -qiE 'TooManyRequests' <<<"$result"; then
        echo "Oracle asked to slow down (too many requests)."
        return 1
      fi
      if ! grep -qiE 'out of (host )?capacity' <<<"$result"; then
        echo "::error::the launch failed for another reason than capacity:"
        grep -oiE '"(code|message)": "[^"]*"' <<<"$result" | head -4
        return 2
      fi
      sleep "$GAP"
    done
  done
  echo "No A1 capacity in any availability domain right now."
  return 1
}

for attempt in $(seq 1 "$ATTEMPTS"); do
  status=0
  try_once || status=$?
  case $status in
    0) exit 0 ;;
    2) exit 1 ;;
  esac
  if ((attempt < ATTEMPTS)); then
    echo "Next try in $PAUSE s ($((attempt + 1)) of $ATTEMPTS)."
    sleep "$PAUSE"
  fi
done
output "state=no-capacity"

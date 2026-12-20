#!/usr/bin/env bash
# Keep trying, for up to ~5 h 40 min, to launch the platform's VM on Oracle's Always Free
# Arm shape: one launch every 2 minutes, going round the sizes and availability domains.
#
# The "Oracle VM retry" workflow runs this every hour, one run at a time, until the VM
# exists. Oracle's free Arm capacity in Chicago comes and goes, and retrying from Cloud
# Shell only worked while someone kept the console signed in and typed every hour.
#
# Oracle limits how often a tenant may launch: three launches 10 s apart and the fourth
# was refused ("too many requests"), and it stayed refused 4 and 8 minutes later. So
# launches are 2 minutes apart, and after a refusal it waits 10 minutes, then 20, then 30.
#
# It uses the OCI CLI with the API key in ~/.oci/config (the workflow writes it from the
# repo's secrets) and needs OCI_TENANCY. It makes nothing but the VM: the network was made
# by create-vm.sh in Cloud Shell, and so was the SSH key, whose private half stays there;
# its public half waits in the private bucket "pmrt-vm". The logs are public, so this
# prints no addresses or ids.
#
# Exit 0 when the VM exists (made now or before), or when time ran out with no capacity
# (the next run carries on); anything else is an error worth looking at. Writes
# state=created|exists|no-capacity to $GITHUB_OUTPUT when it's set.
set -euo pipefail

NAME=pmrt
COMPARTMENT="${OCI_TENANCY:?set OCI_TENANCY}" # the root compartment, as create-vm.sh used
BOOT_GB=200
SIZES=("2 12" "1 6")        # OCPUs and GB: the Always Free allowance, then half of it
RUN_FOR="${RUN_FOR:-20400}" # seconds of trying per run (5 h 40 min; the job's limit is 6 h)
EVERY="${EVERY:-120}"       # seconds between launches
WAIT="${WAIT:-600}"         # after "too many requests": 10 minutes, doubling to at most MAX_WAIT
MAX_WAIT="${MAX_WAIT:-1800}"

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

# Every size in every availability domain, biggest first, tried in turn
TRIES=()
for size in "${SIZES[@]}"; do
  for ad in "${ADS[@]}"; do TRIES+=("$size $ad"); done
done

launches=0 no_capacity=0 refused=0 next=0 wait=$WAIT
summary() { echo "$launches launches: $no_capacity out of capacity, $refused refused as too many requests."; }
while ((SECONDS < RUN_FOR)); do
  read -r ocpus memory ad <<<"${TRIES[next]}"
  launches=$((launches + 1))
  if result=$(oci --no-retry compute instance launch -c "$COMPARTMENT" --availability-domain "$ad" \
    --display-name "$NAME-vm" --shape VM.Standard.A1.Flex \
    --shape-config "{\"ocpus\": $ocpus, \"memoryInGBs\": $memory}" \
    --image-id "$IMAGE" --boot-volume-size-in-gbs "$BOOT_GB" \
    --subnet-id "$SUBNET" --assign-public-ip true \
    --ssh-authorized-keys-file "$KEY" --query 'data."lifecycle-state"' --raw-output 2>&1); then
    echo "$(date -u +%H:%M:%S) launched: $ocpus OCPU / $memory GB in ${ad##*:}, $result"
    summary
    output "state=created"
    output "shape=$ocpus OCPU / $memory GB"
    exit 0
  fi
  if grep -qiE 'TooManyRequests' <<<"$result"; then
    refused=$((refused + 1))
    echo "$(date -u +%H:%M:%S) too many requests: waiting $((wait / 60)) minutes"
    sleep "$wait"
    wait=$((wait * 2 > MAX_WAIT ? MAX_WAIT : wait * 2))
    continue # the same size and domain again
  fi
  if ! grep -qiE 'out of (host )?capacity' <<<"$result"; then
    echo "::error::the launch failed for another reason than capacity:"
    grep -oiE '"(code|message)": "[^"]*"' <<<"$result" | head -4
    summary
    exit 1
  fi
  no_capacity=$((no_capacity + 1))
  echo "$(date -u +%H:%M:%S) no capacity: $ocpus OCPU / $memory GB in ${ad##*:}"
  wait=$WAIT
  next=$(((next + 1) % ${#TRIES[@]}))
  sleep "$EVERY"
done
echo "No VM after $((SECONDS / 60)) minutes; the next run carries on."
summary
output "state=no-capacity"

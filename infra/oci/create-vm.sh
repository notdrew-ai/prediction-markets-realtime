#!/usr/bin/env bash
# Create the platform's VM inside Oracle Cloud's Always Free limits.
#
# Run it in OCI Cloud Shell, which is already signed in as you and has the
# oci CLI and jq. It is safe to run again: it reuses what already exists, so
# after an "Out of host capacity" error you just run it again later
# (retry-vm.sh does that on a timer). OCPUS and MEMORY_GB can be overridden.
#
# What it makes, all Always Free:
#   - an RSA SSH key in Cloud Shell (~/.ssh/pmrt_vm; Cloud Shell runs in FIPS
#     mode, which refuses ed25519); the private key never leaves Cloud Shell
#   - a VCN (10.0.0.0/16) with an internet gateway and one public subnet;
#     the VCN's default security list lets in SSH (22) and ICMP only
#   - an Arm VM: VM.Standard.A1.Flex, 2 OCPUs, 12 GB RAM, Ubuntu 24.04,
#     200 GB boot volume, public IPv4, SSH key login only
set -euo pipefail

NAME=pmrt
COMPARTMENT="${OCI_TENANCY:?Run this in OCI Cloud Shell}"  # the root compartment
KEY="$HOME/.ssh/${NAME}_vm"
OCPUS="${OCPUS:-2}"
MEMORY_GB="${MEMORY_GB:-12}"
BOOT_GB=200

[[ -f "$KEY" ]] || ssh-keygen -q -t rsa -b 4096 -N '' -C "cloudshell-$NAME" -f "$KEY"

first() { jq -r '.data[0].id // empty'; }

VCN=$(oci network vcn list -c "$COMPARTMENT" --display-name "$NAME-vcn" | first)
if [[ -z "$VCN" ]]; then
  VCN=$(oci network vcn create -c "$COMPARTMENT" --display-name "$NAME-vcn" \
    --cidr-blocks '["10.0.0.0/16"]' --dns-label "$NAME" \
    --wait-for-state AVAILABLE --query data.id --raw-output)
fi

IGW=$(oci network internet-gateway list -c "$COMPARTMENT" --vcn-id "$VCN" | first)
if [[ -z "$IGW" ]]; then
  IGW=$(oci network internet-gateway create -c "$COMPARTMENT" --vcn-id "$VCN" \
    --display-name "$NAME-igw" --is-enabled true \
    --wait-for-state AVAILABLE --query data.id --raw-output)
fi

ROUTE_TABLE=$(oci network vcn get --vcn-id "$VCN" --query 'data."default-route-table-id"' --raw-output)
oci network route-table update --rt-id "$ROUTE_TABLE" --force --route-rules \
  "[{\"destination\": \"0.0.0.0/0\", \"destinationType\": \"CIDR_BLOCK\", \"networkEntityId\": \"$IGW\"}]" \
  >/dev/null

SUBNET=$(oci network subnet list -c "$COMPARTMENT" --vcn-id "$VCN" --display-name "$NAME-public" | first)
if [[ -z "$SUBNET" ]]; then
  SUBNET=$(oci network subnet create -c "$COMPARTMENT" --vcn-id "$VCN" \
    --display-name "$NAME-public" --cidr-block 10.0.0.0/24 --dns-label pub \
    --wait-for-state AVAILABLE --query data.id --raw-output)
fi

VM=$(oci compute instance list -c "$COMPARTMENT" --display-name "$NAME-vm" \
  --lifecycle-state RUNNING | first)
if [[ -z "$VM" ]]; then
  IMAGE=$(oci compute image list -c "$COMPARTMENT" --operating-system "Canonical Ubuntu" \
    --operating-system-version "24.04" --shape VM.Standard.A1.Flex \
    --sort-by TIMECREATED --sort-order DESC | first)
  echo "Image: $IMAGE"
  # A1 capacity is often short, so try each availability domain in turn.
  for AD in $(oci iam availability-domain list -c "$COMPARTMENT" | jq -r '.data[].name'); do
    echo "Trying $AD"
    if VM=$(oci --no-retry compute instance launch -c "$COMPARTMENT" --availability-domain "$AD" \
      --display-name "$NAME-vm" --shape VM.Standard.A1.Flex \
      --shape-config "{\"ocpus\": $OCPUS, \"memoryInGBs\": $MEMORY_GB}" \
      --image-id "$IMAGE" --boot-volume-size-in-gbs "$BOOT_GB" \
      --subnet-id "$SUBNET" --assign-public-ip true \
      --ssh-authorized-keys-file "$KEY.pub" \
      --wait-for-state RUNNING --query data.id --raw-output); then
      break
    fi
    VM=""
  done
fi

if [[ -z "$VM" ]]; then
  echo "No A1 capacity in any availability domain right now. Run this again later."
  exit 1
fi

IP=$(oci compute instance list-vnics --instance-id "$VM" --query 'data[0]."public-ip"' --raw-output)
echo "VM running: $VM"
echo "Public IP: $IP"
echo "Connect: ssh -i $KEY ubuntu@$IP"

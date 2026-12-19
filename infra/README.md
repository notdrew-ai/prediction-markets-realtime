# Infrastructure

The platform runs on one Oracle Cloud Always Free Arm VM (VM.Standard.A1.Flex: 2 OCPUs, 12 GB of memory, a 200 GB boot volume, Ubuntu 24.04) with Docker Compose. Every service port is bound to 127.0.0.1, and the network lets in SSH only.

## 1. Create the VM (`oci/`)

Run these in OCI Cloud Shell, which is already signed in and has the `oci` CLI.

- `create-vm.sh` makes the SSH key (it stays in Cloud Shell), the network and the VM. It reuses whatever already exists, so it's safe to run again.
- `retry-vm.sh` runs it every 2 minutes until Oracle has A1 capacity, trying 2 OCPUs / 12 GB, then 1 / 6. Cloud Shell closes after 60 minutes without input, so it only runs while someone is there.

## 2. Set it up and start it (`vm/setup.sh`)

From Cloud Shell, with the public IP that `create-vm.sh` printed:

```bash
scp -i ~/.ssh/pmrt_vm setup.sh ubuntu@<public-ip>:
ssh -i ~/.ssh/pmrt_vm ubuntu@<public-ip> sudo bash setup.sh
```

It installs Docker, takes the clock from Oracle's NTP service, adds a 2 GB swap file, puts the code in `/opt/pmrt`, writes `/opt/pmrt/.env` with new passwords (root only), starts the stack with monitoring and checks that capture is streaming. It's safe to run again.

While the repo is private, the first run stops after printing a deploy key. Add it in the repo's Settings → Deploy keys, without write access, and run the script again.

## 3. Deploy changes (`vm/deploy.sh`)

```bash
ssh -i ~/.ssh/pmrt_vm ubuntu@<public-ip> sudo bash /opt/pmrt/infra/vm/deploy.sh
```

It moves `/opt/pmrt` to the latest `main` and restarts what changed. Capture reconnects from its saved market list and the normalizer resumes from its checkpoint, so a deploy costs seconds of data, recorded as gaps.

## Dashboards

Grafana, Prometheus and Alertmanager listen on 127.0.0.1 only. Reach Grafana through an SSH tunnel: `ssh -L 3000:127.0.0.1:3000 ubuntu@<public-ip>`, then open http://localhost:3000 (user `admin`; the password is `GRAFANA_ADMIN_PASSWORD` in `/opt/pmrt/.env`).

## Firewall

Nothing needs opening. Oracle's Ubuntu image rejects inbound traffic except SSH, and Docker adds its own iptables rules when it starts. Don't run `iptables-restore` while Docker is running, because it removes Docker's rules; restart Docker if you do.

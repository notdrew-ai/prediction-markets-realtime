# 0010. SASL/SCRAM on the broker, set up over loopback

- **Status:** accepted
- **Date:** 2026-12-18

## Context
Since v26.3.1, Redpanda's protected mode refuses unauthenticated Kafka and Admin API
requests from other hosts, and the services reach the broker from other containers.

## Decision
The broker's start script creates the SASL user, makes it the only superuser and turns
SASL on for every Kafka listener, all from inside the broker's container (loopback, which
protected mode allows). Every client logs in with SCRAM-SHA-256. Passwords come from
`.env`; CI makes throwaway ones per run. Every port is bound to 127.0.0.1 on the host.

## Alternatives
Turning protected mode off is simpler, but leaves the broker open to anything on the
Docker network.

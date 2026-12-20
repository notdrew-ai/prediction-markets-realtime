# 0004. Redpanda as the broker

- **Status:** accepted
- **Date:** 2026-12-17

## Context
Capture must never wait on the slower stages, and every stage must be replayable after a
crash. The host has 2 cores.

## Decision
Redpanda (v26.3), one node, Kafka API, from compose. Capture writes raw frames; the
normalizer reads them and writes derived topics; the sink reads those.

## Alternatives
- **Apache Kafka 4 (KRaft):** a JVM, plus a separate schema registry, on a 2-core box.
- **NATS JetStream:** lighter, different semantics, rarer in the jobs this is for.
- **No broker:** no replay, and no decoupling for the failure tests to rely on.

## Consequences
Redpanda runs on one core (`--smp 1 --overprovisioned`) next to the other services. Its
Community Edition is free up to 50 cores.

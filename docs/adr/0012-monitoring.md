# 0012. Metrics read at scrape time; alerts tested by breaking things

- **Status:** accepted
- **Date:** 2026-12-19

## Context
An alert that has never fired in a test is a guess. P1 showed the other failure: alerts
that fire with nobody acting on them for days.

## Decision
- Prometheus (the 3.13 long-term-support line), Alertmanager, Grafana and node exporter,
  in a compose profile, bound to 127.0.0.1.
- The services already count what matters, so collectors read those counts when
  Prometheus scrapes. The CPU-bound normalizer pays nothing per record. Each service also
  exports its process's CPU and memory.
- 29 alerts, each with a runbook section (`docs/runbook.md`). Inhibition keeps one cause
  to one alert.
- Tested four ways:
  - promtool unit tests. Every alert fires in at least one of them.
  - The integration job, against the real broker and ClickHouse: every third-party
    metric the rules use must exist.
  - A contract test: no rule or dashboard may use a metric no service exports.
  - The chaos test, which must raise the alerts its failures cause, must raise none that
    mean lost data, and must deliver the ClickHouse alert firing and resolved.
- Alerts go to the platform's own alert log until a phone or email channel is chosen.

## Evidence
Chaos [50442301277](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50442301277): all 46 metrics present, all 13 recording rules with
data, the required alerts fired, none forbidden, and the ClickHouse alert was logged
firing and resolved.

## Consequences
The first monitored chaos run found a bug in the test itself: the network cut reconnected
capture without its service name, so Prometheus lost it. Any new alert must be listed as
required, allowed or forbidden in `pmrt.monitoring`, or the tests fail.

# 0013. Capture reconnects from its last market list

- **Status:** accepted
- **Date:** 2026-12-19

## Context
After a restart, capture listed all ~16,000 markets from the Gamma API (about a minute)
before reconnecting, so every connection lost about two minutes of data.

## Decision
Capture saves each listing to a file in its own volume, atomically. On start, it
reconnects from that file if it's under a day old and for the same volume cutoff. Then it
lists again at once and applies the difference on the open sockets: new markets are
subscribed and closed ones unsubscribed.

## Evidence
Chaos test: capture streamed again 14 s after `kill -9`, and the 64 gaps averaged 28 s.
A run at the same time without this averaged 109 s ([50442316329](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50442316329)). The
live unsubscribe and subscribe that followed left the store check exact.

## Consequences
A saved list can be up to a day old. Markets that closed since are unsubscribed within
about a minute; markets that opened since are subscribed in the same pass.

# 0011. Normalizer checkpoints

- **Status:** accepted
- **Date:** 2026-12-19

## Context
Without saved state, a restarted normalizer rebuilds every book from the start of the
6-hour raw buffer, which at ~28 µs a record is hours of catch-up.

## Decision
- Every 300 s, and on a clean stop, the normalizer saves its state with the raw offset it
  had reached, and on start resumes from that offset if the broker still holds it. If it
  doesn't, it rebuilds from the start, as before.
- The state is the books, each token's minute and quarter-hour progress, the sweep clock,
  and what each connection last did (for gaps).
- The file is gzip'd JSON, written to a temporary file, synced and renamed, so a crash
  mid-save leaves the last one whole.
- Rows derived again after the offset are absorbed by their identities (ADR 0006).
- Only encoding the state pauses processing; it shares the live books instead of copying
  them. Compressing and writing happen on a writer thread.

## Evidence
- Unit test: a processor restored at any of 11 cut points derives exactly the rows of one
  that never stopped.
- Chaos test: after `kill -9` the normalizer logged "resumed from the checkpoint … at
  offset 736,307", and the store check matched exactly ([50442316329](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50442316329)).
- A save is ~13–14 MB; processing pauses 0.18–0.31 s, against 1.1–1.7 s before the
  writer thread ([50442316304](https://github.com/notdrew-ai/prediction-markets-realtime/actions/runs/50442316304)).

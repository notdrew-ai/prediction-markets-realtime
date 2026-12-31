# 0037. Every day the store is checked against a replay of what was received

- **Status:** accepted; adds to [ADR 0022](0022-completeness.md)
- **Date:** 2026-12-29

## Context
Two checks prove that nothing is lost or stored twice inside the platform. One counts the raw records,
the other replays them and compares every row with ClickHouse. Both have only ever run in CI, on test
runs of about half an hour. The database that the answer will come from had never been through them.

[ADR 0022](0022-completeness.md) compares the server's daily gaps with `pm.gaps`. But they're counted from
that table, so they'll always agree.

`verify_store` can't run on the server as it is: it replays the raw topic from its beginning and compares
whole tables, and the topic goes back 6 hours, the tables weeks.

## Decision
- **Every normalizer holds on to older checkpoints:** the first of every half hour, for 6 hours. It's
  a second name for a file that's there anyway, so it costs only the space.
- **A service of its own (`verifier`) checks a window every day** at 08:20 UTC, in the feed's quiet hours:
  35 minutes with the top of an hour in them, so that every table has rows. It starts from a checkpoint
  from before the window, replays both lanes until 10 minutes after it, and compares each table's rows
  with ClickHouse's from the same time: how many, and a fingerprint of which ones (`pmrt.verify_live`).
- **Names and results are compared one way,** as rows that have to be there. A later listing replaces a
  name's row, and a result can arrive long after its market closed.
- **It stays out of the way:** one core at most, and an eighth of a share when the others want the CPU.
  Each check is a process of its own, so its memory is free again afterwards.
- **It's on the phone if it finds something:** `StoreDiffers` rings when a table differs, and
  `StoreUnchecked` when no check has finished for 26 hours.
- **The Server workflow's `verify`** prints what the last checks found. With a start, it checks that window
  now, if the raw topic still has it.

## Alternatives
- **Comparing everything, every day:** the replay takes about a third of the time it covers, so a day would
  be 8 hours on a whole core. A mistake in the code shows in 35 minutes of it. A loss at one moment is what
  the window named by hand is for.
- **Comparing the values too,** not only which rows there are: every value of a row comes from the same record
  as its identity, and ClickHouse takes rows as they are. A wrong value would be a bug in the normalizer,
  which the replay would repeat. The check against Polymarket's own best prices finds those.

## Checked
- **It finds what's missing:** an integration test runs it against a real Redpanda and ClickHouse, for a
  normalizer that stopped and started again in between. No difference. Then one row is deleted, and the check
  says which table it's gone from.
- **It runs as the server runs it:** at the end of the chaos test the service itself checks 5 minutes of the run, in
  which everything was broken, from checkpoints that the two normalizers kept.

## Consequences
- It proves that what the broker had is stored. What never reached the broker is in `pm.gaps`. (*Corrected on
  2026-12-31:* not all of it was. Since [ADR 0041](0041-the-first-message-goes-alone.md) the check also says whether a
  record's number is missing.)
- A deploy that changes how rows are derived can show as a difference, if it falls into the window. The next
  day's check is clean again.

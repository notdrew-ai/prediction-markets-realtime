# 0041. The first message goes alone, and a record that never arrives is noticed

- **Status:** accepted; adds to [ADR 0027](0027-five-on-the-way.md) and [ADR 0037](0037-the-daily-check.md)
- **Date:** 2026-12-31

## Context
On December 31 the server was off twice ([ADR 0036](0036-after-a-power-cut.md)): first shut down, then with its power
cut. After the power cut, all 108 connections had a gap on record. After the clean shutdown only 104 did. And in those two
hours, 6,088 of 125 million rebuilt best prices weren't Polymarket's, and 62 whole books of 235,532
([52985895052](../../measurements/runs/52985895052.md)). In 24 hours up to the evening before there hadn't been one
([52862053740](../../measurements/runs/52862053740.md)).

For four connections, the first messages after the start had never reached the raw topic: that they were open again, and
their new books. So the normalizer went on with the books from before, as if nothing had happened, until the
power cut 10 minutes later made them all start over.

**Why they were lost.** When the server starts, everything starts at once. Capture sends its first five messages while the
broker is still getting ready. The broker refuses the first ones, and a moment later takes one of the next: it doesn't
know this producer yet, so any number will do. librdkafka takes that one's success as proof that the
ones before it are there too, and reports them as delivered. That's a bug it has
([its issue 5728](https://github.com/confluentinc/librdkafka/issues/5728), from December 18). The broker's log on the server
shows it in both lanes: the first message it took wasn't the first one sent. A deploy never did this, because then capture
starts when the broker is ready.

**Why nothing noticed.** Capture had them down as delivered. The daily check compares the store with the raw topic,
where they had never been. And the check of the numbers that capture gives its records (`verify_raw`) only
runs in CI.

## Decision
- **Capture's first message goes alone.** Until the broker has it, the next ones wait and travel together. So there's
  never a later success that could be taken for its own. After that it's up to five again.
- **Delivered without an offset isn't delivered.** The broker gives every message it has a place, and librdkafka reports
  these ones without. Capture then stops, and Docker starts it again: every connection gets new books, and the time is on
  record as a gap. The normalizer goes back to its last checkpoint and makes those rows again. The same goes
  for a message that the broker refuses for good, which capture had only counted so far.
- **The normalizer counts the records' numbers.** If one is missing, that's a gap in `pm.gaps` like any other
  (`records lost before the broker`), the connection's books count as out of date until Polymarket sends each one
  whole again, and `RawRecordsMissing` rings my phone. The daily check says how many were missing, and with one
  missing the day doesn't count as clean.

## Checked
- **The library's bug, on purpose,** as the issue describes it: with Kafka, and topics that their first message creates.
  In 2 of 60 rounds messages were lost that had been reported as delivered, 6 of 192,000. Those 6 had no offset, and every
  other one did. With each partition's first message alone, 60 rounds lost nothing
  ([53014012951](../../measurements/runs/53014012951.md)).
- **What happened on the server** is a unit test: a session whose opening never arrives is a gap, and its books are out of
  date until they come again. On GitHub's runners I couldn't make it happen, in 26 starts with the old code
  ([52993023232](../../measurements/runs/52993023232.md)). That's why the numbers are counted, and I don't only rely
  on the first message.
- **The chaos test** kills every part once, with two lanes. Of 9.8 million records none was missing, and nothing was
  taken for missing ([53003093409](../../measurements/runs/53003093409.md)).

## Alternatives
- **Only one message on its way, always** (`max.in.flight.requests.per.connection=1`), the workaround in that issue. It
  undoes [ADR 0027](0027-five-on-the-way.md): with the next slow disk, capture falls behind for good. For the
  normalizer it's worse, with a request for each of 36 partitions.
- **Capture waits for the broker before it connects:** then what comes in meanwhile is lost at every start of the
  server. Now it waits in capture's memory.
- **Waiting for librdkafka:** a fix is proposed there
  ([5752](https://github.com/confluentinc/librdkafka/pull/5752)) and does the same: one batch alone until the broker
  has it. Once it's in a release, the rule here costs nothing.

## Consequences
- What the broker had is in the store, and what it never had is in `pm.gaps`. The second half wasn't true before.
- What's in capture's memory when it dies is still lost, as before: the gap starts at the last record that the
  broker has.

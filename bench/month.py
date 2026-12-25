"""Scratch: what ClickHouse's own hourly job and the analysis' one query cost with weeks of data.

Fills the real tables (the repo's schema, config and image) with made-up rows at the server's rates of
2026-12-24: 33,000 tokens on the hour for 35 days, their quarter-hour books for 14, 3,500 markets a day
that end. Then runs the hourly copy as it is, and a version that first asks which books are there, and
the query. Prints time, CPU time, memory and what was read.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import time

from pmrt.sink.clickhouse import ClickHouseHttp, apply_schema, schema_statements

USER, PASSWORD = os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"]
LIMIT = 4_200_000_000  # as on the server: 0.35 of 12 GB


def ask(sql, quiet=False, **settings):
    """Through clickhouse-client in the container: prints what it cost."""
    options = [f"--{k}={v}" for k, v in {"max_server_memory_usage": None, **settings}.items() if v is not None]
    started = time.time()
    r = subprocess.run(
        [
            *"docker compose exec -T clickhouse clickhouse-client --print-profile-events --profile-events-delay-ms=-1".split(),
            "--user", USER, "--password", PASSWORD, *options,
        ],
        input=sql, text=True, capture_output=True,
    )  # fmt: skip
    took = time.time() - started
    if r.returncode:
        print(r.stderr[-1500:])
        return None
    events = {m[1]: int(m[2]) for m in re.finditer(r"(\w+): (\d+) \((?:increment|gauge)\)", r.stderr)}
    if not quiet:
        cpu = (events.get("UserTimeMicroseconds", 0) + events.get("SystemTimeMicroseconds", 0)) / 1e6
        print(
            f"   {took:6.1f} s, {cpu:6.1f} s of CPU, {events.get('MemoryTrackerPeakUsage', 0) / 1e9:5.2f} GB of memory,"
            f" read {events.get('SelectedRows', 0) / 1e6:,.1f} M rows, {events.get('SelectedBytes', 0) / 1e9:,.2f} GB"
            f" ({events.get('ReadCompressedBytes', 0) / 1e9:,.2f} GB on disk)", flush=True,
        )  # fmt: skip
    return r.stdout.strip()


def main():
    days, book_days, open_markets, ended_a_day = 35, 14, 8000, 3500
    ch = ClickHouseHttp(os.environ["CLICKHOUSE_URL"], USER, PASSWORD)
    apply_schema(ch)
    ask("SYSTEM STOP VIEW pm.keep_books_before_end", quiet=True)
    ask("SYSTEM STOP VIEW pm.count_coverage", quiet=True)
    print(ask("SELECT version()", quiet=True))
    ended = ended_a_day * days
    hours = days * 24
    # A token: its market, when that ends (whole hours before now; the open ones a week ahead) and how
    # long it was listed. Half of those that ended lived 6 hours, a quarter 2 days, a quarter 7.5 days.
    ask(f"""
CREATE TABLE pm.t ENGINE = MergeTree ORDER BY t AS
WITH intDiv(toUnixTimestamp64Milli(now64(3)), 3600000) * 3600000 AS now_ms
SELECT number AS t, intDiv(number, 2) AS m, m < {ended} AS done,
  substring(concat(toString(cityHash64('a', number)), toString(cityHash64('b', number)), toString(cityHash64('c', number)), toString(cityHash64('d', number))), 1, 77) AS asset_id,
  concat('0x', lower(hex(MD5(toString(m)))), lower(hex(MD5(concat('x', toString(m)))))) AS market,
  if(done, now_ms - (cityHash64('e', m) % {hours}) * 3600000, now_ms + (1 + cityHash64('e', m) % 400) * 3600000) AS end_ts,
  if(done, multiIf(m % 4 < 2, 6, m % 4 = 2, 48, 180), {hours}) AS life,
  least(end_ts, now_ms) AS last_ms
FROM numbers({(ended + open_markets) * 2})""", quiet=True)
    ask("""
INSERT INTO pm.outcomes (id, asset_id, market, market_id, outcome, outcome_index, question, event, group_title, slug, category, end_ts, listed_ts)
SELECT toFixedString(lower(hex(MD5(toString(t)))), 32), asset_id, market, toString(1000000 + m), if(t % 2 = 0, 'Yes', 'No'), t % 2,
  if(m % 10 = 0, concat('Will Some Football Club ', toString(m), ' win on 2027-01-10?'), concat('Some question about something ', toString(m), '?')),
  concat('Some event ', toString(intDiv(m, 3))), 'Some', concat('some-slug-', toString(m)), 'x', end_ts, 1 FROM pm.t""", quiet=True)
    ask("""
INSERT INTO pm.lifecycle (id, kind, market, ts, assets_ids, outcomes, winning_asset_id, winning_outcome, payouts)
SELECT toFixedString(lower(hex(MD5(concat('c', market)))), 32), 'market_closed', market, end_ts, groupArray(asset_id), ['Yes', 'No'], any(asset_id), 'Yes', [1000000, 0]
FROM (SELECT * FROM pm.t WHERE done ORDER BY t) GROUP BY market, end_ts""", quiet=True)
    ask("""
INSERT INTO pm.lifecycle (id, kind, market, ts, winning_asset_id, winning_outcome)
SELECT toFixedString(lower(hex(MD5(concat('r', market)))), 32), 'market_resolved', market, end_ts, any(asset_id), 'Yes'
FROM (SELECT * FROM pm.t WHERE done ORDER BY t) GROUP BY market, end_ts""", quiet=True)
    ask("""
INSERT INTO pm.lifecycle (id, kind, market, ts, assets_ids, outcomes)
SELECT toFixedString(lower(hex(MD5(concat('n', market)))), 32), 'new_market', market, end_ts, groupArray(asset_id), ['Yes', 'No'] FROM pm.t GROUP BY market, end_ts""", quiet=True)
    started = time.time()
    price = "toUInt32(200000 + cityHash64(asset_id) % 600000)"
    ask(f"""
INSERT INTO pm.liquidity_1h (market, asset_id, at, synced, bid, bid_size, ask, ask_size, bid_levels, ask_levels, mid, spread,
  bid_depth_1c, ask_depth_1c, bid_depth_5c, ask_depth_5c, bid_depth_10c, ask_depth_10c, bid_notional_5c, ask_notional_5c, last_trade, last_trade_ts, trades, volume, volume_usd)
SELECT market, asset_id, last_ms - h * 3600000, true, {price}, r % 1000, {price} + 10000, r % 900, 20, 20, {price} + 5000, 10000,
  r % 1000, r % 900, r % 5000, r % 4900, r % 10000, r % 9900, r % 3000, r % 2900, {price}, last_ms - h * 3600000 - r % 100000, r % 3, r % 100, r % 50
FROM (SELECT market, asset_id, last_ms, h, cityHash64(t, h) AS r FROM pm.t ARRAY JOIN range(toUInt64(life)) AS h)
WHERE last_ms - h * 3600000 > toUnixTimestamp64Milli(now64(3)) - {hours} * 3600000""", quiet=True, max_partitions_per_insert_block=1000)
    print(f"liquidity_1h filled in {time.time() - started:.0f} s", flush=True)
    started = time.time()
    ask(f"""
INSERT INTO pm.books_15m (market, asset_id, at, epoch, seq, bids, asks, bid_levels, ask_levels)
SELECT market, asset_id, last_ms - q * 900000, 'e', q,
  arrayMap(i -> ({price} - i * 10000, toFloat64((r + i * 37) % 1000)), range(17)), arrayMap(i -> ({price} + 10000 + i * 10000, toFloat64((r + i * 41) % 900)), range(17)), 17, 17
FROM (SELECT market, asset_id, last_ms, q, cityHash64(t, intDiv(q, 3)) AS r FROM pm.t ARRAY JOIN range(toUInt64(life * 4)) AS q)
WHERE last_ms - q * 900000 > toUnixTimestamp64Milli(now64(3)) - {book_days} * 86400000""", quiet=True, max_partitions_per_insert_block=1000)
    print(f"books_15m filled in {time.time() - started:.0f} s", flush=True)
    print(ask("""SELECT table, sum(rows) AS rows, formatReadableSize(sum(data_compressed_bytes)) AS on_disk,
        formatReadableSize(sum(data_uncompressed_bytes)) AS in_memory, count() AS parts
        FROM system.parts WHERE database = 'pm' AND active GROUP BY table ORDER BY table FORMAT PrettyCompactMonoBlock""", quiet=True))

    [copy] = [s for s in schema_statements() if "MATERIALIZED VIEW IF NOT EXISTS pm.keep_books_before_end" in s]
    copy = copy[copy.index("\nAS\n") + 4 :]
    better = copy.replace(
        ")\nSELECT\n    w.asset_id AS asset_id,",
        "),\nthere AS (SELECT asset_id, at FROM pm.books_15m WHERE (asset_id, at) IN (SELECT asset_id, at FROM wanted))\nSELECT\n    w.asset_id AS asset_id,",
        1,
    ).replace("WHERE (asset_id, at) IN (SELECT asset_id, at FROM wanted)\n) AS b", "WHERE (asset_id, at) IN (SELECT asset_id, at FROM there)\n) AS b")
    assert better.count("FROM there") == 1 and better != copy
    # As in an ordinary hour: everything but the last hour's is kept already
    ask("INSERT INTO pm.books_before_end (asset_id, hours_before, at, end_ts, market, epoch, seq, bids, asks, bid_levels, ask_levels) " + copy, quiet=True)
    print("kept so far", ask("SELECT count() FROM pm.books_before_end", quiet=True), flush=True)
    hour = "toUnixTimestamp64Milli(now64(3)) - 3600000"
    ask(f"ALTER TABLE pm.books_before_end DELETE WHERE at > {hour} SETTINGS mutations_sync = 2", quiet=True)
    print("left to keep in an hour", ask(f"SELECT count() FROM ({copy})", quiet=True))
    for threads in (4, 1):
        print(f"the hourly copy as it is, {threads} thread(s)")
        for _ in range(2):
            ask(copy + " FORMAT Null", max_threads=threads)
        print(f"asking first which books are there, {threads} thread(s)")
        for _ in range(2):
            ask(better + " FORMAT Null", max_threads=threads)
    want = ask(f"SELECT count(), sum(cityHash64(*)) FROM ({copy})", quiet=True)
    print("same rows:", want == ask(f"SELECT count(), sum(cityHash64(*)) FROM ({better})", quiet=True), want)

    print("and as ClickHouse runs it by itself, once the new schema is on top of the old one")
    lines = [line for line in open("bench/new-schema.sql").read().splitlines() if not line.lstrip().startswith("--")]
    for statement in filter(None, map(str.strip, "\n".join(lines).split(";"))):
        ch.query(statement)
    print(ask("SHOW CREATE TABLE pm.keep_books_before_end FORMAT TSVRaw", quiet=True)[-150:])
    print("same rows:", want == ask("SELECT count(), sum(cityHash64(*)) FROM pm.books_to_keep", quiet=True))
    before = int(ask("SELECT count() FROM pm.books_before_end", quiet=True))
    ask("SYSTEM START VIEW pm.keep_books_before_end", quiet=True)
    ask("SYSTEM REFRESH VIEW pm.keep_books_before_end", quiet=True)
    ask("SYSTEM WAIT VIEW pm.keep_books_before_end", quiet=True)
    print(ask("SELECT status, last_success_duration_ms, exception FROM system.view_refreshes WHERE view = 'keep_books_before_end' FORMAT Vertical", quiet=True))
    print("copied", int(ask("SELECT count() FROM pm.books_before_end", quiet=True)) - before)

    print("the one query, every resolved market of 35 days")
    for _ in range(2):
        ask("SELECT * FROM pm.resolved_markets FORMAT Null", max_memory_usage=LIMIT)
    print("the one query, soccer a week before")
    ask("SELECT * FROM pm.resolved_markets WHERE hours_before = 168 AND question LIKE 'Will % win on 20%' FORMAT Null", max_memory_usage=LIMIT)
    print(ask("""SELECT hours_before, count() AS rows, uniqExact(market) AS markets, countIf(shown IS NOT NULL) AS with_a_price, countIf(levels_time IS NOT NULL) AS with_the_book
        FROM pm.resolved_markets GROUP BY hours_before ORDER BY hours_before FORMAT PrettyCompactMonoBlock""", quiet=True))


if __name__ == "__main__":
    sys.exit(main())

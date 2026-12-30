#!/usr/bin/env bash
# What this server has stored, in counts: how complete each day is, and what the thin-books
# analysis will find. The Server workflow runs it once you approve (`data`, infra/README.md).
# By hand, from the checkout:
#
#   infra/vm/data.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

ask() { # a title, then the SQL
  printf '\n%s\n' "$1"
  # shellcheck disable=SC2016 # the container's own shell fills these in
  docker compose exec -T clickhouse sh -c \
    'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --format PrettyCompactMonoBlock' <<<"$2"
}

ask "How much of each day (UTC) each lane lost (pm.lost_time). books_out_of_date: the seconds that
connections were cut, of all the seconds they had. all_down: every connection at once. cut_behind: cut
because they had fallen behind. late: updates that came over 5 seconds after Polymarket's own time" "
SELECT
    day, lane, seconds, round(connections, 1) AS connections, round(seconds_lost) AS seconds_lost,
    round(out_of_date * 100, 3) AS books_out_of_date_pct, round(seconds_down, 1) AS all_down_seconds,
    cut_behind, round(late * 100, 2) AS late_pct
FROM pm.lost_time ORDER BY day, lane"

ask "What each lane received and stored on each of the last days (UTC; pm.coverage_daily)" "
SELECT
    day, lane, frames, gaps, tob_rows AS top_of_book, trades_rows AS trades, depth_1m_rows AS depth_1m,
    books_15m_rows AS books_15m, liquidity_1h_rows AS liquidity_1h, _counted AS counted_at
FROM pm.coverage_daily FINAL WHERE day >= toDate(now('UTC')) - 7 ORDER BY day, lane"

ask "Why connections closed over those days, and for how long each one was out: from the last thing
it received until it was subscribed again. most_on_one: the five connections it happened to most" "
SELECT
    reason, count() AS gaps, round(quantileExact(0.5)(seconds), 1) AS usual_seconds,
    round(max(seconds), 1) AS longest_seconds, round(sum(seconds)) AS all_seconds,
    uniqExact(conn) AS connections,
    arraySlice(arrayReverseSort(mapValues(sumMap(map(assumeNotNull(conn), 1)))), 1, 5) AS most_on_one
FROM pm.gaps FINAL
WHERE kind = 'session' AND toDate(fromUnixTimestamp64Nano(assumeNotNull(from_ns), 'UTC')) >= toDate(now('UTC')) - 7
GROUP BY reason ORDER BY gaps DESC"

ask "Every token's book on the hour, by day (UTC; pm.liquidity_1h, kept for good). live: its connection
was up at that moment" "
SELECT
    day, sum(books) AS rows, count() AS hours, max(books) AS most_tokens,
    round(sum(live) / sum(books) * 100, 2) AS live_pct,
    round(min(live / books) * 100, 2) AS worst_hour_pct, argMin(hour, live / books) AS worst_hour
FROM
(
    SELECT
        toDate(fromUnixTimestamp64Milli(at, 'UTC')) AS day, toHour(fromUnixTimestamp64Milli(at, 'UTC')) AS hour,
        count() AS books, countIf(synced) AS live
    FROM pm.liquidity_1h FINAL GROUP BY at
)
GROUP BY day HAVING day >= toDate(now('UTC')) - 7 ORDER BY day"

ask "Resolved markets, by how long before their scheduled end the book is from (pm.resolved_markets,
the one query the analysis starts from), and soccer's \"Will X win on DATE?\" among them" "
SELECT
    hours_before,
    uniqExact(market) AS resolved, uniqExactIf(market, won) AS with_a_winner,
    uniqExactIf(market, shown IS NOT NULL) AS with_a_price_then,
    uniqExactIf(market, levels_time IS NOT NULL) AS with_the_full_book_then,
    uniqExactIf(market, question LIKE 'Will % win on 20%') AS soccer_resolved,
    uniqExactIf(market, question LIKE 'Will % win on 20%' AND shown IS NOT NULL) AS soccer_with_a_price_then
FROM pm.resolved_markets GROUP BY hours_before ORDER BY hours_before DESC"

ask "Soccer matches whose order books are in the store, by the markets they're from (pm.soccer_markets)" "
SELECT if(what = '', 'any of them', what) AS markets, matches, kicked_off
FROM
(
    SELECT
        if(kind = 'moneyline', 'match winners', 'totals, spreads, team totals, first-half totals') AS what,
        uniqExact(match) AS matches, uniqExactIf(match, end_ts < toUnixTimestamp64Milli(now64(3))) AS kicked_off
    FROM pm.soccer_markets WHERE asset_id IN (SELECT asset_id FROM pm.liquidity_1h)
    GROUP BY what WITH ROLLUP
)
ORDER BY matches"

ask "What markets paid, by the day they resolved (UTC). listed: looked up once the market has closed.
announced: on the market channel, which capture asked for until 2026-12-25 (ADR 0029). paid_otherwise:
no side won, such as a match that was called off" "
SELECT
    toDate(fromUnixTimestamp64Milli(resolved_ts, 'UTC')) AS day,
    count() AS resolved, countIf(announced AND listed) AS announced_and_listed,
    countIf(listed AND NOT announced) AS only_listed, countIf(announced AND NOT listed) AS only_announced,
    countIf(listed AND winner IS NULL) AS paid_otherwise,
    countIf(announced AND listed AND announced_winner != winner) AS different_winner
FROM
(
    SELECT
        market, max(kind = 'market_resolved') AS announced, max(kind = 'market_closed') AS listed,
        anyIf(winning_asset_id, kind = 'market_closed') AS winner,
        anyIf(winning_asset_id, kind = 'market_resolved') AS announced_winner,
        assumeNotNull(min(ts)) AS resolved_ts
    FROM pm.lifecycle FINAL WHERE kind IN ('market_resolved', 'market_closed') GROUP BY market
)
GROUP BY day HAVING day >= toDate(now('UTC')) - 7 ORDER BY day"

ask "What the tables take on the disk. first and last: the partitions there are (a day, a month or all).
Kept for good: trades, liquidity_1h, books_before_end, lifecycle, outcomes, gaps and the two coverage ones" "
SELECT
    p.table AS table, sum(p.rows) AS rows, round(sum(p.bytes_on_disk) / 1e9, 3) AS gb,
    round(sum(p.bytes_on_disk) / sum(p.rows), 1) AS bytes_a_row, min(p.partition) AS first, max(p.partition) AS last
FROM system.parts AS p WHERE p.database = 'pm' AND p.active GROUP BY table ORDER BY gb DESC"

printf '\nThe backups next to them (GB, the week'"'"'s full one and the days since): '
docker compose exec -T clickhouse du -s --block-size=1MB /var/lib/clickhouse/backups </dev/null |
  awk '{printf "%.3f\n", $1 / 1000; n++} END {if (!n) print "none"}' || true
df -B 1GB --output=size,used,avail,pcent / | awk 'NR == 2 {print "The whole disk: " $2 " of " $1 " GB used (" $4 ")"}'

# Against Polymarket's list of what's coming, its price history, and its list of what closed yesterday
for check in soccer prices missed; do
  printf '\n'
  docker compose exec -T sink python -m "pmrt.$check" || echo "Couldn't compare with Polymarket."
done

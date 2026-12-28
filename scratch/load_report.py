"""What the load test did, in counts."""

import json
import re
import subprocess
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

compose = ["docker", "compose", "--profile", "monitoring", "--profile", "lanes"]


def run(*args):
    return subprocess.run([*compose, *args], check=True, capture_output=True, text=True).stdout


added = datetime.strptime(Path("out/added-at").read_text().strip(), "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
start = added + timedelta(minutes=10)
hours = (datetime.now(UTC) - start).total_seconds() / 3600
found = json.loads(run("exec", "-T", "alertlog", "python", "-m", "pmrt.hostreport", "--start", start.strftime("%Y-%m-%dT%H:%MZ"), "--hours", f"{hours:.2f}"))
print("== from ten minutes after they were added:", start, f"{hours:.2f} h")
for key in ("frames_a_second", "how_late_updates_arrive", "cores", "seconds_after_capture_received_it", "gaps", "capture_buffer", "least_memory_available_gb", "minutes_alerts_fired", "the_broker", "disk_used_gb"):
    print(json.dumps({key: found.get(key)}))
first = json.loads(run("exec", "-T", "alertlog", "python", "-m", "pmrt.hostreport", "--start", added.strftime("%Y-%m-%dT%H:%MZ"), "--hours", "0.3"))
print("== the first 18 minutes, with the listing that added them")
for key in ("frames_a_second", "seconds_after_capture_received_it", "gaps", "capture_buffer"):
    print(json.dumps({key: first.get(key)}))

unit = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}
memory, cpu = defaultdict(list), defaultdict(list)
for line in Path("out/stats.tsv").read_text().splitlines():
    at, name, percent, used = line.split("\t")
    if float(at) < start.timestamp():
        continue
    size, kind = re.match(r"([\d.]+)(\w+)", used).groups()
    memory[name].append(float(size) * unit[kind] / 2**20)
    cpu[name].append(float(percent.rstrip("%")))
print("== memory and CPU by container: MB usual and most, % of a core usual")
for name in sorted(memory, key=lambda n: -max(memory[n])):
    m, c = sorted(memory[name]), sorted(cpu[name])
    print(f"{name:<28} {m[len(m) // 2]:>7.0f} {m[-1]:>7.0f} {c[len(c) // 2]:>6.0f}%")
least = min(int(line.split()[1]) for line in Path("out/available.tsv").read_text().splitlines())
print(f"least memory available on the runner: {least / 1e6:.1f} GB")


def ask(sql):
    return subprocess.run([*compose, "exec", "-T", "clickhouse", "sh", "-c", 'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --format PrettyCompactMonoBlock'], input=sql, check=True, capture_output=True, text=True).stdout


print("== tables: rows and bytes, all of the run")
print(ask("SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes, round(bytes / rows, 1) AS bytes_a_row, count() AS parts FROM system.parts WHERE database = 'pm' AND active GROUP BY table ORDER BY bytes DESC"))
print("== rows by kind of market: the rows an hour per table, from ten minutes after they were added")
since = int(start.timestamp() * 1000)
print(ask(f"""
WITH {since} AS since, (toUnixTimestamp64Milli(now64(3)) - since) / 3600000 AS hours,
  names AS (SELECT asset_id, multiIf(kind IN ('totals','spreads','soccer_team_totals','first_half_totals'), 'the four', kind = 'moneyline' AND outcome IN ('Yes','No'), 'match winners', kind LIKE 'soccer%' OR kind LIKE 'both_teams%' OR kind LIKE '%corners%', 'soccer, other kinds', 'the rest') AS what FROM pm.outcomes FINAL)
SELECT what, uniqExact(asset_id) AS tokens, stored, round(count() / hours) AS rows_an_hour FROM
(
  SELECT toString(asset_id) AS asset_id, 'tob' AS stored FROM pm.tob WHERE ts >= since
  UNION ALL SELECT toString(asset_id), 'depth_1m' FROM pm.depth_1m WHERE minute >= since
  UNION ALL SELECT toString(asset_id), 'books_15m' FROM pm.books_15m WHERE at >= since
  UNION ALL SELECT toString(asset_id), 'liquidity_1h' FROM pm.liquidity_1h WHERE at >= since
  UNION ALL SELECT toString(asset_id), 'trades' FROM pm.trades WHERE ts >= since
) AS r INNER JOIN names USING asset_id GROUP BY what, stored ORDER BY stored, what"""))
print("raw topic bytes on disk:", subprocess.run([*compose, "exec", "-T", "redpanda", "bash", "-c", "du -sbc /var/lib/redpanda/data/kafka/pm.raw.v1* | tail -n 1 | cut -f1"], check=True, capture_output=True, text=True).stdout.strip())
print("== the store against Polymarket's list, and its history")
print(run("exec", "-T", "sink", "python", "-m", "pmrt.soccer"))

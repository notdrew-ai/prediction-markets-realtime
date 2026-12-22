#!/usr/bin/env python3
"""Film the dashboards for the demo video, from a running stack (the demo workflow).

Every frame is a real screenshot of Grafana in Chrome, on live data:

- **overview**: the Platform overview while it refreshes every 5 seconds, in real time:
  each frame shows until the next one was taken, so the clip plays at the speed it happened;
- **markets**: the Markets dashboard, one input at a time: a pointer drawn in the page moves
  over the price chart (Grafana draws its own tooltip at each step), then clicks another
  market in the table, and the frames run in real time while Grafana loads it.

The window is taller than each dashboard, as for the screenshots, so Grafana draws every
panel and nothing scrolls; the video's camera moves over the tall frames afterwards. Each
clip is saved as an H.264 file at 30 frames a second, with meta.json: where each panel is,
when each step happened, anything that went wrong, and the numbers the captions quote, read
from Prometheus and ClickHouse with the dashboards' own queries.

    GRAFANA_ADMIN_PASSWORD=... CLICKHOUSE_USER=... CLICKHOUSE_PASSWORD=... \\
        uv run --no-project --with playwright==1.66.1 python scripts/demo_capture.py --out out/demo
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import os
import shutil
import subprocess
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright
from screenshots import DASHBOARDS, wait_for_grafana, window_height

WIDTH, SCALE, FPS = 1600, 2, 30  # as wide as the screenshots, so no panel title is cut short
FFMPEG = shutil.which("ffmpeg") or "ffmpeg"

# A pointer and a click ring drawn by the page itself, so the screenshots show them
# (headless Chrome draws no cursor), and Grafana's menu closed: from 1440 px wide it would
# open docked by default, beside the panels.
INIT_JS = """(() => {
  try {
    localStorage.setItem('grafana.navigation.docked', 'false');
    localStorage.setItem('grafana.navigation.open', 'false');
  } catch (e) {}
  if (window.__demo) return;
  window.__demo = {x: -100, y: -100};
  const install = () => {
    const ring = document.createElement('div');
    ring.style.cssText = 'position:fixed;left:0;top:0;width:0;height:0;border-radius:50%;' +
      'z-index:2147483646;pointer-events:none;border:3px solid #ffb800;opacity:0';
    const arrow = document.createElement('div');
    arrow.style.cssText = 'position:fixed;left:0;top:0;width:28px;height:28px;' +
      'z-index:2147483647;pointer-events:none;transform:translate(-100px,-100px)';
    arrow.innerHTML = '<svg width="28" height="28" viewBox="0 0 28 28"><path ' +
      'd="M3 2 L3 22 L8.5 16.8 L12.3 25.5 L16 23.9 L12.3 15.3 L20 15.3 Z" fill="white" ' +
      'stroke="black" stroke-width="1.6" stroke-linejoin="round"/></svg>';
    document.documentElement.append(ring, arrow);
    window.addEventListener('mousemove', (e) => {
      window.__demo = {x: e.clientX, y: e.clientY};
      arrow.style.transform = `translate(${e.clientX - 3}px, ${e.clientY - 2}px)`;
    }, true);
    window.__demoRing = (p) => {
      const {x, y} = window.__demo, d = 12 + 56 * p;
      ring.style.width = ring.style.height = d + 'px';
      ring.style.transform = `translate(${x - d / 2}px, ${y - d / 2}px)`;
      ring.style.opacity = String(p >= 1 ? 0 : 1 - p);
    };
  };
  document.readyState === 'loading' ? document.addEventListener('DOMContentLoaded', install) : install();
})();"""

# Every panel's place on the page, in CSS pixels: its title, the text it shows (a stat's
# number), and for charts the plot area (uPlot's overlay), and for tables each link
PANELS_JS = """() => {
  const box = (e) => { const r = e.getBoundingClientRect(); return [r.x, r.y, r.width, r.height]; };
  const header = 'data-testid Panel header ';
  let els = [...document.querySelectorAll('[data-viz-panel-key]')];
  if (!els.length) els = [...document.querySelectorAll(`section[data-testid^="${header}"]`)];
  return els.map((el) => {
    const over = el.querySelector('.u-over');
    const id = (el.matches(`[data-testid^="${header}"]`) ? el
      : el.querySelector(`[data-testid^="${header}"]`))?.getAttribute('data-testid') || '';
    return {
      title: (el.querySelector('h2')?.innerText || id.slice(header.length)).trim(),
      text: el.innerText.trim().slice(0, 300),
      box: box(el),
      plot: over ? box(over) : null,
      links: [...el.querySelectorAll('a[href]')]
        .map((a) => ({text: a.innerText.trim(), href: a.getAttribute('href'), box: box(a)}))
        .filter((l) => l.text && l.box[2] > 0 && l.box[3] > 0),
    };
  });
}"""

SETTLE_JS = "() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
# What the named panels show now (a stat's number), by title
READ_JS = """(titles) => Object.fromEntries([...document.querySelectorAll('[data-viz-panel-key]')]
  .map((el) => [(el.querySelector('h2')?.innerText || '').trim(), el.innerText.trim().slice(0, 120)])
  .filter(([title]) => titles.includes(title)))"""
STATS = ["Frames in", "Connections open", "Normalizer behind", "Rows stored", "Alerts firing", "Disk used"]
LINK_AT_JS = "([x, y]) => document.elementFromPoint(x, y)?.closest('a')?.getAttribute('href') || null"

# The numbers on the dashboards' stat panels, with the same queries, and a few more
PROMQL = {
    "frames_per_second": "pmrt:capture_frames:rate1m",
    "connections_open": "sum(pmrt_capture_connections_open)",
    "normalizer_behind_seconds": "pmrt:normalizer_behind:seconds",
    "rows_stored_per_second": "sum(pmrt:sink_rows:rate1m)",
    "alerts_firing": 'count(ALERTS{alertstate="firing", alertname!="Watchdog"}) or vector(0)',
    "disk_used_ratio": "max(pmrt:disk_used:ratio)",
    "lanes_up": 'count(up{job="capture"} == 1)',
    "receive_to_broker_p99_seconds": "pmrt:capture_delivery_seconds:p99",
    "receive_to_processed_p99_seconds": "pmrt:normalizer_receive_to_processed_seconds:p99",
    "cpu_cores": "pmrt:process_cpu:cores",
}
SQL = {  # {since}: the dashboards' time range
    "markets_named": "SELECT uniqExact(market) AS v FROM pm.outcomes FINAL WHERE market != ''",
    "markets_traded": "SELECT uniqExact(market) AS v FROM pm.trades FINAL WHERE {since}",
    "trades": "SELECT count() AS v FROM pm.trades FINAL WHERE {since}",
    "usdc_traded": "SELECT sum(price * size) / 1e6 AS v FROM pm.trades FINAL WHERE {since}",
    "rows_in_clickhouse": "SELECT sum(rows) AS v FROM system.parts WHERE database = 'pm' AND active",
}
# How much each market's charts have to show in the range: the minutes in which its best
# price or size changed, how far an outcome's price moved, and the minutes with a spread
MOVES = """SELECT market, max(swing) AS swing, max(minutes) AS minutes FROM (
    SELECT market, asset_id, (max(bid + ask) - min(bid + ask)) / 2e6 AS swing,
        uniqExact(intDiv(ts, 60000)) AS minutes
    FROM pm.tob WHERE {since} AND bid IS NOT NULL AND ask IS NOT NULL
    GROUP BY market, asset_id
) GROUP BY market"""
SPREADS = """SELECT market, uniqExact(minute) AS minutes FROM pm.depth_1m
WHERE {since_minute} AND spread IS NOT NULL GROUP BY market"""


class Clip:
    """The frames of one clip, each with how long it shows, then one H.264 file."""

    def __init__(self, page: Page, out: Path, name: str) -> None:
        self.page, self.name = page, name
        self.dir = out / f"{name}-frames"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.frames: list[list[Any]] = []  # [file name, seconds]
        self.events: list[dict[str, Any]] = []
        self.panels: dict[str, Any] = {}
        self.readings: list[tuple[int, dict[str, str]]] = []  # (frame, what the stat panels showed)

    def now(self) -> float:
        return sum(seconds for _, seconds in self.frames)

    def mark(self, event: str, **detail: Any) -> None:
        self.events.append({"event": event, "t": round(self.now(), 3), **detail})

    def shot(self, seconds: float = 1 / FPS) -> None:
        name = f"f{len(self.frames):05d}.jpg"
        self.page.screenshot(path=str(self.dir / name), type="jpeg", quality=92, caret="hide")
        self.frames.append([name, seconds])

    def hold(self, seconds: float) -> None:
        self.frames[-1][1] += seconds

    def live(
        self, max_s: float, done: Callable[[], bool] | None = None, min_s: float = 0.0, read: bool = False
    ) -> None:
        """Real time: frames as fast as screenshots go, each shown until the next was taken,
        for max_s seconds, or until done() says so (asked from min_s on). With read, what
        the stat panels show is kept with each frame, so a caption can quote the screen."""
        first, stamps, started = len(self.frames), [], time.monotonic()
        while True:
            stamps.append(time.monotonic())
            self.shot(0.0)
            if read:
                self.readings.append((len(self.frames) - 1, self.page.evaluate(READ_JS, STATS)))
            elapsed = time.monotonic() - started
            if elapsed >= max_s or (done is not None and elapsed >= min_s and done()):
                break
        stamps.append(time.monotonic())
        for i in range(len(stamps) - 1):
            self.frames[first + i][1] = stamps[i + 1] - stamps[i]

    def geometry(self, state: str) -> list[dict[str, Any]]:
        self.panels[state] = self.page.evaluate(PANELS_JS)
        return self.panels[state]

    def encode(self, out: Path) -> Path:
        listing = self.dir / "frames.ffconcat"
        lines = ["ffconcat version 1.0"]
        for name, seconds in self.frames:
            lines += [f"file '{name}'", f"duration {max(seconds, 1 / FPS):.4f}"]
        lines.append(f"file '{self.frames[-1][0]}'")  # the concat demuxer ignores the last duration
        listing.write_text("\n".join(lines) + "\n")
        video, part = out / f"{self.name}.mp4", out / f"{self.name}.part.mp4"
        subprocess.run(  # noqa: S603 (our own arguments)
            [
                FFMPEG, "-loglevel", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(listing),
                "-vf", f"fps={FPS},format=yuv420p", "-c:v", "libx264", "-preset", "veryfast",
                "-crf", "14", "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(part),
            ],
            check=True,
        )  # fmt: skip
        part.replace(video)
        return video

    def meta(self) -> dict[str, Any]:
        starts = [0.0]
        for _, seconds in self.frames:
            starts.append(starts[-1] + seconds)
        readings = [{"t": round(starts[i], 3), "shown": shown} for i, shown in self.readings]
        return {"seconds": round(self.now(), 3), "frames": len(self.frames), "events": self.events,
                "panels": self.panels, "readings": readings}  # fmt: skip


class Queries:
    """Grafana's queries in flight, so a step can wait until every panel has its data."""

    def __init__(self, page: Page) -> None:
        self.open: set[Any] = set()
        self.started, self.changed = 0, time.monotonic()
        page.on("request", self._start)
        page.on("requestfinished", self._end)
        page.on("requestfailed", self._end)

    def _start(self, request: Any) -> None:
        if "/api/ds/query" in request.url:
            self.open.add(request)
            self.started += 1
            self.changed = time.monotonic()

    def _end(self, request: Any) -> None:
        if request in self.open:
            self.open.discard(request)
            self.changed = time.monotonic()

    def quiet_s(self) -> float:
        return 0.0 if self.open else time.monotonic() - self.changed

    def settle(self, page: Page, quiet_s: float = 1.0, timeout_s: float = 90.0) -> None:
        deadline = time.monotonic() + timeout_s
        while self.quiet_s() < quiet_s:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{len(self.open)} queries still running after {timeout_s:.0f} s")
            page.wait_for_timeout(100)


def glide(clip: Clip, start: tuple[float, float], end: tuple[float, float], seconds: float) -> None:
    """Move the pointer from start to end, eased, one frame per step."""
    steps = max(2, round(seconds * FPS))
    for i in range(1, steps + 1):
        u = i / steps
        u = u * u * (3 - 2 * u)
        clip.page.mouse.move(start[0] + (end[0] - start[0]) * u, start[1] + (end[1] - start[1]) * u)
        clip.page.evaluate(SETTLE_JS)
        clip.shot()


def ring(clip: Clip, progress: float) -> None:
    with contextlib.suppress(PlaywrightError):  # a full page load would take the ring with it
        clip.page.evaluate(f"window.__demoRing && window.__demoRing({progress})")


def panel(panels: list[dict[str, Any]], title: str) -> dict[str, Any]:
    for p in panels:
        if p["title"] == title:
            return p
    raise LookupError(f"no panel titled {title!r} among {[p['title'] for p in panels]}")


def market_of(href: str) -> str | None:
    return (urllib.parse.parse_qs(urllib.parse.urlsplit(href).query).get("var-market") or [None])[0]


def get_json(url: str, headers: dict[str, str] | None = None, data: bytes | None = None) -> Any:
    request = urllib.request.Request(url, data=data, headers=headers or {})  # noqa: S310 (our own services)
    with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
        return json.load(response)


class Sources:
    """Prometheus and ClickHouse, for the numbers the captions quote."""

    def __init__(self, prometheus: str, clickhouse: str, minutes: float) -> None:
        self.prometheus, self.clickhouse = prometheus, clickhouse
        user = os.environ.get("CLICKHOUSE_USER", "pmrt")
        secret = os.environ.get("CLICKHOUSE_PASSWORD", "")
        self.auth = "Basic " + base64.b64encode(f"{user}:{secret}".encode()).decode()
        self.minutes = float(minutes)
        start = f"toUnixTimestamp64Milli(now64(3) - INTERVAL {self.minutes:g} MINUTE)"
        self.since, self.since_minute = f"ts >= {start}", f"minute >= {start}"

    def promql(self, expr: str) -> Any:
        url = f"{self.prometheus}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
        values = get_json(url)["data"]["result"]
        if len(values) == 1 and not {k for k in values[0]["metric"] if k != "__name__"}:
            return float(values[0]["value"][1])
        return [{"labels": v["metric"], "value": float(v["value"][1])} for v in values] or None

    def sql(self, query: str) -> list[dict[str, Any]]:
        body = (query.format(since=self.since, since_minute=self.since_minute) + "\nFORMAT JSON").encode()
        return get_json(self.clickhouse, {"Authorization": self.auth}, body)["data"]

    def stats(self) -> dict[str, Any]:
        """PROMQL and SQL, read now: a number that can't be read is None, never a guess."""
        out: dict[str, Any] = {"read_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        for key, expr in PROMQL.items():
            try:
                out[key] = self.promql(expr)
            except (OSError, ValueError, KeyError, IndexError) as exc:
                out[key] = None
                print(f"couldn't read {key}: {exc!r}")
        for key, query in SQL.items():
            try:
                value = self.sql(query)[0]["v"]
                out[key] = float(value) if value is not None else None
            except (OSError, ValueError, KeyError, IndexError) as exc:
                out[key] = None
                print(f"couldn't read {key}: {exc!r}")
        return out

    def richness(self) -> dict[str, dict[str, float]]:
        out = {
            r["market"]: {"swing": float(r["swing"]), "minutes": float(r["minutes"]), "spread_minutes": 0.0}
            for r in self.sql(MOVES)
        }
        for r in self.sql(SPREADS):
            if r["market"] in out:
                out[r["market"]]["spread_minutes"] = float(r["minutes"])
        return out


def pick(
    markets: list[str], rich: dict[str, dict[str, float]], minutes: float, other_than: set[str]
) -> str | None:
    """Of these markets (in the table's order), the one whose charts have most to show: its
    book changed in most minutes of the range and it has spreads, and of those, the one
    whose price moved most. A market with no book change in the range has no price chart."""
    pool = [m for m in markets if m in rich and m not in other_than]
    full = [m for m in pool if min(rich[m]["minutes"], rich[m]["spread_minutes"]) >= 0.4 * minutes]
    if full:
        return max(full, key=lambda m: rich[m]["swing"])  # max keeps the first of equals
    return max(pool, key=lambda m: rich[m]["minutes"] + rich[m]["spread_minutes"]) if pool else None


def table_markets(panels: list[dict[str, Any]]) -> list[tuple[dict[str, Any], str]]:
    """The table's rows in sight, top down: (link, market). The table draws a row or two past
    its bottom edge, hidden, and a click there would land on something else."""
    table = panel(panels, "Most traded markets")
    bottom = table["box"][1] + table["box"][3] - 4
    rows: list[tuple[dict[str, Any], str]] = []
    for link in table["links"]:
        market = market_of(link["href"] or "")
        if market and link["box"][1] + link["box"][3] <= bottom and all(market != m for _, m in rows):
            rows.append((link, market))
    return rows


def board(uid: str) -> dict[str, Any]:
    return json.loads((DASHBOARDS / f"{uid}.json").read_text())


def film_overview(page: Page, queries: Queries, base: str, out: Path, minutes: float, live_s: float) -> Clip:
    clip = Clip(page, out, "overview")
    url = f"{base}/d/pmrt-overview?orgId=1&from=now-{minutes:g}m&to=now&refresh=5s"
    page.goto(url, wait_until="networkidle", timeout=120_000)
    queries.settle(page)
    page.wait_for_timeout(3000)
    clip.geometry("start")
    clip.mark("live")
    clip.live(live_s, read=True)
    clip.mark("end")
    return clip


def film_markets(
    page: Page, queries: Queries, sources: Sources, base: str, out: Path, minutes: float, problems: list[str]
) -> Clip:
    clip = Clip(page, out, "markets")
    # No refresh while filming (the dashboard's own is every minute): each frame takes a
    # moment, and a refresh would reorder the table under the pointer
    url = f"{base}/d/pmrt-markets?orgId=1&from=now-{minutes:g}m&to=now&refresh=1d"
    page.goto(url, wait_until="networkidle", timeout=120_000)
    queries.settle(page)
    page.wait_for_timeout(2000)
    panels = clip.geometry("first market")
    # Start on the market in the table with the most to show, if the dashboard's first pick isn't
    rich = sources.richness()
    first = pick([m for _, m in table_markets(panels)], rich, sources.minutes, set())
    if first and first != market_of(page.url):
        page.goto(f"{url}&var-market={urllib.parse.quote(first)}", wait_until="networkidle", timeout=120_000)
        queries.settle(page)
        page.wait_for_timeout(2000)
        panels = clip.geometry("first market")
    # Where the pointer waits: in the market's row header, away from every chart's tooltip
    try:
        about = panel(panels, "About this market")["box"]
        rest = (about[0] + about[2] * 0.8, about[1] - 20)
    except LookupError:
        rest = (WIDTH * 0.8, 40.0)
    page.mouse.move(*rest)
    page.evaluate(SETTLE_JS)
    shown = market_of(page.url)
    clip.mark("first market", market=shown, **rich.get(shown or "", {}))
    clip.shot(2.0)

    # Over the price chart, left to right: Grafana's tooltip gives each outcome's price
    try:
        plot = panel(panels, "Price by outcome")["plot"]
        if not plot:
            raise LookupError("the price chart has no plot area: no data?")
        y = plot[1] + plot[3] * 0.45
        start, end = (plot[0] + plot[2] * 0.08, y), (plot[0] + plot[2] * 0.96, y)
        glide(clip, rest, start, 0.9)
        clip.mark("price sweep")
        glide(clip, start, end, 3.2)
        clip.hold(0.6)
        glide(clip, end, rest, 0.7)
        clip.mark("price done")
    except LookupError as exc:
        problems.append(f"price sweep: {exc}")

    # Another market from the table: the pointer goes to it and clicks it. If that fails,
    # the clip keeps what it has and meta.json says why: nothing is staged to look like it.
    try:
        click_another(clip, queries, sources, rich, rest)
    except (LookupError, TimeoutError, OSError, ValueError, PlaywrightError) as exc:
        problems.append(f"click on another market: {exc!r}")
    return clip


def click_another(
    clip: Clip,
    queries: Queries,
    sources: Sources,
    rich: dict[str, dict[str, float]],
    rest: tuple[float, float],
) -> None:
    page = clip.page
    shown = market_of(page.url)
    rows = table_markets(clip.geometry("before click"))  # the table as it is now
    market = pick([m for _, m in rows], rich, sources.minutes, {shown or ""})
    if market is None:
        raise LookupError(f"no other market in the table has a price chart ({len(rows)} rows)")
    link = next(link for link, m in rows if m == market)
    box = link["box"]
    x, y = box[0] + min(box[2] * 0.35, 160), box[1] + box[3] / 2
    before, asked = page.url, queries.started
    glide(clip, rest, (x, y), 1.0)
    under = market_of(page.evaluate(LINK_AT_JS, [x, y]) or "")
    if under != market:
        raise LookupError(f"the pointer is on {under}, not {market}: the table changed")
    clip.mark("click", market=market, text=link["text"], **rich[market])
    for i in range(4):
        ring(clip, i / 10)
        clip.shot()
    page.mouse.click(x, y)
    for i in range(4, 11):
        ring(clip, i / 10)
        clip.shot()
    # Grafana loading the market, in real time, until its queries are done and drawn
    clip.live(15.0, done=lambda: queries.started > asked and queries.quiet_s() >= 1.2, min_s=1.5)
    if market_of(page.url) != market:
        raise LookupError(f"the click didn't open {market}: the address is {page.url} (was {before})")
    clip.hold(3.0)
    clip.geometry("second market")
    clip.mark("second market", market=market)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--grafana", default="http://127.0.0.1:3000")
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--clickhouse", default="http://127.0.0.1:8123")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--minutes", type=float, default=30, help="the time range the dashboards show")
    parser.add_argument("--live-s", type=float, default=24, help="seconds of the overview in real time")
    args = parser.parse_args(argv)
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD", "")
    if not password:
        parser.error("set GRAFANA_ADMIN_PASSWORD")
    if not shutil.which("ffmpeg"):
        parser.error("needs ffmpeg")
    auth = "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()
    wait_for_grafana(args.grafana, auth)
    args.out.mkdir(parents=True, exist_ok=True)
    sources = Sources(args.prometheus, args.clickhouse, args.minutes)
    problems: list[str] = []
    meta: dict[str, Any] = {
        "css_width": WIDTH,
        "css_to_pixels": SCALE,
        "fps": FPS,
        "minutes_shown": args.minutes,
        "stats_before": sources.stats(),
        "clips": {},
        "problems": problems,
    }

    def save() -> None:
        (args.out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")

    save()
    films: dict[str, Callable[[Page, Queries], Clip]] = {
        "overview": lambda page, q: film_overview(page, q, args.grafana, args.out, args.minutes, args.live_s),
        "markets": lambda page, q: film_markets(
            page, q, sources, args.grafana, args.out, args.minutes, problems
        ),
    }
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")  # the runner's own Chrome
        for name, film in films.items():
            context = browser.new_context(
                viewport={"width": WIDTH, "height": window_height(board(f"pmrt-{name}"))},
                device_scale_factor=SCALE,
                extra_http_headers={"Authorization": auth},
            )
            context.add_init_script(INIT_JS)
            page = context.new_page()
            try:
                clip = film(page, Queries(page))
                video = clip.encode(args.out)
            except (PlaywrightError, TimeoutError, LookupError, subprocess.CalledProcessError) as exc:
                problems.append(f"{name}: {exc!r}")
                page.screenshot(path=str(args.out / f"{name}-failed.jpg"), type="jpeg", quality=80)
            else:
                for which, frame in (("first", clip.frames[0][0]), ("last", clip.frames[-1][0])):
                    shutil.copy(clip.dir / frame, args.out / f"{name}-{which}.jpg")
                meta["clips"][name] = {"file": video.name, **clip.meta()}
                size = video.stat().st_size
                print(f"{video}: {size:,} bytes, {clip.now():.1f} s, {len(clip.frames)} frames")
            context.close()
            save()
        browser.close()
    meta["stats_after"] = sources.stats()
    save()
    print(json.dumps({k: meta[k] for k in ("stats_before", "stats_after", "problems")}, indent=2))
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())

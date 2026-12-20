#!/usr/bin/env python3
"""Pictures of the Grafana dashboards for the README, taken from a running stack.

Opens each generated dashboard in Chrome in kiosk mode (panels only), in a window tall
enough that Grafana draws every panel (it skips panels outside the window), waits for
the queries to finish, and saves one PNG per dashboard, named after its uid. The
screenshots workflow runs it after some minutes of live data.

    GRAFANA_ADMIN_PASSWORD=... uv run --with playwright==1.66.1 \\
        python scripts/screenshots.py --out out/screenshots --minutes 30
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from playwright.sync_api import sync_playwright

DASHBOARDS = Path(__file__).resolve().parent.parent / "docker/monitoring/grafana/dashboards"
ROW_PX = 30 + 8  # one unit of Grafana's grid: 30 px, plus the 8 px gap below it
WIDTH = 1600


def window_height(board: dict[str, Any]) -> int:
    """Tall enough for every panel of the dashboard, plus Grafana's own margins."""
    bottom = max(p["gridPos"]["y"] + p["gridPos"]["h"] for p in board["panels"])
    return bottom * ROW_PX + 80


def wait_for_grafana(base: str, auth: str, timeout_s: float = 180) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        request = urllib.request.Request(f"{base}/api/health", headers={"Authorization": auth})  # noqa: S310
        try:
            with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 (our own Grafana)
                if json.load(response).get("database") == "ok":
                    return
        except (OSError, urllib.error.URLError, ValueError):
            pass
        if time.monotonic() > deadline:
            raise SystemExit(f"Grafana at {base} didn't answer in {timeout_s:.0f} s")
        time.sleep(2)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--grafana", default="http://127.0.0.1:3000")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--minutes", type=int, default=30, help="the time range each picture shows")
    parser.add_argument("--settle-s", type=float, default=15, help="wait after loading, for slow panels")
    args = parser.parse_args(argv)
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD", "")
    if not password:
        parser.error("set GRAFANA_ADMIN_PASSWORD")
    auth = "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()
    wait_for_grafana(args.grafana, auth)
    args.out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")  # the runner's own Chrome
        for path in sorted(DASHBOARDS.glob("*.json")):
            board = json.loads(path.read_text())
            page = browser.new_page(
                viewport={"width": WIDTH, "height": window_height(board)},
                extra_http_headers={"Authorization": auth},
            )
            page.goto(
                f"{args.grafana}/d/{board['uid']}?orgId=1&from=now-{args.minutes}m&to=now&kiosk",
                wait_until="networkidle",
                timeout=120_000,
            )
            page.wait_for_timeout(args.settle_s * 1000)
            out = args.out / f"{board['uid']}.png"
            page.screenshot(path=out, full_page=True)
            print(f"{out}: {out.stat().st_size:,} bytes, {WIDTH} x {window_height(board)}")
            page.close()
        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Stand-ins for test-remote.sh.

    python3 stand_in.py serve 2080 docker-calls

A web server posing as ntfy, as the check outside the server and as Backblaze. As ntfy it
takes and lists messages. As the check it answers /ping/right, and its "... is DOWN" and "...
is UP" appear on the topic as soon as the stand-in docker is told to stop and start (except
on a topic called "quiet", for a phone that never hears). As Backblaze it knows two keys, one
for a single bucket and one for every bucket. It also has a capture's /metrics page: 1,000
frames and 0.05 CPU seconds more each time it's read.

    python3 stand_in.py type <answer>... -- <command>...

Runs a command in a terminal, types one answer into each of its prompts, and prints all
the terminal showed.
"""

from __future__ import annotations

import base64
import itertools
import json
import os
import pty
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ONE_BUCKET, EVERY_BUCKET = (
    ("005aaaaaaaaaaaa0000000001", "K005" + "s" * 27),
    ("005bbbbbbbbbbbb0000000002", "K005" + "m" * 27),
)


def about_key(header: str) -> dict[str, object] | None:
    """What Backblaze says about a key (b2_authorize_account), or None if it doesn't know it."""
    pair = tuple(base64.b64decode(header.removeprefix("Basic ")).decode().split(":", 1))
    if pair not in (ONE_BUCKET, EVERY_BUCKET):
        return None
    allowed = {
        "buckets": [{"id": "b1", "name": "the-bucket"}] if pair == ONE_BUCKET else None,
        "capabilities": ["listBuckets", "listFiles", "readFiles", "writeFiles", "deleteFiles"],
    }
    storage = {"allowed": allowed, "s3ApiUrl": "https://s3.us-test-005.example.com"}
    return {"apiInfo": {"storageApi": storage}, "authorizationToken": "never-shown"}


def serve(port: int, calls: Path) -> None:
    published: list[dict[str, object]] = []
    read = itertools.count(1)

    def from_the_check() -> list[dict[str, object]]:
        messages = []
        for line in calls.read_text().splitlines():  # "<unix time> <docker's arguments>"
            at, *words = line.split()
            for verb, state in (("stop", "DOWN"), ("start", "UP")):
                if verb in words:
                    messages.append({"event": "message", "time": int(at), "title": f"The server is {state}"})
        return messages

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            pass

        def answer(self, status: int, body: str) -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body.encode())))
            self.end_headers()
            self.wfile.write(body.encode())

        def do_GET(self) -> None:
            path = self.path.partition("?")[0]
            if path.endswith("/json"):
                messages = published + ([] if path.startswith("/quiet/") else from_the_check())
                self.answer(200, "".join(json.dumps(m) + "\n" for m in messages))
            elif path == "/b2api/v4/b2_authorize_account":
                about = about_key(self.headers.get("Authorization", ""))
                self.answer(200 if about else 401, json.dumps(about))
            elif path == "/metrics":
                n = next(read)
                frames = f'pmrt_capture_frames_total{{conn="l1c000"}} {1000 * n}'
                self.answer(200, f"# TYPE x counter\nprocess_cpu_seconds_total {0.05 * n}\n{frames}\n")
            else:
                self.answer(*((200, "OK") if path == "/ping/right" else (404, "not found")))

        def do_POST(self) -> None:
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            published.append({**message, "event": "message", "time": int(time.time())})
            self.answer(200, "{}")

    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


def type_into(answers: list[str], command: list[str]) -> int:
    pid, terminal = pty.fork()
    if pid == 0:
        os.execvp(command[0], command)  # noqa: S606 (the test's own command)
    shown = b""
    seen = 0
    while True:
        try:
            data = os.read(terminal, 4096)
        except OSError:  # the command ended
            break
        if not data:
            break
        shown += data
        if answers and shown[seen:].endswith(b": "):  # a prompt
            time.sleep(0.2)
            os.write(terminal, answers.pop(0).encode() + b"\n")
            seen = len(shown)
    sys.stdout.write(shown.decode(errors="replace"))
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        serve(int(sys.argv[2]), Path(sys.argv[3]))
    else:
        split = sys.argv.index("--")
        sys.exit(type_into(sys.argv[2:split], sys.argv[split + 1 :]))

"""A local fake of Polymarket's market channel, and a fake Kafka producer."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from websockets.asyncio.server import ServerConnection, serve


class FakeMarketChannel:
    """Speaks just enough of the market channel for capture's tests, through a WebSocket
    library other than capture's own.

    On a ``type: market`` subscribe it sends one snapshot frame (a JSON list of books)
    and ``updates`` price changes, answers ``PING`` with ``PONG`` (unless ``pong`` is
    off), and records every frame it receives. ``close_first`` closes the first
    session with 1001 right after its updates, like the real server's restarts.
    """

    def __init__(
        self,
        *,
        updates: int = 3,
        close_first: bool = False,
        pong: bool = True,
        script: Callable[[ServerConnection], Awaitable[None]] | None = None,
    ) -> None:
        self.updates = updates
        self.script = script  # what to do on a subscribe instead of the above
        self.close_first = close_first
        self.pong = pong
        self.sessions = 0
        self.received: list[tuple[int, str]] = []
        self.port = 0
        self._server: Any = None
        self.subscribed = asyncio.Event()

    async def __aenter__(self) -> FakeMarketChannel:
        self._server = await serve(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        self._server.close()
        await self._server.wait_closed()

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}"

    def messages(self, predicate: Callable[[dict[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
        out = []
        for _, text in self.received:
            if text == "PING":
                continue
            data = json.loads(text)
            if predicate is None or predicate(data):
                out.append(data)
        return out

    async def _handle(self, ws: ServerConnection) -> None:
        self.sessions += 1
        session = self.sessions
        async for text in ws:
            self.received.append((session, text))
            if text == "PING":
                if self.pong:
                    await ws.send("PONG")
                continue
            message = json.loads(text)
            if message.get("type") == "market" and self.script is not None:
                self.subscribed.set()
                await self.script(ws)
            elif message.get("type") == "market":
                assets = message["assets_ids"]
                books = [{"event_type": "book", "asset_id": a, "bids": [], "asks": []} for a in assets]
                await ws.send(json.dumps(books))
                for i in range(self.updates):
                    await ws.send(json.dumps({"event_type": "price_change", "market": "m", "n": i}))
                self.subscribed.set()
                if self.close_first and session == 1:
                    await ws.close(1001, "server shutting down")
                    return


class FakeMessage:
    """What a consumer gets for what a producer was given, and what the producer hears about it."""

    def __init__(self, sent: dict[str, Any], offset: int | None = 0) -> None:
        self.sent = sent
        self._offset = offset

    def offset(self) -> int | None:
        return self._offset

    def key(self) -> bytes | None:
        return self.sent.get("key")

    def value(self) -> bytes:
        return self.sent["value"]

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self.sent.get("headers")


class FakeProducer:
    """The slice of confluent_kafka.Producer that KafkaSink uses, with a tiny queue."""

    def __init__(self, capacity: int = 2) -> None:
        self.capacity = capacity
        self.queue: list[dict[str, Any]] = []
        self.delivered: list[dict[str, Any]] = []
        self.fail_next = False

    def produce(self, topic: str, **kwargs: Any) -> None:
        if len(self.queue) >= self.capacity:
            raise BufferError("queue full")
        self.queue.append({"topic": topic, **kwargs})

    def poll(self, timeout: float = 0) -> int:
        served = 0
        while self.queue:
            msg = self.queue.pop(0)
            err = "broker down" if self.fail_next else None
            self.fail_next = False
            if err is None:
                self.delivered.append(msg)
            msg["on_delivery"](err, FakeMessage(msg))
            served += 1
        return served

    def flush(self, timeout: float = 0) -> int:
        self.poll()
        return len(self.queue)

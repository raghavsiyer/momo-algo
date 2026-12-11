"""
webscan/local_server.py

The page on this PC: http://localhost:8765 serves web/ and, at /ws, a
WebSocket with the hub's document (whole on connect, then changes every
``local_flush_secs``, and at once for a new alert). No hop through
Firebase, so nothing is added to the delay on the trading PC.

Messages to the page:  {"t": "s", "d": document}  then  {"t": "p", "d": {path: value}}
Messages from it:      {"t": "hi", "v": 1}  (first, as soon as it connects: its code's version)
                       {"t": "q", "s": "NBY"}  (the Quote panel's symbol, "" for none)
                       {"t": "b", "id": "hod", "d": {...}}  (a bell menu's new settings, webscan/sounds.py)
                       {"t": "c", "s": "NBY", "i": "1m"}  (the Chart panel's stock and interval, "" for none;
                       webscan/charts.py)
Listens on 127.0.0.1 only. Each page's browser is logged when it connects, so a
page left open somewhere (and chiming) can be found.

A page that doesn't say hello with PAGE_VERSION or newer is one opened before
the code it runs was changed; it gets no alerts (HELD_FROM_OUTDATED), so it
can't chime by its own sound settings while every current page follows the
shared ones (2026-12-08: a page left open in the Claude app chimed for every
strategy). Reloading it brings it up to date.
"""

from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import threading
import time
import uuid
from pathlib import Path
from typing import Callable, Optional

from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.http11 import Request, Response

from webscan.hub import Hub, Sink

logger = logging.getLogger(__name__)

mimetypes.add_type("text/javascript", ".js")
mimetypes.add_type("text/css", ".css")
mimetypes.add_type("image/svg+xml", ".svg")

PAGE_VERSION = 1                          # web/js/transport.js PAGE_VERSION, at least
HELLO_SECS = 1.5                          # a current page says hello at once
HELD_FROM_OUTDATED = frozenset({"hod", "ru", "news"})   # the keys whose new rows chime


def held_back(path: str) -> bool:
    return path.split("/", 1)[0] in HELD_FROM_OUTDATED


def _hello(text) -> bool:
    try:
        message = json.loads(text)
        return (isinstance(message, dict) and message.get("t") == "hi"
                and int(message.get("v") or 0) >= PAGE_VERSION)
    except (TypeError, ValueError):
        return False


class LocalServer(Sink):
    def __init__(self, hub: Hub, web_dir: Path, port: int, flush_secs: float,
                 on_quote: Callable[[str, Optional[str]], None],
                 on_sounds: Optional[Callable[[str, object], None]] = None,
                 on_chart: Optional[Callable[[str, object, object], None]] = None) -> None:
        super().__init__()
        self._hub = hub
        self._web = web_dir.resolve()
        self._port = port
        self._flush = flush_secs
        self._on_quote = on_quote
        self._on_sounds = on_sounds
        self._on_chart = on_chart
        self._clients: dict[ServerConnection, str] = {}
        self._outdated: set[ServerConnection] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stop = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._serve, daemon=True, name="webscan-local").start()
        threading.Thread(target=self._pump, daemon=True, name="webscan-local-pump").start()

    def stop(self) -> None:
        self._stop.set()
        self.wake.set()

    # -- files -----------------------------------------------------------------------

    def _file(self, connection: ServerConnection, request: Request) -> Optional[Response]:
        path = request.path.split("?", 1)[0]
        if path == "/ws":
            return None
        if path.endswith("/"):
            path += "index.html"
        target = (self._web / path.lstrip("/")).resolve()
        if self._web not in target.parents and target != self._web or not target.is_file():
            return connection.respond(404, "Not found\n")
        body = target.read_bytes()
        kind = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        headers = Headers([("Content-Type", kind), ("Content-Length", str(len(body))),
                           ("Cache-Control", "no-cache")])
        return Response(200, "OK", headers, body)

    # -- sockets ------------------------------------------------------------------------

    async def _handler(self, ws: ServerConnection) -> None:
        client = "local-" + uuid.uuid4().hex[:8]
        agent = browser_name(ws.request.headers.get("User-Agent", "") if ws.request else "")
        try:
            try:
                first = await asyncio.wait_for(ws.recv(), timeout=HELLO_SECS)
            except asyncio.TimeoutError:
                first = None
            current = _hello(first)
            if not current:
                self._outdated.add(ws)
            self._clients[ws] = client
            logger.info("[webscan:local] page %s connected (%s)%s; %d open", client, agent,
                        "" if current else ", out of date: no alerts until it's reloaded", len(self._clients))
            await self._send_whole(ws, current)
            if first is not None and not current:
                self._message(client, ws, agent, first)
            async for text in ws:
                if self._message(client, ws, agent, text):
                    await self._send_whole(ws, True)
        except Exception as exc:
            logger.debug("[webscan:local] %s closed: %s", client, exc)
        finally:
            self._clients.pop(ws, None)
            self._outdated.discard(ws)
            self._on_quote(client, None)
            if self._on_chart is not None:
                self._on_chart(client, None, None)
            logger.info("[webscan:local] page %s (%s) closed; %d open", client, agent, len(self._clients))

    async def _send_whole(self, ws: ServerConnection, current: bool) -> None:
        doc = self._hub.snapshot()
        if not current:
            doc = {key: value for key, value in doc.items() if key not in HELD_FROM_OUTDATED}
        await ws.send(json.dumps({"t": "s", "d": doc}, allow_nan=False))

    def _message(self, client: str, ws: ServerConnection, agent: str, text) -> bool:
        """One message from a page; True when it's a late hello (the page is current after all)."""
        try:
            message = json.loads(text)
        except (TypeError, ValueError):
            return False
        if not isinstance(message, dict):
            return False
        kind = message.get("t")
        if kind == "hi":
            if ws in self._outdated and _hello(text):
                self._outdated.discard(ws)
                logger.info("[webscan:local] page %s (%s) is up to date after all", client, agent)
                return True
        elif kind == "q":
            self._on_quote(client, str(message.get("s") or "") or None)
        elif kind == "b" and self._on_sounds is not None:
            self._on_sounds(str(message.get("id") or ""), message.get("d"))
        elif kind == "c" and self._on_chart is not None:
            self._on_chart(client, message.get("s"), message.get("i"))
        return False

    def _serve(self) -> None:
        async def main() -> None:
            self._loop = asyncio.get_running_loop()
            async with serve(self._handler, "127.0.0.1", self._port, process_request=self._file,
                             max_size=2 ** 20, server_header=None):
                logger.info("[webscan:local] page at http://localhost:%d", self._port)
                while not self._stop.is_set():
                    await asyncio.sleep(0.5)
        try:
            asyncio.run(main())
        except OSError as exc:
            logger.error("[webscan:local] can't listen on port %d: %s", self._port, exc)

    def _pump(self) -> None:
        while not self._stop.is_set():
            self.wake.wait(self._flush)
            self.wake.clear()
            batch = self.take()
            if not batch or self._loop is None or not self._clients:
                continue
            text = json.dumps({"t": "p", "d": batch}, allow_nan=False)
            alert_lags(batch, len(self._clients))
            held = None
            for ws in list(self._clients):
                if ws in self._outdated:
                    if held is None:
                        kept = {path: value for path, value in batch.items() if not held_back(path)}
                        held = json.dumps({"t": "p", "d": kept}, allow_nan=False) if kept else ""
                    if held:
                        asyncio.run_coroutine_threadsafe(self._send(ws, held), self._loop)
                    continue
                asyncio.run_coroutine_threadsafe(self._send(ws, text), self._loop)
            time.sleep(0.02)   # an alert burst goes out as a few messages, not dozens

    @staticmethod
    async def _send(ws: ServerConnection, text: str) -> None:
        try:
            await ws.send(text)
        except Exception:
            pass


def alert_lags(batch: dict, pages: int, now_ms: Optional[float] = None) -> list[int]:
    """Logs, for each new alert in a batch going out to the pages, how long after its
    trade it was sent (webscan.log, grep "timing"); returns those delays in ms."""
    now_ms = time.time() * 1000.0 if now_ms is None else now_ms
    lags = []
    for path, value in batch.items():
        scanner, _, key = path.partition("/")
        if scanner in ("hod", "ru") and key and "/" not in key and isinstance(value, dict)                 and isinstance(value.get("t"), (int, float)):
            lag = round(now_ms - value["t"])
            lags.append(lag)
            logger.info("[webscan:local] timing %s %s %s: sent to %d page(s) %d ms after its trade",
                        scanner, value.get("st"), value.get("s"), pages, lag)
    return lags


def browser_name(agent: str) -> str:
    """A short name for a page's browser from its User-Agent ("Claude app", "Dia", "Edge"...)."""
    for mark, name in (("Claude/", "Claude app"), ("Electron/", "an Electron app"), ("Dia/", "Dia"),
                       ("Edg/", "Edge"), ("OPR/", "Opera"), ("Firefox/", "Firefox"),
                       ("Chrome/", "Chrome"), ("Safari/", "Safari")):
        if mark in agent:
            return name
    return agent[:60] or "unknown browser"

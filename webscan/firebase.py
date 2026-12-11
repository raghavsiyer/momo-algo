"""
webscan/firebase.py

Sends the hub's changes to the Firebase Realtime Database over its REST
API, and listens for which symbols the pages' Quote panels want.

Credentials: a service account key downloaded from the Firebase console
(Project settings > Service accounts > Generate new private key), saved
as ~/.scalpfeed/firebase-service-account.json. It stays out of git; the
engine is the only writer, and the database rules let only the emails
in ``allowed_emails`` read.

Traffic: changes go out once a second as one multi-path PATCH; the Top
Gainers rows, quotes and Halts rows, which change most, every ``slow_secs`` (2 s).
The free plan allows 10 GB of downloads a month.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Callable, Optional

import requests

from webscan.hub import Hub, Sink

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/firebase.database",
          "https://www.googleapis.com/auth/userinfo.email"]
SLOW_PREFIXES = ("gainers/", "quotes/", "halts/")
MAX_BACKOFF_SECS = 30.0


def email_key(email: str) -> str:
    """Database keys can't hold '.', so the rules look emails up with ',' instead."""
    return email.strip().lower().replace(".", ",")


class Rtdb:
    def __init__(self, db_url: str, key_path: Path) -> None:
        from google.oauth2 import service_account
        self.base = db_url.rstrip("/")
        self._creds = service_account.Credentials.from_service_account_file(str(key_path), scopes=SCOPES)
        self._http = requests.Session()
        self._lock = threading.Lock()

    def token(self) -> str:
        from google.auth.transport.requests import Request
        with self._lock:
            if not self._creds.valid:
                self._creds.refresh(Request())
            return self._creds.token

    def _url(self, path: str) -> str:
        return f"{self.base}/{path.strip('/')}.json" if path.strip("/") else f"{self.base}/.json"

    def patch(self, path: str, data: dict) -> None:
        r = self._http.patch(self._url(path), params={"access_token": self.token()},
                             data=json.dumps(data, allow_nan=False), timeout=15)
        if not r.ok:
            raise RuntimeError(f"PATCH {path or '/'} returned {r.status_code}: {r.text[:200]}")

    def put(self, path: str, data) -> None:
        r = self._http.put(self._url(path), params={"access_token": self.token()},
                           data=json.dumps(data, allow_nan=False), timeout=15)
        if not r.ok:
            raise RuntimeError(f"PUT {path} returned {r.status_code}: {r.text[:200]}")

    def stream(self, path: str, on_event: Callable[[str, str, object], None],
               stop: threading.Event) -> None:
        """Server-sent events for *path* until *stop*: on_event(kind, path, data)."""
        while not stop.is_set():
            try:
                with requests.get(self._url(path), params={"access_token": self.token()},
                                  headers={"Accept": "text/event-stream"}, stream=True,
                                  timeout=(10, 90)) as r:
                    if not r.ok:
                        raise RuntimeError(f"stream {path} returned {r.status_code}")
                    kind = None
                    for raw in r.iter_lines(decode_unicode=True):
                        if stop.is_set():
                            return
                        if raw is None:
                            continue
                        if raw.startswith("event:"):
                            kind = raw[6:].strip()
                        elif raw.startswith("data:") and kind:
                            if kind in ("put", "patch"):
                                body = json.loads(raw[5:].strip())
                                on_event(kind, body.get("path", "/"), body.get("data"))
                            elif kind in ("auth_revoked", "cancel"):
                                break
            except Exception as exc:
                if not stop.is_set():
                    logger.debug("[webscan:firebase] stream %s ended: %s", path, exc)
            stop.wait(2.0)


def merge_requests(current: dict, kind: str, path: str, data) -> dict:
    """A stream event on requests/<kind> (client -> its string) applied to *current*."""
    out = dict(current)
    if path == "/":
        if kind == "put":
            out = dict(data) if isinstance(data, dict) else {}
        elif isinstance(data, dict):
            out.update(data)
    else:
        key = path.strip("/").split("/")[0]
        if data is None:
            out.pop(key, None)
        else:
            out[key] = data
    return {k: v for k, v in out.items() if isinstance(v, str)}


class FirebaseSink(Sink):
    def __init__(self, hub: Hub, rtdb: Rtdb, *, fast_secs: float = 1.0, slow_secs: float = 2.0,
                 on_quote_requests: Optional[Callable[[dict], None]] = None,
                 on_sounds: Optional[Callable[[str, object], None]] = None,
                 on_chart_requests: Optional[Callable[[dict], None]] = None,
                 allowed_emails: tuple[str, ...] = ()) -> None:
        super().__init__()
        self._hub = hub
        self._db = rtdb
        self._fast = fast_secs
        self._slow = slow_secs
        self._on_quote_requests = on_quote_requests
        self._on_sounds = on_sounds
        self._on_chart_requests = on_chart_requests
        self._allowed = allowed_emails
        self._stop = threading.Event()
        self._requests: dict = {}
        self._chart_requests: dict = {}

    def start(self) -> None:
        # Start from the hub's whole document, replacing last session's (the
        # top-level nodes only: 'allowedEmails' and 'requests' are left alone).
        # Drop what's pending before copying the document, so a change made in
        # between is in both (sent twice) rather than in neither.
        with self.lock:
            self.pending.take()
        doc = self._hub.snapshot()
        first = {key: doc.get(key) for key in ("status", "gainers", "hod", "ru", "quotes", "day", "news", "newsSrc",
                                               "halts", "sounds", "sessions", "charts")}
        # The whole list, so an email taken out of allowed_emails loses access
        # at the next start (an empty list locks everyone out).
        first["allowedEmails"] = {email_key(email): True for email in self._allowed} or None
        try:
            self._db.patch("", first)
            logger.info("[webscan:firebase] connected to %s", self._db.base)
        except Exception as exc:
            logger.error("[webscan:firebase] first write failed: %s", exc)
            self.put_back(first)
        hub_sink_added = threading.Thread(target=self._run, daemon=True, name="webscan-firebase")
        hub_sink_added.start()
        if self._on_quote_requests is not None:
            threading.Thread(target=self._db.stream, daemon=True, name="webscan-firebase-requests",
                             args=("requests/quote", self._on_request_event, self._stop)).start()
        if self._on_chart_requests is not None:
            threading.Thread(target=self._db.stream, daemon=True, name="webscan-firebase-charts",
                             args=("requests/chart", self._on_chart_event, self._stop)).start()
        if self._on_sounds is not None:
            threading.Thread(target=self._db.stream, daemon=True, name="webscan-firebase-sounds",
                             args=("requests/sounds", self._on_sounds_event, self._stop)).start()

    def stop(self, final: Optional[dict] = None) -> None:
        self._stop.set()
        if final:
            try:
                self._db.patch("", final)
            except Exception as exc:
                logger.debug("[webscan:firebase] final write failed: %s", exc)

    def _on_request_event(self, kind: str, path: str, data) -> None:
        self._requests = merge_requests(self._requests, kind, path, data)
        self._on_quote_requests(dict(self._requests))

    def _on_chart_event(self, kind: str, path: str, data) -> None:
        """The Firebase site's charts: requests/chart/<client> = "NBY 1m" (webscan/charts.py)."""
        self._chart_requests = merge_requests(self._chart_requests, kind, path, data)
        self._on_chart_requests(dict(self._chart_requests))

    def _on_sounds_event(self, kind: str, path: str, data) -> None:
        """A bell menu changed on the Firebase site: requests/sounds/<panel>, written whole.
        The stream's first event holds every panel's last request; SharedSounds keeps
        whichever is newest, so an old one doesn't undo a later change made on this PC."""
        parts = [p for p in path.split("/") if p]
        if not parts and isinstance(data, dict):
            for panel, value in data.items():
                self._on_sounds(panel, value)
        elif len(parts) == 1 and data is not None:
            self._on_sounds(parts[0], data)

    def _run(self) -> None:
        last_slow = 0.0
        failures = 0
        while not self._stop.is_set():
            self._stop.wait(self._fast)
            now = time.monotonic()
            slow_due = now - last_slow >= self._slow
            if slow_due:
                batch = self.take()
                last_slow = now
            else:
                batch = self.take(lambda path: not path.startswith(SLOW_PREFIXES))
            if not batch:
                continue
            try:
                self._db.patch("", batch)
                failures = 0
            except Exception as exc:
                failures += 1
                self.put_back(batch)
                wait = min(2.0 ** failures, MAX_BACKOFF_SECS)
                if failures == 1 or wait >= MAX_BACKOFF_SECS:
                    logger.warning("[webscan:firebase] write failed (%s); retrying in %.0fs", exc, wait)
                self._stop.wait(wait)

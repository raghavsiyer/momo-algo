"""
webscan/history.py

Bars from tastytrade's Candle events, on a DXLink socket of their own and
one request at a time, as ScalpFeed's HistoryClient (Feed/HistoryClient.cs)
loads chart history. For each stock, in this order:

1. ``SYM{=1m}`` since 04:00 ET today: the high and low of day before the
   stock was watched, the last minutes' lows for the squeeze windows, and
   minute volumes for the 5-minute relative volume. Alerts wait for this.
   Its opens and closes also tell a halt's direction and resume price
   (webscan/halts.py).
2. ``SYM{=1d}`` for 400 days: the 30-day average volume, the 52-week high
   and whether it was a former momo stock (one file per stock per day in
   ~/.scalpfeed/webscan-history, so a restart doesn't load it again).
3. ``SYM{=5m}`` for 16 days: the usual volume of each 5 minutes of the day
   over the last 10 sessions (cached the same way).

A snapshot ends at its end/snip flag, 3 s after its last row, 8 s with no
row, or 45 s in all, as in HistoryClient. The server spells {=1m} as {=m},
so rows are matched on the part before the brace, and only after a row
that opens a snapshot.
"""

from __future__ import annotations

import heapq
import json
import logging
import math
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from market_data.tastytrade_stream import (
    BACKOFF_SECS, CONNECT_TIMEOUT_SECS, DXLINK_VERSION, FEED_CHANNEL, KEEPALIVE_SECS,
    TastytradeApi, _rows, _num, _int,
)
from webscan.settings import HISTORY_DIR, Settings
from webscan.state import ET, SLOT_SECS, SLOTS, positive, session_start_ms, slot_of

logger = logging.getLogger(__name__)

CANDLE_FIELDS = {"Candle": ["eventType", "eventSymbol", "eventFlags", "time",
                            "open", "high", "low", "close", "volume", "count"]}
TX_PENDING, REMOVE_EVENT, SNAPSHOT_BEGIN, SNAPSHOT_END, SNAPSHOT_SNIP = 0x01, 0x02, 0x04, 0x08, 0x10
READY_TIMEOUT_SECS = 10.0
FIRST_ROW_SECS = 8.0
QUIET_SECS = 3.0
TOTAL_SECS = 45.0

Bar = tuple[int, float, float, float, float, float, float]   # time ms, open, high, low, close, volume, trades


class CandleClient:
    """One DXLink socket for candle snapshots, used from one thread."""

    def __init__(self, api: TastytradeApi, connect: Optional[Callable[[str], Any]] = None) -> None:
        self._api = api
        self._connect = connect
        self._ws = None
        self._layout = list(CANDLE_FIELDS["Candle"])
        self._last_sent = 0.0

    def close(self) -> None:
        ws, self._ws = self._ws, None
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass

    def _send(self, message: dict) -> None:
        self._ws.send(json.dumps(message))
        self._last_sent = time.monotonic()

    def _open(self) -> None:
        connect = self._connect
        if connect is None:
            from websockets.sync.client import connect as ws_connect

            def connect(url: str):
                return ws_connect(url, open_timeout=CONNECT_TIMEOUT_SECS, ping_interval=None,
                                  close_timeout=2, max_size=None)
        token = self._api.quote_token()
        if not token.is_real_time:
            raise RuntimeError(f"tastytrade feed level is {token.level!r}, not real time")
        self._ws = connect(token.url)
        self._send({"type": "SETUP", "channel": 0, "version": DXLINK_VERSION,
                    "keepaliveTimeout": 60, "acceptKeepaliveTimeout": 60})
        deadline = time.monotonic() + READY_TIMEOUT_SECS
        auth_sent = False
        while time.monotonic() < deadline:
            try:
                text = self._ws.recv(timeout=1.0)
            except TimeoutError:
                continue
            message = json.loads(text)
            kind = message.get("type")
            if kind == "AUTH_STATE":
                if message.get("state") == "UNAUTHORIZED":
                    if auth_sent:
                        raise RuntimeError("quote token refused")
                    self._send({"type": "AUTH", "channel": 0, "token": token.token})
                    auth_sent = True
                elif message.get("state") == "AUTHORIZED":
                    self._send({"type": "CHANNEL_REQUEST", "channel": FEED_CHANNEL,
                                "service": "FEED", "parameters": {"contract": "AUTO"}})
            elif kind == "CHANNEL_OPENED" and message.get("channel") == FEED_CHANNEL:
                self._send({"type": "FEED_SETUP", "channel": FEED_CHANNEL,
                            "acceptAggregationPeriod": 0, "acceptDataFormat": "COMPACT",
                            "acceptEventFields": CANDLE_FIELDS})
            elif kind == "FEED_CONFIG":
                fields = (message.get("eventFields") or {}).get("Candle")
                if isinstance(fields, list):
                    self._layout = [str(c) for c in fields]
                return
        raise RuntimeError("DXLink history socket wasn't ready in time")

    # -- a socket kept open (the Chart panel's live bars, webscan/charts.py) -------------

    @property
    def is_open(self) -> bool:
        return self._ws is not None

    @property
    def layout(self) -> list[str]:
        return self._layout

    def connect(self) -> None:
        if self._ws is None:
            self._open()

    def send(self, message: dict) -> None:
        self._send(message)

    def recv(self, timeout: float) -> Optional[dict]:
        """The next message (None after *timeout* seconds with none); the server's
        keepalives are answered here."""
        try:
            text = self._ws.recv(timeout=timeout)
        except TimeoutError:
            return None
        message = json.loads(text)
        if isinstance(message, dict) and message.get("type") == "KEEPALIVE":
            self._send({"type": "KEEPALIVE", "channel": 0})
        return message if isinstance(message, dict) else None

    def keepalive(self) -> None:
        if time.monotonic() - self._last_sent > KEEPALIVE_SECS:
            self._send({"type": "KEEPALIVE", "channel": 0})

    def load(self, candle_symbol: str, from_ms: int) -> list[Bar]:
        for attempt in range(2):
            try:
                if self._ws is None:
                    self._open()
                elif time.monotonic() - self._last_sent > KEEPALIVE_SECS:
                    self._send({"type": "KEEPALIVE", "channel": 0})
                return self._load(candle_symbol, from_ms)
            except Exception as exc:
                self.close()
                if attempt == 1:
                    raise
                logger.debug("[webscan:history] retrying %s after %s: %s",
                             candle_symbol, type(exc).__name__, exc)
        return []

    def _load(self, candle_symbol: str, from_ms: int) -> list[Bar]:
        prefix = candle_symbol[: candle_symbol.index("{") + 1]
        self._send({"type": "FEED_SUBSCRIPTION", "channel": FEED_CHANNEL, "reset": True,
                    "add": [{"type": "Candle", "symbol": candle_symbol, "fromTime": int(from_ms)}]})
        bars: dict[int, Bar] = {}
        locked: Optional[str] = None
        started = last_row = time.monotonic()
        rows = 0
        done = False
        while not done:
            now = time.monotonic()
            if rows == 0 and now - started > FIRST_ROW_SECS:
                break
            if rows and now - last_row > QUIET_SECS:
                break
            if now - started > TOTAL_SECS:
                break
            try:
                text = self._ws.recv(timeout=0.25)
            except TimeoutError:
                continue
            message = json.loads(text)
            kind = message.get("type")
            if kind == "KEEPALIVE":
                self._send({"type": "KEEPALIVE", "channel": 0})
                continue
            if kind != "FEED_DATA" or message.get("channel") != FEED_CHANNEL:
                continue
            data = message.get("data")
            if not isinstance(data, list):
                continue
            for i in range(0, len(data) - 1, 2):
                if data[i] != "Candle":
                    continue
                for raw in _rows(data[i + 1], len(self._layout)):
                    row = dict(zip(self._layout, raw))
                    symbol = row.get("eventSymbol")
                    flags = _int(row.get("eventFlags"))
                    if not isinstance(symbol, str):
                        continue
                    if locked is None:
                        if not (flags & (SNAPSHOT_BEGIN | SNAPSHOT_END | SNAPSHOT_SNIP)) \
                                or not symbol.startswith(prefix):
                            continue
                        locked = symbol
                    elif symbol != locked:
                        continue
                    rows += 1
                    last_row = time.monotonic()
                    t = _int(row.get("time"))
                    o, c = _num(row.get("open")), _num(row.get("close"))
                    if not (flags & REMOVE_EVENT) and math.isfinite(o) and math.isfinite(c):
                        v = _num(row.get("volume"))
                        n = _num(row.get("count"))
                        bars[t] = (t, o, _num(row.get("high")), _num(row.get("low")), c,
                                   v if math.isfinite(v) else 0.0, n if math.isfinite(n) else 0.0)
                    if flags & (SNAPSHOT_END | SNAPSHOT_SNIP):
                        done = True
        self._send({"type": "FEED_SUBSCRIPTION", "channel": FEED_CHANNEL, "reset": True, "add": []})
        out = sorted(b for b in bars.values() if b[0] >= from_ms)
        logger.debug("[webscan:history] %s: %d bars from %d rows in %.1fs",
                     candle_symbol, len(out), rows, time.monotonic() - started)
        return out


# ---------------------------------------------------------------------------
# What the bars say
# ---------------------------------------------------------------------------

def _bar_day(ms: int) -> date:
    """A daily bar's trading date. tastytrade stamps them at midnight (ET or UTC);
    either way the UTC date is the trading date."""
    return datetime.fromtimestamp(ms / 1000.0, timezone.utc).date()


def daily_facts(bars: list[Bar], today: date, s: Settings) -> dict:
    past = [b for b in bars if _bar_day(b[0]) < today]
    vols = [b[5] for b in past[-s.avg_volume_days:] if positive(b[5])]
    avg_volume = sum(vols) / len(vols) if vols else math.nan
    year_ago = today - timedelta(days=365)
    year = [b for b in past if _bar_day(b[0]) >= year_ago]
    highs = [b[2] for b in year if positive(b[2])]
    momo_ago = today - timedelta(days=s.former_momo_days)
    former = False
    for prev, bar in zip(past, past[1:]):
        if _bar_day(bar[0]) < momo_ago or not positive(prev[4]):
            continue
        if bar[4] >= prev[4] * (1 + s.former_momo_gain_pct / 100.0) and bar[5] >= s.former_momo_volume:
            former = True
            break
    return {"avg_volume": avg_volume, "high_52w": max(highs) if highs else math.nan,
            "former_momo": former}


def slot_averages(bars: list[Bar], today: date, sessions: int) -> Optional[list[float]]:
    """The average volume of each 5-minute slot (04:00-20:00 ET) over the last
    *sessions* days before today that have bars."""
    by_day: dict[date, list[float]] = {}
    for t, _o, _h, _l, _c, v, *_ in bars:
        day = datetime.fromtimestamp(t / 1000.0, ET).date()
        if day >= today:
            continue
        slot = slot_of(t)
        if slot < 0:
            continue
        by_day.setdefault(day, [0.0] * SLOTS)[slot] += v if positive(v) else 0.0
    days = sorted(by_day)[-sessions:]
    if not days:
        return None
    return [sum(by_day[d][i] for d in days) / len(days) for i in range(SLOTS)]


# ---------------------------------------------------------------------------
# The worker
# ---------------------------------------------------------------------------

class History:
    """Loads each requested stock's bars in the background, most urgent first."""

    def __init__(self, engine, api: TastytradeApi, settings: Settings,
                 cache_dir: Path = HISTORY_DIR, client: Optional[CandleClient] = None) -> None:
        self._engine = engine
        self._s = settings
        self._cache_dir = cache_dir
        self._client = client or CandleClient(api)
        self._queue: list[tuple[int, int, str, str]] = []
        self._queued: set[tuple[str, str]] = set()
        self._seq = 0
        self._cv = threading.Condition()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True, name="webscan-history")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._cv:
            self._cv.notify_all()
        self._client.close()

    def request(self, symbol: str) -> None:
        for priority, kind in ((0, "today"), (1, "daily"), (2, "slots")):
            self._push(priority, symbol, kind)

    def request_today(self, symbol: str) -> None:
        """Today's minute bars again (a halt's direction or resume price wants them)."""
        self._push(0, symbol, "today")

    def _push(self, priority: int, symbol: str, kind: str) -> None:
        with self._cv:
            if (symbol, kind) in self._queued:
                return
            self._seq += 1
            heapq.heappush(self._queue, (priority, self._seq, symbol, kind))
            self._queued.add((symbol, kind))
            self._cv.notify()

    def _run(self) -> None:
        failures = 0
        while not self._stop.is_set():
            with self._cv:
                while not self._queue and not self._stop.is_set():
                    self._cv.wait(1.0)
                if self._stop.is_set():
                    return
                priority, _seq, symbol, kind = heapq.heappop(self._queue)
                self._queued.discard((symbol, kind))
            if not self._engine.wants(symbol):
                continue
            try:
                self._load(symbol, kind)
                failures = 0
            except Exception as exc:
                failures += 1
                wait = BACKOFF_SECS[min(failures, len(BACKOFF_SECS) - 1)]
                logger.warning("[webscan:history] %s %s failed (%s: %s); retrying in %ss",
                               symbol, kind, type(exc).__name__, exc, wait)
                self._push(priority, symbol, kind)
                self._stop.wait(wait)

    def _cache_path(self, symbol: str, kind: str, today: date) -> Path:
        return self._cache_dir / today.isoformat() / f"{symbol}.{kind}.json"

    def _cached(self, symbol: str, kind: str, today: date) -> Optional[Any]:
        path = self._cache_path(symbol, kind, today)
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    def _keep(self, symbol: str, kind: str, today: date, value: Any) -> None:
        path = self._cache_path(symbol, kind, today)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(value), encoding="utf-8")
        except OSError as exc:
            logger.debug("[webscan:history] couldn't cache %s: %s", path, exc)

    def _load(self, symbol: str, kind: str) -> None:
        now = datetime.now(ET)
        today = now.date()
        if kind == "today":
            start = session_start_ms(today)
            bars = self._client.load(f"{symbol}{{=1m}}", start) if now.timestamp() * 1000 > start else []
            minutes = [(int(t // 1000), o, h, lo, v, n, c) for t, o, h, lo, c, v, n in bars]
            self._engine.apply_today(symbol, minutes)
        elif kind == "daily":
            facts = self._cached(symbol, kind, today)
            if facts is None:
                from_ms = int((now - timedelta(days=400)).timestamp() * 1000)
                facts = daily_facts(self._client.load(f"{symbol}{{=1d}}", from_ms), today, self._s)
                self._keep(symbol, kind, today, facts)
            self._engine.apply_daily(symbol, _nan(facts.get("avg_volume")), _nan(facts.get("high_52w")),
                                     bool(facts.get("former_momo")))
        elif kind == "slots":
            slots = self._cached(symbol, kind, today)
            if slots is None:
                from_ms = int((now - timedelta(days=16)).timestamp() * 1000)
                slots = slot_averages(self._client.load(f"{symbol}{{=5m}}", from_ms), today,
                                      self._s.rvol5_sessions)
                self._keep(symbol, kind, today, slots)
            self._engine.apply_slots(symbol, slots)


def _nan(value) -> float:
    return float(value) if isinstance(value, (int, float)) else math.nan

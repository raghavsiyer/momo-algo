"""
webscan/charts.py

The Chart panel's bars, every one of them tastytrade's (the user, 2026-12-10: "just
use tastytrade fully"; the panel was TradingView's free embed, whose data is its own
and 15 minutes late for US stocks). Each stock and interval a page charts is one
Candle subscription with fromTime, on a DXLink socket of this module's own (as
history.py's, but kept open): tastytrade sends the bars since then, newest first
(SNAPSHOT_BEGIN on the newest, then a removed row at fromTime carrying
SNAPSHOT_END), and from then on the forming bar again about twice a second (SPY,
measured 2026-12-10). Just after the 16:00 close it can also send bars from hours
before again (some 130 of SPY's 10s bars in 40 seconds, 2026-12-10: late trade
reports, it seems); they're changes like any other. tastytrade has overnight bars too
(20:00-04:00 ET); they're left out, as TradingView's extended hours leave them out.

Sent to the pages at ``charts/<id>`` (id "NBY_1m": the symbol, '.' as '_' since
Firebase keys can't hold it, then the interval):

    {"s": "NBY", "i": "1m", "ok": 1, "b": [[t, o, h, l, c, v], ...], "u": {"<t>": [o, h, l, c, v]}}

t is a bar's start in epoch seconds. b is the bars as the snapshot ended, oldest
first; u each bar changed or added since (0: removed). Every FOLD_EVERY changes u
is folded into b and the chart is sent whole again. "ok" is 0 until the bars come;
"e" says why none came.

Pages ask on this PC with {"t": "c", "s": "NBY", "i": "1m"} (local_server.py), and
on the Firebase site at requests/chart/<client> = "NBY 1m". A chart no page shows
any more leaves the document, and its subscription ends.
"""

from __future__ import annotations

import logging
import math
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from market_data.tastytrade_stream import BACKOFF_SECS, FEED_CHANNEL, SILENCE_LIMIT_SECS, _int, _num, _rows
from webscan.history import REMOVE_EVENT, SNAPSHOT_BEGIN, SNAPSHOT_END, SNAPSHOT_SNIP, CandleClient
from webscan.hub import Hub
from webscan.state import ET

logger = logging.getLogger(__name__)

# The panel's intervals -> (tastytrade's candle period, days of bars sent). 10s and 2m
# (the user, 2026-12-10) are tastytrade's own periods too: a day of SPY's 10s bars is
# about 3,900 (some 200 KB), a stock with no trade in 10 seconds has no bar for them.
INTERVALS: dict[str, tuple[str, int]] = {
    "10s": ("10s", 1), "1m": ("1m", 3), "2m": ("2m", 7), "5m": ("5m", 14), "15m": ("15m", 30),
    "1h": ("1h", 120), "D": ("1d", 1100),
}
EXTENDED_OPEN_MIN, EXTENDED_CLOSE_MIN = 4 * 60, 20 * 60   # 04:00-20:00 ET
FOLD_EVERY = 240             # changed bars before the chart is sent whole again
QUIET_SECS = 2.0             # a snapshot with no end flag is over this long after its last row
NO_ROWS_SECS = 10.0          # no row at all this long after asking: tastytrade has nothing
IDLE_CLOSE_SECS = 120.0      # the socket closes after this long with no chart wanted
SYMBOL = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def chart_id(symbol: str, interval: str) -> str:
    """The chart's key in the document (and Firebase's): "NBY_1m", "BRK_B_D"."""
    return f"{symbol.replace('.', '_')}_{interval}"


def candle_symbol(symbol: str, interval: str) -> str:
    return f"{symbol}{{={INTERVALS[interval][0]}}}"


def candle_key(candle: str) -> str:
    """A candle symbol as the server spells it in its rows: {=1m} comes back as {=m},
    {=1h} as {=h}, {=1d} as {=d}; {=5m} as it was."""
    return re.sub(r"=1([A-Za-z])", r"=\1", candle)


def parse_request(symbol: Any, interval: Any = None) -> Optional[tuple[str, str]]:
    """A page's chart as (symbol, interval): its two fields, or the Firebase site's
    "NBY 1m" in *symbol*; None for no chart (or one that isn't valid)."""
    if not isinstance(symbol, str):
        return None
    text = symbol.strip()
    if interval is None and " " in text:
        text, _, interval = text.partition(" ")
    sym = text.strip().upper()
    interval = str(interval or "").strip()
    if not SYMBOL.match(sym) or interval not in INTERVALS:
        return None
    return sym, interval


def in_extended_hours(t_ms: int, interval: str) -> bool:
    """Whether a bar starting at *t_ms* is one TradingView's extended hours show: 04:00 to
    20:00 ET (any daily bar)."""
    if interval == "D":
        return True
    at = datetime.fromtimestamp(t_ms / 1000.0, ET)
    minute = at.hour * 60 + at.minute
    return EXTENDED_OPEN_MIN <= minute < EXTENDED_CLOSE_MIN


def _price(x: float) -> float:
    return round(x, 6)


def bar_of(row: dict) -> Optional[list]:
    """A Candle row as [o, h, l, c, v], or None when it has no prices."""
    o, h, lo, c = (_num(row.get(k)) for k in ("open", "high", "low", "close"))
    if not all(math.isfinite(x) for x in (o, h, lo, c)):
        return None
    v = _num(row.get("volume"))
    return [_price(o), _price(h), _price(lo), _price(c), round(v) if math.isfinite(v) else 0]


@dataclass
class Series:
    sym: str
    interval: str
    from_ms: int
    asked: float = 0.0                                  # monotonic time it was subscribed
    bars: dict[int, list] = field(default_factory=dict)  # t (s) -> [o, h, l, c, v]
    loaded: bool = False
    snap: Optional[dict[int, list]] = None              # the snapshot coming in
    snap_last: float = 0.0
    changes: int = 0

    @property
    def id(self) -> str:
        return chart_id(self.sym, self.interval)

    @property
    def candle(self) -> str:
        return candle_symbol(self.sym, self.interval)

    @property
    def key(self) -> str:
        return candle_key(self.candle)


class Charts:
    def __init__(self, hub: Hub, api: Any = None, client: Optional[CandleClient] = None,
                 clock=time.time, monotonic=time.monotonic) -> None:
        self._hub = hub
        self._client = client or CandleClient(api)
        self._clock = clock
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._clients: dict[str, tuple[str, str]] = {}
        self._series: dict[tuple[str, str], Series] = {}
        self._by_key: dict[str, Series] = {}
        self._ops: list[tuple[str, Series]] = []
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._last_frame = 0.0

    # -- pages ------------------------------------------------------------------------

    def request(self, client: str, symbol: Any, interval: Any = None) -> None:
        """*client* (a browser tab) charts *symbol* at *interval*; None when it shows
        none or has closed."""
        want = parse_request(symbol, interval)
        with self._lock:
            if want is None:
                self._clients.pop(client, None)
            else:
                self._clients[client] = want
            wanted = set(self._clients.values())
            for spec in wanted - set(self._series):
                s = Series(spec[0], spec[1], self._from_ms(spec[1]))
                self._series[spec] = s
                self._by_key[s.key] = s
                self._ops.append(("add", s))
                self._hub.set(f"charts/{s.id}", {"s": s.sym, "i": s.interval, "ok": 0}, urgent=True)
                logger.info("[webscan:charts] %s %s from tastytrade", s.sym, s.interval)
            for spec in set(self._series) - wanted:
                s = self._series.pop(spec)
                self._by_key.pop(s.key, None)
                self._ops.append(("remove", s))
                self._hub.set(f"charts/{s.id}", None, urgent=True)
        self._wake.set()

    def _from_ms(self, interval: str) -> int:
        return int((self._clock() - INTERVALS[interval][1] * 86400) * 1000)

    # -- the socket ------------------------------------------------------------------

    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True, name="webscan-charts").start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        self._client.close()

    def _run(self) -> None:
        failures = 0
        connected_at = 0.0
        idle_since: Optional[float] = None
        while not self._stop.is_set():
            with self._lock:
                wanted = bool(self._series)
            if not wanted:
                now = self._monotonic()
                idle_since = idle_since or now
                if self._client.is_open and now - idle_since > IDLE_CLOSE_SECS:
                    self._client.close()
                self._wake.wait(1.0)
                self._wake.clear()
                continue
            idle_since = None
            try:
                if not self._client.is_open:
                    self._client.connect()
                    connected_at = self._monotonic()
                    self._subscribe_all()
                self.step(0.25)
            except Exception as exc:
                if self._stop.is_set():
                    return
                self._client.close()
                if connected_at and self._monotonic() - connected_at > 60:
                    failures = 0              # it had been working: start the backoff over
                failures += 1
                wait = BACKOFF_SECS[min(failures, len(BACKOFF_SECS) - 1)]
                logger.warning("[webscan:charts] tastytrade candles failed (%s: %s); retrying in %ss",
                               type(exc).__name__, exc, wait)
                self._failed(f"No bars from tastytrade yet ({type(exc).__name__}); retrying")
                self._stop.wait(wait)

    def step(self, timeout: float) -> None:
        """One turn of the socket: subscription changes out, a message in, the snapshot
        timeouts, a keepalive. Raises when the socket has failed."""
        self._flush_ops()
        message = self._client.recv(timeout)
        now = self._monotonic()
        if message is not None:
            self._last_frame = now
            self.handle(message)
        elif now - self._last_frame > SILENCE_LIMIT_SECS:
            raise ConnectionError(f"no frames for {now - self._last_frame:.0f}s")
        self.check(now)
        self._client.keepalive()

    def _subscribe_all(self) -> None:
        """Every chart wanted, on a socket just opened."""
        self._last_frame = self._monotonic()
        with self._lock:
            series = list(self._series.values())
            self._ops.clear()
            now = self._monotonic()
            for s in series:
                s.asked, s.snap = now, None
        self._client.send({"type": "FEED_SUBSCRIPTION", "channel": FEED_CHANNEL, "reset": True,
                           "add": [{"type": "Candle", "symbol": s.candle, "fromTime": s.from_ms} for s in series]})

    def _flush_ops(self) -> None:
        with self._lock:
            ops, self._ops = self._ops, []
            now = self._monotonic()
            for op, s in ops:
                if op == "add":
                    s.asked = now
        removes = [{"type": "Candle", "symbol": s.candle} for op, s in ops if op == "remove"]
        adds = [{"type": "Candle", "symbol": s.candle, "fromTime": s.from_ms} for op, s in ops if op == "add"]
        if removes:
            self._client.send({"type": "FEED_SUBSCRIPTION", "channel": FEED_CHANNEL, "remove": removes})
        if adds:
            self._client.send({"type": "FEED_SUBSCRIPTION", "channel": FEED_CHANNEL, "add": adds})

    def _failed(self, why: str) -> None:
        """The socket failed: charts still waiting for their bars say so."""
        with self._lock:
            for s in self._series.values():
                if not s.loaded:
                    self._hub.set(f"charts/{s.id}/e", why, urgent=True)

    # -- what tastytrade sends ----------------------------------------------------------

    def handle(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "AUTH_STATE" and message.get("state") == "UNAUTHORIZED":
            raise ConnectionError("quote token was refused")
        if kind == "ERROR":
            raise ConnectionError(f"tastytrade: {str(message)[:200]}")
        if kind != "FEED_DATA" or message.get("channel") != FEED_CHANNEL:
            return
        data = message.get("data")
        if not isinstance(data, list):
            return
        layout = self._client.layout
        now = self._monotonic()
        with self._lock:
            for i in range(0, len(data) - 1, 2):
                if data[i] != "Candle":
                    continue
                for raw in _rows(data[i + 1], len(layout)):
                    row = dict(zip(layout, raw))
                    s = self._by_key.get(str(row.get("eventSymbol") or ""))
                    if s is not None:
                        self._row(s, row, now)

    def _row(self, s: Series, row: dict, now: float) -> None:
        flags = _int(row.get("eventFlags"))
        t_ms = _int(row.get("time"))
        if flags & SNAPSHOT_BEGIN:
            s.snap = {}
        if s.snap is not None:
            s.snap_last = now
            if not flags & REMOVE_EVENT and t_ms >= s.from_ms and in_extended_hours(t_ms, s.interval):
                bar = bar_of(row)
                if bar is not None:
                    s.snap[t_ms // 1000] = bar
            if flags & (SNAPSHOT_END | SNAPSHOT_SNIP):
                self._loaded(s)
            return
        if not s.loaded:
            return                  # before its first snapshot began
        t = t_ms // 1000
        if flags & REMOVE_EVENT:
            if s.bars.pop(t, None) is None:
                return
            self._hub.set(f"charts/{s.id}/u/{t}", 0)
        else:
            bar = bar_of(row)
            if bar is None or not in_extended_hours(t_ms, s.interval) or s.bars.get(t) == bar:
                return
            s.bars[t] = bar
            self._hub.set(f"charts/{s.id}/u/{t}", bar)
        s.changes += 1
        if s.changes >= FOLD_EVERY:
            self._publish(s)

    def check(self, now: float) -> None:
        """A snapshot whose end flag never came is over once its rows stop; a chart
        tastytrade sends nothing for says so."""
        with self._lock:
            for s in self._series.values():
                if s.snap is not None and now - s.snap_last > QUIET_SECS:
                    self._loaded(s)
                elif s.snap is None and not s.loaded and s.asked and now - s.asked > NO_ROWS_SECS:
                    s.loaded = True
                    self._hub.set(f"charts/{s.id}", {"s": s.sym, "i": s.interval, "ok": 1, "b": [],
                                                     "e": f"tastytrade has no bars for {s.sym}"}, urgent=True)

    def _loaded(self, s: Series) -> None:
        s.bars, s.snap, s.loaded = s.snap or {}, None, True
        self._publish(s)
        logger.debug("[webscan:charts] %s %s: %d bars", s.sym, s.interval, len(s.bars))

    def _publish(self, s: Series) -> None:
        s.changes = 0
        value: dict[str, Any] = {"s": s.sym, "i": s.interval, "ok": 1,
                                 "b": [[t, *s.bars[t]] for t in sorted(s.bars)]}
        if not s.bars:
            value["e"] = f"tastytrade has no bars for {s.sym}"
        self._hub.set(f"charts/{s.id}", value, urgent=True)

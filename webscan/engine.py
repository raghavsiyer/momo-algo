"""
webscan/engine.py

Holds every watched stock's state, runs the alert rules on each print, and
writes what the page shows into the hub:

- ``gainers/<SYM>``: the Top Gainers rows (and the stocks both scanners watch)
- ``hod/<key>``, ``ru/<key>``: today's alerts, oldest dropped past ``events_kept``
- ``quotes/<SYM>``: the Stock Quote panel's symbols
- ``halts/<key>``: the stocks halted right now, in regular hours (webscan/halts.py has the fields)
- ``status``: feeds up or down, the 5-minute window shown in the title

Row and alert fields are short to keep Firebase traffic down:
t time (ms), s symbol, st strategy code, p price, v volume, f float,
rd Relative Volume (Daily Rate), r5 Relative Volume (5 min %), g gap %,
c change from close %, ap ATRP (the average true range of the last 14 1-minute bars, % of the
last one's close), lt a late High of Day row's high (ms; the row's t is when it
came), n newest headline (ms), ns 1 when that's an SEC filing (its
flame is blue), dv dollar volume, tt total trades today (round lots on tastytrade's feed), tm trades in the last minute (ScalpFeed's
Trades/min), k rank, m places climbed in the list
over the last 5 minutes (webscan/climb.py, ScalpFeed's Mark size).

Feed, scan, history and news callbacks arrive on their own threads; one
lock covers the state.
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from collections import deque
from datetime import date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Any, Callable, Optional

from webscan import rules
from webscan.climb import COMPLETE_SHARE, Climb
from webscan.halts import (Halt, bar_points, direction, from_raw, in_regular_hours,
                           regular_hours_started, small_enough)
from webscan.hub import Hub
from webscan.news import better_copy, title_key
from webscan.settings import HISTORY_DIR, Settings
from webscan.state import ET, RTH_CLOSE, RTH_OPEN, SESSION_OPEN, SymbolState, TradeRate, et_now, positive

logger = logging.getLogger(__name__)

FRESH_PRINT_MS = 5_000          # older prints (a subscription's replay) set the high but never alert
STATUS_HEARTBEAT_SECS = 10.0
SCANNERS = ("hod", "ru")
MAX_HEADLINES = 25              # a stock's headlines kept for the Quote panel
AH_CLOSE = dtime(20, 0)
# Top Gainers' sessions (the panel's Premarket / Regular / After Hours choice), and the
# longest gap between the last tick of a session and the first of the next for the
# list to count as the one it closed on (a PC that slept through the close gets none)
SESSIONS = {"pre": "premarket", "rth": "regular", "ah": "after hours"}
SESSION_GAP_MS = 60_000
SESSIONS_FILE = "sessions.json"


def trading_day(now: datetime) -> date:
    """The day whose alerts are shown: from 04:00 ET until the next weekday's 04:00."""
    d = (now - timedelta(hours=SESSION_OPEN.hour, minutes=SESSION_OPEN.minute)).date()
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def session_of(now: datetime) -> Optional[str]:
    """The session an ET time is in on a weekday: "pre" 04:00-09:30, "rth" 09:30-16:00,
    "ah" 16:00-20:00; None overnight and at weekends."""
    if now.weekday() >= 5:
        return None
    t = now.time()
    if SESSION_OPEN <= t < RTH_OPEN:
        return "pre"
    if RTH_OPEN <= t < RTH_CLOSE:
        return "rth"
    if RTH_CLOSE <= t < AH_CLOSE:
        return "ah"
    return None


def _r(value: Any, places: int) -> Optional[float]:
    if isinstance(value, (int, float)) and math.isfinite(value):
        return round(float(value), places)
    return None


def _i(value: Any) -> Optional[int]:
    if isinstance(value, (int, float)) and math.isfinite(value) and value > 0:
        return int(round(value))
    return None


def _clean(d: dict) -> dict:
    return {k: v for k, v in d.items() if v is not None}


def window_title(now: datetime) -> str:
    """The trailing 5 minutes the 5-min relative volume covers, on a 30-second step,
    as the title "Top Gainers: 09:28:00 - 09:33:00" shows."""
    end = now.replace(second=(now.second // 30) * 30, microsecond=0)
    start = end - timedelta(minutes=5)
    return f"{start:%I:%M:%S} - {end:%I:%M:%S}"


class Engine:
    def __init__(self, settings: Settings, hub: Hub, *,
                 clock: Callable[[], float] = time.time,
                 float_lookup: Optional[Callable[[str], float]] = None,
                 events_dir: Path = HISTORY_DIR,
                 excluded: Optional[Callable[[str], Optional[str]]] = None) -> None:
        self.s = settings
        self._excluded = excluded or (lambda sym: None)   # ETFs and the like (instruments.py)
        self._dropped: set[str] = set()
        self.hub = hub
        self._clock = clock
        self._float_lookup = float_lookup or (lambda sym: math.nan)
        self._events_dir = events_dir
        self._lock = threading.RLock()
        self._day = trading_day(self._now())
        self._states: dict[str, SymbolState] = {}
        self._last_seen: dict[str, float] = {}
        self._ranked: set[str] = set()
        # When each stock last joined the list (clock seconds), for the alert timing log
        # (the user, 2026-12-08: "how long from a new ticker being hit to a sound").
        self._joined_at: dict[str, float] = {}
        self._held: set[str] = set()                  # on Top Gainers for the rest of the day (_keep_reason)
        self._quote_clients: dict[str, str] = {}
        self._published: dict[str, dict] = {}
        self._climb = Climb()
        self._published_quotes: dict[str, dict] = {}
        self._quote_news_sent: dict[str, int] = {}
        self._events: dict[str, deque[str]] = {name: deque() for name in SCANNERS}
        # Each stock's last Running Up row today (price, ms), from the log after a restart:
        # a stock tracked again starts its 3% steps from there, not from scratch
        self._runup_rows: dict[str, tuple[float, float]] = {}
        # The Halts panel: the halts still on by key, and by stock, newest last (one, normally);
        # and today's that are over (it traded again) or let go, so a later poll doesn't add
        # them back (Nasdaq's feed lists every halt of the day)
        self._halts: dict[str, Halt] = {}
        self._halts_by_sym: dict[str, list[Halt]] = {}
        self._halts_over: set[str] = set()
        self._published_halts: dict[str, dict] = {}
        self._unwatch: list[str] = []                 # stocks to drop from the feed after a tick
        self._seq = 0
        self._status: dict[str, Any] = {"on": 1, "ibkr": 0, "tasty": 0}
        self._status_sent: dict[str, Any] = {}
        self._status_beat = 0.0
        self._live_since: Optional[float] = None     # when tastytrade's tape last came on
        # Each session's Top Gainers list as it closed (_note_session), newest of each kept
        # on disk; and the last tick's list, to keep when the session changes
        self._sessions: dict[str, dict] = {}
        self._last_list: Optional[tuple] = None      # (session, ms, day, order, values)
        # attached by the runner
        self.feed: Any = None          # .add(sym) / .remove(sym)
        self.history: Any = None       # .request(sym)
        self.news: Any = None          # .request(sym, urgent=False)
        self.room: Any = None          # the News Room: .headlines_for(sym)
        self.halt_facts: Optional[Callable[[str], tuple]] = None   # (market cap, last close), the small-cap rule
        self.classify: Optional[Callable[[list[str]], Any]] = None  # looks symbols up so ETFs are known (instruments.check)
        self._load_events()
        self._load_held()
        self._load_sessions()

    # -- time ------------------------------------------------------------------------

    def _now(self) -> datetime:
        return et_now(self._clock() * 1000.0)

    def _window_secs(self) -> int:
        return max(self.s.sq5_secs, self.s.sq10_secs, self.s.runup_secs, self.s.runup_high_secs)

    def _new_state(self, sym: str) -> SymbolState:
        st = SymbolState(sym, self._day, self._window_secs())
        st.float_shares = self._float_lookup(sym)
        st.trades = TradeRate(self._clock() * 1000.0)
        st.runup_last, st.runup_last_ms = self._runup_rows.get(sym, (math.nan, 0.0))
        return st

    # -- which stocks (scanner thread) ---------------------------------------------------

    def set_universe(self, ranked_symbols: list[str]) -> None:
        """One scan cycle's stocks, best first: the Top Gainers list, and the stocks both
        scanners alert on. A stock off every scan for ``leave_after_secs`` leaves the list
        (0: at once, as ScalpFeed's list is replaced by each scan), but stays tracked for
        ``keep_tracking_secs``, so its high of day and squeeze windows are right when it
        flickers back on at the bottom of the list. A stock kept for the day (``_keep_reason``)
        is always on it, scanned or not, and always tracked."""
        now = self._clock()
        added: list[str] = []
        removed: list[str] = []
        with self._lock:
            for sym in ranked_symbols:
                self._last_seen[sym] = now
            members = [sym for sym, seen in self._last_seen.items()
                       if now - seen <= self.s.leave_after_secs]
            if len(members) > self.s.max_watched:
                members.sort(key=lambda sym: -self._last_seen[sym])
                members = members[: self.s.max_watched]
            wanted = set(members) | self._held
            quoted = self._kept_symbols()
            for sym, seen in list(self._last_seen.items()):
                if sym not in wanted and now - seen > self.s.keep_tracking_secs:
                    del self._last_seen[sym]
                    if sym not in quoted and self._states.pop(sym, None) is not None:
                        removed.append(sym)
            for sym in wanted - self._ranked:
                st = self._states.get(sym)
                if st is None:
                    st = self._states[sym] = self._new_state(sym)
                    added.append(sym)
                st.ranked = True
                self._joined_at[sym] = now
                if st.hod_known:            # back on the list: a high it made while off it
                    self._late_hod(st)
            for sym in self._ranked - wanted:
                st = self._states.get(sym)
                if st is not None:
                    st.ranked = False
                if sym not in self._last_seen and sym not in quoted and self._states.pop(sym, None) is not None:
                    removed.append(sym)
                self._published.pop(sym, None)
                self.hub.set(f"gainers/{sym}", None)
            self._ranked = wanted
        for sym in added:
            self._start_watching(sym)
        for sym in removed:
            if self.feed is not None:
                self.feed.remove(sym)

    def _start_watching(self, sym: str, urgent_news: bool = False) -> None:
        if self.feed is not None:
            self.feed.add(sym)
        if self.history is not None:
            self.history.request(sym)
        if self.news is not None:
            self.news.request(sym, urgent=urgent_news)
        # A release the room saw before this stock joined the list still lights its flame.
        if self.room is not None:
            try:
                self.add_room_news(sym, self.room.headlines_for(sym))
            except Exception as exc:
                logger.debug("[webscan] %s room news failed: %s", sym, exc)

    # -- Stock Quote panel ---------------------------------------------------------------

    def _quote_symbols(self) -> set[str]:
        return set(self._quote_clients.values())

    def _kept_symbols(self) -> set[str]:
        """Stocks watched whether or not they're on the list: the Quote panels' and those halted now."""
        return self._quote_symbols() | set(self._halts_by_sym)

    def request_quote(self, client: str, symbol: Optional[str]) -> None:
        """*client* (a browser tab) shows *symbol* in its quote panel; None when it closes."""
        symbol = (symbol or "").strip().upper() or None
        start: Optional[str] = None
        stop: list[str] = []
        with self._lock:
            before = self._quote_symbols()
            if symbol is None:
                self._quote_clients.pop(client, None)
            else:
                self._quote_clients[client] = symbol
            after = self._quote_symbols()
            if symbol and symbol not in before:
                if symbol not in self._states:
                    self._states[symbol] = self._new_state(symbol)
                    start = symbol
            for sym in before - after:
                self._published_quotes.pop(sym, None)
                self._quote_news_sent.pop(sym, None)
                self.hub.set(f"quotes/{sym}", None)
                if sym not in self._ranked and sym not in self._halts_by_sym:
                    self._states.pop(sym, None)
                    stop.append(sym)
        if start:
            self._start_watching(start, urgent_news=True)
        elif symbol and self.news is not None:
            self.news.request(symbol, urgent=True)
        for sym in stop:
            if self.feed is not None:
                self.feed.remove(sym)

    # -- feed callbacks (the link's thread) ------------------------------------------------

    def on_print(self, symbol: str, price: float, ms: int, shows: Callable[[float], bool],
                 counts: bool = True, round_lot: bool = True, reopening: bool = False) -> None:
        """A print the merged tape would show. *shows(last)* applies the tape's filter
        against the last price this engine has. *counts*: a trade for Trades/min (a round
        lot made in the last minute); *round_lot*: one for Total Trades. Both are counted
        whether or not the tape shows the print. *reopening*: a re-opening print (after a
        halt), which takes a halted stock off the Halts panel."""
        if not positive(price):
            return
        with self._lock:
            st = self._states.get(symbol)
            if st is None:
                return
            if counts and st.trades is not None:
                st.trades.add(self._clock() * 1000.0)
            if round_lot:
                st.add_trade(ms)
            last = st.print_price if positive(st.print_price) else st.trade_price
            if not shows(last):
                return
            if symbol in self._halts_by_sym:
                self._halt_print(symbol, ms, reopening)
            new_high = st.record_print(price, ms)
            if new_high:     # Trades/min then (None in a new stock's first seconds)
                st.hod_prints = st.trades.per_minute(self._clock() * 1000.0) if st.trades is not None else None
            if not st.ranked or not st.hod_known:
                return
            if ms < self._clock() * 1000.0 - FRESH_PRINT_MS:
                return
            if new_high:
                st.hod_checked = True
            self._check_alerts(st, price, ms, new_high)

    def on_trade(self, symbol: str, price: float, day_volume: float, ms: int,
                 day_turnover: float = math.nan) -> None:
        with self._lock:
            st = self._states.get(symbol)
            if st is None:
                return
            if positive(price):
                st.trade_price = price
            if positive(day_turnover):
                st.day_turnover = day_turnover
            st.record_volume(day_volume, int(self._clock()))

    def on_quote(self, symbol: str, bid: float, ask: float) -> None:
        with self._lock:
            st = self._states.get(symbol)
            if st is not None:
                st.bid, st.ask = bid, ask

    def on_summary(self, symbol: str, prev_close: float, day_close: float, day_open: float) -> None:
        with self._lock:
            st = self._states.get(symbol)
            if st is not None:
                st.prev_close, st.day_close = prev_close, day_close
                if positive(day_open):
                    st.day_open = day_open

    def set_feed_live(self, live: bool) -> None:
        with self._lock:
            self._status["tasty"] = 1 if live else 0
            if not live:
                self._live_since = None
            elif self._live_since is None:
                self._live_since = self._clock()

    def _hides_quiet(self) -> bool:
        """Whether Top Gainers leaves out quiet stocks now: only once tastytrade's tape has
        been on a minute (the user, 2026-12-03: "only after the first minute of the scanners
        running"), so every rate is a full minute's count, at startup and after a reconnect."""
        return (self.s.gainers_min_prints_per_min > 0 and self._live_since is not None
                and self._clock() - self._live_since >= self.s.gainers_quiet_after_secs)

    def set_scanner_ok(self, ok: bool) -> None:
        with self._lock:
            self._status["ibkr"] = 1 if ok else 0

    # -- history and news (their threads) -----------------------------------------------------

    def apply_today(self, symbol: str, minutes: list[tuple[int, float, float, float, float, float]]) -> None:
        """Today's 1-minute bars since 04:00 ET: (start second, open, high, low, volume, trades):
        sets the high and low of day, seeds the rolling window and the day's trade count,
        and marks the high as known."""
        with self._lock:
            st = self._states.get(symbol)
            if st is None:
                return
            was_known = st.hod_known
            highs = [m[2] for m in minutes if positive(m[2])]
            lows = [m[3] for m in minutes if positive(m[3])]
            top = None
            if highs:
                if not positive(st.hod) or max(highs) > st.hod:
                    # the bars' high is the day's: when, and how busy that minute was
                    top = next(m for m in sorted(minutes) if m[2] == max(highs))
                    st.hod_ms = top[0] * 1000.0
                    st.hod_prints = top[5] if len(top) > 5 else 0
                    st.hod_checked = False
                st.hod = max(highs + ([st.hod] if positive(st.hod) else []))
            if lows:
                st.lod = min(lows + ([st.lod] if positive(st.lod) else []))
            now_sec = int(self._clock())
            st.window.seed([(m[0], m[3], m[2]) for m in minutes
                            if m[0] >= now_sec - self._window_secs() - 60])
            st.minute_volumes = {m[0]: m[4] for m in minutes if positive(m[4])}
            st.minute_trades = {m[0]: m[5] for m in minutes if len(m) > 5 and positive(m[5])}
            st.seed_minutes([(m[0], m[1], m[2], m[3], m[6]) for m in minutes if len(m) > 6])
            st.seed_trades([(m[0], m[5] if len(m) > 5 else 0.0) for m in minutes])
            st.hod_known = True
            if st.ranked and not was_known:
                self._late_hod(st, minutes, top)
            # (start second, open, close), for the Halts panel: up or down, and whether a stock
            # watched only after its halt has traded again since
            st.minute_bars = [(m[0], m[1], m[6]) for m in minutes
                              if len(m) > 6 and positive(m[1]) and positive(m[6])]
            for halt in list(self._halts_by_sym.get(symbol, [])):
                if halt.resumed_in(st.minute_bars):
                    self._end_halt(halt.key, "its bars show it traded again")
                else:
                    self._settle_halt(st, halt, bars=True)

    def apply_daily(self, symbol: str, avg_volume: float, high_52w: float, former_momo: bool) -> None:
        with self._lock:
            st = self._states.get(symbol)
            if st is not None:
                st.avg_volume, st.high_52w, st.former_momo = avg_volume, high_52w, former_momo

    def apply_slots(self, symbol: str, slots: Optional[list[float]]) -> None:
        with self._lock:
            st = self._states.get(symbol)
            if st is not None and slots:
                st.slot_volumes = slots

    def apply_news(self, symbol: str, headlines: list[dict], name: str = "", exchange: str = "",
                   country: str = "", sector: str = "") -> None:
        """Finnhub's *headlines*: newest first, each {"h": title, "ms": published, "u": url, "s": source}."""
        with self._lock:
            st = self._states.get(symbol)
            if st is None:
                return
            st.finnhub_headlines = list(headlines)
            self._merge_news(st)
            if name:
                st.company = name
            if exchange:
                st.exchange = exchange
            if country:
                st.country = country
            if sector:
                st.sector = sector

    def add_room_news(self, symbol: str, headlines: list[dict]) -> None:
        """The News Room's releases and filings naming *symbol* (newsroom.ticker_news), in
        the same form as Finnhub's: they join its headlines and light its flame within a
        tick (the user, 2026-12-03: "make sure the news room feeds into the ticker news (in
        the quote, the flame)"). Kept apart from Finnhub's list, so its next refresh doesn't
        wipe them. Not a stock being watched: nothing (it asks the room when it starts)."""
        with self._lock:
            st = self._states.get(symbol)
            if st is None:
                return
            have = {title_key(h["h"]): h for h in st.room_headlines}
            changed = False
            for h in headlines:
                key = title_key(h.get("h", ""))
                if key and (key not in have or better_copy(h, have[key])):
                    have[key] = h
                    changed = True
            if not changed:
                return
            st.room_headlines = sorted(have.values(), key=lambda h: -h["ms"])[:MAX_HEADLINES]
            self._merge_news(st)

    @staticmethod
    def _merge_news(st: SymbolState) -> None:
        """A stock's headlines: Finnhub's and the News Room's, one copy of each story, newest
        first. The room's copy wins, as its time is the wire's own (Finnhub's Benzinga copies
        were stamped 4 hours early, Nov 4 and Oct 19), except that GlobeNewswire's sitemap
        copy, titled from its link's words, keeps only its time to Finnhub's title. Before
        Finnhub answers, the room's alone; neither yet, still None (the Quote panel says
        it's loading)."""
        if st.finnhub_headlines is None and not st.room_headlines:
            return
        merged: dict[str, dict] = {}
        for h in st.finnhub_headlines or []:
            merged.setdefault(title_key(h.get("h", "")), h)
        for h in st.room_headlines:
            key = title_key(h["h"])
            finnhub = merged.get(key)
            merged[key] = {**finnhub, "ms": h["ms"]} if finnhub is not None and better_copy(finnhub, h) else h
        st.headlines = sorted(merged.values(), key=lambda h: -h["ms"])[:MAX_HEADLINES]
        st.news_ms = st.headlines[0]["ms"] if st.headlines else 0
        st.news_sec = bool(st.headlines) and st.headlines[0].get("k") == "sec"

    def apply_float(self, symbol: str, shares: float) -> bool:
        """Takes a known float; whether it was new for the stock."""
        with self._lock:
            st = self._states.get(symbol)
            if st is None or not positive(shares) or st.float_shares == shares:
                return False
            st.float_shares = shares
            return True

    def refresh_floats(self) -> list[tuple[str, float]]:
        """Asks the float lookup again about every stock tracked, after the shared float
        file changed (it's otherwise asked only when a stock joins), and returns the floats
        taken. A stock keeps its float when the file no longer gives one."""
        with self._lock:
            symbols = list(self._states)
        taken = []
        for sym in symbols:                     # outside the lock: each lookup may read the file
            shares = self._float_lookup(sym)
            if self.apply_float(sym, shares):
                taken.append((sym, shares))
        return taken

    def symbols(self) -> list[str]:
        with self._lock:
            return list(self._states)

    def wants(self, symbol: str) -> bool:
        with self._lock:
            return symbol in self._states

    # -- alerts ----------------------------------------------------------------------------

    def _values(self, st: SymbolState, price: float, ms: float) -> dict:
        now = et_now(ms)
        return _clean({
            "p": _r(price, 4),
            "v": _i(st.day_volume),
            "dv": _i(st.day_turnover),
            "tt": st.total_trades(),
            "f": _i(st.float_shares),
            "rd": _r(st.rvol_daily(), 2),
            "r5": _r(st.rvol_5min_pct(ms), 2),
            "g": _r(st.gap_pct(price, now), 2),
            "c": _r(st.change_pct(price, now), 2),
            "n": st.news_ms or None,
            "ns": 1 if st.news_ms and st.news_sec else None,
            "ap": _r(st.atrp(ms, self.s.atrp_bars), 2),
            "tm": self._trades_per_min(st, self._clock() * 1000.0),
        })

    def _trades_per_min(self, st: SymbolState, now_ms: float) -> Optional[int]:
        """Trades/min; for a stock halted now, as it was in the minute before the halt,
        not counting down to 0 while nothing trades (the user, 2026-12-10). That also keeps
        a halted stock on Top Gainers, which leaves out quiet ones."""
        on = self._halts_by_sym.get(st.symbol)
        if on:
            return self._before_halt(st, on[-1])
        return st.trades.per_minute(now_ms) if st.trades is not None else None

    @staticmethod
    def _before_halt(st: SymbolState, halt: Halt) -> Optional[int]:
        """Trades/min in the minute before *halt*: the count as its last print before it came
        in, when it was watched then; else from today's minute bars (all of the halt's own
        minute, and the share of the one before that falls in the minute before the halt)."""
        rate = st.trades
        if rate is not None and rate.at_last is not None and rate.last_ms >= halt.ms - TradeRate.WINDOW_MS:
            return rate.at_last
        if st.minute_trades:
            start = int(halt.ms // 60_000) * 60
            into = (halt.ms / 1000.0 - start) / 60.0
            return round(st.minute_trades.get(start, 0) + st.minute_trades.get(start - 60, 0) * (1.0 - into))
        return 0 if rate is not None and rate.at_last is not None else None

    def _check_alerts(self, st: SymbolState, price: float, ms: int, new_high: bool) -> None:
        prints = st.trades.per_minute(self._clock() * 1000.0) if st.trades is not None else None
        if prints is None or prints < self.s.alert_min_prints_per_min:
            return
        if new_high:
            for code in rules.squeeze_alerts(st, price, ms, self.s):
                self._emit_squeeze(st, code, price, ms)
        self._release_held(st, ms)
        if rules.running_up(st, price, ms, self.s):
            self._emit("ru", "ru", st, price, ms)

    def _emit_squeeze(self, st: SymbolState, code: str, price: float, ms: float,
                      late_ms: Optional[float] = None) -> None:
        """A squeeze alert's row, and its follow-ups' (rules.follow_ups); *late_ms*: when
        the high was, for a row that comes late (_late_hod)."""
        self._emit("hod", code, st, price, ms, late_ms)
        for follow in rules.follow_ups(st, price, self.s):
            self._emit("hod", follow, st, price, ms, late_ms)

    def _late_hod(self, st: SymbolState, minutes=(), top=None) -> None:
        """The High of Day rows a stock's high of day would have had, had the stock been
        watched when it printed, once it can be alerted: on joining Top Gainers (with its
        minute bars, *minutes*; *top*: the bar that has the high, when the bars gave it) or
        on coming back to the list. Only a high made within hod_late_secs, once (the user,
        2026-12-10: HPAI's 14:33 PT pop came 2 minutes before it joined the list, and the
        list's next high was 14:46). The rows go out now, at the high's price, with "lt"
        the high's time (the page marks them late)."""
        if st.hod_checked or not positive(st.hod) or not st.hod_ms or self.s.hod_late_secs <= 0:
            return
        st.hod_checked = True
        now_ms = self._clock() * 1000.0
        if now_ms - st.hod_ms > self.s.hod_late_secs * 1000.0:
            return
        sec = int(st.hod_ms // 1000)
        if top is not None:
            # the bars before the high's minute, and that minute's open (its low may have
            # come after the high)
            lows = [(m[0], m[3]) for m in minutes if m[0] < sec]
            lows.append((sec, top[1]))
            volume = sum(m[4] for m in minutes if m[0] <= sec and positive(m[4]))
        else:
            lows = [(b[0], b[1]) for b in st.window.buckets if b[0] <= sec]
            volume = st.day_volume
        prints = st.hod_prints
        if prints is None and st.trades is not None:      # not known then: as it is now
            prints = st.trades.per_minute(now_ms)
        prints = prints or 0
        codes = rules.late_squeezes(st.hod, sec, prints, volume, lows, self.s)
        logger.info("[webscan] late high of day %s %.4f at %s, %.0f s before it could be checked: %s",
                    st.symbol, st.hod, datetime.fromtimestamp(sec, ET).strftime("%H:%M:%S ET"),
                    now_ms / 1000.0 - sec, ", ".join(codes) or f"no rows (Trades/min {prints:.0f}, "
                    f"volume {volume or 0:,.0f})")
        for code in codes:
            st.last_fire[code] = now_ms
            st.held_squeezes.pop(code, None)
            self._emit_squeeze(st, code, st.hod, now_ms, late_ms=st.hod_ms)

    def _release_held(self, st: SymbolState, now_ms: float) -> None:
        """Send the squeeze alerts held back by the refire limit once it's up, at the
        held print's price and time (rules.release_held): on the stock's next print, or
        from the periodic tick when no print comes."""
        if not st.held_squeezes:
            return
        if not st.ranked:
            st.held_squeezes.clear()
            return
        for code, price, ms in rules.release_held(st, now_ms, self.s):
            self._emit_squeeze(st, code, price, ms)

    def _emit(self, scanner: str, code: str, st: SymbolState, price: float, ms: int,
              late_ms: Optional[float] = None) -> None:
        self._seq += 1
        key = f"{int(ms):013d}-{self._seq % 1_000_000:06d}"
        event = {"t": int(ms), "s": st.symbol, "st": code, **self._values(st, price, ms)}
        if late_ms is not None:
            event["lt"] = int(late_ms)
        if scanner == "ru":
            self._runup_rows[st.symbol] = (price, float(ms))
        self._store_event(scanner, key, event)
        self._log_event(scanner, key, event)
        self._log_timing(scanner, code, st.symbol, ms)

    def _log_timing(self, scanner: str, code: str, symbol: str, ms: float) -> None:
        """How long after its trade an alert was raised, and how long the stock had been
        on the list, for reading delays back from webscan.log (grep "timing")."""
        now = self._clock()
        joined = self._joined_at.get(symbol)
        on_list = f", {now - joined:.1f} s after it joined the list" if joined is not None else ""
        logger.info("[webscan] timing %s %s %s: raised %d ms after its trade%s",
                    scanner, code, symbol, round(now * 1000.0 - ms), on_list)

    def _store_event(self, scanner: str, key: str, event: dict) -> None:
        self.hub.set(f"{scanner}/{key}", event, urgent=True)
        kept = self._events[scanner]
        kept.append(key)
        while len(kept) > self.s.events_kept:
            self.hub.set(f"{scanner}/{kept.popleft()}", None)

    def drop_symbols(self, symbols) -> None:
        """Take alerts for these symbols (found to be ETFs and the like) off both scanners,
        and let go of any kept on Top Gainers for the day."""
        new = set(symbols) - self._dropped
        if not new:
            return
        self._dropped |= new
        with self._lock:
            if self._held & new:
                self._held -= new
                self._save_held()
            for key in [k for k, h in self._halts.items() if h.sym in new]:
                self._remove_halt(key)
            for scanner in SCANNERS:
                kept = self._events[scanner]
                for key in list(kept):
                    event = self.hub.get(f"{scanner}/{key}") or {}
                    if event.get("s") in new:
                        kept.remove(key)
                        self.hub.set(f"{scanner}/{key}", None)

    def _keeps(self, event: dict) -> bool:
        """Whether a logged alert still belongs on the scanners after a restart."""
        if self._excluded(event.get("s", "")):
            return False
        prints = event.get("tm")
        return not (isinstance(prints, (int, float)) and prints < self.s.alert_min_prints_per_min)

    def _events_path(self) -> Path:
        return self._events_dir / f"events-{self._day.isoformat()}.jsonl"

    def _log_event(self, scanner: str, key: str, event: dict) -> None:
        try:
            self._events_dir.mkdir(parents=True, exist_ok=True)
            with self._events_path().open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"sc": scanner, "k": key, "e": event}) + "\n")
        except OSError as exc:
            logger.warning("[webscan] couldn't log an alert: %s", exc)

    def _load_events(self) -> None:
        """Today's alerts from before a restart, so the scanners don't start empty."""
        self.hub.set("day", self._day.isoformat())
        path = self._events_path()
        if not path.exists():
            return
        loaded: dict[str, list[tuple[str, dict]]] = {name: [] for name in SCANNERS}
        try:
            for line in path.read_text(encoding="utf-8").splitlines():
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                if item.get("sc") in loaded:
                    loaded[item["sc"]].append((item["k"], item["e"]))
        except OSError as exc:
            logger.warning("[webscan] couldn't read %s: %s", path, exc)
            return
        for scanner, items in loaded.items():
            for key, event in [item for item in items if self._keeps(item[1])][-self.s.events_kept:]:
                self._store_event(scanner, key, event)
            seq = [int(k.rsplit("-", 1)[1]) for k, _ in items if "-" in k]
            self._seq = max([self._seq] + seq)
        for _key, event in sorted(loaded["ru"], key=lambda item: item[1].get("t", 0)):
            if event.get("s") and positive(event.get("p")):
                self._runup_rows[event["s"]] = (float(event["p"]), float(event.get("t", 0)))
        logger.info("[webscan] reloaded today's alerts: %d HOD, %d running up",
                    len(loaded["hod"]), len(loaded["ru"]))

    # -- stocks kept on Top Gainers for the day ---------------------------------------------

    def _keep_reason(self, st: SymbolState, traded: float, now: datetime) -> str:
        """Why a Top Gainers stock stays on the list until the trading day ends, or "": up
        ``gainers_keep_move_pct`` on the day (its high or *traded*, the last trade's price,
        against the previous close; or the list's own change, from today's close after
        16:00), or ``gainers_keep_dollar_volume`` traded today while up
        ``gainers_keep_dollar_min_up_pct`` the same way. *traded* is NaN while the list
        shows a quote's midpoint: no move made yet."""
        ups = [st.change_pct(traded, now)]
        highs = [p for p in (st.hod, traded) if positive(p)]
        if highs and positive(st.prev_close):
            ups.append((max(highs) / st.prev_close - 1.0) * 100.0)
        up = max((u for u in ups if math.isfinite(u)), default=-math.inf)
        least = self.s.gainers_keep_move_pct
        if least > 0 and up >= least:
            return f"up {up:.0f}% on the day"
        dollars = self.s.gainers_keep_dollar_volume
        need = self.s.gainers_keep_dollar_min_up_pct
        if dollars > 0 and positive(st.day_turnover) and st.day_turnover >= dollars \
                and (need <= 0 or up >= need):
            return f"${st.day_turnover / 1e6:,.1f}M traded today" + (f", up {up:.0f}%" if math.isfinite(up) else "")
        return ""

    # -- each session's list as it closed (Top Gainers' session choice) --------------------

    def _note_session(self, now: datetime, now_ms: float, order: list[str], values: dict) -> None:
        """Keep the list a session closed on: when this tick is in a new session, the last
        tick's list (no more than SESSION_GAP_MS before) is the old session's. The user,
        2026-12-08: "auto, premarket, regular, and after hours", each showing that
        session's top gainers."""
        sess = session_of(now)
        self._status["sn"] = sess
        last = self._last_list
        if last is not None and last[0] and last[0] != sess and now_ms - last[1] <= SESSION_GAP_MS and last[3]:
            self._keep_session(*last)
        self._last_list = (sess, now_ms, self._day, order, values)   # built afresh each tick

    def _keep_session(self, sess: str, ms: float, day: date, order: list[str], values: dict) -> None:
        rows = [{"s": sym, **{k: v for k, v in values[sym].items() if k != "m"}} for sym in order]
        record = {"day": day.isoformat(), "at": int(ms), "rows": rows}
        self._sessions[sess] = record
        self.hub.set(f"sessions/{sess}", record)
        logger.info("[webscan] kept the %s Top Gainers as the session closed: %s", SESSIONS[sess],
                    ", ".join(r["s"] for r in rows[:10]) + (f" and {len(rows) - 10} more" if len(rows) > 10 else ""))
        path = self._events_dir / SESSIONS_FILE
        try:
            self._events_dir.mkdir(parents=True, exist_ok=True)
            part = path.with_suffix(".part")
            part.write_text(json.dumps(self._sessions), encoding="utf-8")
            part.replace(path)
        except OSError as exc:
            logger.warning("[webscan] couldn't save the sessions' Top Gainers: %s", exc)

    def _load_sessions(self) -> None:
        """The last list of each session from before a restart (any day: in premarket,
        Regular and After Hours show the last trading day's)."""
        path = self._events_dir / SESSIONS_FILE
        if not path.exists():
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("[webscan] couldn't read %s: %s", path, exc)
            return
        if not isinstance(data, dict):
            return
        for sess, record in data.items():
            if sess in SESSIONS and isinstance(record, dict) and isinstance(record.get("rows"), list):
                rows = [r for r in record["rows"] if isinstance(r, dict) and not self._excluded(r.get("s", ""))]
                self._sessions[sess] = {**record, "rows": rows}
                self.hub.set(f"sessions/{sess}", self._sessions[sess])

    def _held_path(self) -> Path:
        return self._events_dir / f"held-{self._day.isoformat()}.json"

    def _save_held(self) -> None:
        path = self._held_path()
        try:
            self._events_dir.mkdir(parents=True, exist_ok=True)
            part = path.with_suffix(".part")
            part.write_text(json.dumps(sorted(self._held)), encoding="utf-8")
            part.replace(path)
        except OSError as exc:
            logger.warning("[webscan] couldn't save the stocks kept on Top Gainers: %s", exc)

    def _load_held(self) -> None:
        """Today's stocks kept on Top Gainers from before a restart, so none drops off."""
        path = self._held_path()
        if not path.exists():
            return
        try:
            names = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("[webscan] couldn't read %s: %s", path, exc)
            return
        self._held = {sym for sym in names if isinstance(sym, str) and sym and not self._excluded(sym)} \
            if isinstance(names, list) else set()
        if self._held:
            logger.info("[webscan] keeping on Top Gainers for the day, from before the restart: %s",
                        ", ".join(sorted(self._held)))

    # -- the Halts panel (webscan/halts.py) ---------------------------------------------------

    def add_halts(self, raws: list) -> None:
        """One poll of Nasdaq Trader's halts (newsroom.NasdaqHalts' items, every listing). The
        Halts panel is a watchlist: a small cap's halt goes on it, in regular hours, while its
        stock is halted, and comes off when the stock trades again (webscan/halts.py says how
        that's told). The stock is watched (prices, bars, news) meanwhile. A halt already on
        takes the feed's changes (its resumption time, mostly)."""
        if not self.s.halts_on:
            return
        with self._lock:
            day = self._day
            known = set(self._halts) | self._halts_over
        halts = [h for h in (from_raw(raw) for raw in raws) if h is not None and self._todays(h, day)]
        new_syms = sorted({h.sym for h in halts if h.key not in known})
        if new_syms and self.classify is not None:
            try:
                self.classify(new_syms)            # a lookup, outside the lock: ETFs known before they're kept
            except Exception as exc:
                logger.debug("[webscan] halt symbols lookup failed: %s", exc)
        start: list[str] = []
        bars: set[str] = set()
        now_ms = self._clock() * 1000.0
        grace_ms = self.s.halts_resume_grace_secs * 1000.0
        with self._lock:
            if day != self._day:
                return
            watched = self._ranked | self._quote_symbols()
            latest: dict[str, int] = {}               # each stock's latest halt: it ends the earlier ones
            for h in halts + [h for on in self._halts_by_sym.values() for h in on]:
                latest[h.sym] = max(latest.get(h.sym, 0), h.ms)
            for fresh in sorted(halts, key=lambda h: h.ms):
                if fresh.key in self._halts_over:
                    continue
                halt = self._halts.get(fresh.key)
                if halt is None:
                    if fresh.ms < latest[fresh.sym] or fresh.overdue(now_ms, grace_ms):
                        self._halts_over.add(fresh.key)      # halted again since, or resumed a while ago
                        continue
                    if self._excluded(fresh.sym) or not (fresh.sym in watched or self._small_cap(fresh.sym)):
                        continue
                    st = self._states.get(fresh.sym)
                    if st is not None and fresh.resumed_by(st.print_ms):
                        self._halts_over.add(fresh.key)      # it has traded since: over before it's shown
                        continue
                    halt = self._halts[fresh.key] = fresh
                    self._halts_by_sym.setdefault(halt.sym, []).append(halt)
                    self._halts_by_sym[halt.sym].sort(key=lambda h: h.ms)
                    if st is None:
                        self._states[halt.sym] = self._new_state(halt.sym)
                        start.append(halt.sym)
                    elif not self._settle_halt(st, halt) or self._may_have_resumed(halt, now_ms):
                        bars.add(halt.sym)      # its prints from before don't tell, or it may have resumed
                    continue
                changed = (fresh.resume_ms, fresh.threshold, fresh.code) != (halt.resume_ms, halt.threshold, halt.code)
                halt.resume_ms, halt.code, halt.why = fresh.resume_ms, fresh.code, fresh.why
                if fresh.threshold is not None:
                    halt.threshold = fresh.threshold
                if changed:
                    st = self._states.get(halt.sym)
                    if st is not None and halt.luld and not halt.direction and not self._settle_halt(st, halt):
                        bars.add(halt.sym)
            for on in list(self._halts_by_sym.values()):
                for earlier in on[:-1]:
                    self._end_halt(earlier.key, "halted again")
            self._trim_halts()
        for sym in start:
            self._start_watching(sym)
        for sym in sorted(bars - set(start)):
            if self.history is not None and hasattr(self.history, "request_today"):
                self.history.request_today(sym)

    def _todays(self, halt: Halt, day) -> bool:
        if self.s.halts_regular_hours:
            return in_regular_hours(halt, day)
        return trading_day(et_now(halt.ms)) == day     # the demo's, at any hour (a weekend's are Friday's)

    @staticmethod
    def _may_have_resumed(halt: Halt, now_ms: float) -> bool:
        earliest = halt.earliest_resume_ms()
        return earliest is not None and now_ms >= earliest

    def _small_cap(self, sym: str) -> bool:
        if self.halt_facts is None:
            return True
        try:
            facts = self.halt_facts(sym)
        except Exception:
            return True
        return small_enough(facts, self.s.halts_max_market_cap, self.s.newsroom_max_price_no_cap)

    def _settle_halt(self, st: SymbolState, halt: Halt, bars: bool = False) -> bool:
        """Work out whether a volatility pause was up or down from what's known of the stock,
        its minute bars with *bars* (today's just in). False when that's wanted but can't be
        told yet."""
        if not halt.luld or halt.direction:
            return True
        if bars and st.minute_bars:
            halt.direction = direction(bar_points(st.minute_bars, halt.ms), halt.ms, halt.threshold)
            return bool(halt.direction)
        # Its own prints, when it was watched for the 4 minutes or more before the halt.
        buckets = [b for b in st.window.buckets if b[0] * 1000 < halt.ms]
        if not buckets or buckets[0][0] * 1000 > halt.ms - 4 * 60_000:
            return False
        points = [(b[0] * 1000 + 500, (b[1] + b[2]) / 2.0) for b in buckets]
        if 0 < st.print_ms < halt.ms and positive(st.print_price):
            points.append((st.print_ms, st.print_price))
        halt.direction = direction(points, halt.ms, halt.threshold)
        return bool(halt.direction)

    def _halt_print(self, symbol: str, ms: int, reopening: bool) -> None:
        """A print of a halted stock: the resumption's (webscan/halts.py) ends its halt, the
        latest before the print."""
        before = [h for h in self._halts_by_sym.get(symbol, []) if h.ms < ms]
        if before and before[-1].resumed_by(ms, reopening):
            for halt in before:
                self._end_halt(halt.key, "re-opening print" if reopening else "trading again")

    def _end_halt(self, key: str, why: str) -> None:
        """A halt is over (its stock trades again): off the panel, and not added back."""
        halt = self._halts.get(key)
        if halt is None:
            return
        self._halts_over.add(key)
        logger.info("[webscan] %s off the Halts panel (halted %s ET): %s",
                    halt.sym, et_now(halt.ms).strftime("%H:%M:%S"), why)
        self._remove_halt(key)

    def _sweep_halts(self, now_ms: float) -> None:
        """Halts whose posted resumption time is halts_resume_grace_secs past with no print seen."""
        grace_ms = self.s.halts_resume_grace_secs * 1000.0
        for key in [k for k, h in self._halts.items() if h.overdue(now_ms, grace_ms)]:
            self._end_halt(key, "no print seen, resumption time passed")

    def _trim_halts(self) -> None:
        extra = len(self._halts) - self.s.halts_kept
        if extra > 0:
            for key in sorted(self._halts, key=lambda k: self._halts[k].ms)[:extra]:
                self._halts_over.add(key)
                self._remove_halt(key)

    def _remove_halt(self, key: str) -> None:
        halt = self._halts.pop(key, None)
        if halt is None:
            return
        rest = [h for h in self._halts_by_sym.get(halt.sym, []) if h is not halt]
        if rest:
            self._halts_by_sym[halt.sym] = rest
        else:
            self._halts_by_sym.pop(halt.sym, None)
            if halt.sym not in self._ranked and halt.sym not in self._last_seen \
                    and halt.sym not in self._quote_symbols() and self._states.pop(halt.sym, None) is not None:
                self._unwatch.append(halt.sym)
        if self._published_halts.pop(key, None) is not None:
            self.hub.set(f"halts/{key}", None)

    def _halt_row(self, halt: Halt, rth: bool, now_ms: float) -> dict:
        row: dict[str, Any] = {
            "s": halt.sym, "t": halt.ms, "rs": halt.code or None, "w": halt.why or None,
            "r": halt.resume_ms, "er": halt.expected_resume_ms(now_ms), "d": halt.direction or None,
        }
        st = self._states.get(halt.sym)
        if st is not None:
            price, _mid = st.price(rth)
            if positive(price):
                row.update(self._values(st, price, now_ms))
        return _clean(row)

    def _publish_halts(self, rth: bool, now_ms: float) -> None:
        """The row of each halt still on, only the fields that changed. With halts_regular_hours,
        the panel fills from 09:30 ET (a pre-market halt still on then shows from then)."""
        self._sweep_halts(now_ms)
        showing = not self.s.halts_regular_hours or regular_hours_started(self._day, now_ms)
        rows = {key: self._halt_row(h, rth, now_ms) for key, h in self._halts.items()} if showing else {}
        for key, row in rows.items():
            before = self._published_halts.get(key)
            if before is None:
                self.hub.set(f"halts/{key}", row)
            else:
                for field, value in row.items():
                    if before.get(field) != value:
                        self.hub.set(f"halts/{key}/{field}", value)
                for field in before:
                    if field not in row:
                        self.hub.set(f"halts/{key}/{field}", None)
            self._published_halts[key] = row
        for key in [k for k in self._published_halts if k not in rows]:
            del self._published_halts[key]
            self.hub.set(f"halts/{key}", None)

    # -- the periodic publish ----------------------------------------------------------------

    def tick(self) -> None:
        now_ms = self._clock() * 1000.0
        now = et_now(now_ms)
        with self._lock:
            day = trading_day(now)
            if day != self._day:
                self._roll_over(day)
            for st in self._states.values():
                if st.held_squeezes:
                    self._release_held(st, max(now_ms, st.print_ms))
            rth = now.weekday() < 5 and RTH_OPEN <= now.time() < RTH_CLOSE
            rows = []
            for sym in self._ranked:
                st = self._states.get(sym)
                if st is None:
                    continue
                price, mid = st.price(rth)
                if not positive(price):
                    continue
                rows.append((sym, st, price))
                if sym not in self._held:
                    why = self._keep_reason(st, math.nan if mid else price, now)
                    if why:
                        self._held.add(sym)
                        self._save_held()
                        logger.info("[webscan] keeping %s on Top Gainers for the day: %s", sym, why)
            values = {sym: self._values(st, price, now_ms) for sym, st, price in rows}
            order = sorted(values, key=lambda sym: -(values[sym].get("c", -1e9)))
            # Nearly every stock priced, or the list isn't one to measure climbs against.
            complete = len(order) >= COMPLETE_SHARE * len(self._ranked)
            if self._hides_quiet():
                least = self.s.gainers_min_prints_per_min
                kept = min(least, self.s.gainers_keep_min_prints_per_min)   # a kept stock's lower floor
                order = [sym for sym in order
                         if (values[sym].get("tm") or 0) >= (kept if sym in self._held else least)]
                values = {sym: values[sym] for sym in order}
            if complete:
                self._climb.record(order, now_ms / 1000.0)
            for rank, sym in enumerate(order, 1):
                row = values[sym]
                row["k"] = rank
                climbed = self._climb.change(sym, now_ms / 1000.0)
                if climbed is not None:
                    row["m"] = climbed
                self._publish_row(sym, row)
            self._note_session(now, now_ms, order, values)
            for sym in list(self._published):
                if sym not in values:
                    self._published.pop(sym, None)
                    self.hub.set(f"gainers/{sym}", None)
            for sym in self._quote_symbols():
                st = self._states.get(sym)
                if st is not None:
                    self._publish_quote(st, rth, now_ms)
            self._publish_halts(rth, now_ms)
            self._publish_status(now, now_ms)
            unwatch, self._unwatch = self._unwatch, []
        for sym in unwatch:
            if self.feed is not None:
                self.feed.remove(sym)

    def _publish_row(self, sym: str, row: dict) -> None:
        before = self._published.get(sym)
        if before is None:
            self.hub.set(f"gainers/{sym}", row)
        else:
            for key, value in row.items():
                if before.get(key) != value:
                    self.hub.set(f"gainers/{sym}/{key}", value)
            for key in before:
                if key not in row:
                    self.hub.set(f"gainers/{sym}/{key}", None)
        self._published[sym] = row

    def _publish_quote(self, st: SymbolState, rth: bool, now_ms: float) -> None:
        price, _mid = st.price(rth)
        now = et_now(now_ms)
        base = st.change_base(now)
        quote = _clean({
            "p": _r(price, 4),
            "d": _r(price - base, 4) if positive(price) and positive(base) else None,
            "c": _r(st.change_pct(price, now), 2),
            "ts": st.print_ms or None,
            "nm": st.company or None,
            "ex": st.exchange or None,
            "co": st.country or None,
            "se": st.sector or None,
        })
        before = self._published_quotes.get(st.symbol)
        if before is None:
            self.hub.set(f"quotes/{st.symbol}", quote)
        else:
            for key, value in quote.items():
                if before.get(key) != value:
                    self.hub.set(f"quotes/{st.symbol}/{key}", value)
        self._published_quotes[st.symbol] = quote
        headlines = st.headlines
        if headlines is not None:
            stamp = hash(tuple((h["ms"], h["h"]) for h in headlines))
            if self._quote_news_sent.get(st.symbol) != stamp:
                self._quote_news_sent[st.symbol] = stamp
                self.hub.set(f"quotes/{st.symbol}/h", headlines or None)
                self.hub.set(f"quotes/{st.symbol}/hl", 1)

    def _publish_status(self, now: datetime, now_ms: float) -> None:
        status = dict(self._status)
        status["w"] = window_title(now)
        beat = self._clock()
        changed = {k: v for k, v in status.items() if self._status_sent.get(k) != v}
        if beat - self._status_beat >= STATUS_HEARTBEAT_SECS:
            changed["ts"] = int(now_ms)
            self._status_beat = beat
        for key, value in changed.items():
            self.hub.set(f"status/{key}", value)
        self._status_sent.update(status)

    def _roll_over(self, day: date) -> None:
        logger.info("[webscan] new trading day %s: clearing alerts and highs", day)
        self._day = day
        self._climb.clear()
        for name in SCANNERS:
            self._events[name].clear()
            self.hub.set(name, None)
        for key in list(self._halts):
            self._remove_halt(key)
        self._halts_over.clear()
        self.hub.set("halts", None)
        self.hub.set("day", day.isoformat())
        self._runup_rows.clear()
        self._held.clear()              # the next scan drops yesterday's kept stocks no longer on it
        for sym in list(self._states):
            old = self._states[sym]
            fresh = self._new_state(sym)
            fresh.ranked = old.ranked
            if not positive(fresh.float_shares):           # the file's float, else the one it had
                fresh.float_shares = old.float_shares
            self._states[sym] = fresh
            if self.history is not None:
                self.history.request(sym)

    def shutdown_status(self) -> None:
        self.hub.set("status/on", 0, urgent=True)

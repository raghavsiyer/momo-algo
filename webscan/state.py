"""
webscan/state.py

What the engine knows about one stock: its prices, the day's high and low,
a rolling window of 1-second lows and highs (for "up 5% in 5 min"), the
day volume over time (for the 5-minute relative volume), and the history
facts loaded once (average volume, 52-week high, former momo, the usual
volume for each 5 minutes of the day).
"""

from __future__ import annotations

import math
from collections import deque
from datetime import date, datetime, time as dtime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
SESSION_OPEN = dtime(4, 0)
RTH_OPEN = dtime(9, 30)
RTH_CLOSE = dtime(16, 0)
SLOT_SECS = 300                      # 5-minute slots from 04:00 ET
SLOTS = 16 * 3600 // SLOT_SECS       # 04:00-20:00


def positive(value) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def et_now(ms: Optional[float] = None) -> datetime:
    if ms is None:
        return datetime.now(ET)
    return datetime.fromtimestamp(ms / 1000.0, ET)


def session_start_ms(day: date) -> int:
    """04:00 ET on *day*, in epoch ms."""
    return int(datetime.combine(day, SESSION_OPEN, ET).timestamp() * 1000)


def slot_of(ms: float) -> int:
    """The 5-minute slot (0 = 04:00-04:05 ET) a time falls in, or -1 outside 04:00-20:00."""
    t = et_now(ms)
    secs = (t.hour - 4) * 3600 + t.minute * 60 + t.second
    if secs < 0 or secs >= SLOTS * SLOT_SECS:
        return -1
    return secs // SLOT_SECS


def after_close(t: datetime) -> bool:
    """16:00-04:00 ET and weekends: % change is measured from today's close."""
    if t.weekday() >= 5:
        return True
    clock = t.time()
    return clock >= RTH_CLOSE or clock < SESSION_OPEN


class Window:
    """Lowest and highest print in each second, for the last *span* seconds."""

    def __init__(self, span: int) -> None:
        self.span = span
        self.buckets: deque[list] = deque()     # [second, low, high]

    def add(self, sec: int, price: float) -> None:
        b = self.buckets
        if b and sec <= b[-1][0]:
            last = b[-1]                         # a late print folds into the newest second
            if price < last[1]:
                last[1] = price
            if price > last[2]:
                last[2] = price
            return
        b.append([sec, price, price])
        cutoff = sec - self.span - 1
        while b and b[0][0] < cutoff:
            b.popleft()

    def seed(self, rows: list[tuple[int, float, float]]) -> None:
        """Put minute bars (second, low, high) in front of the live seconds."""
        first = self.buckets[0][0] if self.buckets else math.inf
        older = [[s, lo, hi] for s, lo, hi in sorted(rows) if s < first and positive(lo) and positive(hi)]
        for item in reversed(older):
            self.buckets.appendleft(item)
        if self.buckets:
            cutoff = self.buckets[-1][0] - self.span - 1
            while self.buckets and self.buckets[0][0] < cutoff:
                self.buckets.popleft()

    def high_between(self, start: int, before: int) -> float:
        """The highest print in seconds start .. before-1 (NaN when there were none)."""
        high = -math.inf
        for item in reversed(self.buckets):
            if item[0] < start:
                break
            if item[0] < before and item[2] > high:
                high = item[2]
        return high if high > -math.inf else math.nan

    def low_since(self, sec: int) -> float:
        low = math.inf
        for item in reversed(self.buckets):
            if item[0] < sec:
                break
            if item[1] < low:
                low = item[1]
        return low if low < math.inf else math.nan


class SymbolState:
    """One stock, for one trading day. Not thread-safe: the engine locks around it."""

    def __init__(self, symbol: str, day: date, window_secs: int) -> None:
        self.symbol = symbol
        self.day = day
        self.day_start_ms = session_start_ms(day)
        # feed
        self.print_price = math.nan
        self.print_ms = 0
        self.trade_price = math.nan
        self.bid = math.nan
        self.ask = math.nan
        self.day_volume = math.nan
        self.day_turnover = math.nan                             # the day's dollar volume (Trade.dayTurnover)
        # Total trades: round lots on tastytrade's feed, as Trades/min counts them.
        # Today's minute candles give the count before trades_cutoff (their last,
        # still-running minute left out); live prints from that minute on are added.
        self.trades_seed: Optional[int] = None
        self.trades_cutoff = 0                                   # second the live count starts at
        self.trades_by_minute: dict[int, int] = {}               # live round lots, by minute start
        self.prev_close = math.nan
        self.day_close = math.nan
        self.day_open = math.nan
        self.hod = math.nan
        self.lod = math.nan
        self.window = Window(window_secs)
        self.volume_marks: deque[tuple[int, float]] = deque()   # (second, day volume)
        self.minute_volumes: dict[int, float] = {}               # today's 1m bars: start second -> volume
        self.minute_bars: list[tuple[int, float, float]] = []    # today's 1m bars: (start second, open, close)
        self.minute_trades: dict[int, float] = {}                # today's bars' trades by start second
        # facts loaded once
        self.float_shares = math.nan
        self.avg_volume = math.nan
        self.high_52w = math.nan
        # The last minutes' 1-minute bars [start second, open, high, low, close], from today's
        # bars (seed_minutes) and then its own prints, for ATRP (atrp)
        self.minute_ohlc: deque[list] = deque(maxlen=MINUTE_BARS_KEPT)
        self.former_momo = False
        self.slot_volumes: Optional[list[float]] = None          # usual volume per 5-minute slot
        self.news_ms = 0                                         # newest headline
        self.news_sec = False                                    # ... and it's an SEC filing
        self.headlines: Optional[list[dict]] = None              # both lists below, merged (Engine._merge_news)
        self.finnhub_headlines: Optional[list[dict]] = None      # None until Finnhub answers
        self.room_headlines: list[dict] = []                     # the News Room's, for this stock
        self.company = ""
        self.exchange = ""
        self.country = ""                                        # two-letter code (FMP's company profile)
        self.sector = ""
        # The high of day before this stock was watched comes from today's
        # minute bars; until they arrive a "new high" may not be one.
        self.hod_known = False
        # When the high of day printed (a minute bar's start when the bars gave it), the
        # Trades/min then (that bar's trades), and whether the alert rules have seen it,
        # live or late (Engine._late_hod)
        self.hod_ms = 0.0
        self.hod_prints: Optional[float] = 0.0
        self.hod_checked = False
        # alerts
        self.last_fire: dict[str, float] = {}
        # Squeeze alerts held back by the refire limit, to send once it's up
        # (rules.squeeze_alerts / release_held): code -> (price, print ms)
        self.held_squeezes: dict[str, tuple[float, float]] = {}
        # Running Up's steps (rules.runup_step_due): its last row's price and time, and the
        # lowest print since that row
        self.runup_last = math.nan
        self.runup_last_ms = 0.0
        self.runup_low = math.nan
        self.ranked = False                                     # on the Top Gainers list
        self.trades: Optional["TradeRate"] = None                # set when the engine starts watching

    # -- prices ------------------------------------------------------------------

    def price(self, rth: bool) -> tuple[float, bool]:
        """(price, is_midpoint): the last shown print; before one, Trade's price in
        regular hours or the quote's midpoint outside them (as the momo-algo top list)."""
        if positive(self.print_price):
            return self.print_price, False
        if not rth and positive(self.bid) and positive(self.ask) and self.ask >= self.bid:
            return (self.bid + self.ask) / 2.0, True
        return self.trade_price, False

    def change_base(self, now: datetime) -> float:
        if after_close(now) and positive(self.day_close):
            return self.day_close
        return self.prev_close

    def change_pct(self, price: float, now: datetime) -> float:
        base = self.change_base(now)
        if positive(price) and positive(base):
            return (price - base) / base * 100.0
        return math.nan

    def gap_pct(self, price: float, now: datetime) -> float:
        """Today's open against the previous close; before the open, the change so far."""
        if positive(self.day_open) and positive(self.prev_close) and now.time() >= RTH_OPEN \
                and now.weekday() < 5:
            return (self.day_open - self.prev_close) / self.prev_close * 100.0
        if positive(price) and positive(self.prev_close):
            return (price - self.prev_close) / self.prev_close * 100.0
        return math.nan

    def record_print(self, price: float, ms: int) -> bool:
        """Take a shown print; True when it makes a new high of day."""
        if ms >= self.print_ms:
            self.print_price, self.print_ms = price, ms
        if positive(self.runup_last) and ms >= self.runup_last_ms \
                and not (positive(self.runup_low) and self.runup_low <= price):
            self.runup_low = price
        if ms < self.day_start_ms:
            return False
        new_high = not positive(self.hod) or price > self.hod
        if new_high:
            self.hod, self.hod_ms, self.hod_checked = price, float(ms), False
        if not positive(self.lod) or price < self.lod:
            self.lod = price
        self.window.add(int(ms // 1000), price)
        self._minute_bar(price, ms)
        return new_high

    def _minute_bar(self, price: float, ms: int) -> None:
        minute = int(ms // 60_000) * 60
        bars = self.minute_ohlc
        if bars and bars[-1][0] == minute:
            bar = bars[-1]
        elif not bars or bars[-1][0] < minute:
            bars.append([minute, price, price, price, price])
            return
        else:                                  # a late print for an earlier minute
            bar = next((b for b in reversed(bars) if b[0] == minute), None)
            if bar is None:
                return
            bar[2], bar[3] = max(bar[2], price), min(bar[3], price)
            return
        bar[2], bar[3], bar[4] = max(bar[2], price), min(bar[3], price), price

    def seed_minutes(self, rows: list[tuple[int, float, float, float, float]]) -> None:
        """Today's 1-minute bars (start second, open, high, low, close) in front of the
        ones its own prints have made."""
        first = self.minute_ohlc[0][0] if self.minute_ohlc else math.inf
        older = [[s, o, h, lo, c] for s, o, h, lo, c in sorted(rows)
                 if s < first and all(positive(x) for x in (o, h, lo, c))]
        live = list(self.minute_ohlc)
        self.minute_ohlc.clear()
        self.minute_ohlc.extend((older + live)[-MINUTE_BARS_KEPT:])

    def atrp(self, now_ms: float, bars: int = 14) -> float:
        """ATRP on the 1-minute timeframe (the user, 2026-12-10): the mean true range of the
        last *bars* finished 1-minute bars (a minute with no trades has none), as a % of the
        last one's close. A bar's true range runs from its high to its low, stretched to
        the previous bar's close when it gapped past it. NaN with fewer than 5 ranges."""
        minute = int(now_ms // 60_000) * 60
        done = [b for b in self.minute_ohlc if b[0] < minute][-(bars + 1):]
        ranges = [max(h - lo, abs(h - prev[4]), abs(lo - prev[4]))
                  for prev, (_, _, h, lo, _) in zip(done, done[1:])]
        if len(ranges) < min(5, bars) or not positive(done[-1][4]):
            return math.nan
        return sum(ranges) / len(ranges) / done[-1][4] * 100.0

    def record_volume(self, day_volume: float, sec: int) -> None:
        if not positive(day_volume):
            return
        self.day_volume = day_volume
        marks = self.volume_marks
        if marks and marks[-1][0] == sec:
            marks[-1] = (sec, day_volume)
        else:
            marks.append((sec, day_volume))
        cutoff = sec - SLOT_SECS - 5
        while len(marks) > 1 and marks[1][0] <= cutoff:
            marks.popleft()

    def add_trade(self, ms: float) -> None:
        if ms < self.day_start_ms:
            return
        minute = int(ms // 60_000) * 60
        self.trades_by_minute[minute] = self.trades_by_minute.get(minute, 0) + 1

    def seed_trades(self, minutes: list[tuple[int, float]]) -> None:
        """Today's minute bars as (start second, trades). The last, still running, is
        left to the live count."""
        bars = sorted((sec, n) for sec, n in minutes if sec * 1000 >= self.day_start_ms)
        if bars:
            self.trades_cutoff = bars[-1][0]
            self.trades_seed = int(sum(n for _, n in bars[:-1] if n > 0))
        else:
            self.trades_cutoff = self.day_start_ms // 1000
            self.trades_seed = 0

    def total_trades(self) -> Optional[int]:
        if self.trades_seed is None:
            return None
        return self.trades_seed + sum(n for m, n in self.trades_by_minute.items() if m >= self.trades_cutoff)

    # -- relative volume ---------------------------------------------------------------

    def rvol_daily(self) -> float:
        if positive(self.day_volume) and positive(self.avg_volume):
            return self.day_volume / self.avg_volume
        return math.nan

    def volume_last_5min(self, now_sec: int) -> float:
        if not positive(self.day_volume):
            return math.nan
        start = now_sec - SLOT_SECS
        marks = self.volume_marks
        if marks and marks[0][0] <= start:
            return self.day_volume - marks[0][1]
        # Watched for under 5 minutes: today's minute bars cover the time before.
        first_sec = marks[0][0] if marks else now_sec
        before = sum(v for s, v in self.minute_volumes.items()
                     if s + 60 > start and s < first_sec and positive(v))
        live = self.day_volume - marks[0][1] if marks else 0.0
        if not self.minute_volumes and not (marks and marks[0][0] <= start + 30):
            return math.nan
        return before + live

    def usual_5min_volume(self, now_ms: float) -> float:
        """The usual volume of the last 5 minutes at this time of day: the two
        slots the window overlaps, each by how much of it they cover."""
        slots = self.slot_volumes
        if not slots:
            return math.nan
        end = slot_of(now_ms)
        if end < 0:
            return math.nan
        t = et_now(now_ms)
        into = ((t.hour - 4) * 3600 + t.minute * 60 + t.second) % SLOT_SECS
        current = slots[end]
        previous = slots[end - 1] if end > 0 else current
        usual = previous * (SLOT_SECS - into) / SLOT_SECS + current * into / SLOT_SECS
        return usual if usual > 0 else math.nan

    def rvol_5min_pct(self, now_ms: float) -> float:
        volume = self.volume_last_5min(int(now_ms // 1000))
        usual = self.usual_5min_volume(now_ms)
        if math.isfinite(volume) and positive(usual):
            return max(0.0, volume) / usual * 100.0
        return math.nan

    def range_pct(self) -> float:
        if positive(self.hod) and positive(self.lod):
            return (self.hod / self.lod - 1.0) * 100.0
        return math.nan


MINUTE_BARS_KEPT = 40          # 1-minute bars kept per stock, for ATRP


class TradeRate:
    """Trades a minute, as ScalpFeed's Trades/min column counts them (Feed/TradeRate.cs):
    round-lot prints (validTick) on tastytrade's tape that arrived in the last 60 s;
    one made over a minute before it arrived isn't counted (the feed decides that).
    In the first minute after the stock's tape is on, the count so far scaled to a
    minute, once that's 15 s; None before."""

    WINDOW_MS = 60_000.0
    SHORTEST_MS = 15_000.0

    def __init__(self, since_ms: float) -> None:
        self.since_ms = since_ms
        self.prints: deque[float] = deque()
        # The count as the last print came in (a halted stock shows it: Engine._trades_per_min)
        self.last_ms = 0.0
        self.at_last: Optional[int] = None

    def add(self, now_ms: float) -> None:
        self.prints.append(now_ms)
        self._prune(now_ms)
        self.last_ms = now_ms
        self.at_last = self.per_minute(now_ms)

    def per_minute(self, now_ms: float) -> Optional[int]:
        self._prune(now_ms)
        span = now_ms - self.since_ms
        if span >= self.WINDOW_MS:
            return len(self.prints)
        if span < self.SHORTEST_MS:
            return None
        return round(len(self.prints) * self.WINDOW_MS / span)

    def _prune(self, now_ms: float) -> None:
        cutoff = now_ms - self.WINDOW_MS
        while self.prints and self.prints[0] <= cutoff:
            self.prints.popleft()


def trading_days_back(today: date, n: int) -> date:
    """The weekday *n* trading days before *today* (holidays not counted)."""
    d = today
    while n > 0:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d

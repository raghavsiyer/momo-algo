"""
market_data/top_list_quotes.py

Live price, % change, volume, dollar volume and float for the names on the
IBKR top-gainers list, filled the way ScalpFeed's Quantower watchlist fills a
row (~/.scalpfeed/project, Tastytrade/TastytradeMarketVendor.cs):

- One tastytrade DXLink link of its own (``TOP_LIST_FEED_FIELDS``), apart from
  the merged tape's, with every ranked name on it while the `top` view is open.
- Price: the last print that would show on the merged tape
  (``tastytrade_print_shows``). Prints come with no snapshot, and outside RTH
  Trade's price stays at the regular-session last (probed 2026-12-01 17:30 ET:
  VGAS's Trade said $1.01 while it printed $2.10). So until a name prints, the
  price is Trade's in RTH and the quote's midpoint outside it, as Stage 1 reads
  a quote after hours; a midpoint is flagged so the view can mark it.
- % change: from the previous close, or from 16:00 to 04:00 ET and on weekends
  from today's close, as the after-hours scan ranks (Feed/DayChange.cs).
- Volume and dollar volume: Trade's whole-market dayVolume and dayTurnover.
- Float: the shared ~/.scalpfeed/float-cache.json only, never a paid lookup;
  blank when the cache doesn't have it or calls it doubtful.

Display only: nothing in scoring or entries reads these.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterable, Optional

from config import MarketClock, TASTYTRADE_CREDENTIALS_PATH
from market_data import firecrawl_float
from market_data.tape_merge import TastytradePrint, TastytradeTrade, tastytrade_print_shows
from market_data.tastytrade_stream import TastytradeQuote, TastytradeSummary

logger = logging.getLogger(__name__)

# The float cache is ~5,600 entries; re-read it at most this often, and only
# when a new name isn't in the copy held.
FLOAT_RELOAD_SECS = 60.0


@dataclass(frozen=True)
class TopQuote:
    """One ranked name's row. NaN where the feed hasn't said yet."""
    price: float
    change_pct: float
    midpoint: bool          # price is the quote's midpoint, not a trade
    volume: float
    dollar_volume: float
    float_shares: float

    @property
    def rotation(self) -> float:
        """The day's volume over the float: 1.0 once the whole float has traded."""
        if self.volume > 0 and self.float_shares > 0:
            return self.volume / self.float_shares
        return math.nan


class _Row:
    __slots__ = ("print_price", "print_ms", "trade_price", "bid", "ask",
                 "day_volume", "day_turnover", "prev_close", "day_close", "float_shares")

    def __init__(self, float_shares: float) -> None:
        self.print_price = math.nan
        self.print_ms = -1
        self.trade_price = math.nan
        self.bid = math.nan
        self.ask = math.nan
        self.day_volume = math.nan
        self.day_turnover = math.nan
        self.prev_close = math.nan
        self.day_close = math.nan
        self.float_shares = float_shares


def after_close(et: datetime) -> bool:
    """16:00-04:00 ET and weekends: the after-hours scan measures from today's close."""
    if et.weekday() >= 5:
        return True
    t = et.time()
    return t >= MarketClock.RTH_CLOSE or t < MarketClock.EXT_OPEN


def _positive(value: float) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def _default_link(on_print, on_trade, on_quote, on_summary, on_live):
    from market_data.tastytrade_stream import TOP_LIST_FEED_FIELDS, DxLinkTapeLink, shared_api
    return DxLinkTapeLink(
        shared_api(TASTYTRADE_CREDENTIALS_PATH), on_print, on_trade, on_live,
        feed_fields=TOP_LIST_FEED_FIELDS, on_summary=on_summary, on_quote=on_quote,
        label="top",
    )


class TopListQuotes:
    """Rows for the names the `top` view lists, fed by their own DXLink link.

    ``sync`` sets which names are on the link (call it from one thread);
    feed callbacks run on the link's thread; ``snapshot`` may be called from
    any thread and holds the lock only to copy numbers out.
    """

    def __init__(
        self,
        *,
        link_factory: Callable[..., Any] = _default_link,
        float_path: str = firecrawl_float.DEFAULT_CACHE_PATH,
        now_et: Callable[[], datetime] = MarketClock.now_et,
        is_rth: Callable[[], bool] = MarketClock.is_rth,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._link_factory = link_factory
        self._float_path = float_path
        self._now_et = now_et
        self._is_rth = is_rth
        self._clock = clock
        self._lock = threading.Lock()
        self._rows: dict[str, _Row] = {}
        self._link = None
        self._link_failed = False
        self._live = False
        self._version = 0
        self._floats: dict[str, dict] = {}
        self._floats_loaded = -math.inf

    # -- which names ------------------------------------------------------------

    def sync(self, symbols: Iterable[str]) -> None:
        """Put exactly *symbols* on the link. The link opens on first use and
        then stays up, so reopening `top` costs no new handshake."""
        wanted = {s.upper() for s in symbols}
        with self._lock:
            current = set(self._rows)
        added, removed = wanted - current, current - wanted
        if not added and not removed:
            return
        link = self._ensure_link() if added else self._link
        if link is None:
            return
        floats = {s: self._float_for(s) for s in added}
        with self._lock:
            for sym in removed:
                self._rows.pop(sym, None)
            for sym in added:
                self._rows[sym] = _Row(floats[sym])
            self._version += 1
        for sym in removed:
            link.remove(sym)
        for sym in added:
            link.add(sym)

    def _ensure_link(self):
        if self._link is None and not self._link_failed:
            try:
                self._link = self._link_factory(self._on_print, self._on_trade, self._on_quote,
                                                self._on_summary, self._on_live)
                self._link.start()
            except Exception as exc:
                # No credentials file, or it can't be read: the view keeps
                # its evaluation-time prices, as before this link existed.
                self._link_failed = True
                logger.warning("[top] no tastytrade link for the top list (%s): %s",
                               type(exc).__name__, exc)
        return self._link

    def stop(self) -> None:
        link, self._link = self._link, None
        if link is not None:
            link.stop()

    def _float_for(self, symbol: str) -> float:
        key = firecrawl_float.site_symbol(symbol).upper()
        if key not in self._floats and self._clock() - self._floats_loaded >= FLOAT_RELOAD_SECS:
            self._floats = firecrawl_float.read_cache(self._float_path)
            self._floats_loaded = self._clock()
        facts = self._floats.get(key)
        if facts is None or not firecrawl_float.known(facts) or firecrawl_float.doubtful(facts):
            return math.nan
        return float(facts["float"])

    # -- feed callbacks (the link's thread) ----------------------------------------

    def _on_print(self, p: TastytradePrint) -> None:
        if p.sale != "NEW" or not _positive(p.price):
            return
        with self._lock:
            row = self._rows.get(p.symbol)
            if row is None or p.time_ms < row.print_ms:
                return
            last = row.print_price if _positive(row.print_price) else row.trade_price
            if not tastytrade_print_shows(p.valid_tick, p.normal_odd_lot, p.price, p.bid, p.ask, last):
                return
            row.print_price, row.print_ms = p.price, p.time_ms
            self._version += 1

    def _on_trade(self, t: TastytradeTrade) -> None:
        with self._lock:
            row = self._rows.get(t.symbol)
            if row is None:
                return
            if _positive(t.price):
                row.trade_price = t.price
            if _positive(t.day_volume):
                row.day_volume = t.day_volume
            if _positive(t.day_turnover):
                row.day_turnover = t.day_turnover
            self._version += 1

    def _on_quote(self, q: TastytradeQuote) -> None:
        with self._lock:
            row = self._rows.get(q.symbol)
            if row is None:
                return
            row.bid, row.ask = q.bid, q.ask
            if not _positive(row.print_price):
                self._version += 1   # only a quote-priced row shows it

    def _on_summary(self, s: TastytradeSummary) -> None:
        with self._lock:
            row = self._rows.get(s.symbol)
            if row is None:
                return
            row.prev_close, row.day_close = s.prev_close, s.day_close
            self._version += 1

    def _on_live(self, live: bool) -> None:
        self._live = live
        with self._lock:
            self._version += 1

    # -- reading --------------------------------------------------------------------

    @property
    def version(self) -> int:
        """Bumped on every change a reader could see; for repaint decisions."""
        return self._version

    def snapshot(self) -> dict[str, TopQuote]:
        """Each name with a price. Empty while the link is down, so a frozen
        feed reads as '—' rather than as current prices."""
        if not self._live:
            return {}
        rth = self._is_rth()
        from_close = after_close(self._now_et())
        with self._lock:
            rows = [(sym, row.print_price, row.trade_price, row.bid, row.ask, row.day_volume,
                      row.day_turnover, row.prev_close, row.day_close, row.float_shares)
                     for sym, row in self._rows.items()]
        out: dict[str, TopQuote] = {}
        for sym, printed, traded, bid, ask, volume, turnover, prev_close, day_close, flt in rows:
            midpoint = False
            if _positive(printed):
                price = printed
            elif rth or not (_positive(bid) and _positive(ask) and ask >= bid):
                price = traded
            else:
                price, midpoint = (bid + ask) / 2.0, True
            if not _positive(price):
                continue
            base = day_close if from_close and _positive(day_close) else prev_close
            change = (price - base) / base * 100.0 if _positive(base) else math.nan
            out[sym] = TopQuote(price=price, change_pct=change, midpoint=midpoint,
                                volume=volume, dollar_volume=turnover, float_shares=flt)
        return out

"""
webscan/feed.py

Live prices for every watched stock: one tastytrade DXLink link of the web
scanner's own (momo-algo's DxLinkTapeLink), carrying the tape, Trade (day
volume), Summary (closes and the open) and Quote, as the momo-algo top list
and ScalpFeed's watchlist do. Prints pass the merged tape's filter, so the
price matches what the tape and the Quantower watchlist show.
"""

from __future__ import annotations

import logging

from market_data.tape_merge import TastytradePrint, TastytradeTrade, tastytrade_print_shows
from market_data.tastytrade_stream import (
    FEED_FIELDS, DxLinkTapeLink, TastytradeQuote, TastytradeSummary, shared_api,
)
from webscan.engine import Engine

logger = logging.getLogger(__name__)

WEBSCAN_FEED_FIELDS: dict[str, list[str]] = {
    **FEED_FIELDS,
    "Summary": ["eventType", "eventSymbol", "dayOpenPrice", "dayClosePrice", "prevDayClosePrice"],
    "Quote": ["eventType", "eventSymbol", "bidPrice", "askPrice"],
}


class Feed:
    def __init__(self, engine: Engine, credentials_path: str) -> None:
        self._engine = engine
        self._link = DxLinkTapeLink(
            shared_api(credentials_path), self._on_print, self._on_trade, engine.set_feed_live,
            feed_fields=WEBSCAN_FEED_FIELDS, on_summary=self._on_summary, on_quote=self._on_quote,
            label="webscan",
        )

    def start(self) -> None:
        self._link.start()

    def stop(self) -> None:
        self._link.stop()

    def add(self, symbol: str) -> None:
        self._link.add(symbol)

    def remove(self, symbol: str) -> None:
        self._link.remove(symbol)

    def _on_print(self, p: TastytradePrint) -> None:
        if p.sale != "NEW":
            return
        self._engine.on_print(
            p.symbol, p.price, p.time_ms,
            lambda last: tastytrade_print_shows(p.valid_tick, p.normal_odd_lot, p.price, p.bid, p.ask, last),
            # Trades/min as ScalpFeed counts it: round lots, made in the last minute.
            counts=p.valid_tick and p.arrival_wall * 1000.0 - p.time_ms < 60_000,
            round_lot=p.valid_tick,
            reopening=p.reopening,
        )

    def _on_trade(self, t: TastytradeTrade) -> None:
        self._engine.on_trade(t.symbol, t.price, t.day_volume, t.time_ms, t.day_turnover)

    def _on_summary(self, s: TastytradeSummary) -> None:
        self._engine.on_summary(s.symbol, s.prev_close, s.day_close, s.day_open)

    def _on_quote(self, q: TastytradeQuote) -> None:
        self._engine.on_quote(q.symbol, q.bid, q.ask)

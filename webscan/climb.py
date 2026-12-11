"""
webscan/climb.py

How many places each stock climbed or dropped in the Top Gainers list over
the last 5 minutes: the number the page shows inside its up/down arrow.

A port of ScalpFeed's ScanRanks (~/.scalpfeed/project, Feed/ScanRanks.cs),
the logic behind the Mark size column of the Quantower Top Gainers watchlist:
the stock's place now against its place in the newest list 5 minutes old or
more, or, in the first 5 minutes, against the first list. A stock that wasn't
on that list counts from one place below its last row. +3 is up three places,
-2 down two, 0 back where it was; None for a stock not on the list now, or
before a second list.

The one difference: ScalpFeed ranks by IBKR's scan order; this ranks by the
list the page shows (change from close), recorded at most once a second.
"""

from __future__ import annotations

from typing import Optional

LOOKBACK_SECS = 300.0
RECORD_EVERY_SECS = 1.0
# A list is only kept once nearly every stock on it has a price. At startup the
# first lists were empty or nearly so, and every stock then looked as if it had
# dropped from below them (2026-12-03: no up arrow had a number for 5 minutes).
COMPLETE_SHARE = 0.9


class Climb:
    def __init__(self, lookback: float = LOOKBACK_SECS) -> None:
        self.lookback = lookback
        self.history: list[tuple[float, dict[str, int], int]] = []
        self.current: dict[str, int] = {}

    def record(self, names: list[str], t: float, listed: Optional[int] = None) -> None:
        """The list, best first, at *t* (seconds); *listed* is how many stocks are on it
        with or without a price. Skipped when under 90% of them are priced, or when
        under a second after the last one kept."""
        if not names or (listed and len(names) < COMPLETE_SHARE * listed):
            return
        if self.history and t - self.history[-1][0] < RECORD_EVERY_SECS:
            return
        ranks: dict[str, int] = {}
        for i, name in enumerate(names, 1):
            ranks.setdefault(name, i)
        self.history.append((t, ranks, len(names)))
        self.current = ranks
        # Keep the newest that's 5 minutes old or more, and everything after it.
        cutoff = t - self.lookback
        while len(self.history) >= 2 and self.history[1][0] <= cutoff:
            self.history.pop(0)

    def change(self, symbol: str, t: float) -> Optional[int]:
        now = self.current.get(symbol)
        if len(self.history) < 2 or now is None:
            return None
        cutoff = t - self.lookback
        baseline = self.history[0]
        for item in reversed(self.history):
            if item[0] <= cutoff:
                baseline = item
                break
        before = baseline[1].get(symbol, baseline[2] + 1)
        return before - now

    def clear(self) -> None:
        self.history.clear()
        self.current = {}

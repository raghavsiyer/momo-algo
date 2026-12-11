"""
webscan/halts.py

The Halts panel: a watchlist of the stocks halted right now. A stock is on it
from its halt until it trades again, then it comes off (as on the 5 Pillars
Scan, a stock shows only while it qualifies). Regular hours only (09:30-16:00
ET): a halt from before 09:30 that's still on then shows from 09:30.

Where the halts come from: Nasdaq Trader's halt RSS (every US listing), which the
News Room already reads every 15 s (newsroom.NasdaqHalts); the engine gets each
poll's halts (Engine.add_halts). That feed gives the halt time, the reason code
(LUDP, LUDS and M are the limit up-limit down volatility pauses; T1, T2... news
and other halts), the pause threshold price (the LULD band a pause hit, when
Nasdaq fills it in) and the resumption trade time once it's set. The feed keeps
a halt listed all day, resumption time and all, so it can't say by itself
whether a stock is still halted. Trading again, from the stock's own prints:

- its re-opening print (trade condition 5), any time after the halt;
- else its first print from Nasdaq's resumption time on (2 s early allowed);
- else, for a volatility pause with no time posted, from 4.5 minutes after the
  halt (a pause lasts 5). Any other halt with no time posted needs the re-opening
  print or the time: a stray print during a news halt doesn't end it;
- for a stock watched only after it resumed, a minute bar after the halt that
  runs past those times.

A later halt of the same stock ends an earlier one. With no print seen, a halt
comes off a while after its posted resumption time (Settings.halts_resume_grace_secs):
a stock the feed isn't getting, or one that resumed before the engine started.

Up or down (volatility pauses only), which the feed doesn't say: the price going
into the halt against the average price of the 5 minutes before it, which is
what LULD's bands are set around. The price going in is the pause threshold
price when the feed gives one, else the last print before the halt. Points come
from the stock's own prints when it was watched before the halt, else from
today's minute bars.

Resume time: the feed's resumption trade time; until it's posted, a volatility
pause's is expected 5 minutes after the halt (LULD's pause), then each further
5 minutes the pause is extended while no print comes.

A row's short fields (the engine's ``halts/<key>``): s symbol, t halted (ms),
rs reason code, w reason text, r the feed's resumption time, er the expected one
(no feed time yet), d 1 halted up / -1 down (volatility pauses only), then the
standard columns (p, v, f, rd, r5, g, c, tm, dv, tt, n).
"""

from __future__ import annotations

import logging
import math
import threading
from dataclasses import dataclass
from datetime import date, datetime
from typing import Callable, Iterable, Optional

from webscan.state import ET, RTH_CLOSE, RTH_OPEN, positive

logger = logging.getLogger(__name__)

LULD_CODES = frozenset({"LUDP", "LUDS", "M"})
PAUSE_MS = 5 * 60_000                 # an LULD pause lasts 5 minutes, extended 5 at a time
LOOKBACK_MS = 5 * 60_000              # LULD's reference price: the average of the last 5 minutes
LULD_EARLIEST_MS = 4 * 60_000 + 30_000
FEED_EARLY_MS = 2_000                 # a print this early still counts for the feed's resumption time
EXTEND_GRACE_MS = 15_000              # no print this long after the expected time: the pause was extended
SAME_PRICE = 0.001                    # within 0.1% of the average: no direction


@dataclass
class Halt:
    sym: str
    ms: int                               # halted, epoch ms
    code: str = ""                        # reason code: LUDP, T1, ...
    why: str = ""                         # "Volatility pause (LUDP) · NASDAQ"
    resume_ms: Optional[int] = None       # the feed's resumption trade time
    threshold: Optional[float] = None     # LULD pause threshold price
    direction: int = 0                    # 1 up, -1 down, 0 not known (or not a pause)

    @property
    def key(self) -> str:
        """Its id in the hub (Firebase keys can't hold '.')."""
        return f"{int(self.ms):013d}-{self.sym.replace('.', '_')}"

    @property
    def luld(self) -> bool:
        return self.code in LULD_CODES

    def earliest_resume_ms(self) -> Optional[int]:
        """The earliest print, other than the re-opening print, that shows the stock trading
        again; None while only the re-opening print can (a halt other than a volatility
        pause, with no resumption time posted yet)."""
        if self.resume_ms:
            return max(self.ms + 1, self.resume_ms - FEED_EARLY_MS)
        return self.ms + LULD_EARLIEST_MS if self.luld else None

    def expected_resume_ms(self, now_ms: float) -> Optional[int]:
        """When a volatility pause with no feed time yet should resume: 5 minutes after
        the halt, then 5 more each time that passes with no print (an extension)."""
        if self.resume_ms or not self.luld:
            return None
        k = max(1, math.ceil((now_ms - self.ms - EXTEND_GRACE_MS) / PAUSE_MS))
        return int(self.ms + k * PAUSE_MS)

    def resumed_by(self, ms: float, reopening: bool = False) -> bool:
        """Whether a print at *ms* shows the stock trading again: its re-opening print, or
        any print from the earliest resumption time on."""
        if ms <= self.ms:
            return False
        if reopening:
            return True
        earliest = self.earliest_resume_ms()
        return earliest is not None and ms >= earliest

    def resumed_in(self, bars: list[tuple[int, float, float]]) -> bool:
        """Today's minute bars (start second, open, close), for a stock that may have resumed
        before it was watched: a bar starting after the halt that runs past the earliest
        resumption time shows it traded again (no prints happen while it's halted)."""
        earliest = self.earliest_resume_ms()
        if earliest is None:
            return False
        return any(sec * 1000 >= self.ms and sec * 1000 + 60_000 > earliest and positive(opened)
                   for sec, opened, _close in bars)

    def overdue(self, now_ms: float, grace_ms: float) -> bool:
        """Its posted resumption time is *grace_ms* past (0: never) and no print said so."""
        return bool(self.resume_ms) and grace_ms > 0 and now_ms >= self.resume_ms + grace_ms


def from_raw(raw) -> Optional[Halt]:
    """A halt from a News Room item (newsroom.Raw of kind "halt"), or None."""
    if getattr(raw, "kind", "") != "halt" or not raw.tickers or not raw.ms:
        return None
    why = raw.headline[len("Trading halt: "):] if raw.headline.startswith("Trading halt: ") else raw.headline
    threshold = getattr(raw, "threshold", None)
    return Halt(raw.tickers[0], int(raw.ms), getattr(raw, "code", "") or "", why,
                int(raw.resume_ms) if raw.resume_ms else None,
                float(threshold) if positive(threshold) else None)


def direction(points: Iterable[tuple[float, float]], halt_ms: int,
              threshold: Optional[float] = None) -> int:
    """1 when a stock went into its halt above the average price of the 5 minutes before
    it (it hit the upper LULD band), -1 below (the lower band), 0 when it can't be told.
    *points* are (ms, price); the price going in is *threshold* when given, else the last
    point before the halt."""
    before = sorted((ms, p) for ms, p in points if halt_ms - LOOKBACK_MS <= ms < halt_ms and positive(p))
    if not before:
        return 0
    average = sum(p for _, p in before) / len(before)
    into = threshold if positive(threshold) else before[-1][1]
    if into > average * (1 + SAME_PRICE):
        return 1
    if into < average * (1 - SAME_PRICE):
        return -1
    return 0


def bar_points(bars: list[tuple[int, float, float]], halt_ms: int) -> list[tuple[float, float]]:
    """Minute bars (start second, open, close) as points for direction(): each bar's close at
    its last moment before the halt (the halt's own minute closes on the last print before it)."""
    out = []
    for sec, _open, close in bars:
        start = sec * 1000
        if start <= halt_ms:
            out.append((min(start + 59_999, halt_ms - 1), close))
    return out


def in_regular_hours(halt: Halt, day: date) -> bool:
    """Whether *halt* is one of *day*'s regular-hours halts: halted that day before 16:00
    ET and still halted at 09:30 or later (a pre-market news halt still on at the open
    counts; one over before it doesn't)."""
    if datetime.fromtimestamp(halt.ms / 1000.0, ET).date() != day:
        return False
    opens = datetime.combine(day, RTH_OPEN, ET).timestamp() * 1000
    closes = datetime.combine(day, RTH_CLOSE, ET).timestamp() * 1000
    return halt.ms < closes and (halt.resume_ms is None or halt.resume_ms >= opens)


def regular_hours_started(day: date, now_ms: float) -> bool:
    return now_ms >= datetime.combine(day, RTH_OPEN, ET).timestamp() * 1000


def small_enough(facts: tuple[Optional[float], Optional[float]], max_cap: float,
                 max_price_no_cap: float) -> bool:
    """The News Room's small-cap rule: market cap at or under *max_cap* (0: any); with no
    share count, a last close at or under *max_price_no_cap*; neither known: kept."""
    if not max_cap:
        return True
    cap, close = facts
    if cap is not None:
        return cap <= max_cap
    if close is not None:
        return close <= max_price_no_cap
    return True


class Poller:
    """Nasdaq Trader's halts on a thread of their own, for when the News Room isn't
    reading them (it's off, or HALT isn't among its sources)."""

    def __init__(self, source, on_halts: Callable[[list], None], every: float) -> None:
        self._source = source
        self._on_halts = on_halts
        self._every = every
        self._stop = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True, name="webscan-halts").start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        failures = 0
        while not self._stop.is_set():
            try:
                raws = self._source.poll()
                if raws:
                    self._on_halts(raws)
                failures = 0
            except Exception as exc:
                failures += 1
                if failures == 1:
                    logger.warning("[webscan] Nasdaq Trader's halts failed (%s); retrying", exc)
            self._stop.wait(min(self._every * 2 ** failures, 300.0))

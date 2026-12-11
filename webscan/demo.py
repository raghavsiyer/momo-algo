"""
webscan/demo.py

A made-up market for trying the page with no feeds (evenings, weekends):
``python -m webscan --demo``. Forty-odd invented tickers drift, and every
so often one squeezes for a minute or two, so both scanners fire, the Top
Gainers reorder and the flames show every colour. Companies are named
"Demo <SYM> Inc." and headlines say they're demo headlines.

Every minute or so one of the leaders is halted, as Nasdaq Trader's feed would
post it, for the Halts panel: a run up into a volatility pause (LUDP) that
reopens 75 s later, its time posted 10 s in (the countdown shows at once); a
drop into one whose time is never posted, so it reopens at the expected 5
minutes; or a news halt (T1, then T3 with a time 2 minutes out). Each reopens
on a re-opening print. Real pauses are 5 minutes; these are shorter to watch.
"""

from __future__ import annotations

import math
import random
import threading
import time
from datetime import datetime, timedelta

from webscan.engine import Engine
from webscan.newsroom import Raw
from webscan.state import ET, SLOTS, session_start_ms

_LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ"
_HEADLINES = (
    "{s} demo headline: announces agreement to commercialize lead product",
    "{s} demo headline: receives FDA clearance for device",
    "{s} demo headline: prices registered direct offering",
    "{s} demo headline: reports third quarter results",
    "{s} demo headline: enters strategic partnership",
    "{s} demo headline: regains compliance with listing rule",
)


class _Stock:
    def __init__(self, rng: random.Random, sym: str) -> None:
        self.sym = sym
        self.prev_close = round(rng.choice([rng.uniform(0.3, 1.0), rng.uniform(1, 5), rng.uniform(1, 5),
                                            rng.uniform(5, 20), rng.uniform(20, 60)]), 2)
        self.price = self.prev_close * (1 + rng.uniform(0.02, 0.6))
        self.volume = rng.uniform(20_000, 3_000_000)
        self.float_shares = rng.choice([rng.uniform(0.6e6, 9e6), rng.uniform(10e6, 60e6),
                                        rng.uniform(60e6, 300e6)])
        self.avg_volume = self.volume / rng.uniform(0.3, 40)
        self.squeeze_until = 0.0
        self.news_ago = rng.choice([None, 600, 3 * 3600, 2 * 86400, 20 * 86400])
        self.run = 0                 # 1 / -1: running into a halt, up or down
        self.run_until = 0.0
        self.halted_until = 0.0      # no prints until then, a re-opening print at it
        self.halt_kind = ""


_HALT_URL = "https://www.nasdaqtrader.com/trader.aspx?id=TradeHalts"
_HALT_TEXT = {"LUDP": "Trading halt: Volatility pause (LUDP) · NASDAQ",
              "T1": "Trading halt: News pending (T1) · NASDAQ",
              "T3": "Trading halt: News and resumption times (T3) · NASDAQ"}


class DemoMarket:
    """Stands in for the feed, history, news and scanner."""

    def __init__(self, engine: Engine, count: int = 45, seed: int = 7) -> None:
        self._engine = engine
        self._rng = random.Random(seed)
        names: set[str] = set()
        while len(names) < count:
            names.add("".join(self._rng.choice(_LETTERS) for _ in range(self._rng.choice((3, 4, 4)))))
        self._stocks = {s: _Stock(self._rng, s) for s in sorted(names)}
        self._extra: dict[str, _Stock] = {}
        self._stop = threading.Event()
        self._halts: list[dict] = []          # what the made-up halt feed has posted
        self._next_halt = time.time() + 20
        self._kinds = ["down", "up", "news"]   # taken in turn, so each shows soon
        self._last_post = 0.0

    # feed / history / news interfaces
    def add(self, symbol: str) -> None:
        if symbol not in self._stocks and symbol not in self._extra:
            self._extra[symbol] = _Stock(self._rng, symbol)
        st = self._stocks.get(symbol) or self._extra[symbol]
        self._engine.on_summary(symbol, st.prev_close, math.nan, st.prev_close * 1.1)

    def remove(self, symbol: str) -> None:
        self._extra.pop(symbol, None)

    def request(self, symbol: str, urgent: bool = False) -> None:
        st = self._stocks.get(symbol) or self._extra.get(symbol)
        if st is None:
            return
        now = time.time()
        start = session_start_ms(datetime.now(ET).date()) // 1000
        minutes = []
        # Walked back from the price now, so the last minutes meet the live prints (a demo
        # halt's up or down is read against them).
        price = st.price
        for sec in reversed(range(int(max(start, now - 3 * 3600)), int(now) - 60, 60)):
            minutes.append((sec, price, price * 1.004, price * 0.996, st.volume / 300, st.volume / 300 / 800, price))
            price = max(0.05, price / (1 + self._rng.uniform(-0.01, 0.012)))
        minutes.reverse()
        hod = max([m[2] for m in minutes] + [st.price])
        minutes.append((int(now) - 60, st.price, hod, st.price * 0.99, st.volume / 300, 1, st.price))
        self._engine.apply_today(symbol, minutes)
        self._engine.apply_daily(symbol, st.avg_volume, st.prev_close * self._rng.uniform(1.1, 3.0),
                                 self._rng.random() < 0.4)
        self._engine.apply_slots(symbol, [st.avg_volume / SLOTS * self._rng.uniform(0.5, 2)
                                          for _ in range(SLOTS)])
        self._engine.apply_float(symbol, st.float_shares)
        heads = []
        if st.news_ago is not None:
            for i, text in enumerate(self._rng.sample(_HEADLINES, 3)):
                ms = int((now - st.news_ago - i * 86400 * 2) * 1000)
                heads.append({"h": text.format(s=symbol), "ms": ms, "u": "", "s": "demo"})
        self._engine.apply_news(symbol, heads, f"Demo {symbol} Inc.", self._rng.choice(
            ["NASDAQ", "NYSE American", "NYSE"]))

    def request_today(self, symbol: str) -> None:
        """Nothing: made-up minute bars wouldn't match the prints a demo halt came out of
        (the engine has those prints already)."""

    # halts
    def _maybe_halt(self, now: float) -> None:
        if now < self._next_halt:
            return
        self._next_halt = now + self._rng.uniform(45, 90)
        kind = self._kinds[0]
        leaders = sorted(self._stocks.values(), key=lambda s: -(s.price / s.prev_close))[:15]
        # A drop into a lower-band pause needs the price to fall under its 5-minute average,
        # so not one that squeezed in the last 5 minutes (it would still be above it).
        free = [s for s in leaders if not s.run and not s.halted_until
                and (kind != "down" or s.squeeze_until < now - 300)]
        if not free:
            return
        self._kinds.append(self._kinds.pop(0))
        st = self._rng.choice(free)
        st.halt_kind = kind
        if st.halt_kind == "news":
            self._halt(st, now)
        else:
            st.run, st.run_until = (1 if st.halt_kind == "up" else -1), now + 20

    def _halt(self, st: _Stock, now: float) -> None:
        st.run = 0
        ms = int(now * 1000)
        if st.halt_kind == "up":          # its time posted 10 s in; half give the band hit
            st.halted_until = now + 75
            self._halts.append({"s": st.sym, "ms": ms, "code": "LUDP", "r": ms + 75_000, "r_at": now + 10,
                                "th": round(st.price, 4) if self._rng.random() < 0.5 else None})
        elif st.halt_kind == "down":      # no time posted: the expected 5 minutes
            st.halted_until = now + 300
            self._halts.append({"s": st.sym, "ms": ms, "code": "LUDP", "r": None, "r_at": None, "th": None})
        else:                             # news pending, then news and a time 2 minutes out
            st.halted_until = now + 120
            self._halts.append({"s": st.sym, "ms": ms, "code": "T1", "r": ms + 120_000, "r_at": now + 20,
                                "th": None, "then": "T3"})
        self._last_post = 0.0

    def _post_halts(self, now: float) -> None:
        """What Nasdaq Trader's feed would say now, every 2 s (its every 15 s, sped up)."""
        if now - self._last_post < 2:
            return
        self._last_post = now
        self._halts = [h for h in self._halts if now * 1000 - h["ms"] < 6 * 3600_000]
        raws = []
        for h in self._halts:
            posted = h["r_at"] is not None and now >= h["r_at"]
            code = h.get("then", h["code"]) if posted else h["code"]
            raws.append(Raw("HALT", h["ms"], _HALT_TEXT[code], _HALT_URL, [h["s"]], kind="halt",
                            key=f"halt|{h['s']}|{h['ms']}", resume_ms=h["r"] if posted else None,
                            code=code, threshold=h["th"]))
        if raws:
            self._engine.add_halts(raws)

    # scanner
    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True, name="webscan-demo").start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        self._engine.set_scanner_ok(True)
        self._engine.set_feed_live(True)
        last_scan = 0.0
        while not self._stop.is_set():
            now = time.time()
            if now - last_scan > 2:
                ranked = sorted(self._stocks.values(), key=lambda s: -(s.price / s.prev_close))
                self._engine.set_universe([s.sym for s in ranked])
                last_scan = now
            self._maybe_halt(now)
            self._post_halts(now)
            for st in list(self._stocks.values()) + list(self._extra.values()):
                reopening = False
                if st.halted_until:
                    if now < st.halted_until:
                        continue
                    # Re-opens: up pauses mostly higher, down ones mostly lower, news either way.
                    jump = {"up": (-0.06, 0.25), "down": (-0.15, 0.06), "news": (-0.3, 0.6)}[st.halt_kind]
                    st.price = max(0.05, st.price * (1 + self._rng.uniform(*jump)))
                    st.halted_until = 0.0
                    reopening = True
                    step, size = 0.0, self._rng.uniform(20_000, 200_000)
                elif st.run:
                    if now >= st.run_until:
                        self._halt(st, now)
                        continue
                    step = st.run * self._rng.uniform(0.002, 0.005)
                    size = self._rng.uniform(2_000, 20_000)
                elif st.squeeze_until < now and self._rng.random() < 0.0008:
                    st.squeeze_until = now + self._rng.uniform(40, 120)
                    continue
                elif st.squeeze_until > now:
                    step = self._rng.uniform(-0.002, 0.009)
                    size = self._rng.uniform(2_000, 40_000)
                elif self._rng.random() < 0.3:
                    step = self._rng.uniform(-0.003, 0.0028)
                    size = self._rng.uniform(100, 5_000)
                else:
                    continue
                st.price = max(0.05, st.price * (1 + step))
                st.volume += size
                ms = int(now * 1000)
                st.dollars = getattr(st, "dollars", st.volume * st.price) + size * st.price
                self._engine.on_trade(st.sym, st.price, st.volume, ms, st.dollars)
                self._engine.on_print(st.sym, round(st.price, 4), ms, lambda last: True, reopening=reopening)
            self._stop.wait(0.2)

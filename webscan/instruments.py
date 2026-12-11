"""
webscan/instruments.py

What each scanned symbol is, so ETFs "and stuff" stay off Top Gainers and
out of both scanners (the user, 2026-12-03). From tastytrade's instrument
lookup (GET /instruments/equities/<symbol>), as ScalpFeed's TastytradeApi
reads it:

- ``is-etf``: every ETF, the leveraged and inverse ones included (SBIT, BTCZ,
  IONX, JNUG, CONI, SOXS were on the list that morning).
- The description's last part names the security: "... - Right", "... - Warrant",
  "... - Unit", "... - 11% Series B Cumulative ...", "... Notes due 2029", "... ETN".
  Those are left out too; "Common Stock", "Class A Ordinary Shares" and
  "American Depositary Shares" stay.

Answers are kept in ~/.scalpfeed/webscan-instruments.json and asked again after
a week. A lookup that fails lets the symbol through (a real stock is never
hidden by a network error) and is retried at the next scan.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable, Optional

from webscan.settings import SCALPFEED_DIR

logger = logging.getLogger(__name__)

CACHE_PATH = SCALPFEED_DIR / "webscan-instruments.json"
KEEP_SECS = 7 * 86400
WORKERS = 8

# The security type at the end of the description ("<company> - <type>"), and
# what each kind is called in the log.
_KINDS = (
    (re.compile(r"\brights?\b", re.I), "right"),
    (re.compile(r"\bwarrants?\b", re.I), "warrant"),
    (re.compile(r"\bunits?\b", re.I), "unit"),
    (re.compile(r"\b(preferred|cumulative|perpetual)\b|\d+(\.\d+)?%\s+series", re.I), "preferred"),
    (re.compile(r"\b(ETNs?|exchange[- ]traded notes?)\b", re.I), "ETN"),
    (re.compile(r"\b(notes?|debentures?|subordinated)\b", re.I), "note"),
)
_ETN = re.compile(r"\b(ETNs?|exchange[- ]traded notes?)\b", re.I)


def kind_of(info: dict) -> Optional[str]:
    """Why a symbol is left out ("ETF", "right", ...), or None for a stock."""
    if info.get("is-etf"):
        return "ETF"
    if info.get("is-index"):
        return "index"
    desc = str(info.get("description") or "")
    security = desc.rsplit(" - ", 1)[-1]
    for pattern, kind in _KINDS:
        if pattern.search(security):
            return kind
    if _ETN.search(desc):
        return "ETN"
    return None


class Instruments:
    def __init__(self, lookup: Callable[[str], Optional[dict]], path: Path = CACHE_PATH,
                 clock: Callable[[], float] = time.time) -> None:
        self._lookup = lookup
        self._path = path
        self._clock = clock
        self._lock = threading.Lock()
        self._known: dict[str, dict] = {}
        self._pool = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="webscan-instr")
        self._load()

    def _load(self) -> None:
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                self._known = {k: v for k, v in data.items() if isinstance(v, dict)}
        except (OSError, ValueError):
            self._known = {}

    def _save(self) -> None:
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".tmp")
            with self._lock:
                text = json.dumps(self._known, indent=0, sort_keys=True)
            tmp.write_text(text, encoding="utf-8")
            tmp.replace(self._path)
        except OSError as exc:
            logger.debug("[webscan:instruments] couldn't save %s: %s", self._path, exc)

    def excluded(self, symbol: str) -> Optional[str]:
        """Why *symbol* is left out, from what's known so far (None: a stock, or unknown)."""
        with self._lock:
            item = self._known.get(symbol)
        return item.get("kind") if item else None

    def description(self, symbol: str) -> str:
        """tastytrade's description as kept ("Quantum X Labs Inc. - Common Stock"), or ""."""
        with self._lock:
            item = self._known.get(symbol)
        return (item or {}).get("d") or ""

    def _fresh(self, symbol: str) -> bool:
        with self._lock:
            item = self._known.get(symbol)
        return bool(item) and self._clock() - item.get("t", 0) < KEEP_SECS

    def _ask(self, symbol: str) -> None:
        try:
            info = self._lookup(symbol)
        except Exception as exc:
            logger.debug("[webscan:instruments] %s lookup failed: %s", symbol, exc)
            return
        if info is None:
            return
        kind = kind_of(info)
        with self._lock:
            self._known[symbol] = {"kind": kind, "t": self._clock(),
                                   "d": str(info.get("description") or "")[:80]}
        if kind:
            logger.info("[webscan] leaving out %s: %s (%s)", symbol, kind,
                        str(info.get("description") or "")[:60])

    def check(self, symbols: list[str]) -> list[str]:
        """Look up the symbols not known (or known over a week ago), several at once,
        and return those that are stocks. Unknown after a failed lookup: kept."""
        missing = [s for s in symbols if not self._fresh(s)]
        if missing:
            list(self._pool.map(self._ask, missing))
            self._save()
        return [s for s in symbols if not self.excluded(s)]


def tastytrade_lookup(api) -> Callable[[str], Optional[dict]]:
    """GET /instruments/equities/<symbol> through momo-algo's TastytradeApi."""
    def lookup(symbol: str) -> Optional[dict]:
        data = (api._get(f"/instruments/equities/{symbol}") or {}).get("data")
        return data if isinstance(data, dict) else None
    return lookup

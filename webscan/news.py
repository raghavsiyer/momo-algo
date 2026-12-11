"""
webscan/news.py

Headlines from Finnhub (momo-algo's FinnhubClient, FINNHUB_API_KEY in .env)
for every watched stock: when it's first watched, then every
``news_refresh_secs``, at no more than ``news_calls_per_min`` calls (the free
tier allows 60). A Quote panel symbol jumps the queue and also gets the
company name and exchange.

The page colours each symbol's flame from its newest headline: red under an
hour old, orange earlier today, yellow within the last 5 trading days.

Only headlines naming the stock count, by its ticker or its company's name
(the user, 2026-12-03): Finnhub files market roundups ("Small-Cap Top Movers:
Today's Session") under every stock they list, and those lit flames.
"""

from __future__ import annotations

import heapq
import logging
import re
import threading
import time
from typing import Callable, Optional

from webscan.settings import Settings

logger = logging.getLogger(__name__)

# Finnhub's exchange names -> what the quote panel shows.
_EXCHANGES = (
    ("NYSE MKT", "NYSE American"), ("NYSE AMERICAN", "NYSE American"), ("AMERICAN", "NYSE American"),
    ("ARCA", "NYSE Arca"), ("NEW YORK STOCK EXCHANGE", "NYSE"), ("NYSE", "NYSE"),
    ("NASDAQ", "NASDAQ"), ("CBOE", "Cboe"), ("BATS", "Cboe"), ("OTC", "OTC"),
)


def short_exchange(name: str) -> str:
    upper = (name or "").upper()
    for key, short in _EXCHANGES:
        if key in upper:
            return short
    return name or ""


# Words that end a company's legal name and that headlines often leave off.
_LEGAL = {"inc", "incorporated", "corp", "corporation", "co", "company", "ltd", "limited", "llc",
          "plc", "nv", "sa", "ag", "se", "lp", "the", "holdings", "holding"}


def core_name(name: str) -> str:
    """The part of a company's name a headline would use: "Quantum X Labs Inc." ->
    "Quantum X Labs", "Innventure, Inc." -> "Innventure", "Founder Group Limited -
    Class A Ordinary Shares" -> "Founder Group"."""
    name = (name or "").split(" - ")[0]
    words = re.findall(r"[A-Za-z0-9&']+", name.replace(".", ""))
    while words and words[-1].lower() in _LEGAL:
        words.pop()
    while words and words[0].lower() == "the":
        words.pop(0)
    return " ".join(words)


def title_key(headline: str) -> str:
    """A headline compared loosely (letters and digits, first 90): one release from two
    feeds, or Finnhub's copy and a wire's, is the same story."""
    return re.sub(r"[^a-z0-9]+", "", (headline or "").lower())[:90]


def better_copy(new: dict, old: dict) -> bool:
    """Whether headline *new* should replace *old*, the same story: a wire's copy replaces
    GlobeNewswire's sitemap one, whose title is only its link's words (webscan/newsroom.py)."""
    return old.get("s") == "GlobeNewswire" and new.get("s") != "GlobeNewswire"


# Market lists that name the stocks in their titles, so mentions() keeps them (the user,
# 2026-12-11: "get rid of the 'active stocks' news headlines"): ChartMill's "Most Active US
# Stocks on Dec. 10, 2026: OLOX, CNEY and PDC Among Volume Leaders", filed by Finnhub under
# each stock it lists.
_ACTIVE_LIST = re.compile(r"\b(?:most[- ]active|active (?:us |u\.s\. )?stocks|volume leaders)\b", re.IGNORECASE)


def active_list(headline: str) -> bool:
    """Whether a headline is a most-active-stocks list, not news of its own."""
    return bool(_ACTIVE_LIST.search(headline or ""))


def mentions(headline: str, symbol: str, name: str = "") -> bool:
    """Whether a headline names the stock: its ticker as a word in capitals (QXL,
    $QXL, NASDAQ:QXL), or its company's name, any case ("Quantum X Labs").

    A dot in the name is tried both ways: dropped ("U.S. Gold" -> "US Gold") and as a
    break between words ("XChange TEC.INC" -> "XChange TEC", its "INC" a legal word).
    Read only the first way, XHG's name was "XChange TECINC", and on 2026-12-09 Finnhub's
    three headlines about its $30 million deal ("XChange TEC.INC Announces ...", "XChange
    TEC Enters ...") were all left out of its Quote panel."""
    text = headline or ""
    if symbol and re.search(r"(?<![A-Za-z0-9])\$?" + re.escape(symbol.upper()) + r"(?![A-Za-z0-9])", text):
        return True
    text = text.replace("’", "'")
    for core in dict.fromkeys((core_name(name), core_name((name or "").replace(".", " ")))):
        if len(core) < 3:
            continue
        words = re.findall(r"[A-Za-z0-9&']+", core)
        pattern = r"(?<![A-Za-z0-9])" + r"[\s,.\-]+".join(re.escape(w) for w in words) + r"(?![A-Za-z0-9])"
        if re.search(pattern, text, re.IGNORECASE):
            return True
    return False


def tags_only(blurb: str, symbol: str) -> bool:
    """Whether a headline's blurb tags *symbol* with its exchange ("(Nasdaq: XHG)",
    "(NASDAQ:XHG)") and no other stock: how a company's own release starts. For headlines
    :func:`mentions` misses: XHG's "XChange TEC.INC Announces ..." (2026-12-09), or
    "Olenox Sets Record Date ..." and "IceCure Reports ..." under Olenox Industries and
    IceCure Medical. Roundups ("12 Industrials Stocks Moving In ...") tag every stock they
    list, so a blurb tagging two or more doesn't count. Tried on 2026-12-10's 17 alerted
    stocks: 7 more headlines, all the companies' own, and none of 6 roundups."""
    from webscan.newsroom import plain, tickers_in
    return bool(symbol) and tickers_in(plain(blurb)) == [symbol.upper()]


class Profiles:
    """Company, country and sector for the Quote panel's subheading ("Innventure Inc |
    US | Financial Services", the user, 2026-12-03), from the profile file ScalpFeed,
    momo-algo and the web scanner share (market_data/company_cache.py: FMP's company
    profile, one call per stock across all three). Finnhub's name, country and industry
    fill what FMP has none of; those stay here and aren't written to the shared file."""

    def __init__(self, finnhub, profile_of=None) -> None:
        self._finnhub = finnhub
        if profile_of is None:
            from market_data.company_cache import profile as profile_of
        self._profile_of = profile_of
        self._finnhub_seen: dict[str, dict] = {}

    def get(self, symbol: str) -> dict:
        try:
            entry = self._profile_of(symbol) or {}
        except Exception as exc:
            logger.debug("[webscan:news] %s shared profile failed: %s", symbol, exc)
            entry = {}
        out = {"name": entry.get("name") or "", "exchange": short_exchange(entry.get("exchange") or ""),
               "country": (entry.get("code") or "").upper(), "sector": entry.get("sector") or ""}
        if all(out[k] for k in ("name", "country", "sector")):
            return out
        extra = self._finnhub_seen.get(symbol)
        if extra is None:
            extra = {}
            try:
                f = self._finnhub.get_profile(symbol)
                if f is not None:
                    extra = {"name": f.name, "exchange": short_exchange(f.exchange),
                             "country": (f.country or "").upper(), "sector": f.sector}
            except Exception as exc:
                logger.debug("[webscan:news] %s Finnhub profile failed: %s", symbol, exc)
            self._finnhub_seen[symbol] = extra
        for key, value in extra.items():
            out[key] = out[key] or value or ""
        return out


class News:
    def __init__(self, engine, settings: Settings, client=None,
                 name_of: Optional[Callable[[str], str]] = None) -> None:
        self._engine = engine
        self._s = settings
        self._client = client
        self._name_of = name_of        # a stock's company name, for keeping only headlines that name it
        self._profiles: Optional[Profiles] = None
        self._queue: list[tuple[int, float, str, bool]] = []
        self._next_due: dict[str, float] = {}
        self._profiled: set[str] = set()
        self._cv = threading.Condition()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._client is None:
            try:
                from market_data.finnhub_client import FinnhubClient
                self._client = FinnhubClient()
            except Exception as exc:
                logger.error("[webscan:news] no Finnhub client (%s): no headlines or flames", exc)
                return
        self._thread = threading.Thread(target=self._run, daemon=True, name="webscan-news")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._cv:
            self._cv.notify_all()

    def request(self, symbol: str, urgent: bool = False) -> None:
        with self._cv:
            heapq.heappush(self._queue, (0 if urgent else 1, time.monotonic(), symbol, urgent))
            self._cv.notify()

    def _run(self) -> None:
        gap = 60.0 / max(1, self._s.news_calls_per_min)
        while not self._stop.is_set():
            with self._cv:
                while not self._queue and not self._stop.is_set():
                    self._cv.wait(1.0)
                if self._stop.is_set():
                    return
                priority, due, symbol, urgent = self._queue[0]
                now = time.monotonic()
                if due > now:
                    self._cv.wait(min(due - now, 1.0))
                    continue
                heapq.heappop(self._queue)
            if not self._engine.wants(symbol):
                continue
            if not urgent and time.monotonic() < self._next_due.get(symbol, 0.0) - 1.0:
                continue
            self._fetch(symbol, profile=urgent and symbol not in self._profiled)
            self._next_due[symbol] = time.monotonic() + self._s.news_refresh_secs
            with self._cv:
                heapq.heappush(self._queue, (1, self._next_due[symbol], symbol, False))
            self._stop.wait(gap)

    def _fetch(self, symbol: str, profile: bool) -> None:
        minutes_back = (self._s.news_trading_days + 4) * 24 * 60
        try:
            articles = self._client.get_recent_news(symbol, minutes_back=minutes_back)
        except Exception as exc:
            logger.warning("[webscan:news] %s headlines failed: %s", symbol, exc)
            return
        info: dict = {}
        if profile:
            if self._profiles is None:
                self._profiles = Profiles(self._client)
            info = self._profiles.get(symbol)
            if info.get("name"):
                self._profiled.add(symbol)
        name = info.get("name") or ""
        if not name and self._name_of is not None:
            try:
                name = self._name_of(symbol) or ""
            except Exception as exc:
                logger.debug("[webscan:news] %s name lookup failed: %s", symbol, exc)
        # Kept when the headline names the stock, or its blurb (Finnhub's summary) tags it alone,
        # and isn't a most-active list.
        headlines = sorted(
            ({"h": a.title, "ms": int(a.published_at.timestamp() * 1000), "u": a.url, "s": a.source}
             for a in articles
             if a.title and not active_list(a.title)
             and (mentions(a.title, symbol, name) or tags_only(getattr(a, "summary", ""), symbol))),
            key=lambda h: -h["ms"],
        )
        self._engine.apply_news(symbol, headlines, info.get("name", ""), info.get("exchange", ""),
                                info.get("country", ""), info.get("sector", ""))

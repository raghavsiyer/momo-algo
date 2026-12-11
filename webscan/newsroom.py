"""
webscan/newsroom.py

The News Room panel's stream: press releases, SEC filings and trading halts
from free feeds, for small and micro caps (the user, 2026-12-03: "stream rss
feeds of globenewswire, business wire, pr newswire, accesswire, stock titan
rss, sec edgar api, and anything else free you know of. it'll focus on small
cap/micro cap tickers").

Each source is polled on its own thread, under an honest client name, with
conditional GETs where the feed allows them:

    ST    Stock Titan RSS, the last ~100 releases (about an hour) from every wire:
          GlobeNewswire, Business Wire, PR Newswire, ACCESS Newswire, Newsfile
    PRN   PR Newswire's all-releases RSS (the last 20)
    CNW   Cision Canada (newswire.ca), the same format; Canadian issuers listed in the US
    BW    Business Wire's all-news RSS: only its first ~250 KB of ~3,500 items are read
    YF    Yahoo Finance's per-ticker RSS for the Top Gainers and Quote symbols, one
          request every ``newsroom_yahoo_gap_secs``: a release on any wire for the
          stocks on the list (it had POLA's MOU on 2026-12-03 when Finnhub didn't)
    NQ    nasdaq.com's news RSS: the same symbols, taking turns with Yahoo, and its
          Stocks category every minute; commentary and rewrites, roundups left out
    GNW   GlobeNewswire's crawler sitemap (links only), matched by company name to
          the watched stocks; its RSS refuses non-browsers
    ZEN   Clementine's "TICKER - headline" posts in Zendoo's YouTube chat, from the
          log momo-algo writes while it runs (the scanner never reads YouTube)
    HALT  Nasdaq Trader's trade halts (every US listing), with resumption times
    SEC   EDGAR's latest filings by form (8-K, 6-K, S-1, S-3, 424B, 13D/G, Form 4); a
          small-cap 6-K is opened and its headline gets what it says (filing_text)

GlobeNewswire's and Newsfile's RSS refuse any client that isn't a browser and
ACCESS Newswire has no feed, so they come through Stock Titan and Yahoo (and
GlobeNewswire's through its sitemap, GNW). SEC asks
every program to name itself with a contact ("Name email@domain"); EDGAR stays
off until ``newsroom_sec_user_agent`` is set in ~/.scalpfeed/webscan.json.

Small caps: a ticker's market cap is its shares outstanding (the float cache
ScalpFeed shares, ~5,500 stocks) times its last close (Massive's grouped daily
bars, one call a day for every US stock). An item is kept when any of its
tickers is at or under ``newsroom_max_market_cap``; or, with no share count,
priced at or under ``newsroom_max_price_no_cap``; or known to neither (most
likely OTC or a new listing); or on the Top Gainers or Quote panel. Items
naming no US ticker are dropped.

The hub holds the kept items at news/<id> (the id hashes the first ticker and
the headline, so one release seen on two feeds shows once) and each source's
health at newsSrc/<code>. Items are logged per day and come back after a restart.

An item: h headline, ms published, a arrived, u link, s source code, t tickers,
m each ticker's market cap and p its last close (0 unknown), k "sec" or "halt"
(absent for a release), f SEC form, r a halt's resumption, b already out when
first seen (no chime).
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import re
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable, Optional
from zoneinfo import ZoneInfo

import requests

from webscan import filing_text
from webscan.news import active_list
from webscan.settings import HISTORY_DIR, Settings

logger = logging.getLogger(__name__)

ET = ZoneInfo("America/New_York")
USER_AGENT = "MomoScanner/1.0 (personal news reader)"
TIMEOUT = 15
MAX_BACKOFF_SECS = 300.0
CAPS_RELOAD_SECS = 600.0

# --------------------------------------------------------------------------------------
# parsing
# --------------------------------------------------------------------------------------

_ITEM = re.compile(r"<item\b[^>]*>(.*?)</item>", re.S | re.I)
_ENTRY = re.compile(r"<entry\b[^>]*>(.*?)</entry>", re.S | re.I)
_MARKUP = re.compile(r"<[^>]*>")


def _field(block: str, tag: str) -> str:
    """The text of the first <tag> in *block*, CDATA unwrapped (entities left in)."""
    m = re.search(rf"<{re.escape(tag)}\b[^>]*?(?<!/)>(.*?)</{re.escape(tag)}>", block, re.S | re.I)
    if not m:
        return ""
    text = m.group(1).strip()
    if text.startswith("<![CDATA["):
        text = text[9:]
        if text.endswith("]]>"):
            text = text[:-3]
    return text.strip()


def _attr(block: str, tag: str, attr: str) -> str:
    m = re.search(rf"<{re.escape(tag)}\b[^>]*?\b{attr}=([\"'])(.*?)\1", block, re.I)
    return html.unescape(m.group(2)) if m else ""


def plain(text: str) -> str:
    """Markup and entities out (descriptions are often escaped HTML), spaces single."""
    text = _MARKUP.sub(" ", html.unescape(text or ""))
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def rss_items(text: str) -> list[dict]:
    """RSS items as {title, link, date, desc, raw}; tolerant of a cut-off document."""
    out = []
    for block in _ITEM.findall(text or ""):
        out.append({
            "title": plain(_field(block, "title")),
            "link": plain(_field(block, "link")) or plain(_field(block, "guid")),
            "date": plain(_field(block, "pubDate") or _field(block, "dc:date")),
            "desc": plain(_field(block, "description")),
            "raw": block,
        })
    return out


def parse_date(text: str) -> Optional[int]:
    """Epoch ms from an RSS (RFC 822, "UT" included) or Atom (ISO 8601) date."""
    text = (text or "").strip()
    if not text:
        return None
    try:
        dt = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError):
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def et_ms(day: str, clock: str) -> Optional[int]:
    """Epoch ms from Nasdaq Trader's "12/03/2026" and "16:05:36.675" (Eastern)."""
    day, clock = (day or "").strip(), (clock or "").strip()
    if not day or not clock:
        return None
    for fmt in ("%m/%d/%Y %H:%M:%S.%f", "%m/%d/%Y %H:%M:%S"):
        try:
            return int(datetime.strptime(f"{day} {clock}", fmt).replace(tzinfo=ET).timestamp() * 1000)
        except ValueError:
            continue
    return None


# "(NASDAQ: ABCD)", "(NYSE American: ABC)", "(OTCQB: ABCD)", "(Nasdaq Capital Market: ABCD)",
# "(Cboe: CBOE)". Exchange names in any case; the ticker in capitals. TSX, CSE and other
# non-US listings aren't matched: the News Room is for stocks traded here.
_EXCHANGE = (r"(?i:nasdaq(?:\s*(?:cm|gm|gs|capital\s+market|global\s+(?:select\s+)?market))?"
             r"|nyse\s*american|nyse\s*mkt|nyse\s*arca|nyse|amex"
             r"|otc\s*(?:qb|qx|id|pk|pink|markets?)?|cboe(?:\s*bzx)?|bats)")
_TICKER = re.compile(r"(?<![A-Za-z])" + _EXCHANGE + r"\s*:\s*\$?([A-Z][A-Z0-9]{0,5}(?:\.[A-Z]{1,2})?)\b")


def tickers_in(text: str) -> list[str]:
    out: list[str] = []
    for m in _TICKER.finditer(text or ""):
        sym = m.group(1)
        if sym not in out:
            out.append(sym)
    return out


def _norm(headline: str) -> str:
    from webscan.news import title_key
    return title_key(headline)


def better(new: dict, old: dict) -> bool:
    from webscan.news import better_copy
    return better_copy(new, old)


def ticker_news(kind: str, form: str = "") -> bool:
    """Whether an item is also its stocks' own news, in the Quote panel's headlines and
    the flame (the user, 2026-12-03: "make sure the news room feeds into the ticker news"):
    releases and filings, but not halts or Form 4, so a volatility pause or an insider's
    filing doesn't light the flame red. They stay in the News Room."""
    return kind == "pr" or (kind == "sec" and form.strip().upper() not in ("4", "4/A"))


# --------------------------------------------------------------------------------------
# what a source returns
# --------------------------------------------------------------------------------------

@dataclass
class Raw:
    src: str                         # source code: ST, PRN, BW, CNW, YF, HALT, SEC
    ms: int                          # published, epoch ms
    headline: str
    url: str
    tickers: list[str]
    kind: str = "pr"                 # pr | sec | halt
    form: str = ""                   # SEC form type
    key: str = ""                    # identity when the text can change (halts, filings)
    resume_ms: Optional[int] = None  # a halt's resumption
    backfill: bool = False           # already out when first seen: no chime
    code: str = ""                   # a halt's reason code (LUDP, T1, ...)
    threshold: Optional[float] = None  # a volatility pause's threshold price (the LULD band it hit)

    def item_id(self) -> str:
        basis = self.key or f"{self.tickers[0] if self.tickers else ''}|{_norm(self.headline)}"
        return hashlib.sha1(basis.encode("utf-8")).hexdigest()[:16]


class FeedError(Exception):
    pass


class Fetcher:
    """One HTTP session per source: an honest client name and conditional GETs
    (an unchanged feed answers 304, and nothing is downloaded)."""

    def __init__(self, user_agent: str = USER_AGENT, session: Optional[requests.Session] = None) -> None:
        self.http = session or requests.Session()
        self.http.headers["User-Agent"] = user_agent
        self.http.headers["Accept-Encoding"] = "gzip, deflate"
        self._validators: dict[str, dict] = {}

    def get(self, url: str, params: Optional[dict] = None, *, limit_bytes: int = 0,
            cut_after: bytes = b"", remember: bool = True) -> Optional[str]:
        """The body as text, or None when unchanged since the last call. With
        *limit_bytes* only that much is read, cut back to the last *cut_after*. A page
        read once (a filing's documents) isn't *remember*ed for the next call."""
        key = url + ("?" + json.dumps(params, sort_keys=True) if params else "")
        headers = dict(self._validators.get(key, {}))
        with self.http.get(url, params=params, headers=headers, timeout=TIMEOUT,
                           stream=bool(limit_bytes)) as r:
            if r.status_code == 304:
                return None
            if r.status_code != 200:
                raise FeedError(f"HTTP {r.status_code}")
            if limit_bytes:
                buf = bytearray()
                for chunk in r.iter_content(65536):
                    buf += chunk
                    if len(buf) >= limit_bytes:
                        break
                body = bytes(buf)
                if cut_after and len(buf) >= limit_bytes:
                    end = body.rfind(cut_after)
                    body = body[:end + len(cut_after)] if end >= 0 else b""
            else:
                body = r.content
            validators = {}
            if r.headers.get("ETag"):
                validators["If-None-Match"] = r.headers["ETag"]
            if r.headers.get("Last-Modified"):
                validators["If-Modified-Since"] = r.headers["Last-Modified"]
            if remember:
                self._validators[key] = validators
        try:
            return body.decode("utf-8")
        except UnicodeDecodeError:
            return body.decode("cp1252", errors="replace")


# --------------------------------------------------------------------------------------
# sources
# --------------------------------------------------------------------------------------

class Source:
    code = ""
    name = ""
    every = 30.0          # seconds between polls
    delay = 0.0           # seconds before the first

    def __init__(self, fetch: Optional[Fetcher] = None) -> None:
        self.fetch = fetch or Fetcher()

    def poll(self) -> list[Raw]:
        raise NotImplementedError

    def idle(self) -> str:
        """Why a source that's working has nothing to give right now (shown in the
        sliders menu as off, not failing), or "" when it's live."""
        return ""


class StockTitan(Source):
    code, name, every = "ST", "Stock Titan", 15.0
    URL = "https://www.stocktitan.net/rss"
    _SUFFIX = re.compile(r"\s*\|\s*[A-Z0-9.\-]+\s+Stock News\s*$")
    _PATH = re.compile(r"stocktitan\.net/news/([A-Z0-9.\-]+)/")

    def parse(self, body: str) -> list[Raw]:
        out = []
        for it in rss_items(body):
            m = self._PATH.search(it["link"])
            ms = parse_date(it["date"])
            title = self._SUFFIX.sub("", it["title"])
            if m and ms and title:
                out.append(Raw(self.code, ms, title, it["link"], [m.group(1)]))
        return out

    def poll(self) -> list[Raw]:
        body = self.fetch.get(self.URL)
        return [] if body is None else self.parse(body)


class GlobeNewswire(Source):
    """GlobeNewswire's own crawler sitemap (listed in its robots.txt): its ~600 English
    releases of the last two days, newest first. Its RSS refuses anything that isn't a
    browser (Akamai's bot filter, 403), and isn't worked around.

    The sitemap gives only links, so: the title comes from the link's words ("t3 defense
    and polar power sign ..."); the time is when a link was first seen, which the 60 s
    cache keeps within about a minute of the release (links in the first read are
    already out: their date at 00:00 ET, so they never show as new); and the tickers are
    the watched stocks (Top Gainers and the Quote panels) whose company name the title
    has. Only watched stocks: matching every company's name would mis-tag on short or
    common ones, and Stock Titan already brings GlobeNewswire's releases with their real
    tickers. A wire's copy with the real title replaces this one when it comes
    (NewsRoom.ingest). This is how a watched stock's GlobeNewswire release lights its
    flame first."""
    code, name, every = "GNW", "GlobeNewswire", 60.0
    URL = "https://sitemaps.globenewswire.com/news/en/latest.xml"
    _LOC = re.compile(r"<loc>\s*(https://www\.globenewswire\.com/news-release/(\d{4})/(\d{2})/(\d{2})/"
                      r"(\d+)/\d+/en/([a-z0-9\-]+)\.html)\s*</loc>", re.I)
    FRESH_SECS = 120.0       # a link first seen longer ago than this is old news when matched

    def __init__(self, symbols: Callable[[], list[str]], name_of: Optional[Callable[[str], str]] = None,
                 fetch: Optional[Fetcher] = None, clock: Callable[[], float] = time.time) -> None:
        super().__init__(fetch)
        self._symbols = symbols
        self._name_of = name_of
        self._clock = clock
        self._lock = threading.Lock()
        self._links: dict[str, tuple[str, int, float]] = {}     # url -> (title, ms, first seen)
        self._read = False
        self._names: dict[str, str] = {}

    @staticmethod
    def title_of(slug: str) -> str:
        words = slug.replace("-", " ").strip()
        return words[:1].upper() + words[1:]

    def read(self, body: str) -> None:
        """Takes in the sitemap: new links get the time now (in the first read, their date)."""
        now = self._clock()
        links: dict[str, tuple[str, int, float]] = {}
        with self._lock:
            for m in self._LOC.finditer(body or ""):
                url = m.group(1)
                if url in self._links:
                    links[url] = self._links[url]
                    continue
                if self._read:
                    ms = int(now * 1000)
                else:
                    day = datetime(int(m.group(2)), int(m.group(3)), int(m.group(4)), tzinfo=ET)
                    ms = int(day.timestamp() * 1000)
                links[url] = (self.title_of(m.group(6)), ms, now if self._read else 0.0)
            self._links = links          # what's dropped out of the sitemap goes
            self._read = True

    def _name(self, sym: str) -> str:
        name = self._names.get(sym)
        if name is None and self._name_of is not None:
            try:
                name = self._name_of(sym) or ""
            except Exception:
                name = ""
            if name:
                self._names[sym] = name
        return name or ""

    def names(self, title: str, sym: str) -> bool:
        """Whether *title* has *sym*'s company name: by name only (a slug has no capitals to
        tell a ticker from a word), and only a name of two words or one of 5 letters or more."""
        from webscan.news import core_name, mentions
        core = core_name(self._name(sym))
        if not core or (" " not in core and len(core) < 5):
            return False
        return mentions(title, "", self._name(sym))

    def matches(self, symbols: list[str]) -> list[Raw]:
        now = self._clock()
        with self._lock:
            links = list(self._links.items())
        out = []
        for url, (title, ms, seen) in links:
            tickers = [s for s in symbols if self.names(title, s)]
            if tickers:
                out.append(Raw(self.code, ms, title, url, tickers, backfill=not seen or now - seen > self.FRESH_SECS))
        return out

    def headlines_for(self, symbol: str) -> list[dict]:
        """For a stock the engine starts watching: its releases in the sitemap now."""
        return [{"h": r.headline, "ms": r.ms, "u": r.url, "s": self.name} for r in self.matches([symbol])]

    def poll(self) -> list[Raw]:
        body = self.fetch.get(self.URL)
        if body is not None:
            self.read(body)
        try:
            watched = [s for s in self._symbols() if s]
        except Exception:
            watched = []
        return self.matches(watched)


class WireRss(Source):
    """A wire's own RSS: tickers from the "(NASDAQ: ABCD)" in the title or text."""
    URL = ""
    limit_bytes = 0

    def parse(self, body: str) -> list[Raw]:
        out = []
        for it in rss_items(body):
            ms = parse_date(it["date"])
            if ms and it["title"]:
                out.append(Raw(self.code, ms, it["title"], it["link"],
                               tickers_in(it["title"] + " " + it["desc"])))
        return out

    def poll(self) -> list[Raw]:
        body = self.fetch.get(self.URL, limit_bytes=self.limit_bytes, cut_after=b"</item>")
        return [] if body is None else self.parse(body)


class PrNewswire(WireRss):
    code, name, every = "PRN", "PR Newswire", 20.0
    URL = "https://www.prnewswire.com/rss/news-releases-list.rss"


class NewswireCa(WireRss):
    code, name, every = "CNW", "Cision Canada", 60.0
    URL = "https://www.newswire.ca/rss/news-releases-list.rss"


class BusinessWire(WireRss):
    # The all-news channel, newest first, ~3,500 items: the first 250 KB (~200
    # releases) is plenty, and the feed answers 304 when nothing is new. Its CDN
    # keeps a copy up to 5 minutes, so polling faster gains nothing.
    code, name, every = "BW", "Business Wire", 60.0
    URL = "https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJcFVJYWQ=="
    limit_bytes = 250_000


class PerTicker(Source):
    """A feed asked about one ticker per request, round the symbols the page is
    watching (Top Gainers and the Quote panels); a new symbol goes first."""

    def __init__(self, symbols: Callable[[], list[str]], gap_secs: float = 2.0,
                 fetch: Optional[Fetcher] = None) -> None:
        super().__init__(fetch)
        self.every = gap_secs
        self._symbols = symbols
        self._queue: list[str] = []
        self._done: set[str] = set()     # fetched at least once (later fetches aren't backfill)

    def next_symbol(self) -> Optional[str]:
        current = [s for s in self._symbols() if s and re.fullmatch(r"[A-Z][A-Z0-9.]{0,6}", s)]
        if not current:
            return None
        fresh = [s for s in current if s not in self._done]
        if fresh:
            return fresh[0]
        wanted = set(current)
        self._queue = [s for s in self._queue if s in wanted]
        if not self._queue:
            self._queue = list(current)
        return self._queue.pop(0)


class YahooTickers(PerTicker):
    """Yahoo Finance's headlines for one ticker per request. Only headlines naming the
    stock (by ticker or company name), or whose blurb tags it and no other stock
    ("(Nasdaq: XHG)"), count, as for the Quote panel (webscan/news.py)."""
    code, name = "YF", "Yahoo Finance"
    URL = "https://feeds.finance.yahoo.com/rss/2.0/headline"

    def __init__(self, symbols: Callable[[], list[str]], name_of: Optional[Callable[[str], str]] = None,
                 gap_secs: float = 2.0, fetch: Optional[Fetcher] = None) -> None:
        super().__init__(symbols, gap_secs, fetch)
        self._name_of = name_of

    def parse(self, body: str, sym: str) -> list[Raw]:
        from webscan.news import mentions, tags_only
        name = ""
        if self._name_of is not None:
            try:
                name = self._name_of(sym) or ""
            except Exception:
                name = ""
        out = []
        for it in rss_items(body):
            ms = parse_date(it["date"])
            if not ms or not it["title"]:
                continue
            # Yahoo files market roundups and other companies' news under a ticker too.
            if not (mentions(it["title"], sym, name) or tags_only(it["desc"], sym)):
                continue
            out.append(Raw(self.code, ms, it["title"], it["link"], [sym]))
        return out

    def poll(self) -> list[Raw]:
        sym = self.next_symbol()
        if sym is None:
            return []
        body = self.fetch.get(self.URL, params={"s": sym, "region": "US", "lang": "en-US"})
        first = sym not in self._done
        self._done.add(sym)
        if body is None:
            return []
        raws = self.parse(body, sym)
        for raw in raws:
            raw.backfill = first
        return raws


class NasdaqNews(PerTicker):
    """nasdaq.com's news RSS (the user, 2026-12-03: "what about nasdaq.com news feed?"):
    a watched ticker's feed per request, taking turns with Yahoo, and the Stocks
    category every minute. It's mostly commentary and rewrites (Fintel, TipRanks,
    Barchart, Zacks...), not the wires' own releases, but Fintel rewrites small-cap
    releases and TipRanks posts halts. Each item tags its tickers; one tagging more than
    3 is a roundup ("Pre-market Movers: ENSV, ZH, POLA, ...") and is left out, so it
    neither crowds the room nor lights the flames of the stocks it lists."""
    code, name = "NQ", "Nasdaq.com"
    URL = "https://www.nasdaq.com/feed/rssoutbound"
    CATEGORY = "Stocks"
    CATEGORY_EVERY = 60.0
    MOST_TICKERS = 3

    def __init__(self, symbols: Callable[[], list[str]], gap_secs: float = 2.0,
                 fetch: Optional[Fetcher] = None, clock: Callable[[], float] = time.monotonic) -> None:
        super().__init__(symbols, gap_secs, fetch)
        self._clock = clock
        self._category_at: Optional[float] = None

    def parse(self, body: str, first: str = "") -> list[Raw]:
        out = []
        for it in rss_items(body):
            ms = parse_date(it["date"])
            tickers: list[str] = []
            for tag in plain(_field(it["raw"], "nasdaq:tickers")).split(","):
                tag = tag.strip().upper()
                if re.fullmatch(r"[A-Z][A-Z0-9.]{0,6}", tag) and tag not in tickers:
                    tickers.append(tag)
            if not ms or not it["title"] or not tickers or len(tickers) > self.MOST_TICKERS:
                continue
            if first in tickers:               # the stock asked about leads (the item's id hashes it)
                tickers.remove(first)
                tickers.insert(0, first)
            out.append(Raw(self.code, ms, it["title"], it["link"], tickers))
        return out

    def poll(self) -> list[Raw]:
        out: list[Raw] = []
        now = self._clock()
        if self._category_at is None or now - self._category_at >= self.CATEGORY_EVERY:
            first_time = self._category_at is None
            self._category_at = now
            body = self.fetch.get(self.URL, params={"category": self.CATEGORY})
            if body is not None:
                raws = self.parse(body)
                for raw in raws:
                    raw.backfill = first_time
                out.extend(raws)
            return out                         # one request per turn
        sym = self.next_symbol()
        if sym is None:
            return out
        body = self.fetch.get(self.URL, params={"symbol": sym})
        first = sym not in self._done
        self._done.add(sym)
        if body is not None:
            for raw in self.parse(body, sym):
                raw.backfill = first
                out.append(raw)
        return out


def momo_chat_dir(setting: str = "") -> Path:
    """Where momo-algo logs Zendoo's YouTube chat (market_data/chat_logger.py): its main
    checkout's logs/yt_chat, found from this one (a worktree under .claude/worktrees
    belongs to the checkout above it), unless ``newsroom_momo_chat_dir`` says otherwise."""
    if setting.strip():
        return Path(setting.strip()).expanduser()
    root = Path(__file__).resolve().parent.parent
    parts = root.parts
    for i in range(len(parts) - 1):
        if parts[i] == ".claude" and parts[i + 1] == "worktrees":
            root = Path(*parts[:i])
            break
    return root / "logs" / "yt_chat"


class ZendooChat(Source):
    """Zendoo's YouTube chat headlines, as momo-algo already reads them (the user,
    2026-12-03: "maybe we can have it just use momo's stuff when momo is running"):
    the scanner never reads YouTube itself, only the file momo-algo writes, one per
    Eastern day (logs/yt_chat/chat_YYYYMMDD.jsonl, appended a few lines at a time and
    closed). A row momo-algo's own matcher took as Clementine's "TICKER - headline"
    post (clementine_hit) is an item: its ticker, its words after the ticker and any
    "(note) -", and its time. The ModernBERT fields are ignored: momo-algo keeps that
    path in shadow mode. The file is read from where the last read stopped, every 2 s."""
    code, name, every = "ZEN", "Zendoo chat (momo-algo)", 2.0
    QUIET_SECS = 600.0
    _LEAD = re.compile(r"^\s*(?:\([^)]*\)\s*)?[-–—:]\s*")

    def __init__(self, folder: Path, clock: Callable[[], float] = time.time) -> None:
        self.fetch = None
        self._dir = Path(folder)
        self._clock = clock
        self._path: Optional[Path] = None
        self._offset = 0
        self._carry = b""
        self._first = True
        self._changed = 0.0            # the file's last write, as seen

    @classmethod
    def headline(cls, text: str) -> str:
        """"$POLA (gap up) - Polar Power signs MOU" -> "Polar Power signs MOU"."""
        try:
            from market_data.youtube_client import extract_ticker_from_text
            _, method, rest = extract_ticker_from_text(text)
        except Exception:
            m = re.match(r"^\s*\$?[A-Za-z]{1,5}\b", text or "")
            method, rest = ("prefix", text[m.end():]) if m else ("none", text)
        if method not in ("cashtag", "prefix"):
            rest = text
        return cls._LEAD.sub("", rest or "").strip() or (text or "").strip()

    def poll(self) -> list[Raw]:
        now = self._clock()
        path = self._dir / f"chat_{datetime.fromtimestamp(now, ET).strftime('%Y%m%d')}.jsonl"
        if path != self._path:                        # a new Eastern day: a new file
            self._path, self._offset, self._carry, self._first = path, 0, b"", True
        try:
            stat = path.stat()
        except OSError:
            self._first = False                       # whatever it gets once it's there is new
            return []
        size, self._changed = stat.st_size, stat.st_mtime
        if size < self._offset:                       # started over
            self._offset, self._carry = 0, b""
        if size == self._offset:
            self._first = False
            return []
        with path.open("rb") as fh:                   # read only: momo-algo's appends go on
            fh.seek(self._offset)
            data = fh.read(size - self._offset)
        self._offset += len(data)
        lines = (self._carry + data).split(b"\n")
        self._carry = lines.pop()                     # a line still being written
        backfill, self._first = self._first, False
        out = []
        for line in lines:
            if b'"clementine_hit": true' not in line and b'"clementine_hit":true' not in line:
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            sym = str(row.get("clementine_ticker") or "").upper()
            ms = parse_date(str(row.get("ts") or ""))
            text = self.headline(str(row.get("text") or ""))
            if row.get("clementine_hit") is True and re.fullmatch(r"[A-Z][A-Z0-9.]{0,6}", sym) and ms and text:
                out.append(Raw(self.code, ms, text, "", [sym], backfill=backfill))
        return out

    def idle(self) -> str:
        if self._changed and self._clock() - self._changed <= self.QUIET_SECS:
            return ""
        return "momo-algo isn't reading the chat (not running, or before the stream opens about 06:29 ET)"


# Nasdaq Trader's halt reason codes (https://www.nasdaqtrader.com/Trader.aspx?id=TradeHaltCodes).
HALT_REASONS = {
    "LUDP": "Volatility pause", "LUDS": "Volatility pause (straddle)", "M": "Volatility pause",
    "T1": "News pending", "T2": "News released", "T3": "News and resumption times",
    "T5": "Single stock pause", "T6": "Extraordinary market activity", "T7": "Quotation-only period",
    "T8": "ETF", "T12": "More information requested", "H4": "Non-compliance",
    "H9": "Not current in filings", "H10": "SEC suspension", "H11": "Regulatory concern",
    "O1": "Operations halt", "IPO1": "IPO not yet trading", "IPOQ": "IPO quotation only",
    "IPOE": "IPO positioning extension", "M1": "Corporate action", "M2": "Quotation not available",
    "MWC1": "Market-wide circuit breaker", "MWC2": "Market-wide circuit breaker",
    "MWC3": "Market-wide circuit breaker", "D": "Security deletion", "C3": "Issuer news not forthcoming",
    "C4": "Qualifications halt ended", "C9": "Qualifications halt", "C11": "Trade halt concluded by other regulator",
    "R4": "Qualifications issues reviewed", "R9": "Filing requirements satisfied",
}


class NasdaqHalts(Source):
    code, name, every = "HALT", "Nasdaq Trader halts", 15.0
    URL = "https://www.nasdaqtrader.com/rss.aspx?feed=tradehalts"

    def parse(self, body: str) -> list[Raw]:
        out = []
        for it in rss_items(body):
            b = it["raw"]
            sym = plain(_field(b, "ndaq:IssueSymbol"))
            if not sym or not re.fullmatch(r"[A-Z][A-Z0-9.]{0,6}", sym):
                continue        # preferreds ("GPMT$A") and the like
            day, clock = plain(_field(b, "ndaq:HaltDate")), plain(_field(b, "ndaq:HaltTime"))
            ms = et_ms(day, clock)
            if ms is None:
                continue
            reason = plain(_field(b, "ndaq:ReasonCode"))
            market = plain(_field(b, "ndaq:Market"))
            resume = et_ms(plain(_field(b, "ndaq:ResumptionDate")), plain(_field(b, "ndaq:ResumptionTradeTime")))
            why = HALT_REASONS.get(reason, reason or "Halt")
            text = f"Trading halt: {why} ({reason})" if reason and why != reason else f"Trading halt: {why}"
            if market:
                text += f" · {market}"
            try:
                threshold = float(plain(_field(b, "ndaq:PauseThresholdPrice")) or "nan")
            except ValueError:
                threshold = float("nan")
            out.append(Raw(self.code, ms, text, "https://www.nasdaqtrader.com/trader.aspx?id=TradeHalts",
                           [sym], kind="halt", key=f"halt|{sym}|{day}|{clock}", resume_ms=resume,
                           code=reason, threshold=threshold if threshold > 0 else None))
        return out

    def poll(self) -> list[Raw]:
        body = self.fetch.get(self.URL)
        return [] if body is None else self.parse(body)


# 8-K items, shortened (https://www.sec.gov/files/form8-k.pdf). 9.01 (exhibits) is left out.
EIGHT_K = {
    "1.01": "Material agreement", "1.02": "Agreement ended", "1.03": "Bankruptcy", "1.05": "Cybersecurity incident",
    "2.01": "Acquisition or sale completed", "2.02": "Results", "2.03": "New debt", "2.04": "Debt accelerated",
    "2.05": "Exit costs", "2.06": "Impairment", "3.01": "Listing notice", "3.02": "Unregistered share sale",
    "3.03": "Holders' rights changed", "4.01": "Auditor change", "4.02": "Financials not to be relied on",
    "5.01": "Change in control", "5.02": "Officer or director change", "5.03": "Charter or bylaws amended",
    "5.07": "Shareholder vote", "7.01": "Reg FD", "8.01": "Other events",
}


class Edgar(Source):
    """EDGAR's latest filings, one request per form type each poll (SEC allows 10 a
    second); the filer's CIK is matched to tickers with SEC's own list.

    A filing of *read_forms* (6-K) that the room would keep (*wanted*, the small-cap
    rule and age limit) is opened: its index page, the filing, and its Exhibit 99 when
    it names no press release itself, and the headline gets what it says
    (filing_text.gist): "Form 6-K · Autozi Internet Technology (Global) Ltd · Entry
    into Material Definitive Agreements and Completion of Acquisition". It's held back
    until then, so it shows once, whole; up to READ_PER_POLL are opened a poll, newest
    first, and one that fails READ_TRIES times goes out as it is."""
    code, name, every = "SEC", "SEC EDGAR", 30.0
    URL = "https://www.sec.gov/cgi-bin/browse-edgar"
    TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
    _TITLE = re.compile(r"^(.+?) - (.+) \((\d{10})\) \(([^)]+)\)\s*$")
    READ_PER_POLL = 8
    READ_TRIES = 3
    DOC_BYTES = 300_000          # a 6-K's news is at its top; some run to megabytes of statements
    KEEP_READ = 3000             # filings whose gist is remembered (the feed repeats them)

    def __init__(self, user_agent: str, forms: tuple[str, ...], fetch: Optional[Fetcher] = None,
                 read_forms: tuple[str, ...] = ("6-K",)) -> None:
        super().__init__(fetch or Fetcher(user_agent))
        self.forms = tuple(forms)
        self.read_forms = {f.strip().upper() for f in read_forms}
        self.wanted: Optional[Callable[[Raw], bool]] = None     # set by the NewsRoom
        self.gap = 0.2                                          # seconds before each SEC request
        self._tickers: dict[int, list[str]] = {}
        self._tickers_day: Optional[date] = None
        self._said: dict[str, str] = {}         # accession -> what it says ("" when nothing was found)
        self._waiting: dict[str, Raw] = {}      # key -> a filing held back until it's read
        self._tries: dict[str, int] = {}
        self._polled = False

    def _load_tickers(self) -> None:
        today = datetime.now(ET).date()
        if self._tickers and self._tickers_day == today:
            return
        body = self.fetch.get(self.TICKERS_URL)
        if body is None and self._tickers:
            self._tickers_day = today
            return
        rows = json.loads(body or "{}")
        tickers: dict[int, list[str]] = {}
        for row in (rows.values() if isinstance(rows, dict) else rows):
            try:
                tickers.setdefault(int(row["cik_str"]), []).append(str(row["ticker"]).upper())
            except (KeyError, TypeError, ValueError):
                continue
        if tickers:
            self._tickers, self._tickers_day = tickers, today

    def parse(self, body: str) -> list[Raw]:
        out = []
        for e in _ENTRY.findall(body or ""):
            m = self._TITLE.match(plain(_field(e, "title")))
            if not m:
                continue
            form, company, cik, role = m.group(1).strip(), m.group(2).strip(), int(m.group(3)), m.group(4)
            if role not in ("Filer", "Issuer", "Subject"):
                continue        # Form 4's insider and 13D/G's filer: the company's own entry says it
            ms = parse_date(plain(_field(e, "updated")))
            if not ms:
                continue
            summary = plain(_field(e, "summary"))
            acc = re.search(r"AccNo:\s*([\d-]+)", summary)
            items = [n for n in re.findall(r"Item (\d+\.\d+)", summary) if n != "9.01"]
            what = ", ".join(EIGHT_K.get(n, f"Item {n}") for n in items)
            headline = f"Form {form} · {company}" + (f" · {what}" if what else "")
            out.append(Raw(self.code, ms, headline, _attr(e, "link", "href"), list(self._tickers.get(cik, [])),
                           kind="sec", form=form, key=f"sec|{acc.group(1) if acc else headline}|{cik}"))
        return out

    def poll(self) -> list[Raw]:
        self._load_tickers()
        out: list[Raw] = []
        for form in self.forms:
            body = self.fetch.get(self.URL, params={"action": "getcurrent", "type": form, "company": "",
                                                    "dateb": "", "owner": "include", "start": "0",
                                                    "count": "40", "output": "atom"})
            if body is not None:
                out.extend(self.parse(body))
            time.sleep(self.gap)
        first, self._polled = not self._polled, True
        return self.read(out, first=first)

    # -- what a filing says ----------------------------------------------------------

    @staticmethod
    def accession(raw: Raw) -> str:
        parts = raw.key.split("|")
        return parts[1] if len(parts) == 3 and re.fullmatch(r"\d{10}-\d{2}-\d{6}", parts[1]) else ""

    def reads(self, raw: Raw) -> bool:
        form = raw.form.strip().upper()
        return (form[:-2] if form.endswith("/A") else form) in self.read_forms and bool(self.accession(raw))

    def read(self, raws: list[Raw], first: bool = False) -> list[Raw]:
        """*raws* with what each filing of read_forms says added to its headline; one
        not read yet is held back (marked as already out when *first*, the start-up
        poll, so it doesn't chime when it comes)."""
        out: list[Raw] = []
        for raw in raws:
            acc = self.accession(raw) if self.reads(raw) else ""
            if not acc:
                out.append(raw)
            elif acc in self._said:
                out.append(self._tell(raw, self._said[acc]))
            elif raw.key in self._waiting:
                continue
            elif self.wanted is not None and not self.wanted(raw):
                out.append(raw)
            else:
                raw.backfill = raw.backfill or first
                self._waiting[raw.key] = raw
        budget = self.READ_PER_POLL
        for key, raw in sorted(self._waiting.items(), key=lambda kv: -kv[1].ms):
            acc = self.accession(raw)
            if acc not in self._said:
                if self.wanted is not None and not self.wanted(raw):
                    del self._waiting[key]       # past the age limit while it waited
                    out.append(raw)
                    continue
                if budget <= 0:
                    continue
                budget -= 1
                try:
                    self._said[acc] = self.what_it_says(raw)
                except Exception as exc:
                    self._tries[acc] = self._tries.get(acc, 0) + 1
                    if self._tries[acc] < self.READ_TRIES:
                        logger.debug("[webscan:newsroom] SEC %s unread (%s); trying again", acc, exc)
                        continue
                    logger.info("[webscan:newsroom] SEC %s couldn't be read (%s); its plain headline goes out",
                                acc, str(exc)[:120])
                    self._said[acc] = ""
                self._tries.pop(acc, None)
            del self._waiting[key]
            out.append(self._tell(raw, self._said[acc]))
        while len(self._said) > self.KEEP_READ:
            del self._said[next(iter(self._said))]
        return out

    def what_it_says(self, raw: Raw) -> str:
        if not raw.url.startswith("https://www.sec.gov/"):
            return ""
        docs = filing_text.documents(self._document(raw.url))
        company = raw.headline.split(" · ")[1] if raw.headline.count(" · ") >= 1 else ""
        return filing_text.gist(docs, raw.form, company, self._document)

    def _document(self, url: str) -> str:
        time.sleep(self.gap)
        return self.fetch.get(url, limit_bytes=self.DOC_BYTES, cut_after=b">", remember=False) or ""

    @staticmethod
    def _tell(raw: Raw, said: str) -> Raw:
        if said and not raw.headline.endswith(" · " + said):
            raw.headline = f"{raw.headline} · {said}"
        return raw


# --------------------------------------------------------------------------------------
# market caps
# --------------------------------------------------------------------------------------

class Caps:
    """Each ticker's (market cap, last close): shares outstanding from the float cache
    ScalpFeed and momo-algo share, times the close from Massive's grouped daily bars
    (every US stock in one call, kept per day in the history folder)."""

    def __init__(self, cache_dir: Path, *, shares: Optional[Callable[[], dict]] = None,
                 closes: Optional[Callable[[date], dict]] = None) -> None:
        self._dir = cache_dir
        self._shares_fn = shares or _float_cache_shares
        self._closes_fn = closes or _massive_closes
        self._shares: dict[str, float] = {}
        self._closes: dict[str, float] = {}
        self._closes_for: Optional[date] = None
        self._shares_at = -CAPS_RELOAD_SECS
        self._closes_tried = -CAPS_RELOAD_SECS
        self._lock = threading.Lock()

    def refresh(self) -> None:
        """Re-read the share counts every 10 minutes, and the closes once a day."""
        now = time.monotonic()
        if now - self._shares_at >= CAPS_RELOAD_SECS:
            try:
                shares = self._shares_fn()
                with self._lock:
                    self._shares = shares
            except Exception as exc:
                logger.warning("[webscan:newsroom] share counts unreadable: %s", exc)
            self._shares_at = now
        day = last_session(datetime.now(ET).date())
        if self._closes_for != day and now - self._closes_tried >= CAPS_RELOAD_SECS:
            self._closes_tried = now
            closes, got = self._load_closes(day)
            if closes:
                with self._lock:
                    self._closes, self._closes_for = closes, day
                logger.info("[webscan:newsroom] closes for %d stocks (%s)", len(closes), got)

    def _load_closes(self, day: date) -> tuple[dict, Optional[date]]:
        for _ in range(6):            # back over weekends and holidays
            path = self._dir / f"closes-{day.isoformat()}.json"
            try:
                return json.loads(path.read_text(encoding="utf-8")), day
            except (OSError, ValueError):
                pass
            try:
                closes = self._closes_fn(day)
            except Exception as exc:
                logger.warning("[webscan:newsroom] closes for %s unavailable: %s", day, exc)
                return {}, None
            if closes:
                try:
                    self._dir.mkdir(parents=True, exist_ok=True)
                    path.write_text(json.dumps(closes), encoding="utf-8")
                except OSError:
                    pass
                return closes, day
            day = last_session(day)
        return {}, None

    def facts(self, sym: str) -> tuple[Optional[float], Optional[float]]:
        with self._lock:
            close = self._closes.get(sym)
            shares = self._shares.get(sym) or self._shares.get(sym.replace(".", "-"))
        cap = shares * close if shares and close else None
        return cap, close


def last_session(day: date) -> date:
    """The weekday before *day* (holidays come back empty and are stepped over)."""
    day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def _float_cache_shares() -> dict[str, float]:
    """Shares outstanding from the shared float file: the higher of each entry's two
    figures, as ScalpFeed reads them (webscan.floats.ordered)."""
    from webscan import floats
    out = {}
    for sym, facts in floats.read().items():
        shares = facts.get("sharesOut") if isinstance(facts, dict) else None
        if isinstance(shares, (int, float)) and shares > 0:
            out[sym.upper()] = float(shares)
    return out


def _massive_closes(day: date) -> dict[str, float]:
    from market_data.shared_events import MASSIVE_HOST, MASSIVE_KEY_PATH
    key = json.loads(Path(MASSIVE_KEY_PATH).read_text(encoding="utf-8-sig")).get("apiKey")
    if not key:
        raise FeedError(f"no apiKey in {MASSIVE_KEY_PATH}")
    r = requests.get(f"{MASSIVE_HOST}v2/aggs/grouped/locale/us/market/stocks/{day.isoformat()}",
                     params={"adjusted": "true", "apiKey": key}, timeout=60)
    if r.status_code != 200:
        raise FeedError(f"HTTP {r.status_code}")
    return {row["T"]: float(row["c"]) for row in r.json().get("results") or []
            if isinstance(row, dict) and row.get("T") and isinstance(row.get("c"), (int, float))}


# --------------------------------------------------------------------------------------
# the room
# --------------------------------------------------------------------------------------

def default_sources(settings: Settings, symbols: Callable[[], list[str]],
                    name_of: Optional[Callable[[str], str]] = None) -> list[Source]:
    wanted = set(settings.newsroom_sources)
    out: list[Source] = []
    for cls in (StockTitan, PrNewswire, BusinessWire, NewswireCa, NasdaqHalts):
        if cls.code in wanted:
            out.append(cls())
    # Yahoo and Nasdaq.com take turns: one per-ticker request every newsroom_yahoo_gap_secs
    # between them, so adding Nasdaq.com doesn't double the rate.
    per_ticker = [code for code in ("YF", "NQ") if code in wanted]
    gap = settings.newsroom_yahoo_gap_secs * len(per_ticker)
    if "YF" in wanted:
        out.append(YahooTickers(symbols, name_of, gap))
    if "NQ" in wanted:
        nasdaq = NasdaqNews(symbols, gap)
        nasdaq.delay = settings.newsroom_yahoo_gap_secs if "YF" in wanted else 0.0
        out.append(nasdaq)
    if "GNW" in wanted:
        out.append(GlobeNewswire(symbols, name_of))
    if "ZEN" in wanted:
        out.append(ZendooChat(momo_chat_dir(settings.newsroom_momo_chat_dir)))
    if "SEC" in wanted and settings.newsroom_sec_user_agent.strip():
        out.append(Edgar(settings.newsroom_sec_user_agent.strip(), tuple(settings.newsroom_sec_forms),
                         read_forms=tuple(settings.newsroom_sec_read_forms)))
    return out


SOURCE_NAMES = {c.code: c.name for c in (StockTitan, PrNewswire, BusinessWire, NewswireCa, GlobeNewswire,
                                         YahooTickers, NasdaqNews, ZendooChat, NasdaqHalts, Edgar)}


def _headline(text: str, ms: int, url: str, src: str, kind: str) -> dict:
    """A release or filing as a stock's own headline (Engine.add_room_news); a filing is
    marked k "sec", so its flame is blue (the user, 2026-12-10: SEC news "in 3 shades of
    blue")."""
    headline = {"h": text, "ms": ms, "u": url, "s": SOURCE_NAMES.get(src, src)}
    if kind == "sec":
        headline["k"] = "sec"
    return headline


class NewsRoom:
    """The room's items (news/<id>), and each stock's own news: every release and filing
    naming a ticker in the last ``newsroom_max_age_hours`` (ticker_news), the small-cap rule
    aside, goes to *on_ticker_news* (Engine.add_room_news) as it arrives, and is kept by
    ticker for a stock the engine starts watching later (headlines_for)."""

    def __init__(self, hub, settings: Settings, *, symbols: Callable[[], list[str]],
                 name_of: Optional[Callable[[str], str]] = None, history_dir: Path = HISTORY_DIR,
                 caps: Optional[Caps] = None, sources: Optional[list[Source]] = None,
                 clock: Callable[[], float] = time.time,
                 on_ticker_news: Optional[Callable[[str, list[dict]], None]] = None) -> None:
        self.hub = hub
        self.s = settings
        self._symbols = symbols
        self._dir = history_dir
        self._caps = caps if caps is not None else Caps(history_dir)
        self.sources = sources if sources is not None else default_sources(settings, symbols, name_of)
        self._clock = clock
        self._lock = threading.Lock()
        self._items: dict[str, dict] = {}
        self._by_ticker: dict[str, dict[str, dict]] = {}     # ticker -> title_key -> headline
        self._on_ticker_news = on_ticker_news
        # Each poll of Nasdaq Trader's halts, whole (Engine.add_halts, the Halts panel):
        # set by the runner; the room's own small-cap rule doesn't apply to it.
        self.on_halts: Optional[Callable[[list[Raw]], None]] = None
        self._stop = threading.Event()
        self._status: dict[str, dict] = {}
        for source in self.sources:
            if isinstance(source, Edgar):
                source.wanted = self.worth_reading

    # -- running ---------------------------------------------------------------------

    def start(self) -> None:
        if "SEC" in self.s.newsroom_sources and not self.s.newsroom_sec_user_agent.strip():
            self.hub.set("newsSrc/SEC", {"nm": "SEC EDGAR", "off": 1,
                                         "e": "Off until newsroom_sec_user_agent (\"Name email\") is set in webscan.json"})
            logger.info("[webscan:newsroom] SEC EDGAR off: set newsroom_sec_user_agent (\"Name email@domain\") "
                        "in ~/.scalpfeed/webscan.json; SEC asks every program for a contact")
        for source in self.sources:
            self._set_status(source, ok=None, error="")
        threading.Thread(target=self._upkeep, daemon=True, name="webscan-newsroom").start()

    def stop(self) -> None:
        self._stop.set()

    def _upkeep(self) -> None:
        """Yesterday's and today's items back, the market caps in, then the sources
        (so the first polls are judged by cap), and every minute the caps and the age limit."""
        self._load()
        self._refresh_caps()
        for source in self.sources:
            threading.Thread(target=self._run, args=(source,), daemon=True,
                             name=f"webscan-newsroom-{source.code}").start()
        logger.info("[webscan:newsroom] streaming %s", ", ".join(s.name for s in self.sources))
        while not self._stop.wait(60.0):
            self._refresh_caps()
            self.prune()

    def _refresh_caps(self) -> None:
        try:
            self._caps.refresh()
        except Exception as exc:
            logger.debug("[webscan:newsroom] caps refresh failed: %s", exc)

    def _run(self, source: Source) -> None:
        failures = 0
        first = True
        if source.delay:
            self._stop.wait(source.delay)
        while not self._stop.is_set():
            wait = source.every
            try:
                raws = source.poll()
                if isinstance(source, NasdaqHalts) and raws and self.on_halts is not None:
                    try:
                        self.on_halts(raws)
                    except Exception as exc:
                        logger.warning("[webscan:newsroom] the Halts panel failed on a poll: %s", exc)
                if first:
                    for raw in raws:
                        raw.backfill = True
                self.ingest(raws)
                first = False
                if failures:
                    logger.info("[webscan:newsroom] %s is back", source.name)
                failures = 0
                note = source.idle()
                self._set_status(source, ok=None if note else True, error=note, off=bool(note))
            except Exception as exc:
                failures += 1
                wait = min(source.every * 2 ** failures, MAX_BACKOFF_SECS)
                text = str(exc)[:120] or type(exc).__name__
                if failures == 1:
                    logger.warning("[webscan:newsroom] %s failed (%s); retrying", source.name, text)
                self._set_status(source, ok=False, error=text)
            self._stop.wait(wait)

    def _set_status(self, source: Source, ok: Optional[bool], error: str, off: bool = False) -> None:
        status = {"nm": source.name, "ok": None if ok is None else int(ok), "e": error or None,
                  "off": 1 if off else None}
        status = {k: v for k, v in status.items() if v is not None}
        if self._status.get(source.code) != status:
            self._status[source.code] = status
            self.hub.set(f"newsSrc/{source.code}", status)

    # -- items -----------------------------------------------------------------------

    def keeps(self, tickers: list[str], facts: list[tuple[Optional[float], Optional[float]]],
              watched: set[str]) -> bool:
        """Small and micro caps (see the module docstring), and anything on the list."""
        max_cap = self.s.newsroom_max_market_cap
        if not max_cap or any(t in watched for t in tickers):
            return True
        for cap, close in facts:
            if cap is not None:
                if cap <= max_cap:
                    return True
            elif close is not None:
                if close <= self.s.newsroom_max_price_no_cap:
                    return True
            else:
                return True
        return False

    def worth_reading(self, raw: Raw) -> bool:
        """Whether the room would keep *raw* (its tickers, the age limit, the small-cap
        rule), so the SEC source opens only filings that would show."""
        tickers = [t for t in raw.tickers if t]
        if not tickers or raw.ms < self._clock() * 1000 - self.s.newsroom_max_age_hours * 3600_000:
            return False
        try:
            watched = set(self._symbols())
        except Exception:
            watched = set()
        return self.keeps(tickers, [self._caps.facts(t) for t in tickers], watched)

    def ingest(self, raws: list[Raw]) -> int:
        """Add what's new; a halt or filing whose text changed is replaced in place.
        Returns how many items were added or changed."""
        now_ms = int(self._clock() * 1000)
        oldest = now_ms - self.s.newsroom_max_age_hours * 3600_000
        try:
            watched = set(self._symbols())
        except Exception:
            watched = set()
        changed = 0
        told: dict[str, list[dict]] = {}
        for raw in sorted(raws, key=lambda r: r.ms):
            tickers = [t for t in raw.tickers if t]
            if not tickers or not raw.headline or raw.ms < oldest or active_list(raw.headline):
                continue
            if ticker_news(raw.kind, raw.form):
                url = raw.url if re.match(r"^https?://", raw.url or "") else ""
                self._remember(tickers, _headline(raw.headline, min(raw.ms, now_ms), url, raw.src, raw.kind), told)
            iid = raw.item_id()
            with self._lock:
                before = self._items.get(iid)
            # GlobeNewswire's sitemap item has only its link's words for a title: a wire's
            # copy of the same release takes its place, with the real title and time.
            upgrade = before is not None and before.get("s") == "GNW" and raw.src != "GNW"
            if before is not None and not upgrade and (not raw.key or (before.get("h") == raw.headline
                                                                       and before.get("r") == raw.resume_ms
                                                                       and before.get("t") == tickers)):
                continue
            facts = [self._caps.facts(t) for t in tickers]
            if before is None and not self.keeps(tickers, facts, watched):
                continue
            item = {"h": raw.headline, "ms": min(raw.ms, now_ms), "a": before["a"] if before else now_ms,
                    "u": raw.url if re.match(r"^https?://", raw.url or "") else "", "s": raw.src,
                    "t": tickers,
                    "m": [int(c) if c else 0 for c, _ in facts],
                    "p": [round(p, 4) if p else 0 for _, p in facts]}
            if raw.kind != "pr":
                item["k"] = raw.kind
            if raw.form:
                item["f"] = raw.form
            if raw.resume_ms:
                item["r"] = raw.resume_ms
            if raw.backfill or (before is not None and before.get("b")):
                item["b"] = 1
            with self._lock:
                self._items[iid] = item
            self.hub.set(f"news/{iid}", item, urgent=True)
            self._log(iid, item)
            changed += 1
        if changed:
            self.prune()
        self._tell(told)
        return changed

    def _remember(self, tickers: list[str], headline: dict, told: dict[str, list[dict]]) -> None:
        """Keeps *headline* under each ticker; one new to a ticker goes in *told* for the engine."""
        key = _norm(headline["h"])
        with self._lock:
            for t in tickers:
                seen = self._by_ticker.setdefault(t, {})
                if key not in seen or better(headline, seen[key]):
                    seen[key] = headline
                    told.setdefault(t, []).append(headline)

    def _tell(self, told: dict[str, list[dict]]) -> None:
        if self._on_ticker_news is None:
            return
        for sym, headlines in told.items():
            try:
                self._on_ticker_news(sym, headlines)
            except Exception as exc:
                logger.debug("[webscan:newsroom] %s ticker news failed: %s", sym, exc)

    def headlines_for(self, symbol: str) -> list[dict]:
        """Every release and filing naming *symbol* the room has seen lately, and the
        GlobeNewswire releases with its company's name, newest first."""
        with self._lock:
            found = dict(self._by_ticker.get(symbol, {}))
        for source in self.sources:
            if isinstance(source, GlobeNewswire):
                for h in source.headlines_for(symbol):
                    found.setdefault(_norm(h["h"]), h)
        return sorted(found.values(), key=lambda h: -h["ms"])

    def prune(self) -> None:
        """Past the age limit or over the count, the oldest go (from each ticker's news, by age)."""
        oldest = self._clock() * 1000 - self.s.newsroom_max_age_hours * 3600_000
        with self._lock:
            ranked = sorted(self._items.items(), key=lambda kv: kv[1]["ms"])
            gone = [k for k, v in ranked if v["ms"] < oldest]
            keep = [k for k, v in ranked if v["ms"] >= oldest]
            gone += keep[:max(0, len(keep) - self.s.newsroom_kept)]
            for k in gone:
                self._items.pop(k, None)
            for t in list(self._by_ticker):
                kept = {k: h for k, h in self._by_ticker[t].items() if h["ms"] >= oldest}
                if kept:
                    self._by_ticker[t] = kept
                else:
                    del self._by_ticker[t]
        for k in gone:
            self.hub.set(f"news/{k}", None)

    def reads_halts(self) -> bool:
        return any(isinstance(s, NasdaqHalts) for s in self.sources)

    def facts(self, symbol: str) -> tuple[Optional[float], Optional[float]]:
        """(market cap, last close) as the small-cap rule sees them, None when not known."""
        return self._caps.facts(symbol)

    def items(self) -> dict[str, dict]:
        with self._lock:
            return dict(self._items)

    # -- the day's log ------------------------------------------------------------------

    def _path(self, day: date) -> Path:
        return self._dir / f"news-{day.isoformat()}.jsonl"

    def _log(self, iid: str, item: dict) -> None:
        """Appends {"id", "i": item} to the Eastern day's news-YYYY-MM-DD.jsonl. momo-algo
        reads this file too (market_data/newsroom_feed.py, 2026-12-03: the user's "score
        only"): it FinBERT-scores the "h" of items with no "k" (releases and articles) for
        stocks it already watches, skips halts, filings and "s": "ZEN" (its own chat), and
        reacts at once only to lines without "b". Changing any of that, or the file's name
        or place, needs momo-algo changed to match: tell the user."""
        day = datetime.fromtimestamp(self._clock(), ET).date()
        try:
            self._dir.mkdir(parents=True, exist_ok=True)
            with self._path(day).open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"id": iid, "i": item}) + "\n")
        except OSError as exc:
            logger.debug("[webscan:newsroom] couldn't log an item: %s", exc)

    def _load(self) -> None:
        """Today's and yesterday's items from before a restart (within the age limit)."""
        today = datetime.fromtimestamp(self._clock(), ET).date()
        oldest = self._clock() * 1000 - self.s.newsroom_max_age_hours * 3600_000
        loaded: dict[str, dict] = {}
        for day in (today - timedelta(days=1), today):
            path = self._path(day)
            if not path.exists():
                continue
            try:
                for line in path.read_text(encoding="utf-8").splitlines():
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    item = row.get("i")
                    if isinstance(item, dict) and isinstance(item.get("ms"), (int, float)) and item["ms"] >= oldest:
                        item["b"] = 1
                        loaded[row.get("id")] = item
            except OSError as exc:
                logger.warning("[webscan:newsroom] couldn't read %s: %s", path, exc)
        with self._lock:
            self._items.update({k: v for k, v in loaded.items() if k})
        told: dict[str, list[dict]] = {}
        for k, v in loaded.items():
            if k:
                self.hub.set(f"news/{k}", v)
            if v.get("t") and v.get("h") and ticker_news(v.get("k", "pr"), v.get("f", "")):
                self._remember(list(v["t"]), _headline(v["h"], v["ms"], v.get("u", ""), v.get("s", ""),
                                                       v.get("k", "pr")), told)
        self._tell(told)
        if loaded:
            self.prune()
            logger.info("[webscan:newsroom] reloaded %d items from before the restart", len(self._items))

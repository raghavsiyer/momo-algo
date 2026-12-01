"""
market_data/shared_events.py

Reverse splits and offering filings shared with ScalpFeed, the Quantower
connection (~/.scalpfeed/project), through the files it keeps in ~/.scalpfeed,
so neither program asks for what the other already has:

- split-cache.json: every stock's reverse splits from Massive, the whole
  market in one request (Feed/SplitSource.cs, Feed/ReverseSplits.cs):
      {"fetchedMs": 1796..., "splits": {"AAAIF": [["2022-08-02", "1:10"]], ...}}
  Newest first; announced splits still to come are included. Whoever finds it
  over 6 hours old fetches it again, ScalpFeed or this bot, with the same key
  (apiKey in ~/.scalpfeed/massive.json), and writes it whole.
- offerings-cache.json: offering prospectus filing days (Feed/Offerings.cs).
  Read only here: ScalpFeed fetches it.
- float-list.json: ScalpFeed's float state; its "watch" says which stocks a
  fetch since their last split or offering has shown to have moved.

The float cache's refresh rule (firecrawl_float.due) needs the last two, the
split check in Stage 2 the first.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Optional

import requests

from market_data.fmp_client import SplitEvent

logger = logging.getLogger(__name__)

_SCALPFEED_DIR = os.path.join(os.path.expanduser("~"), ".scalpfeed")
SPLIT_CACHE_PATH = os.path.join(_SCALPFEED_DIR, "split-cache.json")
OFFERINGS_CACHE_PATH = os.path.join(_SCALPFEED_DIR, "offerings-cache.json")
FLOAT_LIST_PATH = os.path.join(_SCALPFEED_DIR, "float-list.json")
MASSIVE_KEY_PATH = os.path.join(_SCALPFEED_DIR, "massive.json")

MASSIVE_HOST = "https://api.massive.com/"
SPLITS_ENDPOINT = (MASSIVE_HOST + "stocks/v1/splits?adjustment_type=reverse_split"
                   "&limit=5000&sort=execution_date.desc")
# MassiveSource.Keep / RetryAfterFailure, and SplitSource.FewestStocks.
KEEP_SECS = 6 * 3600.0
RETRY_AFTER_FAILURE_SECS = 600.0
FEWEST_STOCKS = 200


def site_symbol(symbol: str) -> str:
    """Massive and stockanalysis.com write share classes with a dot (BRK.B)."""
    return symbol.replace("/", ".")


def _day(text) -> Optional[date]:
    try:
        return datetime.strptime(text, "%Y-%m-%d").date() if isinstance(text, str) else None
    except ValueError:
        return None


def _read_json(path: str):
    try:
        with open(path, encoding="utf-8-sig") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def _replace(path: str, text: str) -> None:
    """Swap the whole file in. The temp name is this process's own (ScalpFeed
    uses path + '.tmp'), and a reader holding the file open is waited out, as
    ScalpFeed's CacheFile.Replace does."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    temp = f"{path}.{os.getpid()}.tmp"
    with open(temp, "w", encoding="utf-8") as handle:
        handle.write(text)
    for attempt in range(10):
        try:
            os.replace(temp, path)
            return
        except PermissionError:
            if attempt == 9:
                try:
                    os.unlink(temp)
                except OSError:
                    pass
                raise
            time.sleep(0.02)


# ---------------------------------------------------------------------------
# split-cache.json
# ---------------------------------------------------------------------------

Splits = dict[str, list[tuple[date, str]]]


def read_splits(path: str = SPLIT_CACHE_PATH) -> tuple[int, Splits]:
    """(fetchedMs, {TICKER: [(day, "1:10"), ...] newest first}); (0, {}) with
    no file or a damaged one."""
    raw = _read_json(path)
    if not isinstance(raw, dict) or not isinstance(raw.get("splits"), dict):
        return 0, {}
    stocks: Splits = {}
    for ticker, entries in raw["splits"].items():
        out = []
        for entry in entries if isinstance(entries, list) else []:
            if isinstance(entry, list) and len(entry) == 2 and (d := _day(entry[0])) is not None:
                out.append((d, str(entry[1])))
        stocks[str(ticker).upper()] = out
    fetched = raw.get("fetchedMs")
    return (int(fetched) if isinstance(fetched, (int, float)) else 0), stocks


def write_splits(path: str, fetched_ms: int, stocks: Splits) -> None:
    """The form ReverseSplits.Write uses, so ScalpFeed reads it unchanged."""
    data = {
        "fetchedMs": int(fetched_ms),
        "splits": {
            ticker: [[d.strftime("%Y-%m-%d"), ratio] for d, ratio in stocks[ticker]]
            for ticker in sorted(stocks, key=str.upper)
        },
    }
    _replace(path, json.dumps(data, separators=(",", ":")))


def _plain(n: float) -> str:
    """'0.####' as ScalpFeed formats a ratio's numbers: 10, 1.5, 0.3333."""
    return f"{round(n, 4):.4f}".rstrip("0").rstrip(".")


def splits_from_answer(answer) -> Splits:
    """The reverse splits in one answer from Massive's splits endpoint
    (ReverseSplits.FromAnswer): ratio as "to:from", one per day, newest first."""
    found: dict[str, dict[date, str]] = {}
    for row in (answer or {}).get("results") or []:
        if not isinstance(row, dict):
            continue
        ticker = row.get("ticker")
        if not isinstance(ticker, str) or not ticker or row.get("adjustment_type") != "reverse_split":
            continue
        d = _day(row.get("execution_date"))
        frm, to = row.get("split_from"), row.get("split_to")
        if d is None or not isinstance(frm, (int, float)) or not isinstance(to, (int, float)):
            continue
        if frm > to > 0:
            found.setdefault(ticker.upper(), {}).setdefault(d, f"{_plain(to)}:{_plain(frm)}")
    return {t: sorted(days.items(), key=lambda p: p[0], reverse=True) for t, days in found.items()}


def ratio_of(text: str) -> Optional[tuple[float, float]]:
    """"1:10" → (1.0, 10.0): shares after, shares before."""
    try:
        after, before = (float(x) for x in text.split(":"))
    except (ValueError, AttributeError):
        return None
    return (after, before) if after > 0 and before > 0 else None


def _read_key(path: str) -> str:
    raw = _read_json(path)
    key = raw.get("apiKey") if isinstance(raw, dict) else None
    return key if isinstance(key, str) else ""


def _today_et() -> date:
    from config import MarketClock
    return MarketClock.now_et().date()


class SharedSplits:
    """The shared split-cache.json, re-read when it changes, and fetched
    again from Massive when it's over 6 hours old — in the background, so an
    evaluation answers from what's on disk and never waits on the fetch."""

    def __init__(
        self,
        path: str = SPLIT_CACHE_PATH,
        key_path: str = MASSIVE_KEY_PATH,
        *,
        get: Optional[Callable[[str, str], tuple[int, str]]] = None,
        clock: Callable[[], float] = time.time,
        today: Callable[[], date] = _today_et,
        background: bool = True,
    ) -> None:
        self._path = path
        self._key_path = key_path
        self._get = get or self._http_get
        self._clock = clock
        self._today = today
        self._background = background
        self._lock = threading.Lock()
        self._mtime: Optional[float] = None
        self._fetched_ms = 0
        self._stocks: Splits = {}
        self._fetching = False
        self._next_try = 0.0
        self._key_missing_logged = False
        self._session: Optional[requests.Session] = None

    # -- reading ----------------------------------------------------------------

    def _reload(self) -> None:
        try:
            mtime = os.path.getmtime(self._path)
        except OSError:
            mtime = None
        if mtime == self._mtime:
            return
        fetched, stocks = read_splits(self._path)
        with self._lock:
            self._mtime, self._fetched_ms, self._stocks = mtime, fetched, stocks

    @property
    def available(self) -> bool:
        """Whether there's a split list to answer from at all."""
        self._reload()
        return bool(self._stocks)

    @property
    def fetched_ms(self) -> int:
        """When the list on disk was fetched (epoch ms); 0 with none."""
        self._reload()
        return self._fetched_ms

    def of(self, symbol: str) -> list[tuple[date, str]]:
        self._reload()
        self.maybe_refresh()
        return list(self._stocks.get(site_symbol(symbol).upper(), ()))

    def most_recent_reverse_split(self, symbol: str, days_back: int) -> Optional[SplitEvent]:
        """The newest reverse split in the last *days_back* days, not one still
        to come; the same shape Alpha Vantage's answer had."""
        today = self._today()
        oldest = today - timedelta(days=days_back)
        for d, text in self.of(symbol):
            if d > today:
                continue
            if d < oldest:
                return None
            ratio = ratio_of(text)
            if ratio is None:
                continue
            after, before = ratio
            return SplitEvent(symbol=symbol.upper(), date=d.strftime("%Y-%m-%d"),
                              numerator=after, denominator=before, ratio=before / after,
                              reverse=True)
        return None

    # -- fetching ----------------------------------------------------------------

    def maybe_refresh(self) -> None:
        """Fetch when what's on disk is over 6 hours old and a try hasn't just failed."""
        now = self._clock()
        with self._lock:
            if self._fetching or now < self._next_try or now - self._fetched_ms / 1000 < KEEP_SECS:
                return
            self._fetching = True
        if self._background:
            threading.Thread(target=self._refresh, daemon=True, name="massive-splits").start()
        else:
            self._refresh()

    def _refresh(self) -> None:
        try:
            problem = self._fetch()
        except Exception as exc:
            problem = type(exc).__name__
        finally:
            with self._lock:
                self._fetching = False
        if problem:
            with self._lock:
                self._next_try = self._clock() + RETRY_AFTER_FAILURE_SECS
            logger.info("[split] not fetched, trying again in 10 minutes: %s", problem)

    def _fetch(self) -> Optional[str]:
        # ScalpFeed may have fetched it since we last looked.
        self._reload()
        now = self._clock()
        if now - self._fetched_ms / 1000 < KEEP_SECS:
            return None
        key = _read_key(self._key_path)
        if not key.strip():
            if not self._key_missing_logged:
                logger.info("[split] no Massive key: put it as apiKey in %s", self._key_path)
            self._key_missing_logged = True
            return None
        self._key_missing_logged = False

        status, body = self._get(SPLITS_ENDPOINT, key)
        if status in (401, 403):
            return f"Massive refused the key (HTTP {status}); check apiKey in {self._key_path}"
        if status != 200:
            return f"HTTP {status}"
        try:
            stocks = splits_from_answer(json.loads(body))
        except ValueError:
            return "unreadable answer"
        if len(stocks) < FEWEST_STOCKS:
            return f"only {len(stocks)} stocks in the answer"

        # Written meanwhile by ScalpFeed? Then that one stands.
        self._reload()
        if self._clock() - self._fetched_ms / 1000 < KEEP_SECS:
            return None
        fetched_ms = int(now * 1000)
        write_splits(self._path, fetched_ms, stocks)
        self._reload()
        days = [d for splits in stocks.values() for d, _ in splits]
        logger.info("[split] %s reverse splits of %s stocks from Massive, %s to %s",
                    f"{len(days):,}", f"{len(stocks):,}", min(days), max(days))
        return None

    def _http_get(self, url: str, key: str) -> tuple[int, str]:
        if self._session is None:
            self._session = requests.Session()
        # No redirects, so the key can't be passed on to another host.
        response = self._session.get(url, headers={"Authorization": f"Bearer {key}"},
                                     timeout=90, allow_redirects=False)
        return response.status_code, response.text


# ---------------------------------------------------------------------------
# offerings-cache.json and float-list.json (read only)
# ---------------------------------------------------------------------------

def read_offerings(path: str = OFFERINGS_CACHE_PATH) -> tuple[int, dict[str, list[date]]]:
    """(fetchedMs, {TICKER: [filing day, ...]}); (0, {}) with no file."""
    raw = _read_json(path)
    if not isinstance(raw, dict) or not isinstance(raw.get("stocks"), dict):
        return 0, {}
    stocks = {}
    for ticker, days in raw["stocks"].items():
        stocks[str(ticker).upper()] = [d for d in (_day(x) for x in (days or [])) if d is not None]
    fetched = raw.get("fetchedMs")
    return (int(fetched) if isinstance(fetched, (int, float)) else 0), stocks


def read_watches(path: str = FLOAT_LIST_PATH) -> dict[str, tuple[date, bool]]:
    """{SITE_SYMBOL: (event day, done)} from float-list.json's "watch"."""
    raw = _read_json(path)
    watch = raw.get("watch") if isinstance(raw, dict) else None
    out = {}
    for site, node in (watch or {}).items():
        if isinstance(node, dict) and (d := _day(node.get("event"))) is not None:
            out[str(site).upper()] = (d, bool(node.get("done")))
    return out


class _Watched:
    """A file read again only when its time changes."""

    def __init__(self, path: str, read: Callable[[str], object], empty) -> None:
        self._path, self._read, self._value, self._mtime = path, read, empty, None

    def get(self):
        try:
            mtime = os.path.getmtime(self._path)
        except OSError:
            mtime = None
        if mtime != self._mtime:
            self._mtime = mtime
            self._value = self._read(self._path)
        return self._value


class FloatEvents:
    """What the float cache's refresh rule needs from the shared files: a
    stock's last split or offering by an Eastern day, whether a fetch since has
    seen its effect, and whether the offering list is current enough to trust."""

    # Both lists are refreshed every 6 hours (offerings by ScalpFeed while it
    # runs, splits by whichever program runs). Older than this and a new event
    # could be missing, so floats fall back to the short limit.
    CURRENT_SECS = 24 * 3600.0

    def __init__(self, splits: SharedSplits, offerings_path: str = OFFERINGS_CACHE_PATH,
                 float_list_path: str = FLOAT_LIST_PATH, clock: Callable[[], float] = time.time) -> None:
        self._splits = splits
        self._offerings = _Watched(offerings_path, read_offerings, (0, {}))
        self._watches = _Watched(float_list_path, read_watches, {})
        self._clock = clock

    def last_event(self, symbol: str, today: date) -> Optional[date]:
        site = site_symbol(symbol).upper()
        days = [d for d, _ in self._splits.of(symbol)] + list(self._offerings.get()[1].get(site, ()))
        past = [d for d in days if d <= today]
        return max(past) if past else None

    def seen(self, symbol: str, event: date) -> bool:
        watch = self._watches.get().get(site_symbol(symbol).upper())
        return watch is not None and watch[0] == event and watch[1]

    def current(self) -> bool:
        """Both lists recent enough that a split or offering since a float's
        fetch would be in them."""
        now = self._clock()
        offerings_ms = self._offerings.get()[0]
        return (now - self._splits.fetched_ms / 1000 < self.CURRENT_SECS
                and now - offerings_ms / 1000 < self.CURRENT_SECS)

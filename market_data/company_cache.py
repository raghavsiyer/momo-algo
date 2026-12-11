"""
market_data/company_cache.py

Each stock's company profile, kept in one file that ScalpFeed (Quantower),
momo-algo and the web scanner all read and fill (the user, 2026-12-03: "cache
this info and all 3 can pull from it", kept beside the shared float cache):
~/.scalpfeed/country-cache.json, the file ScalpFeed's CountrySource already
kept each stock's country in (Feed/CountrySource.cs).

    {"stocks": {"QXL": {"code": "IL", "fetchedMs": 1796302103523,
                        "name": "Quantum X Labs Inc.", "sector": "Technology",
                        "industry": "...", "exchange": "NASDAQ", "ipoDate": "2021-06-01"}}}

All from one call to Financial Modeling Prep's company profile (stable/profile),
with the key in ~/.scalpfeed/fmp.json (ScalpFeed's) or FMP_API_KEY. A profile
doesn't change, so one found is kept; FMP having none (or the plan not covering
it, HTTP 402) is asked again after a week, as ScalpFeed does. An entry ScalpFeed
wrote before it kept sectors has only the country; the first program to need
the sector asks again and fills the rest in.

Writing re-reads the file and changes only that stock's entry, then swaps the
file in whole, so the programs don't wipe each other's entries.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from pathlib import Path
from typing import Optional

import requests

logger = logging.getLogger(__name__)

SCALPFEED_DIR = Path.home() / ".scalpfeed"
CACHE_PATH = SCALPFEED_DIR / "country-cache.json"
KEY_PATH = SCALPFEED_DIR / "fmp.json"
ENDPOINT = "https://financialmodelingprep.com/stable/profile"
ASK_AGAIN_SECS = 7 * 86400
FIELDS = ("name", "sector", "industry", "exchange", "ipoDate")

_lock = threading.Lock()
_paused_until = 0.0
_TWO_LETTERS = re.compile(r"^[A-Z]{2}$")


def read_cache(path: Path = CACHE_PATH) -> dict[str, dict]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        stocks = data.get("stocks") if isinstance(data, dict) else None
        return {k: v for k, v in (stocks or {}).items() if isinstance(v, dict)}
    except (OSError, ValueError):
        return {}


def _replace(path: Path, text: str) -> None:
    """Write beside the file and swap it in (retried: Windows refuses while a reader has it open)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf-8")
    for attempt in range(10):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == 9:
                raise
            time.sleep(0.02)


def store(symbol: str, entry: dict, path: Path = CACHE_PATH) -> None:
    """Put one stock's entry in the file, keeping everything else there as it is."""
    with _lock:
        stocks = read_cache(path)
        stocks[symbol] = entry
        _replace(path, json.dumps({"stocks": dict(sorted(stocks.items()))}, separators=(",", ":")))


def complete(entry: Optional[dict], now: Optional[float] = None) -> bool:
    """Whether an entry needs no new call: a profile with its sector field (even empty),
    or none found under a week ago."""
    if not entry:
        return False
    if entry.get("code") or entry.get("name"):
        return "sector" in entry
    now = time.time() if now is None else now
    return now * 1000 - (entry.get("fetchedMs") or 0) < ASK_AGAIN_SECS * 1000


def _key() -> str:
    try:
        key = json.loads(KEY_PATH.read_text(encoding="utf-8-sig")).get("apiKey")
        if key:
            return str(key)
    except (OSError, ValueError, AttributeError):
        pass
    return os.getenv("FMP_API_KEY", "")


def _fetch(symbol: str) -> Optional[dict]:
    """FMP's profile as an entry, or None when it couldn't be asked (no key, refused, limit)."""
    global _paused_until
    if time.time() < _paused_until:
        return None
    key = _key()
    if not key:
        return None
    try:
        r = requests.get(ENDPOINT, params={"symbol": symbol.replace("/", "-")},
                         headers={"apikey": key}, timeout=15)
    except requests.RequestException as exc:
        logger.debug("[company] %s: FMP request failed: %s", symbol, exc)
        return None
    now_ms = int(time.time() * 1000)
    if r.status_code in (401, 403, 429):
        _paused_until = time.time() + (3600 if r.status_code == 429 else 1800)
        logger.info("[company] FMP answered %s; no profile lookups for a while", r.status_code)
        return None
    if r.status_code == 402:
        return {"code": None, "fetchedMs": now_ms}
    if not r.ok:
        return None
    try:
        rows = r.json()
    except ValueError:
        return None
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return {"code": None, "fetchedMs": now_ms}
    row = rows[0]
    country = str(row.get("country") or "").strip().upper()
    return {
        "code": country if _TWO_LETTERS.match(country) else None,
        "fetchedMs": now_ms,
        "name": row.get("companyName") or "",
        "sector": row.get("sector") or "",
        "industry": row.get("industry") or "",
        "exchange": row.get("exchange") or row.get("exchangeShortName") or "",
        "ipoDate": (row.get("ipoDate") or "").strip() or None,
    }


def profile(symbol: str, path: Path = CACHE_PATH) -> Optional[dict]:
    """The stock's entry: from the file when it's there and complete, else asked of FMP
    and written for the others. None when FMP couldn't be asked and nothing's kept."""
    symbol = symbol.upper()
    kept = read_cache(path).get(symbol)
    if complete(kept):
        return kept
    fresh = _fetch(symbol)
    if fresh is None:
        return kept
    if kept and not fresh.get("code") and kept.get("code"):
        fresh["code"] = kept["code"]          # FMP lost the country it once gave: keep it
    store(symbol, fresh, path)
    return fresh

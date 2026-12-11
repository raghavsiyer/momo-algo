"""
webscan/settings.py

Every threshold the web scanner uses, in one place. Defaults are below;
``~/.scalpfeed/webscan.json`` overrides any of them by name (same keys as
the dataclass fields), so a threshold changes without touching code:

    {"squeeze_min_volume": 200000, "low_float_max": 10000000}

The strategies' names are what the page shows; their codes are what the
engine sends (short, to keep Firebase traffic down).
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, fields, replace
from typing import Optional
from pathlib import Path

from dotenv import load_dotenv

# momo-algo's .env (IBKR_PORT and the API keys), found by walking up from here.
load_dotenv()

logger = logging.getLogger(__name__)

SCALPFEED_DIR = Path.home() / ".scalpfeed"
SETTINGS_PATH = SCALPFEED_DIR / "webscan.json"
FIREBASE_KEY_PATH = SCALPFEED_DIR / "firebase-service-account.json"
HISTORY_DIR = SCALPFEED_DIR / "webscan-history"

# code -> name, in the order the bell menu lists them.
HOD_STRATEGIES: dict[str, str] = {
    "fm":   "Former Momo Stock",
    "52w":  "Squeeze Alert - 52wk Breakout",
    "lmr":  "Low Float - Med Rel Vol",
    "lhr20": "Low Float - High Rel Vol - Price $20+",
    "lvh":  "Low Float Volatility Hunter",
    "mmr20": "Medium Float - Med Rel Vol - Price $20+",
    "mhr20": "Medium Float - High Rel Vol - Price $20+",
    "mhru": "Medium Float - High Rel Vol - Price under $20",
    "lhr":  "Low Float - High Rel Vol",
    "sq10": "Squeeze Alert - Up 10% in 10min",
    "sq5":  "Squeeze Alert - Up 5% in 5min",
}
RUNUP_STRATEGIES: dict[str, str] = {"ru": "Running Up Alerts"}


@dataclass(frozen=True)
class ScanBand:
    """One IBKR scan run every cycle to find the stocks worth streaming."""
    code: str               # TOP_PERC_GAIN, HOT_BY_VOLUME, ...
    price_above: float
    price_below: float
    change_above: float = 0.0   # % (gainer scans only; 0 = off)
    volume_above: int = 10_000
    rows: int = 50
    dollar_volume_above: float = 0.0             # IBKR's usdVolumeAbove (0 = off)
    after_hours_code: str = "TOP_AFTER_HOURS_PERC_GAIN"
    location: str = ""                           # "" = Settings.scan_location


@dataclass(frozen=True)
class Settings:
    # --- which stocks are streamed ---------------------------------------------
    # The Top Gainers list, sorted by change from close; both scanners watch
    # exactly its stocks. Since 2026-12-03 (the user: "match ScalpFeed's") it's
    # ScalpFeed's own IBKR Top Gainers scan, read from ScalpFeed's defaults and
    # ~/.scalpfeed/ibkr.json's topGainers each cycle (scanner.scalpfeed_band), so
    # the two lists agree; ScalpFeed's charted stocks aren't added (the user's
    # choice). With match_scalpfeed_gainers off, scan_bands are used instead.
    match_scalpfeed_gainers: bool = True
    # The one difference from ScalpFeed's scan: no minimum % up (the user, 2026-12-03:
    # "Drop the minimum"). None takes ScalpFeed's (10% unless ibkr.json changes it).
    gainers_change_above: Optional[float] = 0.0
    scan_bands: tuple[ScanBand, ...] = (
        ScanBand("TOP_PERC_GAIN", 0.10, 1.0),
        ScanBand("TOP_PERC_GAIN", 1.0, 5.0),
        ScanBand("TOP_PERC_GAIN", 5.0, 20.0),
        ScanBand("TOP_PERC_GAIN", 20.0, 10_000.0),
    )
    # The 5 Pillars Scan's own IBKR scan (the user, 2026-12-04: "add the scan"): $2-$20, up
    # 10%+, so a stock meeting the pillars is watched even when it isn't among ScalpFeed's
    # top 25 gainers. Its stocks join the list like the others: on Top Gainers, and the
    # scanners alert on them (the user: "you don't have to keep them off the top gainers
    # and the alerts"). The page's 5 Pillars panel keeps those meeting every pillar
    # (web/js/pillars.js: keep the two in step). 50K+ shares, as ScalpFeed's scan (the
    # user, 2026-12-08: "make 5 pillars also be 50K+"). None: off.
    pillars_scan: Optional[ScanBand] = ScanBand("TOP_PERC_GAIN", 2.0, 20.0, change_above=10.0,
                                                volume_above=50_000)
    scan_interval_secs: float = 2.0
    scan_location: str = "STK.US.MAJOR"
    ibkr_host: str = os.getenv("IBKR_HOST", "127.0.0.1")
    ibkr_port: int = int(os.getenv("IBKR_PORT", "7497"))
    ibkr_client_id: int = int(os.getenv("WEBSCAN_IBKR_CLIENT_ID", "61"))
    # Top Gainers leaves out a stock printing under 20 times a minute (Trades/min; the
    # user, 2026-12-03: "leave out stocks <= 20 trades per minute", made 20+ on
    # 2026-12-08: "change trades per min to 20+"), and one whose rate
    # isn't known yet (its first 15 s watched). It stays tracked and is back once it trades
    # more. Only once tastytrade's feed has been on a minute ("only after the first minute
    # of the scanners running"), and not while it's down, when every rate reads 0. 0: off.
    gainers_min_prints_per_min: int = 20
    gainers_quiet_after_secs: float = 60.0
    # A stock that has been up 50%+ on the day (its high or last trade against the previous
    # close, or after 16:00 the list's own change from today's close), or has traded $10M+,
    # stays on Top Gainers until the trading day ends at 04:00 ET: off the scans, or past
    # keep_tracking_secs (the user, 2026-12-07: "if a stock has made a 50%+ move on the day
    # or has 10M+ dollar volume, don't drop ever it from the top gainers"). Kept across a
    # restart in webscan-history/held-<day>.json. 0: that one off.
    # The $10M counts only for a stock that has also been up 10%+ on the day, measured the
    # same way (the user, 2026-12-07: "Yes, up 10%+", after IP, a $30 large cap flat on the
    # day, was kept at 09:33 ET on $10.2M traded and then fell 8%). 0: any change.
    # A kept stock is still left out while it trades under 2 times a minute, instead of the
    # quiet floor above, and is back once it trades more (the user, 2026-12-07: "dont just
    # prevent it from dropping, just lower the trades/min limit ... to minimum 2").
    gainers_keep_move_pct: float = 50.0
    gainers_keep_dollar_volume: float = 10_000_000.0
    gainers_keep_dollar_min_up_pct: float = 10.0
    gainers_keep_min_prints_per_min: int = 2
    leave_after_secs: float = 0.0            # off the scan this long: off the list (0: at once, as ScalpFeed)
    keep_tracking_secs: float = 30 * 60      # but its prints are followed this long, for when it's back
    max_watched: int = 200

    # --- Small Cap - High of Day Momentum ---------------------------------------
    hod_price_min: float = 1.0
    hod_price_max: float = 50.0
    hod_min_volume: float = 100_000
    sq5_pct: float = 5.0
    sq5_secs: int = 5 * 60
    sq10_pct: float = 10.0
    sq10_secs: int = 10 * 60
    refire_secs: float = 1.0                 # one alert per stock and strategy per second at most
    # A stock that joins Top Gainers within this long of a new high of day it made before
    # it was watched gets the rows that high would have had, marked late (the user,
    # 2026-12-10: HPAI went $0.25 -> $0.3562 at 14:33 PT and joined the list at 14:35:29,
    # under that high, so no row until 14:46); 0: off
    hod_late_secs: float = 300.0
    # Neither scanner alerts on a stock printing under this many times a minute
    # (Trades/min: round-lot prints on tastytrade's tape; the user, 2026-12-03).
    alert_min_prints_per_min: int = 60

    # follow-ups, checked each time a squeeze alert fires
    former_momo_days: int = 365
    former_momo_gain_pct: float = 50.0       # a day that closed up this much ...
    former_momo_volume: float = 1_000_000    # ... on at least this many shares
    low_float_max: float = 20_000_000
    medium_float_max: float = 100_000_000
    med_rvol_min: float = 2.0                # Relative Volume (Daily Rate)
    high_rvol_min: float = 5.0
    price_split: float = 20.0                # "$20+" vs "under $20"
    volatility_range_pct: float = 30.0       # Volatility Hunter: day range (HOD/LOD - 1)

    # --- Running Up -------------------------------------------------------------
    # The user, 2026-12-03: "when its 15% or more below the high of day": a stock
    # 15%+ under its high of day, up 5% from the lowest print of the last 5 minutes,
    # on a print above every other print of the last minute, so it fires while it's
    # running, not every second it stays up or on the way down (the user, 2026-12-04:
    # "1-minute high"; 3 minutes missed SRTM's fast bounce). 0 = no such check.
    runup_below_hod_pct: float = 15.0
    # 5% in 5 min (the user, 2026-12-10; 5% in 3 min from 2026-12-02, 3% in 3 min from 12-08)
    runup_pct: float = 5.0
    runup_secs: int = 5 * 60
    runup_high_secs: int = 60
    # Steps (the user, 2026-12-07, choosing "every new 3%" and "after a 5% dip"): a stock's
    # next row needs a print 3% above its last Running Up row, so rows never overlap a move
    # already shown, unless it has dipped 5% below that row since, which starts the steps
    # over from its next run. EVRL had 239 rows on 12-04, one every few cents. 0 = off.
    runup_step_pct: float = 3.0
    runup_reset_dip_pct: float = 5.0

    # --- relative volume ----------------------------------------------------------
    avg_volume_days: int = 30                # Relative Volume (Daily Rate) = day volume / this average
    # ATRP: the average true range of this many finished 1-minute bars, as a % of the last
    # one's close (the user, 2026-12-10: "make it ATRP (atr in %)", then "it should be the
    # 1 minute timeframe", not daily bars)
    atrp_bars: int = 14
    rvol5_sessions: int = 10                 # 5-min: against the same 5 minutes of the last 10 sessions

    # --- news ---------------------------------------------------------------------
    news_trading_days: int = 5               # yellow flame: within the last 5 trading days
    news_red_secs: float = 3600.0            # red: under an hour old; orange: earlier today
    news_refresh_secs: float = 5 * 60
    news_calls_per_min: int = 40             # Finnhub's free tier allows 60

    # --- News Room (webscan/newsroom.py) -------------------------------------------
    # Press releases, SEC filings and halts from free feeds, for small and micro caps
    # (the user, 2026-12-03). Source codes: ST Stock Titan, PRN PR Newswire, BW Business
    # Wire, CNW Cision Canada, YF Yahoo per ticker, HALT Nasdaq halts, SEC EDGAR.
    newsroom_on: bool = True
    newsroom_max_market_cap: float = 2e9     # kept at or under this cap (0: every stock)
    newsroom_max_price_no_cap: float = 20.0  # with no share count, at or under this price
    newsroom_max_age_hours: float = 24.0
    newsroom_kept: int = 400
    # NQ nasdaq.com, GNW GlobeNewswire's sitemap, ZEN Zendoo's chat as momo-algo logs it
    newsroom_sources: tuple[str, ...] = ("ST", "PRN", "BW", "CNW", "GNW", "YF", "NQ", "ZEN", "HALT", "SEC")
    newsroom_momo_chat_dir: str = ""         # "": momo-algo's own logs/yt_chat (newsroom.momo_chat_dir)
    # SEC refuses a program that doesn't name a contact ("Name email@domain"); EDGAR
    # stays off while this is empty.
    newsroom_sec_user_agent: str = ""
    newsroom_sec_forms: tuple[str, ...] = ("8-K", "6-K", "S-1", "S-3", "424B", "SC 13D", "SC 13G", "4")
    # Forms opened (a small cap's only, newest first) for what they say, added to the
    # headline: a 6-K's form name alone says nothing (webscan/filing_text.py)
    newsroom_sec_read_forms: tuple[str, ...] = ("6-K",)
    newsroom_yahoo_gap_secs: float = 2.0     # one per-ticker request (Yahoo and Nasdaq.com in turn) per this many seconds

    # --- Halts (webscan/halts.py) ---------------------------------------------------
    # A watchlist of the stocks halted right now, in regular hours (09:30-16:00 ET; a halt
    # from before 09:30 still on then shows from 09:30), from Nasdaq Trader's halt feed (the
    # News Room's HALT source, or a poll of its own when the room doesn't read it). A stock
    # comes off when it trades again: its re-opening print, else its first print from the
    # posted resumption time (or, for a volatility pause with none posted, 4.5 minutes after
    # the halt). Asked for 2026-12-07: a watchlist like the 5 Pillars Scan, no longer every
    # halt of the day. Its stocks are watched while they're on the panel, so its rows have
    # the standard columns. Small caps only, by the News Room's rule (market cap at or under
    # this, newsroom_max_price_no_cap with no share count, unknown kept; 0: every stock); a
    # stock on Top Gainers or in a Quote panel is always kept, ETFs and the like never.
    halts_on: bool = True
    halts_regular_hours: bool = True         # False (the demo): any time of today
    halts_max_market_cap: float = 2e9
    halts_kept: int = 200                    # at most this many on the panel (the oldest let go)
    # No print seen this long after the posted resumption time: taken as resumed (a stock
    # the feed isn't getting, or one that resumed before the engine started). As long as
    # LULD's extension of a pause, which Nasdaq's posted time may not show. 0: never.
    halts_resume_grace_secs: float = 300.0
    halts_poll_secs: float = 15.0            # its own poll, when the News Room isn't reading halts

    # --- publishing ---------------------------------------------------------------
    local_port: int = 8765
    local_flush_secs: float = 0.25
    firebase_flush_secs: float = 1.0
    firebase_db_url: str = ""                # https://<project>-default-rtdb.firebaseio.com
    firebase_slow_secs: float = 2.0          # Top Gainers rows and quotes: at most this often
    allowed_emails: tuple[str, ...] = ()     # Google accounts the database lets read
    events_kept: int = 400                   # per scanner, today only


def load_settings(path: Path = SETTINGS_PATH) -> Settings:
    settings = Settings()
    if not path.exists():
        return settings
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        logger.error("[webscan] %s isn't readable JSON (%s); using defaults", path, exc)
        return settings
    known = {f.name: f for f in fields(Settings)}
    changes = {}
    for key, value in data.items():
        if key not in known:
            logger.warning("[webscan] %s: unknown setting %r ignored", path, key)
            continue
        if key == "scan_bands":
            value = tuple(ScanBand(**band) for band in value)
        elif key == "pillars_scan":
            value = ScanBand(**value) if value else None
        elif isinstance(value, list) and isinstance(getattr(settings, key), tuple):
            value = tuple(str(v) for v in value)     # allowed_emails, newsroom_sources, ...
        changes[key] = value
    return replace(settings, **changes)

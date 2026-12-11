"""
webscan/scanner.py

The Top Gainers list: IBKR's top % gainers scan, every ``scan_interval_secs``.
Each scan is one-off (``reqScannerData`` subscribes and cancels once it
answers), as momo-algo's scanner and ScalpFeed's IBKR client run it, so
nothing piles up against IBKR's limit of 10 scanner subscriptions.

Since 2026-12-03 (the user: "match ScalpFeed's") it's ScalpFeed's own scan:
ScalpFeed's defaults for it (Feed/IbkrClient.cs, IbkrScan) with the overrides
in ~/.scalpfeed/ibkr.json's ``topGainers``, read again each cycle so an edit
there changes both lists. Two differences, the user's choices: no minimum % up
(``gainers_change_above``, 0), and ScalpFeed's charted stocks aren't added.
With ``match_scalpfeed_gainers`` off, ``scan_bands`` are used instead.

Each cycle also runs the 5 Pillars Scan's own scan (``pillars_scan``: $2-$20,
up 10%+, since 2026-12-04), whose stocks join the list, so a stock meeting the
pillars is watched even when it isn't among the top 25 gainers.

TOP_PERC_GAIN ranks change from the previous close in premarket and regular
hours; from 16:00 to 4:00 ET the after-hours scan takes over with its own
change tag (as ScalpFeed's IbkrScan.CodeAt and Filter).

Its own IB connection, client id ``WEBSCAN_IBKR_CLIENT_ID`` (61), read only,
on its own thread and event loop.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
from dataclasses import replace
from pathlib import Path
from typing import Optional

from webscan.settings import SCALPFEED_DIR, ScanBand, Settings
from webscan.state import RTH_CLOSE, SESSION_OPEN, et_now

logger = logging.getLogger(__name__)

_TICKER = re.compile(r"^[A-Z]{1,5}$")
MAX_BACKOFF_SECS = 60.0
IBKR_JSON = SCALPFEED_DIR / "ibkr.json"

# ScalpFeed's IbkrScan defaults for the gainers (Feed/IbkrClient.cs).
SCALPFEED_DEFAULTS = {
    "scanCode": "TOP_PERC_GAIN", "afterHoursScanCode": "TOP_AFTER_HOURS_PERC_GAIN",
    "location": "STK.US.MAJOR", "rows": 25, "priceAbove": 0.10, "priceBelow": 25.0,
    "volumeAbove": 50_000, "changeAbove": 10.0, "dollarVolumeAbove": 0.0,
}


def scalpfeed_band(path: Path = IBKR_JSON) -> Optional[ScanBand]:
    """ScalpFeed's Top Gainers scan as it runs it: its defaults and ibkr.json's
    topGainers overrides. None when ibkr.json turns it off (topGainers: false)."""
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        data = {}
    over = data.get("topGainers") if isinstance(data, dict) else None
    if over is False:
        return None
    s = dict(SCALPFEED_DEFAULTS)
    if isinstance(over, dict):
        s.update({k: v for k, v in over.items() if k in s and v is not None})
    return ScanBand(code=str(s["scanCode"]), price_above=float(s["priceAbove"]),
                    price_below=float(s["priceBelow"]), change_above=float(s["changeAbove"]),
                    volume_above=int(s["volumeAbove"]), rows=min(50, int(s["rows"])),
                    dollar_volume_above=float(s["dollarVolumeAbove"]),
                    after_hours_code=str(s["afterHoursScanCode"]), location=str(s["location"]))


def scan_code(band: ScanBand) -> tuple[str, str]:
    """(code, change tag) for now: the after-hours scan from 16:00 to 4:00 ET."""
    t = et_now().time()
    after_hours = t >= RTH_CLOSE or t < SESSION_OPEN
    code = band.after_hours_code if after_hours and band.code == "TOP_PERC_GAIN" else band.code
    tag = "afterHoursChangePercAbove" if "AFTER_HOURS" in code else "changePercAbove"
    return code, tag


class Scanner:
    def __init__(self, engine, settings: Settings, instruments=None) -> None:
        self._engine = engine
        self._s = settings
        self._instruments = instruments     # leaves out ETFs and the like (instruments.py)
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._ib = None
        self._logged_band: Optional[ScanBand] = None
        self._logged_pillars = False

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True, name="webscan-ibkr")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _connect(self):
        from ib_insync import IB
        ib = IB()
        ib.connect(self._s.ibkr_host, self._s.ibkr_port, clientId=self._s.ibkr_client_id,
                   timeout=8, readonly=True)
        ib.RequestTimeout = 15.0
        logger.info("[webscan:ibkr] connected to %s:%s (clientId=%s)",
                    self._s.ibkr_host, self._s.ibkr_port, self._s.ibkr_client_id)
        return ib

    def _bands(self) -> tuple[ScanBand, ...]:
        if self._s.match_scalpfeed_gainers:
            band = scalpfeed_band()
            if band is not None and self._s.gainers_change_above is not None:
                band = replace(band, change_above=float(self._s.gainers_change_above))
            if band is not None:
                if band != self._logged_band:
                    self._logged_band = band
                    logger.info("[webscan:ibkr] ScalpFeed's Top Gainers scan: %d rows, $%g-$%g, volume over %d, "
                                "up %g%%+, dollar volume over %g", band.rows, band.price_above,
                                band.price_below, band.volume_above, band.change_above,
                                band.dollar_volume_above)
                return (band,)
        return self._s.scan_bands

    def _scans(self) -> tuple[ScanBand, ...]:
        """Every scan run each cycle: Top Gainers', then the 5 Pillars Scan's."""
        pillars = self._s.pillars_scan
        if pillars is None:
            return self._bands()
        if not self._logged_pillars:
            self._logged_pillars = True
            logger.info("[webscan:ibkr] 5 Pillars scan: %d rows, $%g-$%g, volume over %d, up %g%%+",
                        pillars.rows, pillars.price_above, pillars.price_below,
                        pillars.volume_above, pillars.change_above)
        return self._bands() + (pillars,)

    def _scan(self, ib, band: ScanBand) -> list[str]:
        from ib_insync import ScannerSubscription, TagValue
        code, tag = scan_code(band)
        sub = ScannerSubscription(
            numberOfRows=band.rows, instrument="STK", locationCode=band.location or self._s.scan_location,
            scanCode=code, abovePrice=band.price_above, belowPrice=band.price_below,
            aboveVolume=band.volume_above,
        )
        filters = []
        if band.change_above > 0:
            filters.append(TagValue(tag, f"{band.change_above:g}"))
        if band.dollar_volume_above > 0:
            filters.append(TagValue("usdVolumeAbove", f"{band.dollar_volume_above:g}"))
        rows = ib.reqScannerData(sub, [], filters)
        best: dict[str, int] = {}
        for row in rows or []:
            contract = getattr(getattr(row, "contractDetails", None), "contract", None)
            symbol = str(getattr(contract, "symbol", "") or "").upper()
            if not _TICKER.match(symbol):
                continue
            rank = int(getattr(row, "rank", 0) or 0)
            if symbol not in best or rank < best[symbol]:
                best[symbol] = rank
        return sorted(best, key=best.get)

    def _run(self) -> None:
        asyncio.set_event_loop(asyncio.new_event_loop())
        failures = 0
        while not self._stop.is_set():
            wait = self._s.scan_interval_secs
            try:
                if self._ib is None or not self._ib.isConnected():
                    self._ib = self._connect()
                symbols: list[str] = []
                for band in self._scans():
                    for sym in self._scan(self._ib, band):
                        if sym not in symbols:
                            symbols.append(sym)
                self._engine.set_scanner_ok(True)
                if self._instruments is not None:
                    kept = self._instruments.check(symbols)
                    self._engine.drop_symbols(set(symbols) - set(kept))
                    symbols = kept
                self._engine.set_universe(symbols)
                failures = 0
            except Exception as exc:
                failures += 1
                self._engine.set_scanner_ok(False)
                wait = min(self._s.scan_interval_secs * (2 ** failures), MAX_BACKOFF_SECS)
                log = logger.warning if failures == 1 or wait >= MAX_BACKOFF_SECS else logger.debug
                log("[webscan:ibkr] scan failed (%s: %s); next try in %.0fs",
                    type(exc).__name__, exc or "no detail", wait)
                if self._ib is not None and failures >= 3:
                    try:
                        self._ib.disconnect()
                    except Exception:
                        pass
                    self._ib = None
            self._stop.wait(wait)
        if self._ib is not None:
            try:
                self._ib.disconnect()
            except Exception:
                pass

"""
webscan/floats.py

Floats from the cache ScalpFeed and momo-algo share (~/.scalpfeed/float-cache.json),
never a paid lookup: ScalpFeed fetches a stock's float when Quantower opens its quotes,
and the bot when it evaluates one; the scanner only reads what they wrote.

The file is read again whenever it changes (its time or size; the runner looks every
2 s, as ScalpFeed's own WatchedFile does), and the runner then hands the new floats to
the stocks already on the list. Why: on 2026-12-07 PPBT joined the
list at 04:41 PT, ScalpFeed fetched its float at 04:42:04, and the scanner, which had
asked only when the stock joined, showed no float until a restart.

Each entry is read the way ScalpFeed's FloatFacts reads it: the lower of its two
figures is the float and the higher the share count (the user's rule, 2026-12-01), as
a float can't be more than all the shares. GDHG's site float was 29.5M against 589,088
shares, left over from before a reverse split. ScalpFeed writes the file in that order,
but the bot writes the site's figures as they come.
"""

from __future__ import annotations

import math
import os
import threading
from typing import Optional

from market_data import firecrawl_float


def ordered(facts: dict) -> dict:
    """The entry with the lower of its float and share count as the float and the higher
    as the share count, when it has both (ScalpFeed's FloatFacts.Float and .SharesOut)."""
    flt, out = facts.get("float", math.nan), facts.get("sharesOut", math.nan)
    if not (flt > 0 and out > 0) or flt <= out:
        return facts
    return {**facts, "float": out, "sharesOut": flt}


def read(path: str = firecrawl_float.DEFAULT_CACHE_PATH) -> dict[str, dict]:
    """The shared file, each entry in ScalpFeed's order (:func:`ordered`)."""
    return {sym: ordered(facts) for sym, facts in firecrawl_float.read_cache(path).items()}


class Floats:
    """A stock's float from the shared file, the lower of its two figures; blank (NaN) when
    it doesn't have one or calls it doubtful (judged on that lower float, as ScalpFeed
    does). Both writers swap the whole file in at once, so it's never read half
    written; a read that still comes back empty (caught mid-swap) keeps what was there."""

    def __init__(self, path: str = firecrawl_float.DEFAULT_CACHE_PATH) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._cache: dict[str, dict] = {}
        self._stamp: Optional[tuple[int, int]] = None   # (modified ns, size) of what's loaded
        self._loads = 0
        self._loads_seen = 0

    def _file_stamp(self) -> Optional[tuple[int, int]]:
        try:
            st = os.stat(self._path)
        except OSError:
            return None
        return st.st_mtime_ns, st.st_size

    def _load_if_changed(self) -> None:
        with self._lock:
            stamp = self._file_stamp()
            if stamp is None or stamp == self._stamp:
                return
            cache = read(self._path)
            if not cache and self._cache:
                return                        # unreadable this time: keep it, try again next look
            self._cache, self._stamp = cache, stamp
            self._loads += 1

    def __call__(self, symbol: str) -> float:
        self._load_if_changed()
        facts = self._cache.get(firecrawl_float.site_symbol(symbol).upper())
        if facts is None:
            return math.nan
        if not firecrawl_float.known(facts):
            # No float figure, only the share count (MYND, 2026-12-08): every share could
            # float, so it's the most the float can be; the user chose to show it then.
            out = facts.get("sharesOut")
            if isinstance(out, (int, float)) and out > 0:
                facts = {**facts, "float": out}
            else:
                return math.nan
        if firecrawl_float.doubtful(facts):
            return math.nan
        return float(facts["float"])

    def changed(self) -> bool:
        """Whether the file was read again since the last call (reading it now if it has
        changed), so the stocks already on the list should be asked about again."""
        self._load_if_changed()
        with self._lock:
            fresh = self._loads != self._loads_seen
            self._loads_seen = self._loads
        return fresh

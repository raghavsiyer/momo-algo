"""
webscan/rules.py

The alert rules, as plain functions of one stock's state and a print, so
they can be tested without a feed.

Small Cap - High of Day Momentum: on a print that makes a new high of day,
the two squeeze alerts check the rise from the lowest print of the last 5
and 10 minutes. Each squeeze alert that fires brings the follow-ups the
stock qualifies for, each once (so a squeeze that fires 3 times in 3 s and
a stock that's a former momo shows "Former Momo Stock (3 in 3sec)", as in
the user's screenshot).

A high made before the stock was watched (before it joined Top Gainers) is checked
by the same rules once it is, within a few minutes, and its rows come marked late
(:func:`late_squeezes`).

Running Up: 15% or more below the high of day (the user, 2026-12-03), up 5% from the lowest
print of the last 5 minutes (2026-12-10; it was 3% in 3 minutes), on a print above every other print of
the last minute (2026-12-04; it was 3 minutes, which missed fast bounces), and in
3% steps from the stock's last row, starting over after a 5% dip (2026-12-07). The
old reading (up 15% from the close, at a new high of day) was wrong.
"""

from __future__ import annotations

import math

from webscan.settings import Settings
from webscan.state import SymbolState, positive


def _due(state: SymbolState, code: str, ms: float, settings: Settings) -> bool:
    last = state.last_fire.get(code)
    if last is not None and ms - last < settings.refire_secs * 1000.0:
        return False
    state.last_fire[code] = ms
    return True


def rose(state: SymbolState, price: float, ms: float, pct: float, secs: int) -> bool:
    low = state.window.low_since(int(ms // 1000) - secs)
    return positive(low) and price >= low * (1.0 + pct / 100.0)


def squeeze_alerts(state: SymbolState, price: float, ms: float, s: Settings) -> list[str]:
    """Squeeze codes that fire on this new-high-of-day print. One that qualifies inside the
    refire limit isn't dropped: the print is held (the latest, so the highest) and
    :func:`release_held` sends it once the limit is up. The user, 2026-12-08: FAMI went
    0.5252 -> 0.55 (the day's high) within the second after its 11:35:59.885 PT row, never
    traded higher, and got no row for it."""
    if not (s.hod_price_min <= price <= s.hod_price_max):
        return []
    if not (positive(state.day_volume) and state.day_volume >= s.hod_min_volume):
        return []
    fired = []
    for code, pct, secs in (("sq10", s.sq10_pct, s.sq10_secs), ("sq5", s.sq5_pct, s.sq5_secs)):
        if not rose(state, price, ms, pct, secs):
            continue
        if _due(state, code, ms, s):
            fired.append(code)
            state.held_squeezes.pop(code, None)          # this higher print supersedes it
        else:
            state.held_squeezes[code] = (price, ms)
    return fired


def late_squeezes(price: float, sec: int, prints: float, volume: float,
                  lows: list[tuple[int, float]], s: Settings) -> list[str]:
    """The squeeze codes a high of day at *price* (second *sec*) would have fired had the
    stock been watched then: the same price, day volume (*volume* by then), Trades/min
    (*prints* then) and rise rules as :func:`squeeze_alerts`, the rise from the lowest of
    *lows* ((second, low), all from before the high) in the 5 or 10 minutes before it."""
    if not (s.hod_price_min <= price <= s.hod_price_max):
        return []
    if not (positive(volume) and volume >= s.hod_min_volume):
        return []
    if not (prints >= s.alert_min_prints_per_min):
        return []
    out = []
    for code, pct, secs in (("sq10", s.sq10_pct, s.sq10_secs), ("sq5", s.sq5_pct, s.sq5_secs)):
        low = min((lo for t, lo in lows if sec - secs <= t <= sec and positive(lo)), default=math.nan)
        if positive(low) and price >= low * (1.0 + pct / 100.0):
            out.append(code)
    return out


def release_held(state: SymbolState, now_ms: float, s: Settings) -> list[tuple[str, float, float]]:
    """Held squeeze alerts (:func:`squeeze_alerts`) whose refire limit is up, each once:
    (code, price, the print's ms). The limit counts from *now_ms*, so what follows still
    keeps one alert per stock and strategy per second."""
    out = []
    for code, (price, ms) in list(state.held_squeezes.items()):
        last = state.last_fire.get(code)
        if last is None or now_ms - last >= s.refire_secs * 1000.0:
            del state.held_squeezes[code]
            state.last_fire[code] = now_ms
            out.append((code, price, ms))
    return out


def follow_ups(state: SymbolState, price: float, s: Settings) -> list[str]:
    """The follow-up strategies this stock qualifies for right now."""
    out: list[str] = []
    if state.former_momo:
        out.append("fm")
    if positive(state.high_52w) and price > state.high_52w:
        out.append("52w")
    flt = state.float_shares
    rvol = state.rvol_daily()
    low = positive(flt) and flt < s.low_float_max
    medium = positive(flt) and s.low_float_max <= flt < s.medium_float_max
    high_rv = math.isfinite(rvol) and rvol >= s.high_rvol_min
    med_rv = math.isfinite(rvol) and s.med_rvol_min <= rvol < s.high_rvol_min
    over = price >= s.price_split
    if low and med_rv and not over:
        out.append("lmr")
    if low and high_rv and over:
        out.append("lhr20")
    if low and math.isfinite(state.range_pct()) and state.range_pct() >= s.volatility_range_pct:
        out.append("lvh")
    if medium and med_rv and over:
        out.append("mmr20")
    if medium and high_rv and over:
        out.append("mhr20")
    if medium and high_rv and not over:
        out.append("mhru")
    if low and high_rv and not over:
        out.append("lhr")
    return out


def running_up(state: SymbolState, price: float, ms: float, s: Settings) -> bool:
    """15%+ below the high of day, 5% up in 5 minutes, a new 1-minute high, and the next
    3% step (:func:`runup_step_due`). A row that fires becomes the stock's step base."""
    if not (positive(state.hod) and price <= state.hod * (1.0 - s.runup_below_hod_pct / 100.0)):
        return False
    sec = int(ms // 1000)
    if s.runup_high_secs > 0:
        before = state.window.high_between(sec - s.runup_high_secs, sec)
        if math.isfinite(before) and price <= before:
            return False
    if not (rose(state, price, ms, s.runup_pct, s.runup_secs) and runup_step_due(state, price, s)
            and _due(state, "ru", ms, s)):
        return False
    state.runup_last, state.runup_last_ms, state.runup_low = price, ms, math.nan
    return True


def runup_step_due(state: SymbolState, price: float, s: Settings) -> bool:
    """Whether a print is a new step for the stock's Running Up rows (the user, 2026-12-07:
    "each new 3%", not overlapping): 3% above its last row, or any price once it has
    dipped 5% below that row since, which starts the steps over from the next run.
    EVRL on 12-04 had 239 rows, one every few cents (1.30, 1.301, 1.3099, 1.349...)."""
    last = state.runup_last
    if not positive(last) or s.runup_step_pct <= 0:
        return True
    if s.runup_reset_dip_pct > 0 and positive(state.runup_low) \
            and state.runup_low <= last * (1.0 - s.runup_reset_dip_pct / 100.0):
        return True
    return price >= last * (1.0 + s.runup_step_pct / 100.0)

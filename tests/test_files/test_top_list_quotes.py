"""Tests for market_data/top_list_quotes.py: the `top` view's live rows from
their own tastytrade link. No network — the link is a stub."""

import json
import math
from datetime import datetime

import pytest

from config import MarketClock
from market_data.tape_merge import TastytradePrint, TastytradeTrade
from market_data.tastytrade_stream import TastytradeQuote, TastytradeSummary
from market_data.top_list_quotes import TopListQuotes, after_close

ET = MarketClock.ET
AFTER_HOURS = datetime(2026, 12, 1, 17, 30, tzinfo=ET)   # Tuesday
REGULAR = datetime(2026, 12, 1, 11, 0, tzinfo=ET)
PREMARKET = datetime(2026, 12, 1, 7, 0, tzinfo=ET)


class _Link:
    def __init__(self, on_print, on_trade, on_quote, on_summary, on_live):
        self.cb = dict(print=on_print, trade=on_trade, quote=on_quote, summary=on_summary, live=on_live)
        self.symbols: set[str] = set()
        self.started = self.stopped = False

    def start(self):
        self.started = True

    def stop(self):
        self.stopped = True

    def add(self, s):
        self.symbols.add(s)

    def remove(self, s):
        self.symbols.discard(s)


def _quotes(tmp_path, *, now=AFTER_HOURS, rth=False, floats=None):
    path = tmp_path / "float-cache.json"
    path.write_text(json.dumps(floats or {}), encoding="utf-8")
    holder = {}

    def factory(*cbs):
        holder["link"] = _Link(*cbs)
        return holder["link"]

    q = TopListQuotes(link_factory=factory, float_path=str(path),
                      now_et=lambda: now, is_rth=lambda: rth)
    return q, holder


def _live(q, holder, *symbols):
    q.sync(symbols)
    holder["link"].cb["live"](True)
    return holder["link"].cb


def _print(sym, price, *, ms=1, valid=True, sale="NEW", bid=math.nan, ask=math.nan, conditions="@ T "):
    return TastytradePrint(symbol=sym, time_ms=ms, price=price, size=100, bid=bid, ask=ask,
                           sale=sale, valid_tick=valid, conditions=conditions)


# ---------------------------------------------------------------------------
# Which names are on the link
# ---------------------------------------------------------------------------

def test_no_link_until_a_name_is_wanted(tmp_path):
    q, holder = _quotes(tmp_path)
    q.sync([])
    assert "link" not in holder


def test_sync_adds_and_removes_names_and_keeps_the_link_up(tmp_path):
    q, holder = _quotes(tmp_path)
    q.sync(["acmr", "IONQ"])
    link = holder["link"]
    assert link.started and link.symbols == {"ACMR", "IONQ"}
    q.sync(["IONQ", "KIDZ"])
    assert link.symbols == {"IONQ", "KIDZ"}
    q.sync([])
    assert link.symbols == set() and not link.stopped


def test_a_link_that_cannot_start_leaves_the_view_without_rows(tmp_path):
    def factory(*cbs):
        raise RuntimeError("credentials file not found")

    q = TopListQuotes(link_factory=factory, float_path=str(tmp_path / "none.json"))
    q.sync(["ACMR"])
    q.sync(["ACMR"])
    assert q.snapshot() == {}


# ---------------------------------------------------------------------------
# Price
# ---------------------------------------------------------------------------

def test_price_is_the_last_print_not_trades_stuck_regular_session_price(tmp_path):
    """After the close Trade's price stays at the 4 PM last (VGAS, 2026-12-01)."""
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "VGAS")
    cb["summary"](TastytradeSummary("VGAS", prev_close=0.9997, day_close=0.9988))
    cb["trade"](TastytradeTrade("VGAS", 1, 1.01, 100, day_volume=15_900_000, day_turnover=31_600_000))
    cb["print"](_print("VGAS", 2.10, ms=10))
    row = q.snapshot()["VGAS"]
    assert row.price == 2.10 and not row.midpoint
    assert row.volume == 15_900_000 and row.dollar_volume == 31_600_000


def test_a_later_print_wins_and_an_older_one_does_not(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["print"](_print("ACMR", 5.10, ms=20))
    cb["print"](_print("ACMR", 4.00, ms=10))
    assert q.snapshot()["ACMR"].price == 5.10


def test_cancels_and_off_market_prints_never_set_the_price(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["print"](_print("ACMR", 5.00, ms=1))
    cb["print"](_print("ACMR", 9.00, ms=2, sale="CANCEL"))
    cb["print"](_print("ACMR", 0.92, ms=3, valid=False, conditions="@  W"))
    assert q.snapshot()["ACMR"].price == 5.00


def test_a_believable_odd_lot_moves_the_price(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["print"](_print("ACMR", 5.00, ms=1))
    cb["print"](_print("ACMR", 5.02, ms=2, valid=False, bid=5.00, ask=5.03, conditions="@ To"))
    assert q.snapshot()["ACMR"].price == 5.02


def test_before_a_print_outside_rth_the_price_is_the_quotes_midpoint(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "OOMA")
    cb["trade"](TastytradeTrade("OOMA", 1, 18.03, 100, day_volume=350_000))
    cb["quote"](TastytradeQuote("OOMA", bid=20.02, ask=20.30))
    row = q.snapshot()["OOMA"]
    assert row.price == pytest.approx(20.16) and row.midpoint


def test_before_a_print_in_rth_the_price_is_trades(tmp_path):
    q, holder = _quotes(tmp_path, now=REGULAR, rth=True)
    cb = _live(q, holder, "OOMA")
    cb["trade"](TastytradeTrade("OOMA", 1, 18.03, 100))
    cb["quote"](TastytradeQuote("OOMA", bid=18.00, ask=18.10))
    row = q.snapshot()["OOMA"]
    assert row.price == 18.03 and not row.midpoint


def test_a_name_with_no_price_yet_is_left_out(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["summary"](TastytradeSummary("ACMR", prev_close=4.0, day_close=4.5))
    assert q.snapshot() == {}


def test_nothing_shows_while_the_link_is_down(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["print"](_print("ACMR", 5.00))
    cb["live"](False)
    assert q.snapshot() == {}


# ---------------------------------------------------------------------------
# % change
# ---------------------------------------------------------------------------

def test_after_the_close_change_is_from_todays_close(tmp_path):
    """As the after-hours scan ranks (ScalpFeed's DayChange)."""
    q, holder = _quotes(tmp_path, now=AFTER_HOURS)
    cb = _live(q, holder, "TDIC")
    cb["summary"](TastytradeSummary("TDIC", prev_close=1.35, day_close=1.80))
    cb["print"](_print("TDIC", 2.06))
    assert q.snapshot()["TDIC"].change_pct == pytest.approx((2.06 - 1.80) / 1.80 * 100)


@pytest.mark.parametrize("now", [PREMARKET, REGULAR])
def test_before_the_close_change_is_from_the_previous_close(tmp_path, now):
    q, holder = _quotes(tmp_path, now=now, rth=now is REGULAR)
    cb = _live(q, holder, "TDIC")
    cb["summary"](TastytradeSummary("TDIC", prev_close=1.35, day_close=math.nan))
    cb["print"](_print("TDIC", 1.62))
    assert q.snapshot()["TDIC"].change_pct == pytest.approx(20.0)


def test_with_no_close_yet_the_change_is_unknown(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    cb["print"](_print("ACMR", 5.00))
    assert math.isnan(q.snapshot()["ACMR"].change_pct)


@pytest.mark.parametrize("et,expected", [
    (datetime(2026, 12, 1, 15, 59, tzinfo=ET), False),
    (datetime(2026, 12, 1, 16, 0, tzinfo=ET), True),
    (datetime(2026, 12, 2, 3, 59, tzinfo=ET), True),
    (datetime(2026, 12, 2, 4, 0, tzinfo=ET), False),
    (datetime(2026, 12, 5, 12, 0, tzinfo=ET), True),    # Saturday
])
def test_after_close_window(et, expected):
    assert after_close(et) is expected


# ---------------------------------------------------------------------------
# Float, from the shared cache only
# ---------------------------------------------------------------------------

def test_float_and_rotation_come_from_the_shared_cache(tmp_path):
    floats = {"VGAS": {"day": "2026-12-01", "float": 3_900_000, "sharesOut": 4_000_000,
                       "averageVolume": 500_000, "fetchedMs": 1}}
    q, holder = _quotes(tmp_path, floats=floats)
    cb = _live(q, holder, "VGAS")
    cb["trade"](TastytradeTrade("VGAS", 1, 1.01, 100, day_volume=15_600_000))
    cb["print"](_print("VGAS", 2.10))
    row = q.snapshot()["VGAS"]
    assert row.float_shares == 3_900_000 and row.rotation == pytest.approx(4.0)


def test_a_share_class_is_looked_up_the_way_the_site_writes_it(tmp_path):
    floats = {"BRK.B": {"day": "2026-12-01", "float": 2e9, "sharesOut": 2.1e9,
                        "averageVolume": 4e6, "fetchedMs": 1}}
    q, holder = _quotes(tmp_path, floats=floats)
    cb = _live(q, holder, "BRK/B")
    cb["print"](_print("BRK/B", 480.0))
    assert q.snapshot()["BRK/B"].float_shares == 2e9


def test_a_doubtful_or_missing_float_stays_blank(tmp_path):
    """A float trading 50x a day is out of date (FGL); ScalpFeed blanks it too."""
    floats = {"FGL": {"day": "2026-12-01", "float": 8_557, "sharesOut": 9_000,
                      "averageVolume": 1_570_000, "fetchedMs": 1}}
    q, holder = _quotes(tmp_path, floats=floats)
    cb = _live(q, holder, "FGL", "NEWCO")
    cb["print"](_print("FGL", 3.0))
    cb["print"](_print("NEWCO", 4.0))
    snap = q.snapshot()
    assert math.isnan(snap["FGL"].float_shares) and math.isnan(snap["NEWCO"].float_shares)
    assert math.isnan(snap["FGL"].rotation)


def test_version_moves_with_each_change_a_reader_could_see(tmp_path):
    q, holder = _quotes(tmp_path)
    cb = _live(q, holder, "ACMR")
    v = q.version
    cb["print"](_print("ACMR", 5.0))
    assert q.version > v
    v = q.version
    cb["print"](_print("XXXX", 5.0))   # not on the list
    assert q.version == v

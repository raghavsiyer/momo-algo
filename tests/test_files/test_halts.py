"""The Halts panel, a watchlist of the stocks halted now: up or down, resume time, when a stock
trades again (and comes off), which halts it lists, and the engine's rows."""

from __future__ import annotations

import math
from datetime import datetime

from webscan import newsroom as nr
from webscan.engine import Engine
from webscan.halts import Halt, bar_points, direction, from_raw, in_regular_hours, small_enough
from webscan.hub import Hub
from webscan.settings import Settings
from webscan.state import ET

DAY = datetime(2026, 12, 2, tzinfo=ET).date()          # a Wednesday


def _ms(hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(2026, 12, 2, hour, minute, second, tzinfo=ET).timestamp() * 1000)


class _Clock:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> float:
        return self.ms / 1000.0


class _Recorder:
    """Stands in for the feed, history and news: records what the engine asks for."""

    def __init__(self) -> None:
        self.added: list[str] = []
        self.removed: list[str] = []
        self.history: list[str] = []
        self.today: list[str] = []

    def add(self, sym):
        self.added.append(sym)

    def remove(self, sym):
        self.removed.append(sym)

    def request(self, sym, urgent=False):
        self.history.append(sym)

    def request_today(self, sym):
        self.today.append(sym)


def _raw(sym="ACME", ms=None, code="LUDP", resume=None, threshold=None):
    text = {"LUDP": "Trading halt: Volatility pause (LUDP) · NASDAQ",
            "T1": "Trading halt: News pending (T1) · NASDAQ"}[code]
    return nr.Raw("HALT", ms or _ms(10, 0), text, "", [sym], kind="halt", key=f"halt|{sym}|{ms}",
                  resume_ms=resume, code=code, threshold=threshold)


def _engine(clock, events_dir, **settings):
    eng = Engine(Settings(**settings), Hub(), clock=clock, events_dir=events_dir)
    rec = _Recorder()
    eng.feed = eng.history = eng.news = rec
    return eng, rec


def _key(sym, ms):
    return f"halts/{ms:013d}-{sym}"


# -- up or down ----------------------------------------------------------------------------

def test_direction_is_the_price_going_in_against_the_last_5_minutes_average():
    halt = _ms(10, 0)
    rising = [(halt - 300_000 + i * 30_000, 10.0 + i * 0.1) for i in range(10)]
    assert direction(rising, halt) == 1
    falling = [(ms, 20.0 - p) for ms, p in rising]
    assert direction(falling, halt) == -1
    # The band it hit, when the feed gives it, wins over the last print.
    assert direction(rising, halt, threshold=9.0) == -1
    # Flat, nothing in the 5 minutes before, or only prints after the halt: can't tell.
    assert direction([(halt - 60_000, 10.0), (halt - 30_000, 10.0)], halt) == 0
    assert direction([(halt - 400_000, 10.0)], halt) == 0
    assert direction([(halt + 1, 12.0)], halt) == 0


def test_minute_bars_close_at_their_last_moment_before_the_halt():
    halt = _ms(10, 0, 20)
    bars = [(_ms(9, 58) // 1000, 10.0, 10.2), (_ms(9, 59) // 1000, 10.2, 10.5),
            (_ms(10, 0) // 1000, 10.5, 11.0), (_ms(10, 5) // 1000, 12.0, 12.4)]
    assert bar_points(bars, halt) == [(_ms(9, 58) + 59_999, 10.2), (_ms(9, 59) + 59_999, 10.5),
                                      (halt - 1, 11.0)]


# -- resume time, and trading again ----------------------------------------------------------

def test_a_pause_with_no_posted_time_is_expected_5_minutes_on_then_each_extension():
    h = Halt("ACME", _ms(10, 0), "LUDP")
    assert h.expected_resume_ms(_ms(10, 1)) == _ms(10, 5)
    assert h.expected_resume_ms(_ms(10, 5, 10)) == _ms(10, 5)      # a print may still come
    assert h.expected_resume_ms(_ms(10, 5, 20)) == _ms(10, 10)     # none: extended
    assert Halt("ACME", _ms(10, 0), "LUDP", resume_ms=_ms(10, 5)).expected_resume_ms(_ms(10, 1)) is None
    assert Halt("ACME", _ms(10, 0), "T1").expected_resume_ms(_ms(10, 1)) is None


def test_what_counts_as_trading_again():
    pause = Halt("ACME", _ms(10, 0), "LUDP")                       # no time posted
    assert not pause.resumed_by(_ms(10, 1))                         # a straggler during the pause
    assert not pause.resumed_by(_ms(10, 4, 29))
    assert pause.resumed_by(_ms(10, 4, 30))                         # 4.5 minutes on
    assert pause.resumed_by(_ms(10, 2), reopening=True)             # the re-opening print, any time
    assert not pause.resumed_by(_ms(10, 0), reopening=True)         # but after the halt
    posted = Halt("ACME", _ms(10, 0), "LUDP", resume_ms=_ms(10, 5))
    assert not posted.resumed_by(_ms(10, 4, 57))
    assert posted.resumed_by(_ms(10, 4, 58))                        # 2 s early allowed
    # A news halt with no time posted: only the re-opening print says so, not a stray print.
    news = Halt("ACME", _ms(10, 0), "T1")
    assert not news.resumed_by(_ms(10, 1)) and not news.resumed_by(_ms(11, 0))
    assert news.resumed_by(_ms(10, 30), reopening=True)
    news.resume_ms = _ms(10, 30)
    assert not news.resumed_by(_ms(10, 1)) and news.resumed_by(_ms(10, 30))


def test_a_stock_watched_after_it_resumed_shows_it_in_its_bars():
    h = Halt("ACME", _ms(10, 0, 20), "LUDP")
    before = [(_ms(9, 59) // 1000, 10.2, 10.5), (_ms(10, 0) // 1000, 10.5, 11.0)]
    after = [(_ms(10, 5) // 1000, 12.0, 12.4)]
    assert not h.resumed_in(before)                                 # the halt's own minute started before it
    assert h.resumed_in(before + after)
    news = Halt("ACME", _ms(10, 0, 20), "T1")
    assert not news.resumed_in(before + after)                      # no time posted
    news.resume_ms = _ms(10, 5)
    assert news.resumed_in(before + after)


def test_with_no_print_a_halt_is_over_a_while_after_its_posted_time():
    h = Halt("ACME", _ms(10, 0), "LUDP", resume_ms=_ms(10, 5))
    assert not h.overdue(_ms(10, 9, 59), 300_000) and h.overdue(_ms(10, 10), 300_000)
    assert not h.overdue(_ms(15, 0), 0)                             # 0: never
    assert not Halt("ACME", _ms(10, 0), "LUDP").overdue(_ms(15, 0), 300_000)   # nothing posted


# -- which halts -----------------------------------------------------------------------------

def test_regular_hours_halts_only():
    assert in_regular_hours(Halt("A", _ms(10, 0)), DAY)
    assert not in_regular_hours(Halt("A", _ms(16, 5)), DAY)
    assert not in_regular_hours(Halt("A", _ms(10, 0) - 86400_000), DAY)          # yesterday's
    assert not in_regular_hours(Halt("A", _ms(8, 0), "T1", resume_ms=_ms(9, 0)), DAY)
    assert in_regular_hours(Halt("A", _ms(8, 0), "T1", resume_ms=_ms(9, 45)), DAY)
    assert in_regular_hours(Halt("A", _ms(8, 0), "T1"), DAY)                     # still halted


def test_small_caps_by_the_news_rooms_rule():
    assert small_enough((1.5e9, 5.0), 2e9, 20.0)
    assert not small_enough((3e9, 5.0), 2e9, 20.0)
    assert small_enough((None, 12.0), 2e9, 20.0) and not small_enough((None, 25.0), 2e9, 20.0)
    assert small_enough((None, None), 2e9, 20.0) and small_enough((9e12, 500.0), 0, 20.0)


def test_the_halt_feed_gives_the_code_and_the_band_it_hit():
    item = ("<item><title>ACME</title><ndaq:HaltDate>12/02/2026</ndaq:HaltDate>"
            "<ndaq:HaltTime>10:00:00.250</ndaq:HaltTime><ndaq:IssueSymbol>ACME</ndaq:IssueSymbol>"
            "<ndaq:Market>NASDAQ</ndaq:Market><ndaq:ReasonCode>LUDP</ndaq:ReasonCode>"
            "<ndaq:PauseThresholdPrice>11.4500</ndaq:PauseThresholdPrice>"
            "<ndaq:ResumptionDate /><ndaq:ResumptionQuoteTime /><ndaq:ResumptionTradeTime /></item>")
    (raw,) = nr.NasdaqHalts().parse(f"<rss><channel>{item}</channel></rss>")
    assert raw.code == "LUDP" and raw.threshold == 11.45 and raw.resume_ms is None
    h = from_raw(raw)
    assert h.luld and h.why == "Volatility pause (LUDP) · NASDAQ" and h.threshold == 11.45
    blank = item.replace("<ndaq:PauseThresholdPrice>11.4500</ndaq:PauseThresholdPrice>", "<ndaq:PauseThresholdPrice />")
    (raw,) = nr.NasdaqHalts().parse(f"<rss><channel>{blank}</channel></rss>")
    assert raw.threshold is None


# -- the engine ------------------------------------------------------------------------------

def test_a_halted_stock_is_on_the_panel_until_its_re_opening_print(tmp_path):
    clock = _Clock(_ms(10, 0, 40))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("ACME", _ms(10, 0))])
    assert rec.added == ["ACME"] and rec.history == ["ACME", "ACME"]  # prices; bars and news (both .request)
    eng.on_summary("ACME", 8.41, math.nan, 9.0)
    eng.on_trade("ACME", 11.0, 2_000_000, clock.ms)
    # Today's bars: a run from 10 to 11 in the 5 minutes before 10:00.
    bars = [(_ms(9, 55 + i) // 1000, 10 + i * 0.2, 10.2 + i * 0.2, 9.9, 1000, 10, 10.2 + i * 0.2) for i in range(5)]
    eng.apply_today("ACME", bars)
    eng.tick()
    row = eng.hub.get(_key("ACME", _ms(10, 0)))
    assert row["s"] == "ACME" and row["t"] == _ms(10, 0) and row["d"] == 1 and row["rs"] == "LUDP"
    assert row["er"] == _ms(10, 5) and row["p"] == 11.0
    assert not {"rp", "ra", "rc"} & set(row)                          # no resume price: it leaves instead
    clock.ms = _ms(10, 4, 50)
    eng.on_print("ACME", 11.30, _ms(10, 1), lambda last: True)        # a straggler from the pause
    eng.tick()
    assert eng.hub.get(_key("ACME", _ms(10, 0)))
    eng.on_print("ACME", 11.45, _ms(10, 4, 55), lambda last: True, reopening=True)
    assert not eng.hub.get("halts")                                   # off at once
    eng.tick()
    assert rec.removed == ["ACME"] and not eng.wants("ACME")          # and no longer watched
    # Nasdaq's feed keeps listing it, now with its resumption time: it isn't put back.
    eng.add_halts([_raw("ACME", _ms(10, 0), resume=_ms(10, 5))])
    eng.tick()
    assert not eng.hub.get("halts") and rec.added == ["ACME"]


def test_a_stock_already_watched_takes_its_direction_from_its_own_prints(tmp_path):
    clock = _Clock(_ms(9, 54))
    eng, rec = _engine(clock, tmp_path)
    eng.set_universe(["ACME"])
    eng.on_summary("ACME", 5.0, math.nan, 5.0)
    for i in range(360):                                             # 6 minutes falling into 10:00
        clock.ms += 1000
        eng.on_print("ACME", 6.0 - i * 0.002, clock.ms - 1, lambda last: True)
    clock.ms = _ms(10, 0, 40)
    eng.add_halts([_raw("ACME", _ms(10, 0))])
    assert rec.today == []                                           # no bars needed
    eng.tick()
    assert eng.hub.get(_key("ACME", _ms(10, 0)))["d"] == -1
    # Once it trades again it's off the panel, but still watched: it's on Top Gainers.
    clock.ms = _ms(10, 5, 1)
    eng.on_print("ACME", 5.2, _ms(10, 5), lambda last: True, reopening=True)
    eng.tick()
    assert not eng.hub.get("halts") and rec.removed == [] and eng.wants("ACME")


def test_which_halts_are_listed(tmp_path):
    clock = _Clock(_ms(10, 0, 40))
    eng, rec = _engine(clock, tmp_path)
    eng.halt_facts = lambda sym: (5e9, 50.0) if sym in ("BIG", "LIST") else (50e6, 3.0)
    eng.set_universe(["LIST"])
    eng._excluded = lambda sym: "ETF" if sym == "FUND" else None
    eng.add_halts([_raw("ACME"), _raw("BIG"), _raw("LIST"), _raw("FUND"),
                   _raw("LATE", _ms(16, 2)), _raw("PRE", _ms(8, 0), "T1", resume=_ms(9, 0))])
    eng.tick()
    assert sorted(r["s"] for r in eng.hub.get("halts").values()) == ["ACME", "LIST"]


def test_nothing_shows_before_the_open_and_the_day_rolls_over(tmp_path):
    clock = _Clock(_ms(8, 10))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("NEWS", _ms(8, 0), "T1"), _raw("EARLY", _ms(8, 5), "T1")])   # still halted
    eng.tick()
    assert not eng.hub.get("halts")
    clock.ms = _ms(8, 30, 1)                                         # EARLY trades again before the open
    eng.on_print("EARLY", 4.0, _ms(8, 30), lambda last: True, reopening=True)
    clock.ms = _ms(9, 30)
    eng.tick()
    assert [r["s"] for r in eng.hub.get("halts").values()] == ["NEWS"]   # on from 09:30 while it's halted
    clock.ms = _ms(4, 1) + 86400_000                                 # the next day's 04:01
    eng.tick()
    assert not eng.hub.get("halts") and sorted(rec.removed) == ["EARLY", "NEWS"] and not eng.wants("NEWS")


def test_a_stray_print_during_a_news_halt_doesnt_end_it(tmp_path):
    clock = _Clock(_ms(10, 0, 40))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("ACME", _ms(10, 0), "T1")])
    eng.on_summary("ACME", 5.0, math.nan, 5.0)
    eng.on_print("ACME", 6.0, _ms(10, 1), lambda last: True)          # an odd print 60 s in
    clock.ms = _ms(10, 20)
    eng.add_halts([_raw("ACME", _ms(10, 0), "T1", resume=_ms(10, 30))])
    eng.tick()
    row = eng.hub.get(_key("ACME", _ms(10, 0)))
    assert row["r"] == _ms(10, 30) and "d" not in row and "er" not in row
    clock.ms = _ms(10, 30, 1)
    eng.on_print("ACME", 7.0, _ms(10, 30), lambda last: True)         # trading from the posted time
    eng.tick()
    assert not eng.hub.get("halts")


def test_a_later_halt_ends_the_earlier_one(tmp_path):
    clock = _Clock(_ms(10, 0, 40))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("ACME", _ms(10, 0))])                          # its re-opening print is missed
    clock.ms = _ms(10, 7, 20)
    eng.add_halts([_raw("ACME", _ms(10, 0)), _raw("ACME", _ms(10, 7))])
    eng.tick()
    assert list(eng.hub.get("halts")) == [f"{_ms(10, 7):013d}-ACME"] and rec.added == ["ACME"]
    # Both new at once (a restart): only the later one goes on.
    eng2, _ = _engine(clock, tmp_path)
    eng2.add_halts([_raw("ACME", _ms(10, 7)), _raw("ACME", _ms(10, 0))])
    eng2.tick()
    assert list(eng2.hub.get("halts")) == [f"{_ms(10, 7):013d}-ACME"]


def test_with_no_print_seen_a_halt_comes_off_after_its_posted_time(tmp_path):
    # Started at 11:00: Nasdaq's feed lists the morning's halts, long over. They aren't
    # watched or shown; one whose posted time is within 5 minutes is, until a print says so.
    clock = _Clock(_ms(11, 0))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("OLD", _ms(10, 0), resume=_ms(10, 5)),
                   _raw("NEW", _ms(10, 52), resume=_ms(10, 57))])
    eng.tick()
    assert rec.added == ["NEW"] and [r["s"] for r in eng.hub.get("halts").values()] == ["NEW"]
    clock.ms = _ms(11, 1, 59)
    eng.tick()
    assert eng.hub.get("halts")
    clock.ms = _ms(11, 2)                                             # 10:57 + 5 minutes, no print
    eng.tick()
    assert not eng.hub.get("halts") and rec.removed == ["NEW"]


def test_a_stock_that_traded_since_its_halt_is_over_before_it_shows(tmp_path):
    clock = _Clock(_ms(10, 5))
    eng, rec = _engine(clock, tmp_path)
    eng.set_universe(["ACME"])
    eng.on_summary("ACME", 5.0, math.nan, 5.0)
    eng.on_print("ACME", 6.0, _ms(10, 5, 30), lambda last: True)       # trading again before a poll had the halt
    clock.ms = _ms(10, 6)
    eng.add_halts([_raw("ACME", _ms(10, 0), resume=_ms(10, 5))])
    eng.tick()
    assert not eng.hub.get("halts") and rec.today == []


def test_a_stock_watched_after_it_resumed_comes_off_on_its_bars(tmp_path):
    clock = _Clock(_ms(10, 6))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("ACME", _ms(10, 0))])                          # no time posted
    assert rec.added == ["ACME"]
    eng.on_summary("ACME", 5.0, math.nan, 5.0)
    eng.on_trade("ACME", 6.0, 1_000_000, clock.ms)
    bars = [(_ms(9, 59) // 1000, 5.8, 5.9, 5.7, 1000, 10, 5.9),
            (_ms(10, 5) // 1000, 6.1, 6.2, 6.0, 1000, 10, 6.0)]        # it traded at 10:05
    eng.apply_today("ACME", bars)
    eng.tick()
    assert not eng.hub.get("halts") and rec.removed == ["ACME"]


# -- Trades/min while halted ------------------------------------------------------------------

def test_a_halted_stock_keeps_its_trades_a_minute_from_before_the_halt(tmp_path):
    clock = _Clock(_ms(9, 58, 30))
    eng, rec = _engine(clock, tmp_path)
    eng.set_feed_live(True)
    eng.set_universe(["ACME"])
    eng.on_summary("ACME", 5.0, math.nan, 5.0)
    eng.on_trade("ACME", 6.0, 2_000_000, clock.ms)
    for i in range(90):                                              # 90 trades in the minute into 10:00
        clock.ms = _ms(9, 59) + i * 660
        eng.on_print("ACME", 6.0 + i * 0.001, clock.ms - 1, lambda last: True)
    clock.ms = _ms(10, 0, 20)
    eng.add_halts([_raw("ACME", _ms(10, 0))])
    clock.ms = _ms(10, 3)                                            # three quiet minutes on
    eng.tick()
    assert eng.hub.get(_key("ACME", _ms(10, 0)))["tm"] == 90
    assert eng.hub.get("gainers/ACME")["tm"] == 90                   # and still on Top Gainers
    clock.ms = _ms(10, 5, 1)
    eng.on_print("ACME", 6.2, _ms(10, 5), lambda last: True, reopening=True)
    eng.tick()
    assert not eng.hub.get("halts")
    assert eng._trades_per_min(eng._states["ACME"], clock.ms) == 1  # trading again: the live count


def test_a_stock_watched_only_since_its_halt_takes_it_from_its_minute_bars(tmp_path):
    clock = _Clock(_ms(10, 1))
    eng, rec = _engine(clock, tmp_path)
    eng.add_halts([_raw("ACME", _ms(10, 0, 30))])
    eng.on_summary("ACME", 8.41, math.nan, 9.0)
    eng.on_trade("ACME", 11.0, 2_000_000, clock.ms)
    bars = [(_ms(9, 55 + i) // 1000, 10 + i * 0.2, 10.2 + i * 0.2, 9.9, 1000, 20, 10.2 + i * 0.2) for i in range(4)]
    bars += [(_ms(9, 59) // 1000, 10.8, 11.0, 10.7, 5000, 80, 11.0),
             (_ms(10, 0) // 1000, 11.0, 11.1, 10.9, 3000, 50, 11.0)]
    eng.apply_today("ACME", bars)
    eng.tick()
    # all of 10:00's 50, and the second half of 09:59's 80 (the minute before 10:00:30)
    assert eng.hub.get(_key("ACME", _ms(10, 0, 30)))["tm"] == 90

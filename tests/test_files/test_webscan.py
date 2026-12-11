"""The web scanner's alert rules, change bookkeeping and engine, without feeds."""

from __future__ import annotations

import time

import math
from dataclasses import replace
from datetime import datetime, timedelta

import pytest

from webscan import rules
from webscan.engine import Engine, trading_day, window_title
from webscan.history import daily_facts, slot_averages
from webscan.hub import Hub, Pending, Sink
from webscan.settings import Settings
from webscan.state import ET, SymbolState, slot_of

DAY = datetime(2026, 12, 2, tzinfo=ET).date()


def _ms(hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(2026, 12, 2, hour, minute, second, tzinfo=ET).timestamp() * 1000)


def _state(**kw) -> SymbolState:
    st = SymbolState("ABCD", DAY, 600)
    st.prev_close = 10.0
    st.day_volume = 500_000
    st.hod_known = True
    for k, v in kw.items():
        setattr(st, k, v)
    return st


# -- hub --------------------------------------------------------------------------------

def test_pending_never_holds_a_path_and_its_ancestor():
    p = Pending()
    p.set("gainers/ABCD/p", 1.0)
    p.set("gainers/ABCD", {"p": 2.0, "v": 5})
    assert p.items == {"gainers/ABCD": {"p": 2.0, "v": 5}}
    p.set("gainers/ABCD/v", 6)
    assert p.items == {"gainers/ABCD": {"p": 2.0, "v": 6}}
    p.set("gainers/ABCD/p", None)
    assert p.items == {"gainers/ABCD": {"v": 6}}


def test_put_back_keeps_newer_changes_on_top():
    p = Pending()
    p.set("status/on", 1)
    older = p.take()
    p.set("status/on", 0)
    p.put_back(older)
    assert p.items == {"status/on": 0}


def test_hub_feeds_each_sink_and_document():
    hub, sink = Hub(), Sink()
    hub.add_sink(sink)
    hub.set("hod/k1", {"s": "ABCD"})
    hub.set("hod/k1", None)
    assert hub.snapshot() == {"hod": {}}
    assert sink.take() == {"hod/k1": None}


# -- rules --------------------------------------------------------------------------------

def test_squeeze_5_in_5_fires_on_a_new_high_up_5_percent():
    s = Settings()
    st = _state()
    t = _ms(8, 0)
    st.record_print(10.0, t)
    assert st.record_print(10.6, t + 120_000)
    assert rules.squeeze_alerts(st, 10.6, t + 120_000, s) == ["sq5"]


def test_squeeze_needs_the_rise_inside_the_window():
    s = Settings()
    st = _state()
    t = _ms(8, 0)
    st.record_print(10.0, t)
    st.record_print(10.2, t + 400_000)
    assert st.record_print(10.6, t + 401_000)          # 6% over 6.7 min, 3.9% over 5
    assert rules.squeeze_alerts(st, 10.6, t + 401_000, s) == []


def test_squeeze_10_in_10_and_refire_limit():
    s = Settings()
    st = _state()
    t = _ms(8, 0)
    st.record_print(10.0, t)
    st.record_print(11.2, t + 500_000)
    assert sorted(rules.squeeze_alerts(st, 11.2, t + 500_000, s)) == ["sq10"]
    st.record_print(11.3, t + 500_400)
    assert rules.squeeze_alerts(st, 11.3, t + 500_400, s) == []   # within 1 s


def _squeezing():
    """A stock up 12% in 100 s, both squeeze alerts just fired at 11.2."""
    s = Settings()
    st = _state()
    t = _ms(8, 0)
    st.record_print(10.0, t + 400_000)
    st.record_print(11.2, t + 500_000)
    assert rules.squeeze_alerts(st, 11.2, t + 500_000, s) == ["sq10", "sq5"]
    return s, st, t + 500_000


def test_a_squeeze_inside_the_refire_limit_is_held_and_sent_when_it_is_up():
    s, st, t = _squeezing()
    for i, p in enumerate((11.3, 11.4, 11.5), 1):          # three higher highs in the same second
        st.record_print(p, t + 200 * i)
        assert rules.squeeze_alerts(st, p, t + 200 * i, s) == []
    assert rules.release_held(st, t + 900, s) == []          # not yet a second
    assert rules.release_held(st, t + 1_000, s) == [("sq10", 11.5, t + 600), ("sq5", 11.5, t + 600)]
    assert rules.release_held(st, t + 3_000, s) == []        # once
    # the limit counts from the release: a new high half a second later waits again
    st.record_print(11.6, t + 1_500)
    assert rules.squeeze_alerts(st, 11.6, t + 1_500, s) == []
    assert rules.release_held(st, t + 1_900, s) == []
    assert [c for c, _, _ in rules.release_held(st, t + 2_000, s)] == ["sq10", "sq5"]


def test_a_higher_high_once_the_limit_is_up_replaces_the_held_one():
    s, st, t = _squeezing()
    st.record_print(11.3, t + 400)
    assert rules.squeeze_alerts(st, 11.3, t + 400, s) == []
    st.record_print(11.4, t + 1_100)
    assert rules.squeeze_alerts(st, 11.4, t + 1_100, s) == ["sq10", "sq5"]
    assert rules.release_held(st, t + 10_000, s) == []       # 11.3 isn't sent after 11.4


def test_hod_filters_price_and_volume():
    s = Settings()
    st = _state(day_volume=50_000)
    t = _ms(8, 0)
    st.record_print(10.0, t)
    st.record_print(11.0, t + 60_000)
    assert rules.squeeze_alerts(st, 11.0, t + 60_000, s) == []


def test_follow_ups_by_float_rvol_and_price():
    s = Settings()
    st = _state(float_shares=5e6, avg_volume=50_000, day_volume=400_000, former_momo=True,
                high_52w=9.0, hod=12.0, lod=8.0)
    got = rules.follow_ups(st, 11.0, s)
    assert got == ["fm", "52w", "lhr", "lvh"] or set(got) == {"fm", "52w", "lhr", "lvh"}
    st = _state(float_shares=40e6, avg_volume=100_000, day_volume=300_000)
    assert rules.follow_ups(st, 25.0, s) == ["mmr20"]
    st = _state(float_shares=40e6, avg_volume=100_000, day_volume=900_000)
    assert rules.follow_ups(st, 25.0, s) == ["mhr20"]
    assert rules.follow_ups(st, 5.0, s) == ["mhru"]


def test_running_up_fires_15_percent_under_the_high_on_a_5_in_5_run():
    s = Settings()
    st = _state(hod=12.0)                                # high of day 12.00; 15% under is 10.20
    t = _ms(9, 45)
    st.record_print(9.0, t)
    st.record_print(9.3, t + 60_000)
    assert st.record_print(9.5, t + 120_000) is False    # not a new high of day
    assert rules.running_up(st, 9.5, t + 120_000, s)     # 20.8% under, +5.6% from 9.00, a 3-min high


def test_running_up_not_within_15_percent_of_the_high():
    s = Settings()
    st = _state(hod=11.0)                                # 15% under is 9.35
    t = _ms(9, 45)
    st.record_print(9.0, t)
    st.record_print(9.5, t + 60_000)                     # +5.6% but only 13.6% under the high
    assert not rules.running_up(st, 9.5, t + 60_000, s)


def test_running_up_needs_a_new_1_minute_high_and_the_5_percent():
    s = Settings()
    st = _state(hod=12.0)
    t = _ms(9, 45)
    st.record_print(9.0, t)
    st.record_print(9.6, t + 30_000)
    st.record_print(9.5, t + 60_000)                     # +5.6% from 9.00, but under 9.60 30 s ago
    assert not rules.running_up(st, 9.5, t + 60_000, s)
    st2 = _state(hod=12.0)
    st2.record_print(9.0, t)
    st2.record_print(9.4, t + 60_000)                    # a 1-min high, but only +4.4%
    assert not rules.running_up(st2, 9.4, t + 60_000, s)


def test_running_up_counts_the_low_of_the_last_5_minutes():
    # The user, 2026-12-10: "5% in 5 min" (it was 3% in 3 min)
    s = Settings()
    t = _ms(9, 45)
    st = _state(hod=12.0)
    st.record_print(9.0, t)                              # the low, 4 minutes back
    st.record_print(9.5, t + 240_000)                    # +5.6%
    assert rules.running_up(st, 9.5, t + 240_000, s)
    old = _state(hod=12.0)
    old.record_print(9.0, t)                             # 6 minutes back: too old
    old.record_print(9.4, t + 300_000)
    old.record_print(9.5, t + 360_000)                   # only +1.1% from 9.40
    assert not rules.running_up(old, 9.5, t + 360_000, s)


def test_running_up_looks_back_a_minute_for_the_high_and_5_for_the_low():
    # SRTM 2026-12-04, scaled: high 0.244, a 0.2157 print 2 minutes back, low 0.181
    s = Settings()
    st = _state(hod=12.0)                                # 15% under is 10.20
    t = _ms(7, 13)
    st.record_print(10.6, t)                             # still falling, 2.5 min before
    st.record_print(9.0, t + 90_000)                     # the low
    st.record_print(9.6, t + 100_000)
    st.record_print(10.0, t + 150_000)                   # +11% from 9.00, above the last minute's 9.60
    assert rules.running_up(st, 10.0, t + 150_000, s)    # not above 10.60, which was 2.5 min ago
    assert not rules.running_up(st, 10.0, t + 150_000, replace(s, runup_high_secs=180))
    st.record_print(9.9, t + 152_000)                    # slipping back: under 10.00 two seconds ago
    assert not rules.running_up(st, 9.9, t + 152_000, s)


# -- state ----------------------------------------------------------------------------------

def test_change_from_today_close_after_hours():
    st = _state(day_close=12.0)
    after = datetime(2026, 12, 2, 17, 0, tzinfo=ET)
    assert st.change_pct(13.2, after) == pytest.approx(10.0)
    during = datetime(2026, 12, 2, 10, 0, tzinfo=ET)
    assert st.change_pct(13.2, during) == pytest.approx(32.0)


def test_gap_is_change_until_the_open():
    st = _state(day_open=11.0)
    assert st.gap_pct(12.0, datetime(2026, 12, 2, 8, 0, tzinfo=ET)) == pytest.approx(20.0)
    assert st.gap_pct(12.0, datetime(2026, 12, 2, 10, 0, tzinfo=ET)) == pytest.approx(10.0)


def test_rvol_5min_against_the_usual_slots():
    st = _state()
    st.slot_volumes = [1000.0] * 192
    t = _ms(9, 0)
    st.record_volume(100_000, t // 1000 - 300)
    st.record_volume(103_000, t // 1000)
    assert st.rvol_5min_pct(t) == pytest.approx(300.0)


def test_slots_and_daily_facts():
    assert slot_of(_ms(4, 0)) == 0 and slot_of(_ms(19, 59)) == 191 and slot_of(_ms(3, 59)) == -1
    day = 86_400_000
    t0 = int(datetime(2026, 11, 2, tzinfo=ET).timestamp() * 1000)
    bars = [(t0 + i * day, 1, 1.1, 0.9, 1.0, 100_000.0) for i in range(25)]
    bars.append((t0 + 25 * day, 1, 1.9, 0.9, 1.8, 2_000_000.0))   # +80% on 2M shares
    facts = daily_facts(bars, DAY, Settings())
    assert facts["former_momo"] and facts["high_52w"] == pytest.approx(1.9)
    five = 300_000
    m0 = _ms(4, 0) - 86_400_000
    slots = slot_averages([(m0, 1, 1, 1, 1, 500.0), (m0 + five, 1, 1, 1, 1, 700.0)], DAY, 10)
    assert slots[0] == 500.0 and slots[1] == 700.0


def test_atrp_is_the_mean_true_range_of_the_last_14_one_minute_bars_over_the_last_close():
    st = _state()
    t = _ms(10, 0)
    # 20 minutes at 1.00: each trades 0.95, 1.05, then closes at 1.00 (a true range of 0.10)
    for m in range(20):
        for p in (1.0, 0.95, 1.05, 1.0):
            st.record_print(p, t + m * 60_000 + 10_000)
    now = t + 20 * 60_000 + 5_000                          # the 21st minute has begun
    assert st.atrp(now) == pytest.approx(10.0)
    # a minute that gaps up past its range: its true range runs from the close before (1.00 -> 1.50)
    st.record_print(1.4, now)
    st.record_print(1.5, now + 1_000)
    assert st.atrp(now + 30_000) == pytest.approx(10.0)      # not finished yet: not counted
    later = now + 60_000
    assert st.atrp(later) == pytest.approx((13 * 0.10 + 0.50) / 14 / 1.5 * 100)
    fresh = _state()
    for m in range(4):
        fresh.record_print(1.0, t + m * 60_000)
    assert math.isnan(fresh.atrp(t + 5 * 60_000))           # under 5 ranges: none


def test_atrp_starts_from_todays_bars_then_its_own_prints(tmp_path):
    clock = _Clock(_ms(10, 0, 30))
    eng = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    eng.set_universe(["POLA"])
    eng.on_summary("POLA", 1.0, math.nan, math.nan)
    eng.on_trade("POLA", 2.0, 1_000_000, clock.ms)
    eng.on_print("POLA", 2.0, clock.ms, lambda last: True)       # its first print, at 10:00:30
    # today's bars, 09:44-09:59: closes at 2.00, ranging 1.90-2.10
    bars = [(_ms(9, 44 + i) // 1000, 2.0, 2.1, 1.9, 10_000, 50, 2.0) for i in range(16)]
    eng.apply_today("POLA", bars)
    clock.ms = _ms(10, 1, 5)
    eng.tick()
    # the last 14 finished: 09:47-09:59 (0.20 each) and its own 10:00 (one print at 2.00: none)
    assert eng.hub.get("gainers/POLA")["ap"] == round(13 * 0.20 / 14 / 2.0 * 100, 2)


# -- engine ----------------------------------------------------------------------------------

class _Clock:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> float:
        return self.ms / 1000.0


def test_engine_fires_alerts_with_follow_ups(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    eng.on_summary("ABCD", 10.0, math.nan, math.nan)
    eng.on_trade("ABCD", 10.0, 500_000, clock.ms)
    eng.apply_today("ABCD", [])
    eng.apply_daily("ABCD", 100_000, 50.0, True)
    eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    clock.ms += 60_000
    for _ in range(70):                                   # a busy tape: 70 prints a minute
        clock.ms += 800
        eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    eng.on_print("ABCD", 10.6, clock.ms, lambda last: True)
    hod = hub.get("hod") or {}
    codes = sorted(e["st"] for e in hod.values())
    assert codes == ["fm", "sq5"]
    assert all(e["s"] == "ABCD" and e["p"] == 10.6 for e in hod.values())
    eng.tick()
    row = hub.get("gainers/ABCD")
    assert row["k"] == 1 and row["c"] == pytest.approx(6.0) and row["rd"] == pytest.approx(5.0)
    # a restart reloads today's alerts from the log
    again = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    assert len(again.hub.get("hod")) == 2


def _fami(tmp_path):
    """An engine watching a sub-$1 stock on a busy tape, as FAMI on 12-08 (the user's
    hod_price_min is 0), its last rows at 0.5252 just before a second boundary
    (14:35:59.885 ET)."""
    clock = _Clock(_ms(14, 35))
    hub = Hub()
    eng = Engine(replace(Settings(), hod_price_min=0.0), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["FAMI"])
    eng.on_summary("FAMI", 0.1, math.nan, math.nan)
    eng.on_trade("FAMI", 0.47, 600_000_000, clock.ms)
    eng.apply_today("FAMI", [])
    eng.apply_daily("FAMI", 2_000_000, 1.85, True)        # a former momo: "fm" follows each squeeze
    for _ in range(99):                                   # 100 prints a minute, under the high
        clock.ms += 600
        eng.on_print("FAMI", 0.47, clock.ms, lambda last: True)
    clock.ms = _ms(14, 35, 59) + 885
    eng.on_print("FAMI", 0.5252, clock.ms, lambda last: True)
    return eng, hub, clock


# -- a high made before the stock joined the list: late rows ----------------------------------------

def _bar(h: int, m: int, o: float, hi: float, lo: float, v: float, n: float, c: float):
    """A minute bar as the history loader passes it: (start second, open, high, low, volume, trades, close)."""
    return (_ms(h, m) // 1000, o, hi, lo, v, n, c)


def _hpai_bars(trades_in_the_pop: float = 90):
    """HPAI's bars on 2026-12-10 (times in ET): a morning high of 0.289, then the
    0.25 -> 0.3562 pop at 17:33 (14:33 PT), two minutes before IBKR's scan listed it."""
    return [
        _bar(9, 35, 0.26, 0.289, 0.255, 900_000, 1_200, 0.27),
        _bar(17, 27, 0.24, 0.24989, 0.23989, 2_733, 6, 0.2498),
        _bar(17, 31, 0.2498, 0.2498, 0.2498, 2_000, 3, 0.2498),
        _bar(17, 32, 0.2398, 0.2598, 0.2398, 6_126, 12, 0.2598),
        _bar(17, 33, 0.2523, 0.3562, 0.2523, 24_643, trades_in_the_pop, 0.3562),
        _bar(17, 34, 0.3359, 0.355, 0.3012, 130_688, 210, 0.3343),
        _bar(17, 35, 0.3333, 0.34059, 0.27, 196_220, 260, 0.3119),
    ]


def _hpai_joins(tmp_path, bars, at=None, **settings):
    clock = _Clock(at or (_ms(17, 35, 29)))
    hub = Hub()
    eng = Engine(replace(Settings(), hod_price_min=0.0, **settings), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["HPAI"])                              # IBKR's scan lists it at 14:35:29 PT
    eng.on_summary("HPAI", 0.212, math.nan, math.nan)
    eng.on_trade("HPAI", 0.333, 1_300_000, clock.ms)
    eng.on_print("HPAI", 0.333, clock.ms, lambda last: True)   # live, before its bars are in
    eng.apply_today("HPAI", bars)
    return eng, hub, clock


def test_a_high_made_just_before_the_stock_joined_the_list_gets_late_rows(tmp_path):
    eng, hub, clock = _hpai_joins(tmp_path, _hpai_bars())
    rows = list((hub.get("hod") or {}).values())
    assert sorted(e["st"] for e in rows if e["st"] in ("sq5", "sq10")) == ["sq10", "sq5"]
    assert all(e["p"] == 0.3562 and e["lt"] == _ms(17, 33) and e["t"] == clock.ms for e in rows)
    eng.apply_today("HPAI", _hpai_bars())                   # its bars again (a halt asks): once
    clock.ms += 2_000
    eng.set_universe([])
    eng.set_universe(["HPAI"])                              # the scan drops it and lists it again: once
    assert len(hub.get("hod")) == len(rows)


def test_a_late_high_needs_the_same_trades_a_minute_as_a_live_one(tmp_path):
    eng, hub, clock = _hpai_joins(tmp_path, _hpai_bars(trades_in_the_pop=40))
    assert not hub.get("hod")


def test_a_high_from_longer_ago_than_hod_late_secs_gets_no_row(tmp_path):
    eng, hub, clock = _hpai_joins(tmp_path, _hpai_bars(), at=_ms(17, 38, 30))
    assert not hub.get("hod")
    eng, hub, clock = _hpai_joins(tmp_path / "off", _hpai_bars(), hod_late_secs=0)
    assert not hub.get("hod")


def test_a_late_rise_counts_only_lows_from_before_the_high(tmp_path):
    # flat at 0.35 for ten minutes, then a minute that tops 0.3562 and falls to 0.25: that
    # low came after the high, so it's no rise
    flat = [_bar(17, m, 0.35, 0.351, 0.349, 20_000, 80, 0.35) for m in range(22, 33)]
    spike = _bar(17, 33, 0.35, 0.3562, 0.25, 50_000, 120, 0.26)
    eng, hub, clock = _hpai_joins(tmp_path, [_bar(9, 35, 0.26, 0.289, 0.255, 900_000, 1_200, 0.27)] + flat + [spike])
    assert not hub.get("hod")


def test_a_high_made_while_off_the_list_comes_late_when_it_is_back(tmp_path):
    # its 17:33 high: too old; not kept on the list for its 50% move, so it can leave it
    eng, hub, clock = _hpai_joins(tmp_path, _hpai_bars(), at=_ms(17, 45), gainers_keep_move_pct=0)
    assert not hub.get("hod")
    clock.ms += 2_000
    eng.set_universe([])                                    # off the next scan: off the list, still tracked
    for _ in range(70):                                     # a busy minute at 0.33
        clock.ms += 800
        eng.on_print("HPAI", 0.33, clock.ms, lambda last: True)
    clock.ms += 800
    high_ms = clock.ms
    eng.on_print("HPAI", 0.37, high_ms, lambda last: True)   # a new high while off the list
    assert not hub.get("hod")
    clock.ms += 20_000
    eng.set_universe(["HPAI"])
    rows = list(hub.get("hod").values())
    assert {e["st"] for e in rows} >= {"sq10"} and all(e["lt"] == high_ms and e["p"] == 0.37 for e in rows)


def test_a_live_high_on_the_list_is_never_sent_again_late(tmp_path):
    eng, hub, clock = _hpai_joins(tmp_path, _hpai_bars(), at=_ms(17, 45), gainers_keep_move_pct=0)
    for _ in range(70):
        clock.ms += 800
        eng.on_print("HPAI", 0.33, clock.ms, lambda last: True)
    clock.ms += 800
    eng.on_print("HPAI", 0.37, clock.ms, lambda last: True)  # on the list: its rows now
    live = len(hub.get("hod"))
    assert live and not any("lt" in e for e in hub.get("hod").values())
    clock.ms += 2_000
    eng.set_universe([])
    eng.set_universe(["HPAI"])
    assert len(hub.get("hod")) == live


def _rows_at(hub, price):
    return sorted(e["st"] for e in (hub.get("hod") or {}).values() if e["p"] == price)


def test_engine_sends_a_held_squeeze_from_its_tick_when_no_print_follows(tmp_path):
    eng, hub, clock = _fami(tmp_path)
    assert _rows_at(hub, 0.5252) == ["fm", "fm", "sq10", "sq5"]
    top = _ms(14, 36) + 500
    for ms, p in ((_ms(14, 36) + 100, 0.53), (_ms(14, 36) + 300, 0.54), (top, 0.55)):
        clock.ms = ms
        eng.on_print("FAMI", p, ms, lambda last: True)
    assert len(hub.get("hod")) == 4                       # all inside the second: held
    clock.ms = _ms(14, 36) + 800
    eng.tick()
    assert len(hub.get("hod")) == 4
    clock.ms = _ms(14, 36) + 900                          # the second is up
    eng.tick()
    assert _rows_at(hub, 0.55) == ["fm", "fm", "sq10", "sq5"]   # with its follow-ups
    assert all(e["t"] == top for e in hub.get("hod").values() if e["p"] == 0.55)   # the high's time
    assert len(hub.get("hod")) == 8
    clock.ms += 5_000
    eng.tick()
    assert len(hub.get("hod")) == 8                       # once


def test_engine_sends_a_held_squeeze_on_the_next_print_even_a_lower_one(tmp_path):
    eng, hub, clock = _fami(tmp_path)
    clock.ms = _ms(14, 36) + 500
    eng.on_print("FAMI", 0.55, clock.ms, lambda last: True)
    assert _rows_at(hub, 0.55) == []
    clock.ms = _ms(14, 36) + 950
    eng.on_print("FAMI", 0.51, clock.ms, lambda last: True)   # falling back, past the limit
    assert _rows_at(hub, 0.55) == ["fm", "fm", "sq10", "sq5"]
    assert _rows_at(hub, 0.51) == []


def test_no_alerts_before_the_high_of_day_is_known(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    eng.on_summary("ABCD", 10.0, math.nan, math.nan)
    eng.on_trade("ABCD", 10.0, 500_000, clock.ms)
    eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    clock.ms += 60_000
    eng.on_print("ABCD", 11.0, clock.ms, lambda last: True)
    assert not hub.get("hod")


def test_trading_day_and_title():
    assert trading_day(datetime(2026, 12, 2, 3, 59, tzinfo=ET)).isoformat() == "2026-12-01"
    assert trading_day(datetime(2026, 12, 2, 4, 0, tzinfo=ET)).isoformat() == "2026-12-02"
    assert trading_day(datetime(2026, 12, 5, 12, 0, tzinfo=ET)).isoformat() == "2026-12-04"   # Saturday
    assert window_title(datetime(2026, 12, 2, 9, 33, 17, tzinfo=ET)) == "09:28:00 - 09:33:00"


# -- the 5-minute climb (ScalpFeed's Mark size) --------------------------------------------

from webscan.climb import Climb


def test_climb_counts_places_against_the_list_5_minutes_ago():
    c = Climb()
    c.record(["A", "B", "C", "D", "E"], 0)
    assert c.change("D", 0) is None                       # one list: nothing to say yet
    c.record(["A", "D", "B", "C", "E"], 100)
    assert c.change("D", 100) == 2                        # first 5 minutes: against the first list
    assert c.change("B", 100) == -1
    c.record(["D", "A", "B", "C", "E"], 310)
    assert c.change("D", 310) == 3                        # 4th at t=0, the newest list 5+ min old
    c.record(["D", "E", "A", "B", "C"], 420)
    assert c.change("E", 420) == 3                        # 5th at t=100 -> 2nd
    assert c.change("Z", 420) is None                     # not on the list now


def test_climb_counts_a_newcomer_from_below_the_old_list():
    c = Climb()
    c.record(["A", "B", "C"], 0)
    c.record(["N", "A", "B", "C"], 60)
    assert c.change("N", 60) == 3                         # from 4th (below 3 rows) to 1st
    assert c.change("A", 60) == -1


def test_climb_records_at_most_once_a_second():
    c = Climb()
    c.record(["A", "B"], 0)
    c.record(["B", "A"], 0.4)
    assert len(c.history) == 1


def test_engine_rows_carry_the_climb(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["AAA", "BBB"])
    for sym, price in (("AAA", 12.0), ("BBB", 11.0)):
        eng.on_summary(sym, 10.0, math.nan, math.nan)
        eng.on_trade(sym, price, 500_000, clock.ms)
    eng.tick()
    clock.ms += 2_000
    eng.on_trade("BBB", 13.0, 600_000, clock.ms)          # BBB passes AAA
    eng.tick()
    assert hub.get("gainers/BBB")["k"] == 1 and hub.get("gainers/BBB")["m"] == 1
    assert hub.get("gainers/AAA")["m"] == -1


# -- trades a minute (ScalpFeed's Trades/min) ------------------------------------------------

from webscan.state import TradeRate


def test_trade_rate_counts_the_last_minute_and_scales_the_first():
    r = TradeRate(0.0)
    for t in range(0, 10_000, 1_000):                     # 10 trades in the first 10 s
        r.add(float(t))
    assert r.per_minute(10_000) is None                   # under 15 s: nothing to say
    assert r.per_minute(20_000) == 30                     # 10 in 20 s, scaled to a minute
    for t in range(60_000, 65_000, 1_000):                # 5 more, a minute later
        r.add(float(t))
    assert r.per_minute(65_000) == 9                      # 6-9 s are still inside the last minute
    assert r.per_minute(70_000) == 5                      # now the first 10 have aged out


def test_engine_rows_and_alerts_carry_trades_per_minute(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    eng.on_summary("ABCD", 10.0, math.nan, math.nan)
    eng.on_trade("ABCD", 10.0, 500_000, clock.ms)
    eng.apply_today("ABCD", [])
    clock.ms += 61_000                                    # a full minute watched
    for i in range(7):
        eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    eng.on_print("ABCD", 10.0, clock.ms, lambda last: True, counts=False)   # an odd lot
    eng.tick()
    assert hub.get("gainers/ABCD")["tm"] == 7


# -- dollar volume and the day's trades -------------------------------------------------------

def test_total_trades_seed_from_candles_then_count_live(tmp_path):
    clock = _Clock(_ms(8, 0, 30))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    eng.on_summary("ABCD", 10.0, math.nan, math.nan)
    eng.on_trade("ABCD", 10.0, 500_000, clock.ms, day_turnover=5_123_456.0)
    # a print in the still-running 08:00 minute, before the candles arrive
    eng.on_print("ABCD", 10.0, _ms(8, 0, 10), lambda last: True)
    eng.on_print("ABCD", 10.0, _ms(8, 0, 11), lambda last: True, round_lot=False)   # odd lot
    eng.tick()
    assert "tt" not in hub.get("gainers/ABCD")          # blank until today's candles are in
    s = lambda h, m: _ms(h, m) // 1000
    eng.apply_today("ABCD", [(s(7, 58), 10, 10, 10, 100, 40), (s(7, 59), 10, 10, 10, 100, 60),
                             (s(8, 0), 10, 10, 10, 100, 7)])   # 08:00 is still running: left to live
    eng.on_print("ABCD", 10.0, _ms(8, 0, 20), lambda last: True)
    eng.tick()
    row = hub.get("gainers/ABCD")
    assert row["tt"] == 40 + 60 + 2 and row["dv"] == 5_123_456


def test_climb_waits_for_a_list_with_prices():
    c = Climb()
    c.record([], 0)                                       # startup: nothing priced yet
    c.record(["A"], 1, listed=10)                         # one of ten priced: not a list to compare with
    c.record(["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"], 2, listed=10)
    c.record(["J", "A", "B", "C", "D", "E", "F", "G", "H", "I"], 4, listed=10)
    assert c.change("J", 4) == 9                          # 10th -> 1st, against the first full list
    assert c.change("A", 4) == -1



# -- quiet stocks and ETFs ---------------------------------------------------------------------

def test_no_alerts_under_60_prints_a_minute(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    eng.on_summary("ABCD", 10.0, math.nan, math.nan)
    eng.on_trade("ABCD", 10.0, 500_000, clock.ms)
    eng.apply_today("ABCD", [])
    eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    clock.ms += 60_000
    for _ in range(40):                                   # only 40 prints a minute
        clock.ms += 1_500
        eng.on_print("ABCD", 10.0, clock.ms, lambda last: True)
    eng.on_print("ABCD", 10.6, clock.ms, lambda last: True)   # up 6% to a new high
    assert not hub.get("hod") and not hub.get("ru")


from webscan.instruments import Instruments, kind_of


def test_etfs_rights_warrants_units_preferreds_and_notes_are_left_out():
    out = {sym: kind_of(info) for sym, info in {
        "SBIT": {"is-etf": True, "description": "ProShares UltraShort Bitcoin ETF"},
        "AXINR": {"description": "Axiom Intelligence Acquisition Corp 1 - Right"},
        "ABCDW": {"description": "Foo Corp - Warrants"},
        "ABCDU": {"description": "Foo Acquisition Corp - Units"},
        "FBYDP": {"description": "Falcon's Beyond Global, Inc. - 11% Series B Cumulative Preferred"},
        "NOTE": {"description": "Bar Inc - 8.00% Senior Notes due 2029"},
        "QXL": {"description": "Quantum X Labs Inc. - Common Stock"},
        "FGL": {"description": "Founder Group Limited - Class A Ordinary Shares"},
        "ADS": {"description": "Some Co - American Depositary Shares"},
        "UFCS": {"description": "United Fire Group - Common Stock"},
    }.items()}
    assert out == {"SBIT": "ETF", "AXINR": "right", "ABCDW": "warrant", "ABCDU": "unit",
                   "FBYDP": "preferred", "NOTE": "note", "QXL": None, "FGL": None,
                   "ADS": None, "UFCS": None}


def test_instruments_check_keeps_stocks_and_unknowns(tmp_path):
    calls = []

    def lookup(sym):
        calls.append(sym)
        if sym == "DOWN":
            raise RuntimeError("network")
        return {"SBIT": {"is-etf": True, "description": "x ETF"}}.get(sym, {"description": "Co - Common Stock"})

    inst = Instruments(lookup, path=tmp_path / "instr.json")
    assert inst.check(["QXL", "SBIT", "DOWN"]) == ["QXL", "DOWN"]   # a failed lookup lets it through
    assert inst.excluded("SBIT") == "ETF"
    inst.check(["QXL", "SBIT"])
    assert calls.count("QXL") == 1                         # known: not asked again
    again = Instruments(lookup, path=tmp_path / "instr.json")
    assert again.excluded("SBIT") == "ETF"                 # kept on disk


def test_drop_symbols_takes_their_alerts_off(tmp_path):
    hub = Hub()
    eng = Engine(Settings(), hub, clock=_Clock(_ms(8, 0)), events_dir=tmp_path)
    eng._store_event("hod", "k1", {"s": "SBIT", "st": "sq5", "t": 1})
    eng._store_event("ru", "k2", {"s": "QXL", "st": "ru", "t": 2})
    eng.drop_symbols({"SBIT"})
    assert hub.get("hod") == {} and list(hub.get("ru")) == ["k2"]


# -- the Quote panel's company | country | sector -----------------------------------------------

from types import SimpleNamespace
from webscan.news import Profiles


def _profile(**kw):
    base = dict(name="", exchange="", country="", sector="")
    base.update(kw)
    return SimpleNamespace(**base)


class _Source:
    def __init__(self, answers):
        self.answers, self.calls = answers, 0

    def get_profile(self, symbol):
        self.calls += 1
        return self.answers.get(symbol)


def test_profiles_take_the_shared_file_then_finnhub():
    shared = {"QXL": {"code": "IL", "name": "Quantum X Labs Inc.", "sector": "Technology"},
              "ZZZ": {"code": None, "fetchedMs": 1}}
    finnhub = _Source({"QXL": _profile(name="Quantum X Labs", country="IL", sector="Media"),
                       "ZZZ": _profile(name="Zed Co", country="US", sector="Banking")})
    p = Profiles(finnhub, profile_of=shared.get)
    assert (p.get("QXL")["country"], p.get("QXL")["sector"]) == ("IL", "Technology")
    assert finnhub.calls == 0                             # the shared file had it all
    assert (p.get("ZZZ")["name"], p.get("ZZZ")["sector"]) == ("Zed Co", "Banking")
    p.get("ZZZ")
    assert finnhub.calls == 1                             # Finnhub asked once a session


# -- the profile file ScalpFeed, momo-algo and the web scanner share --------------------------

from market_data import company_cache


def test_shared_profile_file_keeps_other_programs_entries(tmp_path, monkeypatch):
    path = tmp_path / "country-cache.json"
    # as ScalpFeed writes it: country only
    path.write_text('{"stocks":{"RETO":{"code":"CN","fetchedMs":5},"QXL":{"code":"IL","fetchedMs":6}}}', encoding="utf-8")
    calls = []

    def fetch(sym):
        calls.append(sym)
        return {"code": "IL", "fetchedMs": 7, "name": "Quantum X Labs Inc.", "sector": "Technology",
                "industry": "Software", "exchange": "NASDAQ", "ipoDate": None}

    monkeypatch.setattr(company_cache, "_fetch", fetch)
    got = company_cache.profile("qxl", path)
    assert got["sector"] == "Technology" and calls == ["QXL"]   # ScalpFeed's entry had no sector: asked once
    assert company_cache.profile("QXL", path)["sector"] == "Technology" and calls == ["QXL"]
    kept = company_cache.read_cache(path)
    assert kept["RETO"] == {"code": "CN", "fetchedMs": 5}      # the other program's entry left alone
    assert kept["QXL"]["industry"] == "Software"


def test_shared_profile_file_asks_again_a_week_after_no_profile(tmp_path, monkeypatch):
    path = tmp_path / "country-cache.json"
    monkeypatch.setattr(company_cache, "_fetch", lambda sym: {"code": None, "fetchedMs": int(time.time() * 1000)})
    assert company_cache.profile("NONE", path)["code"] is None
    assert company_cache.complete(company_cache.read_cache(path)["NONE"])          # not asked again this week
    assert not company_cache.complete({"code": None, "fetchedMs": 1})             # a week later: asked again
    monkeypatch.setattr(company_cache, "_fetch", lambda sym: None)                 # FMP can't be asked
    assert company_cache.profile("NEW", path) is None and "NEW" not in company_cache.read_cache(path)


def test_quote_carries_country_and_sector(tmp_path):
    hub = Hub()
    eng = Engine(Settings(), hub, clock=_Clock(_ms(8, 0)), events_dir=tmp_path)
    eng.request_quote("tab", "INV")
    eng.on_summary("INV", 0.05, math.nan, math.nan)
    eng.on_trade("INV", 0.13, 1_000_000, _ms(8, 0))
    eng.apply_news("INV", [], "Innventure Inc", "NASDAQ", "US", "Financial Services")
    eng.tick()
    q = hub.get("quotes/INV")
    assert (q["nm"], q["co"], q["se"]) == ("Innventure Inc", "US", "Financial Services")


# -- headlines must name the stock ----------------------------------------------------------------

from webscan.news import core_name, mentions


def test_core_name_drops_legal_words_and_the_security():
    assert core_name("Quantum X Labs Inc.") == "Quantum X Labs"
    assert core_name("Innventure, Inc.") == "Innventure"
    assert core_name("Founder Group Limited - Class A Ordinary Shares") == "Founder Group"
    assert core_name("The Coca-Cola Company") == "Coca Cola"


def test_headlines_kept_only_when_they_name_the_stock():
    assert mentions("QXL stock soars 90% premarket", "QXL")
    assert mentions("Watch $QXL today", "QXL")
    assert mentions("(NASDAQ:INV) reports Q3", "INV")
    assert mentions("Quantum X Labs Receives Nasdaq Notice", "QXL", "Quantum X Labs Inc.")
    assert mentions("Coca-Cola raises dividend", "KO", "The Coca-Cola Company")
    assert not mentions("Small-Cap Top Movers: Today's US Session Gainers and Losers", "QXL", "Quantum X Labs Inc.")
    assert not mentions("Should you invest in a loop of stocks?", "LOOP")          # lowercase word, no name
    assert not mentions("Why GitLab Shares Are Trading Higher; 20 Stocks Moving Premarket", "LOOP",
                        "Loop Industries, Inc.")


def test_a_dot_in_the_company_name_is_also_a_word_break():
    # XHG 2026-12-09: Finnhub's three headlines on its $30M deal, none with the ticker
    name = "XChange TEC.INC"
    assert mentions("XChange TEC.INC Announces Proposed US$30 Million Strategic Investment to Launch the "
                    "Longevity Technology Platform", "XHG", name)
    assert mentions("XChange TEC.INC Signs Non-Binding Term Sheet for Proposed $30 Million Investment", "XHG", name)
    assert mentions("XChange TEC Enters Non-Binding Term Sheet For Proposed $30 Million Strategic Investment",
                    "XHG", name)
    assert mentions("xchange tec inc announces proposed us30 million strategic investment", "", name)  # a GNW slug
    assert not mentions("Today's US Session Top Movers: Biggest Gainers and Losers", "XHG", name)
    # and a dotted name still matches written without its dots
    assert mentions("US Gold Corp Reports Drilling Results", "USAU", "U.S. Gold Corp.")
    assert mentions("U.S. Gold Corp Reports Drilling Results", "USAU", "U.S. Gold Corp.")


def test_a_blurb_counts_when_it_tags_the_stock_and_no_other():
    from webscan.news import tags_only
    # Finnhub's summaries, 2026-12-09/10
    assert tags_only("XChange TEC.INC (Nasdaq: XHG) (\"XChange\" or the \"Company\"), an insurance agency", "XHG")
    assert tags_only("XChange TEC. INC (NASDAQ:XHG) announced that it has entered into a non-binding term sheet",
                     "XHG")
    assert tags_only("IceCure Medical Ltd. (NASDAQ: ICCM) (&quot;IceCure&quot;), developer of minimally-invasive",
                     "ICCM")
    # roundups tag every stock they list; a plain ticker isn't a tag
    assert not tags_only("Topp Industries (NASDAQ:TOPP) shares rose 40%. Pinstripes (NYSE:PDC) rose 25%.", "PDC")
    assert not tags_only("Topp Industries (NASDAQ:TOPP) shares rose 40%. Pinstripes (NYSE:PDC) rose 25%.", "TOPP")
    assert not tags_only("Dec. 9, 2026 US session top movers included XHG rising 144.0% to $7.83", "XHG")
    assert not tags_only("Acme Corp (NASDAQ: ACME) signs a deal with XChange", "XHG")
    assert not tags_only("", "XHG")


def test_quote_headlines_keep_a_release_its_blurb_tags():
    from datetime import timezone
    from types import SimpleNamespace
    from webscan.news import News

    class Engine:
        def apply_news(self, sym, headlines, *info):
            self.got = (sym, [h["h"] for h in headlines])

    def article(title, summary, hour):
        return SimpleNamespace(title=title, summary=summary, url="", source="Yahoo",
                               published_at=datetime(2026, 12, 9, hour, tzinfo=timezone.utc))

    class Client:
        def get_recent_news(self, sym, minutes_back):
            return [article("XChange TEC.INC Announces Proposed US$30 Million Strategic Investment",
                            "XChange TEC.INC (Nasdaq: XHG) (\"XChange\" or the \"Company\") today announced", 13),
                    article("Today's US Session Top Movers: Biggest Gainers and Losers",
                            "Top US session movers included Faraday Future and XChange among gainers", 17),
                    article("12 Financials Stocks Moving In Wednesday's Pre-Market Session",
                            "XChange TEC (NASDAQ:XHG) rose 90%. WF Holding (NASDAQ:WFF) fell 50%.", 12),
                    # names the ticker, but a most-active list (ChartMill's, 2026-12-10)
                    article("Most Active US Stocks on Dec. 9, 2026: XHG, CNEY and PDC Among Volume Leaders",
                            "XHG led the volume", 21)]

    eng = Engine()
    News(eng, Settings(), client=Client(), name_of=lambda s: "")._fetch("XHG", profile=False)
    assert eng.got == ("XHG", ["XChange TEC.INC Announces Proposed US$30 Million Strategic Investment"])


def test_most_active_lists_are_not_news():
    from webscan.news import active_list
    assert active_list("Most Active US Stocks on Dec. 10, 2026: OLOX, CNEY and PDC Among Volume Leaders")
    assert active_list("Most-active stocks this morning")
    assert active_list("Active U.S. Stocks to Watch: ABC, DEF")
    assert active_list("Pre-market volume leaders: ABC and DEF")
    assert not active_list("Interactive Strength Inc. Enters Into Amended Agreement")
    assert not active_list("OverActive Media Announces Senior Leadership Change")
    assert not active_list("Acme Begins Active Enrollment in Phase 2 Study")


# -- ScalpFeed's Top Gainers scan ----------------------------------------------------------------

from webscan.scanner import scalpfeed_band, scan_code


def test_scalpfeed_band_reads_its_defaults_and_ibkr_json(tmp_path):
    path = tmp_path / "ibkr.json"
    path.write_text('{"port": 4002, "topGainers": {"priceAbove": 0, "priceBelow": 1000, "dollarVolumeAbove": 250000}}')
    band = scalpfeed_band(path)
    assert (band.code, band.rows, band.price_above, band.price_below, band.volume_above,
            band.change_above, band.dollar_volume_above) == ("TOP_PERC_GAIN", 25, 0.0, 1000.0, 50_000, 10.0, 250_000.0)
    assert scalpfeed_band(tmp_path / "missing.json").price_below == 25.0      # no file: ScalpFeed's defaults
    path.write_text('{"topGainers": false}')
    assert scalpfeed_band(path) is None                                       # turned off in ScalpFeed


def test_a_stock_leaving_the_list_is_still_tracked(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["AAA", "BBB"])
    eng.on_summary("BBB", 10.0, math.nan, math.nan)
    eng.on_trade("BBB", 10.0, 500_000, clock.ms)
    eng.on_print("BBB", 10.5, clock.ms, lambda last: True)
    clock.ms += 2_000
    eng.set_universe(["AAA"])                                                 # BBB drops off at once
    assert eng._ranked == {"AAA"} and eng._states["BBB"].hod == 10.5          # off the list, still tracked
    eng.on_print("BBB", 10.8, clock.ms, lambda last: True)
    assert eng._states["BBB"].hod == 10.8                                     # its high still followed
    clock.ms += 31 * 60_000
    eng.set_universe(["AAA"])
    assert "BBB" not in eng._states                                           # forgotten after 30 minutes


def test_web_scanner_drops_scalpfeeds_minimum(monkeypatch, tmp_path):
    from webscan import scanner as scanmod
    path = tmp_path / "ibkr.json"
    path.write_text('{"topGainers": {"priceAbove": 0, "priceBelow": 1000, "dollarVolumeAbove": 250000}}')
    monkeypatch.setattr(scanmod, "IBKR_JSON", path)
    monkeypatch.setattr(scanmod, "scalpfeed_band", lambda p=path: scalpfeed_band(p))
    (band,) = scanmod.Scanner(None, Settings())._bands()
    assert band.change_above == 0.0 and band.rows == 25 and band.dollar_volume_above == 250_000
    from dataclasses import replace as _replace
    (band,) = scanmod.Scanner(None, _replace(Settings(), gainers_change_above=None))._bands()
    assert band.change_above == 10.0                                          # None: ScalpFeed's own


def test_each_cycle_also_runs_the_5_pillars_scan(monkeypatch, tmp_path):
    from webscan import scanner as scanmod
    path = tmp_path / "ibkr.json"
    path.write_text('{"topGainers": {"priceAbove": 0, "priceBelow": 1000, "dollarVolumeAbove": 250000}}')
    monkeypatch.setattr(scanmod, "scalpfeed_band", lambda p=path: scalpfeed_band(p))
    gainers, pillars = scanmod.Scanner(None, Settings())._scans()
    assert (gainers.rows, gainers.price_below) == (25, 1000.0)                # Top Gainers' first
    assert (pillars.code, pillars.price_above, pillars.price_below, pillars.change_above, pillars.rows)         == ("TOP_PERC_GAIN", 2.0, 20.0, 10.0, 50)
    from dataclasses import replace as _replace
    assert scanmod.Scanner(None, _replace(Settings(), pillars_scan=None))._scans() == (gainers,)


def test_the_5_pillars_scan_can_be_changed_or_turned_off_in_webscan_json(tmp_path):
    from webscan.settings import load_settings
    path = tmp_path / "webscan.json"
    path.write_text('{"pillars_scan": {"code": "TOP_PERC_GAIN", "price_above": 1.5, "price_below": 20, "change_above": 8}}')
    band = load_settings(path).pillars_scan
    assert (band.price_above, band.price_below, band.change_above, band.rows) == (1.5, 20, 8, 50)
    path.write_text('{"pillars_scan": null}')
    assert load_settings(path).pillars_scan is None


def test_top_gainers_leave_out_under_20_prints_a_minute(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_feed_live(True)
    eng.set_universe(["BUSY", "EDGE", "QUIET"])
    for sym in ("BUSY", "EDGE", "QUIET"):
        eng.on_summary(sym, 10.0, math.nan, math.nan)
        eng.on_trade(sym, 12.0, 500_000, clock.ms)
    clock.ms += 59_000
    eng.tick()
    assert len(hub.get("gainers")) == 3                     # the first minute: every stock shown
    clock.ms += 2_000
    for sym, prints in (("BUSY", 20), ("EDGE", 19), ("QUIET", 3)):
        for _ in range(prints):
            eng.on_print(sym, 12.0, clock.ms, lambda last: True)
    eng.tick()
    assert set(hub.get("gainers")) == {"BUSY"} and hub.get("gainers/BUSY")["k"] == 1
    eng.set_feed_live(False)                                # feed down: every rate would read 0
    eng.tick()
    assert set(hub.get("gainers")) == {"BUSY", "EDGE", "QUIET"}


def test_top_gainers_give_a_reconnected_feed_a_minute(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_feed_live(True)
    eng.set_universe(["QUIET"])
    eng.on_summary("QUIET", 10.0, math.nan, math.nan)
    eng.on_trade("QUIET", 12.0, 500_000, clock.ms)
    clock.ms += 61_000
    eng.tick()
    assert not hub.get("gainers")                            # 0 trades a minute: left out
    eng.set_feed_live(False)
    eng.set_feed_live(True)                                  # back: its rate is a minute's again from now
    eng.tick()
    assert set(hub.get("gainers")) == {"QUIET"}
    eng.set_feed_live(True)                                  # still on: the minute doesn't restart
    clock.ms += 60_000
    eng.tick()
    assert not hub.get("gainers")


# -- each session's Top Gainers as it closed (the panel's session choice) -------------------------

def test_the_sessions_by_et_time():
    from webscan.engine import session_of
    at = lambda h, m, day=2: datetime(2026, 12, day, h, m, tzinfo=ET)   # 12-02 a Wednesday
    assert [session_of(at(h, m)) for h, m in ((3, 59), (4, 0), (9, 29), (9, 30), (15, 59), (16, 0),
                                               (19, 59), (20, 0))] \
        == [None, "pre", "pre", "rth", "rth", "ah", "ah", None]
    assert session_of(at(10, 0, day=5)) is None             # a Saturday


def _two_gainers(tmp_path, at_ms):
    clock = _Clock(at_ms)
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["UPPY", "MIDL"])
    for sym, price in (("UPPY", 15.0), ("MIDL", 12.0)):
        eng.on_summary(sym, 10.0, math.nan, math.nan)
        eng.on_trade(sym, price, 500_000, clock.ms)
    return eng, hub, clock


def test_the_premarket_list_is_kept_as_regular_hours_open(tmp_path):
    eng, hub, clock = _two_gainers(tmp_path, _ms(9, 29, 59) + 750)
    eng.tick()
    assert hub.get("status/sn") == "pre" and not hub.get("sessions")
    clock.ms = _ms(9, 30)
    eng.tick()
    kept = hub.get("sessions/pre")
    assert kept["day"] == "2026-12-02" and kept["at"] == _ms(9, 29, 59) + 750
    assert [(r["s"], r["k"]) for r in kept["rows"]] == [("UPPY", 1), ("MIDL", 2)]
    assert kept["rows"][0]["c"] == pytest.approx(50.0)
    assert hub.get("status/sn") == "rth"
    clock.ms += 60_000
    eng.tick()                                               # still regular hours: kept once
    assert hub.get("sessions/pre")["at"] == _ms(9, 29, 59) + 750
    # A restart brings it back.
    hub2 = Hub()
    Engine(Settings(), hub2, clock=clock, events_dir=tmp_path)
    assert hub2.get("sessions/pre/rows")[1]["s"] == "MIDL"


def test_a_close_slept_through_keeps_no_list(tmp_path):
    eng, hub, clock = _two_gainers(tmp_path, _ms(15, 58))
    eng.tick()
    clock.ms = _ms(16, 2)                                     # the PC slept through 16:00
    eng.tick()
    assert not hub.get("sessions") and hub.get("status/sn") == "ah"
    clock.ms = _ms(19, 59, 59)
    eng.tick()
    clock.ms = _ms(20, 0)
    eng.tick()
    assert set(hub.get("sessions")) == {"ah"} and hub.get("status/sn") is None


# -- the News Room feeds each stock's own news ----------------------------------------------------

def _watched_engine(tmp_path, sym="POLA"):
    clock = _Clock(_ms(13, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe([sym])
    eng.request_quote("tab", sym)
    eng.on_summary(sym, 1.0, math.nan, math.nan)
    eng.on_trade(sym, 1.5, 1_000_000, clock.ms)
    return eng, hub


def test_a_room_release_lights_the_flame_and_shows_in_the_quote(tmp_path):
    eng, hub = _watched_engine(tmp_path)
    eng.apply_news("POLA", [])                                # Finnhub: nothing
    eng.tick()
    assert "n" not in hub.get("gainers/POLA") and hub.get("quotes/POLA/h") is None
    mou = {"h": "Polar Power signs MOU with T3 Defense", "ms": _ms(12, 5), "u": "https://example.com/mou", "s": "Stock Titan"}
    eng.add_room_news("POLA", [mou])
    eng.tick()
    assert hub.get("gainers/POLA")["n"] == _ms(12, 5)
    assert [h["h"] for h in hub.get("quotes/POLA/h")] == [mou["h"]]
    eng.apply_news("POLA", [{"h": "Older story", "ms": _ms(9, 0), "u": "", "s": "Benzinga"}])   # Finnhub's refresh
    eng.tick()
    assert [h["h"] for h in hub.get("quotes/POLA/h")] == [mou["h"], "Older story"]
    assert hub.get("gainers/POLA")["n"] == _ms(12, 5)


def test_a_filing_as_the_newest_headline_flags_the_row_for_a_blue_flame(tmp_path):
    eng, hub = _watched_engine(tmp_path)
    eng.apply_news("POLA", [{"h": "Older story", "ms": _ms(9, 0), "u": "", "s": "Benzinga"}])
    eng.tick()
    assert "ns" not in hub.get("gainers/POLA")
    filing = {"h": "Form 6-K · Polar Power Inc", "ms": _ms(12, 5), "u": "", "s": "SEC EDGAR", "k": "sec"}
    eng.add_room_news("POLA", [filing])
    eng.tick()
    assert hub.get("gainers/POLA")["ns"] == 1 and hub.get("quotes/POLA/h")[0]["k"] == "sec"
    eng.add_room_news("POLA", [{"h": "Polar Power wins order", "ms": _ms(12, 30), "u": "", "s": "Stock Titan"}])
    eng.tick()
    assert "ns" not in hub.get("gainers/POLA")                 # a release is newer: the red flame again


def test_one_story_from_finnhub_and_the_room_shows_once_at_the_wire_time(tmp_path):
    eng, hub = _watched_engine(tmp_path)
    eng.apply_news("POLA", [{"h": "Polar Power Signs MOU with T3 Defense", "ms": _ms(8, 5), "u": "", "s": "Benzinga"}])
    eng.add_room_news("POLA", [{"h": "Polar Power signs MOU with T3 Defense!", "ms": _ms(12, 5), "u": "", "s": "Yahoo Finance"}])
    eng.tick()
    (h,) = hub.get("quotes/POLA/h")
    assert h["ms"] == _ms(12, 5) and h["s"] == "Yahoo Finance"


def test_a_stock_joining_later_gets_the_room_news_it_missed(tmp_path):
    from types import SimpleNamespace
    hub = Hub()
    eng = Engine(Settings(), hub, clock=_Clock(_ms(13, 0)), events_dir=tmp_path)
    story = {"h": "Late Co wins contract", "ms": _ms(12, 30), "u": "", "s": "PR Newswire"}
    eng.room = SimpleNamespace(headlines_for=lambda sym: [story] if sym == "LATE" else [])
    eng.add_room_news("LATE", [story])                        # not watched yet: nothing
    eng.set_universe(["LATE"])
    eng.on_summary("LATE", 1.0, math.nan, math.nan)
    eng.on_trade("LATE", 1.5, 1_000_000, _ms(13, 0))
    eng.tick()
    assert hub.get("gainers/LATE")["n"] == _ms(12, 30)


def test_the_engine_takes_a_wires_title_over_globenewswires(tmp_path):
    eng, hub = _watched_engine(tmp_path)
    eng.apply_news("POLA", [{"h": "Polar Power Announces New Order", "ms": _ms(8, 0), "u": "", "s": "Benzinga"}])
    eng.add_room_news("POLA", [{"h": "Polar power announces new order", "ms": _ms(12, 1), "u": "", "s": "GlobeNewswire"}])
    eng.tick()
    (h,) = hub.get("quotes/POLA/h")
    assert h["h"] == "Polar Power Announces New Order" and h["ms"] == _ms(12, 1)   # Finnhub's title, the sitemap's time
    eng.add_room_news("POLA", [{"h": "Polar Power Announces New Order", "ms": _ms(12, 0), "u": "", "s": "Stock Titan"}])
    eng.tick()
    (h,) = hub.get("quotes/POLA/h")
    assert h["s"] == "Stock Titan" and h["ms"] == _ms(12, 0)


# -- floats from the shared file -------------------------------------------------------------

def _write_floats(path, entries: dict) -> None:
    import os
    from market_data import firecrawl_float
    firecrawl_float.write_cache(str(path), entries)
    st = os.stat(path)                                    # a new time even inside one clock tick
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))


def _float_facts(shares: float, avg: float = 40_000.0) -> dict:
    return {"day": "2026-12-07", "float": shares, "sharesOut": shares, "averageVolume": avg,
            "fetchedMs": 1}


def test_floats_reads_the_file_again_when_it_changes(tmp_path):
    from webscan.floats import Floats
    path = tmp_path / "float-cache.json"
    _write_floats(path, {"POWW": _float_facts(93_273_668)})
    floats = Floats(str(path))
    assert math.isnan(floats("PPBT"))
    assert floats.changed()                               # the first read
    assert not floats.changed()
    _write_floats(path, {"PPBT": _float_facts(1_211_202)})
    assert floats.changed()
    assert floats("PPBT") == 1_211_202 and floats("POWW") == 93_273_668
    assert not floats.changed()


def test_floats_leaves_out_doubtful_ones_and_keeps_the_last_good_read(tmp_path):
    from webscan.floats import Floats
    path = tmp_path / "float-cache.json"
    _write_floats(path, {"ABCD": _float_facts(100_000, avg=6_000_000)})   # 60x its float a day
    floats = Floats(str(path))
    assert math.isnan(floats("ABCD"))
    _write_floats(path, {"PPBT": _float_facts(1_211_202)})
    floats.changed()
    path.write_text("{ half writ", encoding="utf-8")      # unreadable: what was read stays
    assert floats("PPBT") == 1_211_202


def test_a_float_fetched_after_the_stock_joined_reaches_its_row(tmp_path):
    # PPBT 2026-12-07: on the list at 04:41 PT, ScalpFeed's fetch at 04:42:04
    from webscan.floats import Floats
    path = tmp_path / "float-cache.json"
    _write_floats(path, {"POWW": _float_facts(93_273_668)})
    floats = Floats(str(path))
    clock = _Clock(_ms(7, 41))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, float_lookup=floats, events_dir=tmp_path)
    eng.set_universe(["PPBT"])
    eng.on_summary("PPBT", 1.0, math.nan, math.nan)
    eng.on_trade("PPBT", 1.44, 26_000_000, clock.ms)
    eng.tick()
    assert "f" not in hub.get("gainers/PPBT")
    floats.changed()
    assert eng.refresh_floats() == []                     # nothing new yet
    _write_floats(path, {"PPBT": _float_facts(1_211_202)})
    assert floats.changed()
    assert eng.refresh_floats() == [("PPBT", 1_211_202)]
    eng.tick()
    assert hub.get("gainers/PPBT")["f"] == 1_211_202
    assert eng.refresh_floats() == []                     # already has it


def test_a_stock_keeps_its_float_when_the_file_stops_giving_one(tmp_path):
    floats = {"ABCD": 5_000_000.0}
    eng = Engine(Settings(), Hub(), clock=_Clock(_ms(8, 0)),
                 float_lookup=lambda sym: floats.get(sym, math.nan), events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    floats.clear()
    assert eng.refresh_floats() == []
    floats["ABCD"] = 4_000_000.0                          # fetched again after an offering
    assert eng.refresh_floats() == [("ABCD", 4_000_000.0)]


def test_the_new_day_takes_the_files_float_over_a_blank(tmp_path):
    floats: dict[str, float] = {}
    clock = _Clock(_ms(19, 59))
    eng = Engine(Settings(), Hub(), clock=clock,
                 float_lookup=lambda sym: floats.get(sym, math.nan), events_dir=tmp_path)
    eng.set_universe(["PPBT"])
    floats["PPBT"] = 1_211_202.0
    clock.ms += 9 * 3_600_000                             # past 04:00 ET: the next trading day
    eng.tick()
    assert eng.refresh_floats() == []                     # the roll-over asked already
    assert eng._states["PPBT"].float_shares == 1_211_202.0


def test_the_lower_of_float_and_shares_out_is_the_float_as_in_scalpfeed(tmp_path):
    # GDHG 2026-12-01: the site's float 29.5M, left from before a reverse split, against 589,088 shares
    from webscan.floats import Floats, ordered, read
    path = tmp_path / "float-cache.json"
    _write_floats(path, {
        "GDHG": {"day": "2026-12-01", "float": 29_519_326, "sharesOut": 589_088, "averageVolume": 120_000, "fetchedMs": 1},
        "POWW": {"day": "2026-12-01", "float": 93_273_668, "sharesOut": 112_562_213, "averageVolume": 887_035, "fetchedMs": 1},
        "ABCD": {"day": "2026-12-01", "float": 2_000_000, "sharesOut": 40_000, "averageVolume": 2_500_000, "fetchedMs": 1},
    })
    floats = Floats(str(path))
    assert floats("GDHG") == 589_088
    assert floats("POWW") == 93_273_668                  # already in order: as it was
    assert math.isnan(floats("ABCD"))                     # 62x its lower float a day: doubtful, as ScalpFeed says
    assert read(str(path))["GDHG"]["sharesOut"] == 29_519_326    # the higher is the share count
    assert ordered({"float": math.nan, "sharesOut": 5.0}) == {"float": math.nan, "sharesOut": 5.0}


# -- Running Up in 3% steps ------------------------------------------------------------------

def _climb(st: SymbolState, s: Settings, prices: list[float], t: int, step_ms: int = 2_000) -> list[float]:
    """Each price as a print *step_ms* apart; the ones Running Up fires on."""
    fired = []
    for p in prices:
        t += step_ms
        st.record_print(p, t)
        if rules.running_up(st, p, t, s):
            fired.append(p)
    return fired


def test_running_up_fires_in_3_percent_steps_from_its_last_row():
    # EVRL 12-04 had a row every few cents: 1.30, 1.301, 1.3099, 1.349, 1.36 ...
    s = Settings()
    st = _state(hod=14.0)                                # 15% under is 11.90
    t = _ms(7, 45)
    st.record_print(9.0, t)
    fired = _climb(st, s, [9.5, 9.6, 9.7, 9.78, 9.79, 10.1, 10.2, 10.5], t)
    assert fired == [9.5, 9.79, 10.1, 10.5]               # 9.79 >= 9.785, 10.1 >= 10.084, 10.5 >= 10.403
    assert st.runup_last == 10.5


def test_running_up_starts_over_after_a_5_percent_dip():
    s = Settings()
    st = _state(hod=14.0)
    t = _ms(8, 0)
    st.record_print(9.0, t)
    assert _climb(st, s, [9.5, 10.0], t) == [9.5, 10.0]
    t += 120_000
    # back to 9.55 (4.5% under the last row): the next run up isn't a new step yet
    assert _climb(st, s, [9.6, 9.55, 9.9, 10.05], t, step_ms=20_000) == []
    t += 300_000
    # down to 9.45, 5.5% under 10.00: the next 5%-in-5-min run shows, and steps start from it
    assert _climb(st, s, [9.45, 9.7, 9.95, 10.0, 10.25], t, step_ms=20_000) == [9.95, 10.25]


def test_a_restart_keeps_each_stocks_running_up_step(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["ABCD"])
    st = eng._states["ABCD"]
    eng._emit("ru", "ru", st, 2.0, clock.ms)
    eng._emit("ru", "ru", st, 2.1, clock.ms + 1_000)
    again = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    again.set_universe(["ABCD"])
    fresh = again._states["ABCD"]
    assert fresh.runup_last == 2.1 and fresh.runup_last_ms == clock.ms + 1_000
    assert not rules.runup_step_due(fresh, 2.15, Settings())
    assert rules.runup_step_due(fresh, 2.17, Settings())


# -- a 50%+ mover or a $10M+ stock stays on Top Gainers for the day ---------------------------

def _listed(eng: Engine, sym: str, prev_close: float, price: float, ms: int, **kw) -> None:
    eng.on_summary(sym, prev_close, kw.pop("day_close", math.nan), math.nan)
    eng.on_trade(sym, price, 500_000, ms, **kw)


def test_a_kept_stock_stays_listed_off_the_scan_down_to_2_trades_a_minute(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    removed: list[str] = []
    eng.feed = SimpleNamespace(add=lambda sym: None, remove=removed.append)
    eng.set_feed_live(True)
    eng.set_universe(["RUN", "MEH"])
    _listed(eng, "RUN", 10.0, 15.5, clock.ms)                 # up 55%
    _listed(eng, "MEH", 10.0, 14.9, clock.ms)                 # up 49%
    eng.tick()
    assert eng._held == {"RUN"}
    clock.ms += 2_000
    eng.set_universe(["MEH"])                                 # RUN leaves IBKR's scan
    eng.tick()
    assert set(hub.get("gainers")) == {"RUN", "MEH"} and hub.get("gainers/RUN")["k"] == 1
    clock.ms += 60_000                                        # the tape on a minute: quiet ones hidden
    for sym, price in (("RUN", 15.5), ("MEH", 14.9)):
        for _ in range(2):
            eng.on_print(sym, price, clock.ms, lambda last: True)
    eng.tick()
    assert set(hub.get("gainers")) == {"RUN"} and hub.get("gainers/RUN")["tm"] == 2   # MEH needs 21
    clock.ms += 61_000                                        # no trades in the last minute
    eng.tick()
    assert not hub.get("gainers") and eng._held == {"RUN"}    # hidden, still kept and tracked
    clock.ms += 31 * 60_000                                   # past keep_tracking_secs
    eng.set_universe([])
    for _ in range(3):
        eng.on_print("RUN", 15.5, clock.ms, lambda last: True)
    eng.tick()
    assert set(hub.get("gainers")) == {"RUN"}                 # back once it trades again
    assert removed == ["MEH"] and "RUN" in eng._states


def test_each_condition_keeps_a_stock_on_its_own(tmp_path):
    clock = _Clock(_ms(8, 0))
    eng = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    eng.set_universe(["FADE", "CASH", "SOME", "WIDE"])
    _listed(eng, "FADE", 10.0, 12.0, clock.ms)
    eng.on_print("FADE", 15.5, clock.ms, lambda last: True)  # its high: up 55% ...
    eng.on_print("FADE", 12.0, clock.ms, lambda last: True)  # ... faded to up 20%
    _listed(eng, "CASH", 10.0, 11.5, clock.ms, day_turnover=10_000_000.0)
    _listed(eng, "SOME", 10.0, 11.5, clock.ms, day_turnover=9_999_999.0)
    eng.on_summary("WIDE", 10.0, math.nan, math.nan)
    eng.on_quote("WIDE", 10.0, 22.0)                          # a 60% midpoint, nothing traded
    eng.tick()
    assert eng._held == {"FADE", "CASH"}


def test_the_10m_counts_only_for_a_stock_up_10_percent(tmp_path):
    # IP 2026-12-07: a $30 large cap, flat on the day, kept at 09:33 ET on $10.2M traded
    clock = _Clock(_ms(9, 33))
    eng = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    eng.set_universe(["FLAT", "RAN", "UP"])
    _listed(eng, "FLAT", 32.73, 32.68, clock.ms, day_turnover=10_200_000.0)
    _listed(eng, "RAN", 10.0, 10.2, clock.ms, day_turnover=12_000_000.0)
    eng.on_print("RAN", 11.2, clock.ms, lambda last: True)   # up 12% at its high ...
    eng.on_print("RAN", 10.2, clock.ms, lambda last: True)   # ... up 2% now
    _listed(eng, "UP", 10.0, 9.0, clock.ms, day_turnover=50_000_000.0)
    eng.tick()
    assert eng._held == {"RAN"}
    eng.on_trade("UP", 11.1, 600_000, clock.ms, day_turnover=51_000_000.0)
    eng.tick()
    assert eng._held == {"RAN", "UP"}                         # kept once it's up 10%
    anyway = Engine(replace(Settings(), gainers_keep_dollar_min_up_pct=0.0), Hub(), clock=clock,
                    events_dir=tmp_path / "off")
    anyway.set_universe(["FLAT"])
    _listed(anyway, "FLAT", 32.73, 32.68, clock.ms, day_turnover=10_200_000.0)
    anyway.tick()
    assert anyway._held == {"FLAT"}                           # 0: any change, as before


def test_after_hours_the_change_from_todays_close_counts(tmp_path):
    clock = _Clock(_ms(17, 0))
    eng = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    eng.set_universe(["LATE", "FLAT"])
    _listed(eng, "LATE", 10.0, 12.5, clock.ms, day_close=8.0)  # up 25% on the day, 56% after hours
    _listed(eng, "FLAT", 10.0, 12.5, clock.ms, day_close=10.0)
    eng.tick()
    assert eng._held == {"LATE"}


def test_a_zero_setting_turns_its_condition_off(tmp_path):
    clock = _Clock(_ms(8, 0))
    cases = ((replace(Settings(), gainers_keep_move_pct=0.0), {"CASH"}),
             (replace(Settings(), gainers_keep_dollar_volume=0.0), {"RUN"}),
             (replace(Settings(), gainers_keep_move_pct=0.0, gainers_keep_dollar_volume=0.0), set()))
    for i, (settings, held) in enumerate(cases):
        eng = Engine(settings, Hub(), clock=clock, events_dir=tmp_path / str(i))
        eng.set_universe(["RUN", "CASH"])
        _listed(eng, "RUN", 10.0, 18.0, clock.ms)
        _listed(eng, "CASH", 10.0, 11.5, clock.ms, day_turnover=50_000_000.0)
        eng.tick()
        assert eng._held == held


def test_kept_stocks_last_until_the_next_trading_day_and_a_restart(tmp_path):
    clock = _Clock(_ms(8, 0))
    hub = Hub()
    eng = Engine(Settings(), hub, clock=clock, events_dir=tmp_path)
    eng.set_universe(["RUN"])
    _listed(eng, "RUN", 10.0, 16.0, clock.ms)
    eng.tick()
    again = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    assert again._held == {"RUN"}
    again.set_universe([])                                    # off the scan after the restart: still listed
    assert again._ranked == {"RUN"}
    etfs = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path, excluded=lambda sym: "ETF")
    assert etfs._held == set()
    clock.ms += 20 * 3_600_000                                # 04:00 ET: the next trading day
    eng.tick()
    assert eng._held == set() and not hub.get("gainers")
    eng.set_universe([])
    assert "RUN" not in eng._ranked
    assert Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)._held == set()


def test_a_kept_stock_found_to_be_an_etf_is_let_go(tmp_path):
    clock = _Clock(_ms(8, 0))
    eng = Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)
    eng.set_universe(["SBIT"])
    _listed(eng, "SBIT", 10.0, 16.0, clock.ms)
    eng.tick()
    assert eng._held == {"SBIT"}
    eng.drop_symbols({"SBIT"})
    clock.ms += 2_000
    eng.set_universe([])
    assert eng._held == set() and "SBIT" not in eng._ranked
    assert Engine(Settings(), Hub(), clock=clock, events_dir=tmp_path)._held == set()

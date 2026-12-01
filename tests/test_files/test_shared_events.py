"""market_data/shared_events.py: the reverse split, offering and float-watch
files shared with ScalpFeed. Nothing is sent anywhere; Massive's answers are
made up here, as ScalpFeed's harness makes up its own (its terms keep its data
out of a repo)."""

import json
import os
from datetime import date, datetime, timezone

import pytest

from market_data import shared_events as se

DAY_MS = 86_400_000


def _row(ticker, day, frm, to, kind="reverse_split"):
    return {"ticker": ticker, "execution_date": day, "split_from": frm, "split_to": to,
            "adjustment_type": kind, "id": "x"}


def _market(n, day="2026-06-01"):
    return json.dumps({"status": "OK", "results": [_row(f"T{i}", day, 10, 1) for i in range(n)]})


# ---------------------------------------------------------------------------
# split-cache.json, as ScalpFeed's ReverseSplits reads and writes it
# ---------------------------------------------------------------------------

def test_massive_answer_parses_as_scalpfeed_parses_it():
    """ScalpFeedHarness "splits": the same rows, the same results."""
    answer = {"results": [
        _row("AAA", "2025-03-04", 20, 1), _row("AAA", "2026-06-01", 100.0, 1.0), _row("AAA", "2025-03-04", 20, 1),
        _row("BBB", "2026-05-05", 4.5, 1), _row("CCC", "2026-05-05", 3, 2), _row("DDD", "2026-05-05", 1, 10, "forward_split"),
        _row("EEE", "2026-05-05", 1, 10), _row("FFF", "soon", 10, 1), _row("GG.A", "2026-02-02", 8, 1),
        _row("HHH", "2026-05-05", "ten", 1), None, {},
    ]}
    parsed = se.splits_from_answer(answer)
    assert parsed["AAA"] == [(date(2026, 6, 1), "1:100"), (date(2025, 3, 4), "1:20")]
    assert parsed["BBB"] == [(date(2026, 5, 5), "1:4.5")] and parsed["CCC"] == [(date(2026, 5, 5), "2:3")]
    assert sorted(parsed) == ["AAA", "BBB", "CCC", "GG.A"]
    assert se.splits_from_answer({"results": {}}) == {} and se.splits_from_answer(None) == {}


def test_written_in_scalpfeeds_shape_and_read_back(tmp_path):
    path = str(tmp_path / "split-cache.json")
    stocks = {"AAA": [(date(2026, 6, 1), "1:100")], "GG.A": [(date(2026, 2, 2), "1:8")]}
    se.write_splits(path, 1_794_860_000_000, stocks)
    raw = json.loads(open(path, encoding="utf-8").read())
    assert raw == {"fetchedMs": 1_794_860_000_000,
                   "splits": {"AAA": [["2026-06-01", "1:100"]], "GG.A": [["2026-02-02", "1:8"]]}}
    assert se.read_splits(path) == (1_794_860_000_000, stocks)


def test_a_damaged_file_or_none_reads_as_nothing(tmp_path):
    path = tmp_path / "split-cache.json"
    assert se.read_splits(str(path)) == (0, {})
    path.write_text('{"splits": {')
    assert se.read_splits(str(path)) == (0, {})


def test_scalpfeeds_own_file_reads(tmp_path):
    """The form ReverseSplits.Write uses: compact, as JsonObject.ToJsonString writes it."""
    path = tmp_path / "split-cache.json"
    path.write_text('{"fetchedMs":1796000000000,"splits":{"AAAIF":[["2022-08-02","1:10"]],"WETO":[["2026-11-20","1:25"],["2025-01-02","1:4"]]}}')
    fetched, stocks = se.read_splits(str(path))
    assert fetched == 1_796_000_000_000 and stocks["WETO"][0] == (date(2026, 11, 20), "1:25")


# ---------------------------------------------------------------------------
# SharedSplits: Stage 2's reverse split, and the refresh
# ---------------------------------------------------------------------------

class _Massive:
    def __init__(self, answer=(200, _market(300))):
        self.answer = answer
        self.asked: list[tuple[str, str]] = []

    def get(self, url, key):
        self.asked.append((url, key))
        return self.answer


@pytest.fixture
def world(tmp_path):
    key = tmp_path / "massive.json"
    key.write_text(json.dumps({"apiKey": "mv-test-key"}))
    clock = {"now": 1_796_000_000.0}
    massive = _Massive()
    path = str(tmp_path / "split-cache.json")

    def make(today=date(2026, 12, 1)):
        return se.SharedSplits(path, str(key), get=massive.get, clock=lambda: clock["now"],
                               today=lambda: today, background=False)
    return make, massive, clock, path, key


def test_the_most_recent_split_in_the_window_and_none_still_to_come(world):
    make, massive, clock, path, _ = world
    se.write_splits(path, int(clock["now"] * 1000), {
        "WETO": [(date(2026, 12, 15), "1:50"), (date(2026, 11, 20), "1:25"), (date(2025, 1, 2), "1:4")],
        "OLD": [(date(2026, 10, 1), "1:10")], "GG.A": [(date(2026, 11, 30), "2:3")]})
    splits = make()
    s = splits.most_recent_reverse_split("weto", days_back=30)
    assert (s.date, s.numerator, s.denominator, s.ratio, s.reverse) == ("2026-11-20", 1.0, 25.0, 25.0, True)
    assert splits.most_recent_reverse_split("OLD", days_back=30) is None
    assert splits.most_recent_reverse_split("GG/A", days_back=30).ratio == pytest.approx(1.5)
    assert splits.most_recent_reverse_split("NONE", days_back=30) is None
    assert massive.asked == [], "a list under 6 hours old is used as it is"


def test_a_list_over_6_hours_old_is_fetched_once_and_written_for_scalpfeed(world):
    make, massive, clock, path, _ = world
    se.write_splits(path, int((clock["now"] - 7 * 3600) * 1000), {"AAA": [(date(2026, 6, 1), "1:10")]})
    splits = make()
    splits.of("AAA")
    splits.of("AAA")
    assert len(massive.asked) == 1
    url, key = massive.asked[0]
    assert key == "mv-test-key" and "mv-test-key" not in url and url.startswith("https://api.massive.com/")
    fetched, stocks = se.read_splits(path)
    assert fetched == int(clock["now"] * 1000) and len(stocks) == 300


def test_a_list_scalpfeed_wrote_meanwhile_stands(world):
    make, massive, clock, path, _ = world
    se.write_splits(path, int((clock["now"] - 7 * 3600) * 1000), {"AAA": [(date(2026, 6, 1), "1:10")]})
    splits = make()
    splits.available  # read the old one
    se.write_splits(path, int((clock["now"] - 60) * 1000), {"BBB": [(date(2026, 6, 1), "1:10")]})
    os.utime(path, (clock["now"], clock["now"] + 1))  # a new file time, however fast the write
    splits.of("BBB")
    assert massive.asked == [] and "BBB" in se.read_splits(path)[1]


def test_bad_answers_leave_the_file_and_wait_10_minutes(world):
    make, massive, clock, path, _ = world
    old = int((clock["now"] - 7 * 3600) * 1000)
    se.write_splits(path, old, {"AAA": [(date(2026, 6, 1), "1:10")]})
    splits = make()
    for answer in [(401, ""), (429, ""), (500, "oops"), (200, "<html>"), (302, ""), (200, _market(199))]:
        massive.answer = answer
        clock["now"] += 601
        splits.of("AAA")
    assert len(massive.asked) == 6 and se.read_splits(path)[0] == old
    clock["now"] += 60
    splits.of("AAA")
    assert len(massive.asked) == 6, "not again within 10 minutes of a failure"


def test_no_key_sends_nothing(world):
    make, massive, clock, path, key = world
    key.write_text(json.dumps({"apiKey": ""}))
    make().of("AAA")
    assert massive.asked == []


def test_with_no_list_at_all_it_isnt_available(world):
    make, massive, clock, path, key = world
    key.write_text("{}")
    assert not make().available


# ---------------------------------------------------------------------------
# FloatEvents: what the float refresh rule reads
# ---------------------------------------------------------------------------

def test_float_events_from_the_shared_files(world, tmp_path):
    make, massive, clock, path, _ = world
    now_ms = int(clock["now"] * 1000)
    se.write_splits(path, now_ms, {"AAA": [(date(2026, 12, 20), "1:10"), (date(2026, 11, 2), "1:5")]})
    offerings = tmp_path / "offerings-cache.json"
    offerings.write_text(json.dumps({"fetchedMs": now_ms, "complete": True,
                                     "stocks": {"AAA": ["2026-11-20", "2026-12-10"], "GG.A": ["2026-11-30"]}}))
    float_list = tmp_path / "float-list.json"
    float_list.write_text(json.dumps({"listFetchedMs": now_ms, "listStartedMs": 0, "listOffset": 0,
                                      "watch": {"AAA": {"event": "2026-11-20", "float": 1, "sharesOut": 2, "done": True}}}))
    events = se.FloatEvents(make(), str(offerings), str(float_list), clock=lambda: clock["now"])
    today = date(2026, 12, 1)
    assert events.last_event("AAA", today) == date(2026, 11, 20), "the latest by today, not one still to come"
    assert events.last_event("GG/A", today) == date(2026, 11, 30)
    assert events.last_event("ZZZ", today) is None
    assert events.seen("AAA", date(2026, 11, 20)) and not events.seen("AAA", date(2026, 11, 2))
    assert events.current()
    clock["now"] += 25 * 3600
    assert not events.current(), "a day old and an event since a fetch could be missing"


def test_float_events_without_the_files_are_not_current(world, tmp_path):
    make, *_ = world
    events = se.FloatEvents(make(), str(tmp_path / "none.json"), str(tmp_path / "none2.json"))
    assert not events.current() and events.last_event("AAA", date(2026, 12, 1)) is None

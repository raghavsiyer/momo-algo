"""Float through Firecrawl (market_data/firecrawl_float.py), against canned answers.

Nothing is sent anywhere: the client gets a fake sender and a temporary cache.
The answers are trimmed from Firecrawl's on 2026-11-16, the same ones
ScalpFeed's harness uses, so both read the cache the same way.
"""

import json
import math
from datetime import date, datetime, timedelta, timezone

import pytest

from market_data import firecrawl_float as ff


def _stats(symbol, flt, shares, volume):
    return json.dumps({"success": True, "data": {"alexandria": [{
        "provider": "stockanalysis-com", "capability": "securities/stock_statistics", "creditsCost": 5,
        "data": {"name": symbol, "symbol": symbol, "sections": [
            {"id": "shares", "items": [
                {"hover": shares, "id": "sharesout", "title": "Shares Outstanding", "value": "x"},
                {"hover": flt, "id": "float", "title": "Float", "value": "x"}]},
            {"id": "stockPrice", "items": [
                {"hover": volume, "id": "averageVolume", "title": "Average Volume (20 Days)", "value": "x"}]},
        ]}}]}})


NOT_FOUND = json.dumps({"success": True, "data": {"alexandria": [{
    "provider": "stockanalysis-com", "capability": "securities/stock_statistics",
    "error": {"code": "not_found", "message": "The workflow could not find that resource.", "status": 404}}]}})


class _Fake:
    def __init__(self):
        self.now = datetime(2026, 11, 16, 15, 0, tzinfo=timezone.utc)
        self.sent: list[str] = []
        self.answers: dict[str, tuple[int, str]] = {}

    def send(self, key, body):
        symbol = body["alexandria"]["options"]["symbol"]
        self.sent.append(symbol)
        return self.answers.get(symbol, (200, _stats(symbol, "1,000,000", "2,000,000", "500,000")))


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    key_path = tmp_path / "firecrawl.json"
    key_path.write_text(json.dumps({"apiKey": "fc-test"}))
    fake = _Fake()
    client = ff.FirecrawlFloatClient(
        cache_path=str(tmp_path / "float-cache.json"), key_path=str(key_path),
        send=fake.send, utc_now=lambda: fake.now,
    )
    return client, fake, tmp_path


def test_reads_float_shares_and_volume_from_the_exact_values(setup):
    client, fake, _ = setup
    fake.answers["GDHG"] = (200, _stats("GDHG", "29,519,326", "47,127,140", "5,256,126"))
    fd = client.get_float("GDHG")
    assert fd.float_shares == 29_519_326 and fd.outstanding_shares == 47_127_140
    assert fd.float_shares_m == pytest.approx(29.519326) and fd.source == "firecrawl"
    assert client.facts("GDHG")["averageVolume"] == 5_256_126


def test_no_key_sends_nothing(setup):
    client, fake, tmp_path = setup
    (tmp_path / "firecrawl.json").write_text(json.dumps({"apiKey": ""}))
    assert client.get_float("GDHG") is None and fake.sent == []


def test_cache_shared_and_kept_a_week(setup):
    client, fake, tmp_path = setup
    client.get_float("GDHG")
    client.get_float("GDHG")
    assert fake.sent == ["GDHG"]
    # A second client (another process) reads the same file instead of paying again.
    other = ff.FirecrawlFloatClient(cache_path=str(tmp_path / "float-cache.json"),
                                    key_path=str(tmp_path / "firecrawl.json"),
                                    send=fake.send, utc_now=lambda: fake.now)
    assert other.get_float("gdhg").float_shares == 1_000_000 and fake.sent == ["GDHG"]
    fake.now += timedelta(days=6.9)
    client.get_float("GDHG")
    assert fake.sent == ["GDHG"]
    fake.now += timedelta(days=0.2)
    client.get_float("GDHG")
    assert fake.sent == ["GDHG", "GDHG"]


def test_a_symbol_the_site_doesnt_list_is_asked_about_again_after_a_week(setup):
    """ScalpFeed's rule since 2026-12-01 (AskUnlistedAgainAfter), so neither
    program asks the next day about one the other just asked about."""
    client, fake, _ = setup
    fake.answers["ZQZQX"] = (200, NOT_FOUND)
    assert client.get_float("ZQZQX") is None
    fake.now += timedelta(days=6.9)
    assert client.get_float("ZQZQX") is None and fake.sent == ["ZQZQX"]
    fake.now += timedelta(days=0.2)
    client.get_float("ZQZQX")
    assert fake.sent == ["ZQZQX", "ZQZQX"]


def test_doubtful_float_not_used(setup):
    client, fake, _ = setup
    fake.answers["FGL"] = (200, _stats("FGL", "8,557", "11,456", "1,565,709"))
    assert client.get_float("FGL") is None
    assert client.facts("FGL")["float"] == 8_557  # still cached, as ScalpFeed shows it with a ?


def test_share_classes_asked_with_a_dot(setup):
    client, fake, _ = setup
    client.get_float("BRK/B")
    assert fake.sent == ["BRK.B"]


def test_failures_wait_and_out_of_credits_pauses_everything(setup):
    client, fake, _ = setup
    fake.answers["AAA"] = (500, "")
    assert client.get_float("AAA") is None
    assert client.get_float("AAA") is None and fake.sent == ["AAA"]  # retried after 10 minutes, not now
    fake.answers["BBB"] = (402, "")
    assert client.get_float("BBB") is None
    assert client.get_float("CCC") is None and fake.sent == ["AAA", "BBB"]


def test_writes_merge_with_scalpfeeds_entries(setup):
    client, fake, tmp_path = setup
    path = str(tmp_path / "float-cache.json")
    # Written by ScalpFeed (FloatFacts.WriteCache): nulls for unknowns, mixed-case keys read as one.
    with open(path, "w", encoding="utf-8") as handle:
        json.dump({"GMM": {"day": "2026-11-16", "float": 2_500_000, "sharesOut": None, "averageVolume": None,
                           "fetchedMs": int(fake.now.timestamp() * 1000)}}, handle)
    client.get_float("GDHG")
    cache = ff.read_cache(path)
    assert set(cache) == {"GMM", "GDHG"}
    assert cache["GMM"]["float"] == 2_500_000 and math.isnan(cache["GMM"]["sharesOut"])
    with open(path, encoding="utf-8") as handle:
        raw = json.load(handle)
    assert raw["GMM"]["sharesOut"] is None  # NaN goes back out as null, which ScalpFeed reads


def _short(flt, outstanding, shorted, percent):
    """Statistics with a short interest, which counts the shares that trade."""
    return {"sections": [
        {"id": "shares", "items": [{"hover": outstanding, "id": "sharesout"}, {"hover": flt, "id": "float"}]},
        {"id": "stockPrice", "items": [{"hover": "9,000,000", "id": "averageVolume"}]},
        {"id": "shortSelling", "items": [{"hover": shorted, "id": "shortInterest"}, {"hover": percent, "id": "shortShares"}]},
    ]}


def test_an_ads_counted_in_ordinary_shares_is_counted_in_adss():
    facts = ff.facts_from_statistics(_short("80,000,000,000", "100,000,000,000", "40,000", "1.600%"), "2026-11-24", 1)
    assert (facts["float"], facts["sharesOut"], facts["averageVolume"]) == (2_000_000, 2_500_000, 9_000_000)
    # SVRE: the same numbers ScalpFeed's harness checks.
    svre = ff.facts_from_statistics(_short("83,560,053,168", "101,814,335,346", "37,917", "1.520%"), "2026-11-24", 1)
    assert (svre["float"], svre["sharesOut"]) == (2_047_294, 2_494_539)


@pytest.mark.parametrize("statistics", [
    _short("1,728,837", "1,731,736", "28,526", "1.647%"),              # the short interest agrees
    _short("20,000,000", "200,000,000", "1,000,000", "4.000%"),        # another class that doesn't trade
    _short("8,557", "11,456", "28,526", "1.647%"),                     # too small: out of date after a reverse split
    _short("80,000,000,000", "100,000,000,000", "n/a", "n/a"),         # no short interest
    _short("80,000,000,000", "100,000,000,000", "0", "0.000%"),
    _short("80,000,000,000", "100,000,000,000", "40", "1.600%"),       # too little to go by
    _short("n/a", "100,000,000,000", "40,000", "1.600%"),              # no float
    {}, None,
])
def test_other_floats_are_left_alone(statistics):
    assert ff.ads_scale(statistics) == 1.0


def test_an_adss_float_from_a_lookup_is_the_adss(setup):
    client, fake, _ = setup
    answer = {"success": True, "data": {"alexandria": [{"provider": "stockanalysis-com", "capability": "securities/stock_statistics",
                                                        "creditsCost": 5, "data": _short("80,000,000,000", "100,000,000,000", "40,000", "1.600%")}]}}
    fake.answers["ADST"] = (200, json.dumps(answer))
    found = client.get_float("ADST")
    assert found is not None and found.float_shares == 2_000_000 and found.outstanding_shares == 2_500_000


def test_eastern_day_boundary():
    assert ff.eastern_day(datetime(2026, 11, 16, 3, 0, tzinfo=timezone.utc)) == "2026-11-15"
    assert ff.eastern_day(datetime(2026, 11, 16, 9, 0, tzinfo=timezone.utc)) == "2026-11-16"


# ---------------------------------------------------------------------------
# When a kept float is fetched again: ScalpFeed's FloatSource.Due, its own
# harness cases (ScalpFeedHarness "float"), so both programs agree on it.
# ---------------------------------------------------------------------------

_T = datetime(2026, 12, 3, 15, 0, tzinfo=timezone.utc)   # Thursday
_KEPT = {"day": "2026-12-03", "float": 1_000_000, "sharesOut": 2_000_000,
         "averageVolume": 500_000, "fetchedMs": int(_T.timestamp() * 1000)}
_FRIDAY = date(2026, 12, 4)


def test_due_after_45_days_with_no_split_or_offering():
    assert not ff.due(_KEPT, None, False, _T + timedelta(days=44.9))
    assert ff.due(_KEPT, None, False, _T + timedelta(days=45))


def test_due_with_none_kept_and_the_next_day_for_one_listed_without_a_float():
    assert ff.due(None, None, False, _T)
    assert ff.due({**_KEPT, "float": math.nan, "day": "2026-12-02"}, None, False, _T)
    assert not ff.due({**_KEPT, "float": math.nan}, None, False, _T)


def test_due_a_week_after_asking_about_one_the_site_doesnt_list():
    unlisted = {**_KEPT, "float": math.nan, "sharesOut": math.nan, "averageVolume": math.nan}
    assert not ff.due(unlisted, None, False, _T + timedelta(days=6.9))
    assert ff.due(unlisted, None, False, _T + timedelta(days=7))


def test_due_after_a_split_or_offering_dated_after_the_fetch_day():
    assert ff.due(_KEPT, _FRIDAY, False, _T + timedelta(days=4))
    assert ff.due(_KEPT, _FRIDAY, True, _T + timedelta(days=4))


def test_an_event_the_same_day_is_rechecked_the_next_day_until_seen():
    today = _T.date()
    assert not ff.due(_KEPT, today, False, _T + timedelta(hours=2))
    assert ff.due(_KEPT, today, False, _T + timedelta(days=1))
    assert not ff.due(_KEPT, today, True, _T + timedelta(days=1))


def test_rechecks_run_to_the_5th_trading_day_and_stop_on_the_6th():
    monday_fetch = {**_KEPT, "day": "2026-12-07",
                    "fetchedMs": int((_T + timedelta(days=4)).timestamp() * 1000)}
    assert ff.trading_days_after(_FRIDAY, date(2026, 12, 7)) == 1
    assert ff.trading_days_after(_FRIDAY, date(2026, 12, 11)) == 5
    assert ff.due(monday_fetch, _FRIDAY, False, _T + timedelta(days=8))
    assert not ff.due(monday_fetch, _FRIDAY, False, _T + timedelta(days=11))


def test_without_current_lists_a_found_float_is_kept_a_week():
    assert not ff.due(_KEPT, None, False, _T + timedelta(days=6.9), events_current=False)
    assert ff.due(_KEPT, None, False, _T + timedelta(days=7), events_current=False)


class _Events:
    def __init__(self, *, current=True, last=None, seen=False):
        self._current, self._last, self._seen = current, last, seen

    def current(self):
        return self._current

    def last_event(self, symbol, today):
        return self._last

    def seen(self, symbol, event):
        return self._seen


def _client_with(tmp_path, fake, events):
    key_path = tmp_path / "firecrawl.json"
    key_path.write_text(json.dumps({"apiKey": "fc-test"}))
    return ff.FirecrawlFloatClient(cache_path=str(tmp_path / "float-cache.json"), key_path=str(key_path),
                                   send=fake.send, utc_now=lambda: fake.now, events=events)


def test_a_float_from_scalpfeeds_monthly_list_isnt_bought_again_at_a_week(tmp_path, monkeypatch):
    """The double query this rule closes: the list's floats are weeks old by design."""
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    fake = _Fake()
    listed = int((fake.now - timedelta(days=20)).timestamp() * 1000)
    ff.write_cache(str(tmp_path / "float-cache.json"), {"GDHG": {
        "day": "2026-10-27", "float": 29_519_326, "sharesOut": 47_127_140,
        "averageVolume": 5_256_126, "fetchedMs": listed}})
    client = _client_with(tmp_path, fake, _Events())
    assert client.get_float("GDHG").float_shares == 29_519_326 and fake.sent == []
    stale = _client_with(tmp_path, fake, _Events(current=False))
    stale.get_float("GDHG")
    assert fake.sent == ["GDHG"], "with no current split/offering lists, a week is the limit"


def test_a_reverse_split_since_the_fetch_buys_it_again(tmp_path, monkeypatch):
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    fake = _Fake()
    fetched = fake.now - timedelta(days=3)
    ff.write_cache(str(tmp_path / "float-cache.json"), {"GDHG": {
        "day": ff.eastern_day(fetched), "float": 29_519_326, "sharesOut": 47_127_140,
        "averageVolume": 5_256_126, "fetchedMs": int(fetched.timestamp() * 1000)}})
    client = _client_with(tmp_path, fake, _Events(last=fake.now.date()))
    assert client.get_float("GDHG").float_shares == 1_000_000 and fake.sent == ["GDHG"]


def test_a_share_class_reads_the_lists_dot_spelling(tmp_path, monkeypatch):
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    fake = _Fake()
    ff.write_cache(str(tmp_path / "float-cache.json"), {"BRK.B": {
        "day": "2026-11-16", "float": 2e9, "sharesOut": 2.1e9, "averageVolume": 4e6,
        "fetchedMs": int(fake.now.timestamp() * 1000)}})
    client = _client_with(tmp_path, fake, _Events())
    assert client.get_float("BRK/B").float_shares == 2e9 and fake.sent == []

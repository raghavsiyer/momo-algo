"""The Chart panel's bars from tastytrade's candles (webscan/charts.py)."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from webscan.charts import (
    FOLD_EVERY, NO_ROWS_SECS, QUIET_SECS, Charts, candle_key, chart_id, in_extended_hours, parse_request,
)
from webscan.history import CANDLE_FIELDS
from webscan.hub import Hub
from webscan.state import ET

NOW = datetime(2026, 12, 9, 10, 0, tzinfo=ET).timestamp()      # Wed 10:00 ET
NAN = "NaN"


def ms(hour: int, minute: int, day: int = 9) -> int:
    return int(datetime(2026, 12, day, hour, minute, tzinfo=ET).timestamp() * 1000)


class FakeClient:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.inbox: list[dict] = []
        self.is_open = False
        self.layout = list(CANDLE_FIELDS["Candle"])

    def connect(self) -> None:
        self.is_open = True

    def send(self, message: dict) -> None:
        self.sent.append(message)

    def recv(self, timeout: float):
        return self.inbox.pop(0) if self.inbox else None

    def keepalive(self) -> None:
        pass

    def close(self) -> None:
        self.is_open = False


def rows(*events) -> dict:
    """FEED_DATA with Candle rows: (symbol, flags, time ms, o, h, l, c, v)."""
    flat = []
    for sym, flags, t, o, h, lo, c, v in events:
        flat += ["Candle", sym, flags, t, o, h, lo, c, v, 1]
    return {"type": "FEED_DATA", "channel": 1, "data": ["Candle", flat]}


def setup():
    hub, client, mono = Hub(), FakeClient(), [100.0]
    charts = Charts(hub, client=client, clock=lambda: NOW, monotonic=lambda: mono[0])
    return hub, client, charts, mono


def test_requests_and_ids():
    assert parse_request("NBY 1m") == ("NBY", "1m")
    assert parse_request(" nby ", "5m") == ("NBY", "5m")
    assert parse_request("BRK.B", "D") == ("BRK.B", "D")
    assert parse_request("NBY 10s") == ("NBY", "10s") and parse_request("NBY", "2m") == ("NBY", "2m")
    assert parse_request("NBY", "3m") is None
    assert parse_request("", "1m") is None and parse_request(None) is None
    assert parse_request("NBY") is None                       # no interval
    assert parse_request("$$$ 1m") is None
    assert chart_id("BRK.B", "D") == "BRK_B_D"
    assert candle_key("NBY{=1m}") == "NBY{=m}" and candle_key("NBY{=5m}") == "NBY{=5m}"
    assert candle_key("NBY{=1h}") == "NBY{=h}" and candle_key("NBY{=1d}") == "NBY{=d}"
    assert candle_key("NBY{=10s}") == "NBY{=10s}" and candle_key("NBY{=2m}") == "NBY{=2m}"


def test_extended_hours_only():
    assert in_extended_hours(ms(4, 0), "1m") and in_extended_hours(ms(19, 59), "1m")
    assert not in_extended_hours(ms(3, 59), "1m") and not in_extended_hours(ms(20, 0), "1m")
    assert in_extended_hours(ms(19, 0, day=8), "D")              # a daily bar's stamp


def test_snapshot_then_live_bars():
    hub, client, charts, mono = setup()
    charts.request("local-1", "NBY", "1m")
    assert hub.get("charts/NBY_1m") == {"s": "NBY", "i": "1m", "ok": 0}
    client.connect()
    charts._subscribe_all()
    add = client.sent[-1]["add"][0]
    assert add["symbol"] == "NBY{=1m}" and add["fromTime"] == int((NOW - 3 * 86400) * 1000)
    # newest first, overnight bars left out, then the removed end marker at fromTime
    client.inbox.append(rows(("NBY{=m}", 0x04, ms(9, 59), 1.2, 1.3, 1.1, 1.25, 1000),
                             ("NBY{=m}", 0, ms(9, 58), 1.0, 1.2, 1.0, 1.2, 5000),
                             ("NBY{=m}", 0, ms(2, 0), 0.9, 0.9, 0.9, 0.9, 10),
                             ("NBY{=m}", 0x0a, add["fromTime"], NAN, NAN, NAN, NAN, NAN)))
    charts.step(0)
    chart = hub.get("charts/NBY_1m")
    assert chart["ok"] == 1 and "e" not in chart
    assert chart["b"] == [[ms(9, 58) // 1000, 1.0, 1.2, 1.0, 1.2, 5000],
                          [ms(9, 59) // 1000, 1.2, 1.3, 1.1, 1.25, 1000]]
    # the forming bar, a new one, the same again (nothing sent), one removed
    client.inbox.append(rows(("NBY{=m}", 0, ms(9, 59), 1.2, 1.35, 1.1, 1.33, 1500),
                             ("NBY{=m}", 0, ms(10, 0), 1.33, 1.34, 1.33, 1.34, 200)))
    charts.step(0)
    assert hub.get(f"charts/NBY_1m/u/{ms(9, 59) // 1000}") == [1.2, 1.35, 1.1, 1.33, 1500]
    assert hub.get(f"charts/NBY_1m/u/{ms(10, 0) // 1000}") == [1.33, 1.34, 1.33, 1.34, 200]
    client.inbox.append(rows(("NBY{=m}", 0x02, ms(9, 58), NAN, NAN, NAN, NAN, NAN)))
    charts.step(0)
    assert hub.get(f"charts/NBY_1m/u/{ms(9, 58) // 1000}") == 0
    assert json.dumps(hub.snapshot())                            # all of it goes as JSON


def test_changes_are_folded_into_the_bars_now_and_then():
    hub, client, charts, mono = setup()
    charts.request("local-1", "NBY 1m")
    client.connect()
    charts._subscribe_all()
    client.inbox.append(rows(("NBY{=m}", 0x0c, ms(9, 0), 1, 1, 1, 1, 1)))   # one bar, begin and end
    charts.step(0)
    for i in range(FOLD_EVERY):
        client.inbox.append(rows(("NBY{=m}", 0, ms(9, 59), 1, 2, 1, 1 + i / 1000, 10 + i)))
        charts.step(0)
    chart = hub.get("charts/NBY_1m")
    assert "u" not in chart and len(chart["b"]) == 2 and chart["b"][-1][-1] == 10 + FOLD_EVERY - 1


def test_a_snapshot_with_no_end_and_a_stock_with_no_bars():
    hub, client, charts, mono = setup()
    charts.request("a", "NBY", "5m")
    charts.request("b", "ZZZZ", "1m")
    client.connect()
    charts._subscribe_all()
    client.inbox.append(rows(("NBY{=5m}", 0x04, ms(9, 55), 1, 1, 1, 1, 1)))
    charts.step(0)
    assert hub.get("charts/NBY_5m")["ok"] == 0
    mono[0] += QUIET_SECS + 0.1
    charts.check(mono[0])
    assert hub.get("charts/NBY_5m")["b"] == [[ms(9, 55) // 1000, 1, 1, 1, 1, 1]]
    assert hub.get("charts/ZZZZ_1m")["ok"] == 0
    mono[0] += NO_ROWS_SECS
    charts.check(mono[0])
    assert hub.get("charts/ZZZZ_1m") == {"s": "ZZZZ", "i": "1m", "ok": 1, "b": [],
                                         "e": "tastytrade has no bars for ZZZZ"}


def test_pages_share_a_chart_and_it_ends_with_the_last():
    hub, client, charts, mono = setup()
    client.connect()
    charts._subscribe_all()
    charts.request("local-1", "NBY", "1m")
    charts.request("fb-x", "NBY 1m")
    charts.step(0)
    assert [m for m in client.sent if m.get("add")][0]["add"] == [{"type": "Candle", "symbol": "NBY{=1m}", "fromTime": int((NOW - 3 * 86400) * 1000)}]
    charts.request("local-1", None)
    assert hub.get("charts/NBY_1m") is not None
    charts.request("fb-x", "NBY 5m")                           # the other page changes interval
    charts.step(0)
    assert hub.get("charts/NBY_1m") is None and hub.get("charts/NBY_5m")["ok"] == 0
    assert client.sent[-2] == {"type": "FEED_SUBSCRIPTION", "channel": 1,
                               "remove": [{"type": "Candle", "symbol": "NBY{=1m}"}]}
    assert client.sent[-1]["add"][0]["symbol"] == "NBY{=5m}"


def test_a_refused_token_reconnects():
    hub, client, charts, mono = setup()
    try:
        charts.handle({"type": "AUTH_STATE", "state": "UNAUTHORIZED"})
    except ConnectionError:
        pass
    else:
        raise AssertionError("expected a reconnect")


def test_pages_ask_for_charts():
    from webscan.firebase import merge_requests
    from webscan.local_server import LocalServer

    got = []
    server = LocalServer(Hub(), Path("."), 0, 0.1, lambda client, sym: None,
                         on_chart=lambda client, sym, interval: got.append((client, sym, interval)))
    server._message("local-1", None, "Dia", json.dumps({"t": "c", "s": "NBY", "i": "1m"}))
    assert got == [("local-1", "NBY", "1m")]
    assert merge_requests({}, "put", "/", {"a": "NBY 1m", "b": 5}) == {"a": "NBY 1m"}
    assert merge_requests({"a": "NBY 1m"}, "put", "/a", None) == {}
    assert merge_requests({"a": "NBY 1m"}, "put", "/b", "XHG D") == {"a": "NBY 1m", "b": "XHG D"}

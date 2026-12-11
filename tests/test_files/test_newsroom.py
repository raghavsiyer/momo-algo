"""The News Room's feeds, small-cap rule and item store (webscan/newsroom.py).
The feed samples are made up, in each feed's own format."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timezone

from webscan import newsroom as nr
from webscan.hub import Hub
from webscan.settings import Settings

NOW = datetime(2026, 12, 3, 13, 0, tzinfo=nr.ET).timestamp()


def _rss(*items: str) -> str:
    return "<?xml version='1.0'?><rss><channel><title>x</title>" + "".join(items) + "</channel></rss>"


# -- parsing -----------------------------------------------------------------------------------

def test_tickers_come_from_the_exchange_in_brackets():
    text = ("Acme (NASDAQ: ACME) and Beta (NYSE American: BTA) with Gamma (OTCQB: GMMA), "
            "Delta (Nasdaq Capital Market: DLTA), and Maple (TSX: MPL) up north; again (NASDAQ: ACME)")
    assert nr.tickers_in(text) == ["ACME", "BTA", "GMMA", "DLTA"]


def test_stock_titan_takes_the_ticker_from_the_link_and_drops_the_suffix():
    body = _rss("<item><title><![CDATA[Quantum Widgets Wins Contract | QWID Stock News]]></title>"
                "<link>https://www.stocktitan.net/news/QWID/quantum-widgets-wins.html</link>"
                "<pubDate>Wed, 03 Dec 2026 20:05:00 GMT</pubDate></item>")
    (raw,) = nr.StockTitan().parse(body)
    assert raw.tickers == ["QWID"] and raw.headline == "Quantum Widgets Wins Contract"
    assert raw.ms == int(datetime(2026, 12, 3, 20, 5, tzinfo=timezone.utc).timestamp() * 1000)


def test_a_wire_finds_tickers_in_the_escaped_description():
    body = _rss("<item><title>Acme Signs Deal</title><link>https://example.com/a</link>"
                "<pubDate>Wed, 03 Dec 2026 15:00 -0500</pubDate>"
                "<description>&lt;p&gt;NEW YORK -- Acme Corp. (NASDAQ: ACME) today&lt;/p&gt;</description></item>",
                "<item><title>Private Co News</title><link>https://example.com/b</link>"
                "<pubDate>Wed, 03 Dec 2026 15:01 -0500</pubDate><description>No listing here</description></item>")
    a, b = nr.PrNewswire().parse(body)
    assert a.tickers == ["ACME"] and b.tickers == []


def test_halts_read_eastern_times_and_skip_preferreds():
    item = ("<item><title>{sym}</title><ndaq:HaltDate>12/03/2026</ndaq:HaltDate>"
            "<ndaq:HaltTime>13:05:36.675</ndaq:HaltTime><ndaq:IssueSymbol>{sym}</ndaq:IssueSymbol>"
            "<ndaq:Market>NASDAQ</ndaq:Market><ndaq:ReasonCode>T1</ndaq:ReasonCode>"
            "<ndaq:ResumptionDate>12/03/2026</ndaq:ResumptionDate>"
            "<ndaq:ResumptionTradeTime>13:20:00</ndaq:ResumptionTradeTime></item>")
    raws = nr.NasdaqHalts().parse(_rss(item.format(sym="ACME"), item.format(sym="GPMT$A")))
    assert len(raws) == 1
    raw = raws[0]
    assert raw.tickers == ["ACME"] and raw.kind == "halt" and "News pending" in raw.headline
    assert raw.ms == int(datetime(2026, 12, 3, 13, 5, 36, 675000, tzinfo=nr.ET).timestamp() * 1000)
    assert raw.resume_ms == int(datetime(2026, 12, 3, 13, 20, tzinfo=nr.ET).timestamp() * 1000)


def test_edgar_names_the_form_company_and_8k_items():
    entry = ("<feed><entry><title>8-K - Acme Corp (0001234567) (Filer)</title>"
             "<link rel='alternate' type='text/html' href='https://www.sec.gov/Archives/x-index.htm'/>"
             "<summary type='html'>&lt;b&gt;Filed:&lt;/b&gt; 2026-12-03 &lt;b&gt;AccNo:&lt;/b&gt; 0001234567-26-000042 "
             "Item 1.01: Entry into a Material Definitive Agreement Item 9.01: Exhibits</summary>"
             "<updated>2026-12-03T16:30:12-05:00</updated></entry>"
             "<entry><title>4 - Smith John (0009999999) (Reporting)</title><updated>2026-12-03T16:30:12-05:00</updated></entry></feed>")
    sec = nr.Edgar("Test Reader test@example.com", ("8-K",))
    sec._tickers = {1234567: ["ACME"]}
    (raw,) = sec.parse(entry)
    assert raw.tickers == ["ACME"] and raw.kind == "sec" and raw.form == "8-K"
    assert raw.headline == "Form 8-K · Acme Corp · Material agreement"
    assert raw.key == "sec|0001234567-26-000042|1234567"


def test_yahoo_keeps_only_headlines_naming_the_stock_and_asks_about_new_symbols_first():
    yf = nr.YahooTickers(lambda: ["AAA", "BBB"], name_of=lambda s: "Acme Corp" if s == "AAA" else "")
    body = _rss("<item><title>Acme Corp signs MOU</title><link>https://example.com/1</link>"
                "<pubDate>Wed, 03 Dec 2026 21:05:00 GMT</pubDate></item>",
                "<item><title>Stocks making the biggest moves midday</title><link>https://example.com/2</link>"
                "<pubDate>Wed, 03 Dec 2026 21:06:00 GMT</pubDate></item>")
    assert [r.headline for r in yf.parse(body, "AAA")] == ["Acme Corp signs MOU"]
    assert yf.next_symbol() == "AAA"
    yf._done.add("AAA")
    assert yf.next_symbol() == "BBB"


def test_yahoo_also_keeps_a_headline_whose_blurb_tags_the_stock_alone():
    # XHG 2026-12-09: the title has neither ticker nor a name the check knew; the blurb tags it
    yf = nr.YahooTickers(lambda: ["XHG"], name_of=lambda s: "")
    body = _rss("<item><title>XChange TEC.INC Announces Proposed US$30 Million Strategic Investment</title>"
                "<link>https://example.com/1</link><pubDate>Wed, 09 Dec 2026 13:00:00 GMT</pubDate>"
                "<description>XChange TEC.INC (Nasdaq: XHG) (&quot;XChange&quot; or the &quot;Company&quot;), "
                "an insurance agency ... today announced</description></item>",
                "<item><title>12 Financials Stocks Moving In Wednesday's Pre-Market Session</title>"
                "<link>https://example.com/2</link><pubDate>Wed, 09 Dec 2026 13:05:00 GMT</pubDate>"
                "<description>XChange TEC (NASDAQ:XHG) shares rose 90%. WF Holding (NASDAQ:WFF) fell 50%."
                "</description></item>")
    assert [r.headline for r in yf.parse(body, "XHG")] == [
        "XChange TEC.INC Announces Proposed US$30 Million Strategic Investment"]


class _Response:
    def __init__(self, status: int, body: bytes = b"", headers: dict | None = None) -> None:
        self.status_code, self.content, self.headers = status, body, headers or {}

    def iter_content(self, size: int):
        for i in range(0, len(self.content), size):
            yield self.content[i:i + size]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Session:
    def __init__(self, responses: list) -> None:
        self.headers: dict = {}
        self.responses = responses
        self.sent: list[dict] = []

    def get(self, url, params=None, headers=None, timeout=None, stream=False):
        self.sent.append(dict(headers or {}))
        return self.responses.pop(0)


def test_fetcher_cuts_a_big_feed_at_its_last_whole_item_and_asks_again_conditionally():
    body = b"<rss>" + b"".join(b"<item><title>%d</title></item>" % i for i in range(200)) + b"</rss>"
    session = _Session([_Response(200, body, {"ETag": '"v1"'}), _Response(304)])
    fetch = nr.Fetcher(session=session)
    text = fetch.get("https://example.com/feed", limit_bytes=1000, cut_after=b"</item>")
    assert text.endswith("</item>") and len(text) <= 1000 + 65536
    assert len(nr.rss_items(text)) == text.count("</item>")
    assert fetch.get("https://example.com/feed", limit_bytes=1000, cut_after=b"</item>") is None
    assert session.sent[1] == {"If-None-Match": '"v1"'}
    assert session.headers["User-Agent"] == nr.USER_AGENT


# -- the room ---------------------------------------------------------------------------------

class _Caps:
    def __init__(self, facts: dict) -> None:
        self._facts = facts

    def refresh(self) -> None:
        pass

    def facts(self, sym: str):
        return self._facts.get(sym, (None, None))


def _room(tmp_path, watched=(), **settings):
    caps = _Caps({"TINY": (50e6, 2.0), "HUGE": (50e9, 300.0), "CHEAP": (None, 4.0), "PRICY": (None, 45.0)})
    hub = Hub()
    room = nr.NewsRoom(hub, replace(Settings(), **settings), symbols=lambda: list(watched),
                       history_dir=tmp_path, caps=caps, sources=[], clock=lambda: NOW)
    return room, hub


def _raw(sym, headline, minutes_ago=5, src="ST", **kw):
    return nr.Raw(src, int((NOW - minutes_ago * 60) * 1000), headline, "https://example.com/" + headline,
                  [sym] if sym else [], **kw)


def test_small_caps_stay_and_big_caps_go_unless_on_the_list(tmp_path):
    room, hub = _room(tmp_path, watched=["BIGW"])
    room._caps._facts["BIGW"] = (90e9, 500.0)
    room.ingest([_raw("TINY", "tiny"), _raw("HUGE", "huge"), _raw("CHEAP", "cheap"), _raw("PRICY", "pricy"),
                 _raw("NEWCO", "unknown"), _raw("BIGW", "watched"), _raw("", "no ticker"),
                 _raw("TINY", "too old", minutes_ago=25 * 60)])
    kept = sorted(it["h"] for it in hub.get("news").values())
    assert kept == ["cheap", "tiny", "unknown", "watched"]
    tiny = next(it for it in hub.get("news").values() if it["h"] == "tiny")
    assert tiny["t"] == ["TINY"] and tiny["m"] == [50_000_000] and tiny["p"] == [2.0] and tiny["s"] == "ST"


def test_most_active_lists_are_left_out(tmp_path):
    room, hub = _room(tmp_path)
    room.ingest([_raw("TINY", "Most Active US Stocks on Dec. 10, 2026: TINY, CNEY and PDC Among Volume Leaders"),
                 _raw("TINY", "Tiny Corp Announces Deal")])
    assert [it["h"] for it in hub.get("news").values()] == ["Tiny Corp Announces Deal"]


def test_one_release_on_two_wires_shows_once(tmp_path):
    room, hub = _room(tmp_path)
    assert room.ingest([_raw("TINY", "Tiny Corp Announces Deal")]) == 1
    assert room.ingest([_raw("TINY", "Tiny Corp announces deal!", src="PRN")]) == 0
    assert len(hub.get("news")) == 1


def test_a_halt_is_updated_in_place_when_its_resumption_comes(tmp_path):
    room, hub = _room(tmp_path)
    halt = _raw("TINY", "Trading halt: News pending (T1)", src="HALT", kind="halt", key="halt|TINY|12/03/2026|12:55")
    room.ingest([halt])
    (iid, first), = hub.get("news").items()
    later = replace(halt, resume_ms=int(NOW * 1000) + 600_000)
    assert room.ingest([later]) == 1
    item = hub.get(f"news/{iid}")
    assert item["r"] == later.resume_ms and item["k"] == "halt" and item["a"] == first["a"]


def test_the_oldest_go_past_the_count_and_a_restart_brings_the_rest_back(tmp_path):
    room, hub = _room(tmp_path, newsroom_kept=3)
    room.ingest([_raw("TINY", f"item {i}", minutes_ago=10 - i) for i in range(5)])
    assert sorted(it["h"] for it in hub.get("news").values()) == ["item 2", "item 3", "item 4"]
    again, hub2 = _room(tmp_path, newsroom_kept=3)
    again._load()
    items = hub2.get("news")
    assert sorted(it["h"] for it in items.values()) == ["item 2", "item 3", "item 4"]
    assert all(it["b"] == 1 for it in items.values())          # no chime for what was already out


def test_a_filing_reaches_its_stock_marked_as_a_filing(tmp_path):
    told = {}
    room, hub = _room(tmp_path)
    room._on_ticker_news = lambda sym, headlines: told.setdefault(sym, []).extend(headlines)
    room.ingest([_raw("TINY", "Form 6-K · Tiny Ltd", src="SEC", kind="sec", form="6-K",
                      key="sec|0000000001-26-000001|1"), _raw("TINY", "Tiny wins order")])
    assert {h["h"]: h.get("k") for h in told["TINY"]} == {"Form 6-K · Tiny Ltd": "sec", "Tiny wins order": None}
    again, _ = _room(tmp_path)                                  # after a restart, from the day's log
    again._on_ticker_news = lambda sym, headlines: told.setdefault("again", []).extend(headlines)
    again._load()
    assert {h["h"]: h.get("k") for h in told["again"]} == {"Form 6-K · Tiny Ltd": "sec", "Tiny wins order": None}


def test_backfill_marks_items_already_out(tmp_path):
    room, hub = _room(tmp_path)
    room.ingest([_raw("TINY", "old news", backfill=True), _raw("TINY", "fresh news")])
    by_head = {it["h"]: it for it in hub.get("news").values()}
    assert by_head["old news"]["b"] == 1 and "b" not in by_head["fresh news"]


def test_sec_stays_off_without_a_contact(tmp_path):
    hub = Hub()
    sources = nr.default_sources(Settings(), symbols=lambda: [])
    assert "SEC" not in [s.code for s in sources] and "ST" in [s.code for s in sources]
    with_contact = nr.default_sources(replace(Settings(), newsroom_sec_user_agent="Test Reader test@example.com"),
                                      symbols=lambda: [])
    assert "SEC" in [s.code for s in with_contact]
    room = nr.NewsRoom(hub, Settings(), symbols=lambda: [], history_dir=tmp_path, caps=_Caps({}), sources=[])
    room.start()
    room.stop()
    assert hub.get("newsSrc/SEC")["off"] == 1


def test_caps_multiply_shares_by_the_last_close_and_cache_the_closes(tmp_path):
    calls = []

    def closes(day):
        calls.append(day)
        return {"TINY": 2.5}

    caps = nr.Caps(tmp_path, shares=lambda: {"TINY": 10e6, "BRK-B": 1e9}, closes=closes)
    caps.refresh()
    assert caps.facts("TINY") == (25e6, 2.5)
    assert caps.facts("NONE") == (None, None)
    cached = list(tmp_path.glob("closes-*.json"))
    assert len(cached) == 1 and json.loads(cached[0].read_text()) == {"TINY": 2.5}
    again = nr.Caps(tmp_path, shares=lambda: {}, closes=closes)
    again.refresh()
    assert len(calls) == 1                                      # the second read the file


# -- each stock's own news ------------------------------------------------------------------------

def test_releases_and_filings_reach_the_ticker_news_but_halts_and_form_4_dont(tmp_path):
    told = []
    caps = _Caps({"HUGE": (50e9, 300.0)})
    room = nr.NewsRoom(Hub(), Settings(), symbols=lambda: [], history_dir=tmp_path, caps=caps, sources=[],
                       clock=lambda: NOW, on_ticker_news=lambda sym, hs: told.append((sym, [h["h"] for h in hs])))
    room.ingest([_raw("TINY", "Tiny wins deal"),
                 _raw("TINY", "Form 8-K · Tiny · Material agreement", src="SEC", kind="sec", form="8-K", key="sec|1"),
                 _raw("TINY", "Form 4 · Tiny", src="SEC", kind="sec", form="4", key="sec|2"),
                 _raw("TINY", "Trading halt: Volatility pause (LUDP)", src="HALT", kind="halt", key="halt|1"),
                 _raw("HUGE", "Huge Corp results")])        # left out of the room as a big cap, still its own news
    assert told == [("TINY", ["Tiny wins deal", "Form 8-K · Tiny · Material agreement"]), ("HUGE", ["Huge Corp results"])]
    room.ingest([_raw("TINY", "Tiny wins deal", src="PRN")])  # the same story again: not told twice
    assert len(told) == 2
    assert [h["h"] for h in room.headlines_for("HUGE")] == ["Huge Corp results"]
    assert room.headlines_for("HUGE")[0]["s"] == "Stock Titan"


# -- nasdaq.com --------------------------------------------------------------------------------------

def _nq_item(title, tags, when="Wed, 03 Dec 2026 20:05:00 +0000"):
    return (f"<item><title>{title}</title><link>https://www.nasdaq.com/articles/x</link>"
            f"<pubDate>{when}</pubDate><dc:creator>Fintel</dc:creator><description></description>"
            f"<nasdaq:tickers>{tags}</nasdaq:tickers></item>")


def test_nasdaq_takes_the_items_own_tickers_and_leaves_out_roundups():
    body = _rss(_nq_item("Polar Power and Sti sign deal", "STI,POLA,POLA"),
                _nq_item("Pre-market Movers", "ENSV,ZH,POLA,ABCD"),
                _nq_item("Gold climbs", ""),
                _nq_item("Biomea Fusion Deficient Minimum Bid Price", "bmea"))
    raws = nr.NasdaqNews(lambda: []).parse(body, first="POLA")
    assert [(r.headline, r.tickers) for r in raws] == [
        ("Polar Power and Sti sign deal", ["POLA", "STI"]),          # the stock asked about leads
        ("Biomea Fusion Deficient Minimum Bid Price", ["BMEA"]),
    ]
    assert raws[0].src == "NQ" and raws[0].kind == "pr"


class _Feed:
    def __init__(self, body: str) -> None:
        self.body = body
        self.asked: list[dict] = []

    def get(self, url, params=None, **kw):
        self.asked.append(dict(params or {}))
        return self.body


def test_nasdaq_asks_for_the_stocks_category_each_minute_and_a_ticker_on_other_turns():
    now = [1000.0]
    feed = _Feed(_rss(_nq_item("Tiny news", "TINY")))
    nq = nr.NasdaqNews(lambda: ["TINY", "POLA"], fetch=feed, clock=lambda: now[0])
    for _ in range(3):
        nq.poll()
        now[0] += 4
    assert feed.asked == [{"category": "Stocks"}, {"symbol": "TINY"}, {"symbol": "POLA"}]
    now[0] = 1061
    nq.poll()
    assert feed.asked[-1] == {"category": "Stocks"}


def test_yahoo_and_nasdaq_take_turns_at_the_same_combined_rate():
    sources = {s.code: s for s in nr.default_sources(Settings(), symbols=lambda: [])}
    assert sources["YF"].every == 4.0 and sources["NQ"].every == 4.0
    assert sources["YF"].delay == 0.0 and sources["NQ"].delay == 2.0
    alone = {s.code: s for s in nr.default_sources(replace(Settings(), newsroom_sources=("NQ",)), symbols=lambda: [])}
    assert alone["NQ"].every == 2.0 and alone["NQ"].delay == 0.0
    assert nr.SOURCE_NAMES["NQ"] == "Nasdaq.com"


# -- GlobeNewswire's sitemap ---------------------------------------------------------------------------

_MOU = ("https://www.globenewswire.com/news-release/2026/12/03/3415268/0/en/t3-defense-and-polar-power-sign-strategic-"
        "memorandum-of-understanding-to-jointly-pursue-defense-contracts-in-the-u-s-israel-and-allied-markets.html")
_OTHER = "https://www.globenewswire.com/news-release/2026/12/03/3415100/0/en/aar-corp-reports-results.html"
_NEW = "https://www.globenewswire.com/news-release/2026/12/03/3415300/0/en/polar-power-announces-new-order.html"
_NAMES = {"POLA": "Polar Power, Inc.", "AIR": "AAR Corp", "ZZZ": "Zeta Zeta Inc"}


def _sitemap(*urls):
    return ("<?xml version='1.0'?><urlset>" + "".join(f"<url><loc>{u}</loc></url>" for u in urls) + "</urlset>")


def test_globenewswire_titles_from_the_link_and_tags_watched_stocks_by_name():
    now = [NOW]
    gnw = nr.GlobeNewswire(lambda: ["POLA", "AIR", "ZZZ"], name_of=_NAMES.get, fetch=_Feed(_sitemap(_MOU, _OTHER)),
                           clock=lambda: now[0])
    (raw,) = gnw.poll()                 # AAR's name is too short to trust in a slug; ZZZ isn't named
    assert raw.tickers == ["POLA"] and raw.src == "GNW" and raw.backfill
    assert raw.headline.startswith("T3 defense and polar power sign strategic memorandum")
    assert raw.ms == int(datetime(2026, 12, 3, tzinfo=nr.ET).timestamp() * 1000)    # already out: its date
    assert nr._norm(raw.headline) == nr._norm("T3 Defense and Polar Power Sign Strategic Memorandum of "
                                              "Understanding to Jointly Pursue Defense Contracts in the U.S., Israel")


def test_a_new_globenewswire_link_is_timed_when_first_seen_and_old_links_are_forgotten():
    now = [NOW]
    feed = _Feed(_sitemap(_MOU))
    gnw = nr.GlobeNewswire(lambda: ["POLA"], name_of=_NAMES.get, fetch=feed, clock=lambda: now[0])
    gnw.poll()
    now[0] += 60
    feed.body = _sitemap(_NEW)                                    # the MOU dropped out
    (raw,) = gnw.poll()
    assert raw.headline == "Polar power announces new order" and raw.ms == int(now[0] * 1000) and not raw.backfill
    now[0] += 300
    (again,) = gnw.poll()
    assert again.ms == raw.ms and again.backfill                   # matched again later: old news, no chime
    assert [h["h"] for h in gnw.headlines_for("POLA")] == ["Polar power announces new order"]


def test_a_wires_copy_replaces_the_globenewswire_one(tmp_path):
    told = []
    caps = _Caps({"POLA": (40e6, 1.5)})
    hub = Hub()
    room = nr.NewsRoom(hub, Settings(), symbols=lambda: ["POLA"], history_dir=tmp_path, caps=caps, sources=[],
                       clock=lambda: NOW, on_ticker_news=lambda sym, hs: told.append([(h["h"], h["s"]) for h in hs]))
    slug = nr.Raw("GNW", int(NOW * 1000) - 60_000, "Polar power announces new order", _NEW, ["POLA"])
    room.ingest([slug])
    (iid, first), = hub.get("news").items()
    real = _raw("POLA", "Polar Power Announces New Order", minutes_ago=3)
    assert room.ingest([real]) == 1
    item = hub.get(f"news/{iid}")
    assert item["h"] == "Polar Power Announces New Order" and item["s"] == "ST" and item["a"] == first["a"]
    assert told == [[("Polar power announces new order", "GlobeNewswire")], [("Polar Power Announces New Order", "Stock Titan")]]
    assert room.ingest([slug]) == 0                                # and the sitemap's copy doesn't come back


# -- Zendoo's chat, as momo-algo logs it -----------------------------------------------------------------

import os


def _chat_row(text, hit, ticker=None, ts="2026-12-03T14:05:00.000000+00:00"):
    return json.dumps({"ts": ts, "message_id": "x", "author": "@Clementineー" if hit else "@someone", "text": text,
                       "clementine_hit": hit, "clementine_ticker": ticker, "mb_evaluated": False}, ensure_ascii=False)


def test_zendoo_headline_drops_the_ticker_and_note():
    assert nr.ZendooChat.headline("$POLA (gap up) - Polar Power signs MOU with T3") == "Polar Power signs MOU with T3"
    assert nr.ZendooChat.headline("POLA - Polar Power signs MOU") == "Polar Power signs MOU"
    assert nr.ZendooChat.headline("just chatting") == "just chatting"


def test_zendoo_tails_momo_algos_log_and_says_when_momo_isnt_reading(tmp_path):
    now = [NOW]
    log = tmp_path / "chat_20261203.jsonl"                    # the Eastern date of NOW
    log.write_text(_chat_row("LOL", False) + "\n" + _chat_row("$POLA (gap up) - Polar Power signs MOU", True, "POLA") + "\n",
                   encoding="utf-8")
    zen = nr.ZendooChat(tmp_path, clock=lambda: now[0])
    (raw,) = zen.poll()
    assert (raw.tickers, raw.headline, raw.url, raw.src, raw.backfill) == (["POLA"], "Polar Power signs MOU", "", "ZEN", True)
    assert raw.ms == int(datetime(2026, 12, 3, 14, 5, tzinfo=timezone.utc).timestamp() * 1000)
    with log.open("a", encoding="utf-8") as fh:              # momo-algo mid-write: half a line so far
        fh.write(_chat_row("ABCD - Abcd wins contract", True, "ABCD")[:40])
    assert zen.poll() == []
    with log.open("a", encoding="utf-8") as fh:
        fh.write(_chat_row("ABCD - Abcd wins contract", True, "ABCD")[40:] + "\n")
    (raw,) = zen.poll()
    assert raw.tickers == ["ABCD"] and raw.headline == "Abcd wins contract" and not raw.backfill
    os.utime(log, (NOW, NOW))
    assert zen.idle() == ""
    now[0] = NOW + 11 * 60                                     # nothing written for 11 minutes
    zen.poll()
    assert "momo-algo isn't reading the chat" in zen.idle()
    now[0] = NOW + 86400                                       # the next Eastern day: its own file, not there yet
    assert zen.poll() == []
    nxt = tmp_path / "chat_20261204.jsonl"
    nxt.write_text(_chat_row("XYZ - Xyz news", True, "XYZ", ts="2026-12-04T18:00:00+00:00") + "\n", encoding="utf-8")
    (raw,) = zen.poll()
    assert raw.tickers == ["XYZ"] and not raw.backfill        # the file appeared after we looked: new


def test_momo_algos_chat_folder_is_its_main_checkouts():
    found = nr.momo_chat_dir()
    assert found.parts[-2:] == ("logs", "yt_chat") and ".claude" not in found.parts
    assert nr.momo_chat_dir("~/elsewhere") == nr.Path("~/elsewhere").expanduser()
    assert nr.SOURCE_NAMES["ZEN"] == "Zendoo chat (momo-algo)"


def test_an_idle_source_shows_as_off_not_failing(tmp_path):
    hub = Hub()
    room = nr.NewsRoom(hub, Settings(), symbols=lambda: [], history_dir=tmp_path, caps=_Caps({}), sources=[])
    zen = nr.ZendooChat(tmp_path / "none", clock=lambda: NOW)
    room._set_status(zen, ok=None, error=zen.idle(), off=True)
    status = hub.get("newsSrc/ZEN")
    assert status["off"] == 1 and "ok" not in status and "momo-algo" in status["e"]


def test_the_day_log_keeps_the_format_momo_algo_reads(tmp_path):
    """momo-algo's market_data/newsroom_feed.py reads this file: its name, the {"id", "i"}
    lines and the h/ms/u/s/t/k/b fields mustn't change without changing it too."""
    room, _ = _room(tmp_path)
    room.ingest([_raw("TINY", "Tiny wins deal"), _raw("TINY", "old news", backfill=True),
                 _raw("TINY", "Trading halt: News pending (T1)", src="HALT", kind="halt", key="halt|T"),
                 _raw("TINY", "Form 8-K · Tiny", src="SEC", kind="sec", form="8-K", key="sec|T"),
                 _raw("TINY", "Tiny chat headline", src="ZEN")])
    (path,) = tmp_path.glob("news-*.jsonl")
    assert path.name == "news-2026-12-03.jsonl"                         # the Eastern date of NOW
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert all(set(row) == {"id", "i"} for row in rows)
    items = {row["i"]["h"]: row["i"] for row in rows}
    deal = items["Tiny wins deal"]
    assert {"h", "ms", "u", "s", "t"} <= set(deal) and "k" not in deal and "b" not in deal
    assert deal["s"] == "ST" and deal["t"] == ["TINY"] and isinstance(deal["ms"], int)
    assert items["old news"]["b"] == 1
    assert items["Trading halt: News pending (T1)"]["k"] == "halt"
    assert items["Form 8-K · Tiny"]["k"] == "sec"
    assert items["Tiny chat headline"]["s"] == "ZEN"

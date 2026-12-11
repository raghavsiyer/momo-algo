"""
python -m webscan           the live scanner: IBKR scans, tastytrade prices, Finnhub news,
                            the News Room's press releases, filings and halts, and the
                            Halts panel
python -m webscan --demo    a made-up market, to try the page with no feeds
python -m webscan --open    also open the page in the browser (the desktop shortcut's way)

Either way the page is at http://localhost:8765 on this PC, and on the
Firebase site when ~/.scalpfeed/webscan.json has ``firebase_db_url`` and
~/.scalpfeed/firebase-service-account.json exists (``--no-firebase`` skips it).
"""

from __future__ import annotations

import argparse
import dataclasses
import logging
import logging.handlers
import math
import sys
import threading
import time
import webbrowser
from pathlib import Path

from webscan.engine import Engine
from webscan.hub import Hub
from webscan.local_server import LocalServer
from webscan.settings import FIREBASE_KEY_PATH, SCALPFEED_DIR, load_settings

WEB_DIR = Path(__file__).resolve().parent.parent / "web"
TICK_SECS = 0.25
FLOAT_WATCH_SECS = 2.0     # how often the shared float file is looked at (ScalpFeed's WatchedFile: 2 s)

logger = logging.getLogger("webscan")


def _logging(verbose: bool) -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    root.addHandler(console)
    try:
        SCALPFEED_DIR.mkdir(parents=True, exist_ok=True)
        log_file = logging.handlers.RotatingFileHandler(
            SCALPFEED_DIR / "webscan.log", maxBytes=5_000_000, backupCount=2, encoding="utf-8")
        log_file.setFormatter(fmt)
        root.addHandler(log_file)
    except OSError:
        pass
    for noisy in ("websockets", "urllib3", "google"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    # The scanner logs its own connection failures, once; ib_insync repeats them every retry.
    logging.getLogger("ib_insync").setLevel(logging.CRITICAL)


def _refresh_floats(engine: Engine, floats) -> None:
    """When the shared float file has changed, the stocks already on the list take their
    new floats: one ScalpFeed fetched after the stock joined (PPBT, 2026-12-07), or one
    fetched again after a split or offering."""
    if not floats.changed():
        return
    taken = engine.refresh_floats()
    if taken:
        logger.info("[webscan] floats from the shared file: %s",
                    ", ".join(f"{sym} {shares:,.0f}" for sym, shares in taken))


def _listening(port: int) -> bool:
    """Whether the page answers on *port* (a real request: a bare connect made the
    server log a failed handshake with a traceback)."""
    import http.client
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
    try:
        conn.request("GET", "/")
        conn.getresponse().read()
        return True
    except OSError:
        return False
    finally:
        conn.close()


def _open_when_up(port: int) -> None:
    """Open the page once the local server answers (it takes about a second)."""
    def wait() -> None:
        for _ in range(40):
            if _listening(port):
                webbrowser.open(f"http://localhost:{port}")
                return
            time.sleep(0.25)
    threading.Thread(target=wait, daemon=True, name="webscan-open").start()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m webscan", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--demo", action="store_true", help="a made-up market instead of the feeds")
    parser.add_argument("--no-firebase", action="store_true", help="only the page on this PC")
    parser.add_argument("--port", type=int, default=None, help="local page port (8765)")
    parser.add_argument("--open", action="store_true", help="open the page in the browser")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    _logging(args.verbose)

    settings = load_settings()
    if args.demo:
        # The demo's made-up halts come at any hour, so the panel can be tried on a weekend.
        settings = dataclasses.replace(settings, halts_regular_hours=False)
    port = args.port or settings.local_port
    if _listening(port):
        # Already running (a second copy would fight the first for IBKR client id 61
        # and write to Firebase twice): just show the page.
        logger.info("[webscan] already running at http://localhost:%d", port)
        if args.open:
            webbrowser.open(f"http://localhost:{port}")
        return 0
    hub = Hub()
    instruments = None
    floats = None
    if not args.demo:
        from config import TASTYTRADE_CREDENTIALS_PATH
        from market_data.tastytrade_stream import shared_api
        from webscan.floats import Floats
        from webscan.instruments import Instruments, tastytrade_lookup
        instruments = Instruments(tastytrade_lookup(shared_api(TASTYTRADE_CREDENTIALS_PATH)))
        floats = Floats()
    engine = Engine(settings, hub, float_lookup=floats if floats is not None else (lambda s: math.nan),
                    events_dir=SCALPFEED_DIR / ("webscan-demo" if args.demo else "webscan-history"),
                    excluded=instruments.excluded if instruments else None)

    # The bell menus' choices, shared by every page (webscan/sounds.py); in the
    # document before any page or Firebase takes its first copy.
    from webscan.sounds import SharedSounds
    sounds = SharedSounds(hub, SCALPFEED_DIR / ("webscan-demo/sounds.json" if args.demo else "webscan-sounds.json"))
    sounds.publish()

    # The Chart panel's bars, all tastytrade's (webscan/charts.py); none in the demo.
    charts = None
    if not args.demo:
        from config import TASTYTRADE_CREDENTIALS_PATH
        from market_data.tastytrade_stream import shared_api
        from webscan.charts import Charts
        charts = Charts(hub, shared_api(TASTYTRADE_CREDENTIALS_PATH))

    local = LocalServer(hub, WEB_DIR, port, settings.local_flush_secs,
                        engine.request_quote, on_sounds=sounds.take,
                        on_chart=charts.request if charts is not None else None)
    hub.add_sink(local)
    stoppers = [local.stop]

    firebase = None
    if not args.no_firebase and settings.firebase_db_url and FIREBASE_KEY_PATH.exists():
        from webscan.firebase import FirebaseSink, Rtdb
        known: set[str] = set()

        def on_requests(requests: dict) -> None:
            for cid, sym in requests.items():
                engine.request_quote("fb-" + cid, sym)
            for cid in known - set(requests):
                engine.request_quote("fb-" + cid, None)
            known.clear()
            known.update(requests)

        charted: set[str] = set()

        def on_chart_requests(requests: dict) -> None:
            for cid, spec in requests.items():
                charts.request("fb-" + cid, spec)
            for cid in charted - set(requests):
                charts.request("fb-" + cid, None)
            charted.clear()
            charted.update(requests)

        firebase = FirebaseSink(hub, Rtdb(settings.firebase_db_url, FIREBASE_KEY_PATH),
                                fast_secs=settings.firebase_flush_secs,
                                slow_secs=settings.firebase_slow_secs,
                                on_quote_requests=on_requests,
                                on_sounds=sounds.take,
                                on_chart_requests=on_chart_requests if charts is not None else None,
                                allowed_emails=settings.allowed_emails)
        hub.add_sink(firebase)
    elif not args.no_firebase:
        logger.info("[webscan] Firebase not set up (firebase_db_url in %s and %s); local page only",
                    SCALPFEED_DIR / "webscan.json", FIREBASE_KEY_PATH)

    if args.demo:
        from webscan.demo import DemoMarket
        market = DemoMarket(engine)
        engine.feed = engine.history = engine.news = market
        parts = [market]
    else:
        from config import TASTYTRADE_CREDENTIALS_PATH
        from market_data.tastytrade_stream import shared_api
        from webscan.feed import Feed
        from webscan.history import History
        from webscan.news import News
        from webscan.scanner import Scanner
        feed = Feed(engine, TASTYTRADE_CREDENTIALS_PATH)
        history = History(engine, shared_api(TASTYTRADE_CREDENTIALS_PATH), settings)
        from market_data import company_cache

        def company_name(symbol: str) -> str:
            """For keeping only headlines that name the stock: the shared profile file's
            name, else tastytrade's description (fetched for every listed stock already)."""
            kept = company_cache.read_cache().get(symbol) or {}
            return kept.get("name") or (instruments.description(symbol) if instruments else "")

        news = News(engine, settings, name_of=company_name)
        engine.feed, engine.history, engine.news = feed, history, news
        engine.classify = instruments.check
        parts = [feed, history, news, Scanner(engine, settings, instruments)]
        if charts is not None:
            parts.append(charts)

    halts_fed = False
    if settings.newsroom_on:
        from webscan.newsroom import NewsRoom

        def watched() -> list[str]:
            """The Top Gainers and Quote panel symbols: their news always shows, and
            Yahoo is asked about them. None in the demo, whose tickers are made up."""
            out: list[str] = []
            for key in () if args.demo else ("gainers", "quotes"):
                for sym in hub.get(key) or {}:
                    if sym not in out:
                        out.append(sym)
            return out

        # Live, its releases and filings are also each stock's own news (the Quote panel's
        # headlines and the flame); the demo's made-up stocks keep their made-up news.
        room = NewsRoom(hub, settings, symbols=watched, name_of=None if args.demo else company_name,
                        history_dir=SCALPFEED_DIR / ("webscan-demo" if args.demo else "webscan-history"),
                        on_ticker_news=None if args.demo else engine.add_room_news)
        if not args.demo:
            engine.room = room
            # The Halts panel's small-cap rule takes the room's market caps, and the panel
            # takes each of the room's polls of Nasdaq Trader's halts.
            engine.halt_facts = room.facts
            if settings.halts_on and room.reads_halts():
                room.on_halts = engine.add_halts
                halts_fed = True
        parts.append(room)
    if settings.halts_on and not args.demo and not halts_fed:
        from webscan.halts import Poller
        from webscan.newsroom import NasdaqHalts
        parts.append(Poller(NasdaqHalts(), engine.add_halts, settings.halts_poll_secs))

    local.start()
    if args.open:
        _open_when_up(port)
    if firebase is not None:
        firebase.start()
    for part in parts:
        part.start()
        stoppers.append(part.stop)

    logger.info("[webscan] running%s — Ctrl+C to stop", " (demo market)" if args.demo else "")
    floats_looked = -math.inf
    try:
        while True:
            engine.tick()
            if floats is not None and time.monotonic() - floats_looked >= FLOAT_WATCH_SECS:
                floats_looked = time.monotonic()
                _refresh_floats(engine, floats)
            time.sleep(TICK_SECS)
    except KeyboardInterrupt:
        logger.info("[webscan] stopping")
    finally:
        engine.shutdown_status()
        if firebase is not None:
            firebase.stop(final={"status/on": 0})
        for stop in reversed(stoppers):
            try:
                stop()
            except Exception:
                pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

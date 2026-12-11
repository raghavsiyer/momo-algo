"""The bell settings every page shares (webscan/sounds.py)."""

from __future__ import annotations

import json
import socket
import threading
import time

from webscan.hub import Hub, Sink
from webscan.sounds import SharedSounds, clean, describe

HOD = {"sounds": {"fm": False, "52w": True, "lhr20": False}, "chime": "Chime 1", "volume": 50, "at": 1_000}


def test_clean_keeps_known_codes_and_drops_junk():
    got = clean("hod", {"sounds": {"fm": False, "nope": True, "sq5": "yes"}, "chime": "Chime 1",
                        "volume": 140, "at": 5, "extra": 1})
    assert got == {"sounds": {"fm": False}, "chime": "Chime 1", "volume": 100, "at": 5}
    assert clean("ru", {"sounds": {"ru": False}, "volume": -3}) == {"sounds": {"ru": False}, "volume": 0}
    assert clean("newsroom", {"sound": True, "sounds": {"ru": True}}) == {"sound": True}
    assert clean("gainers", {"chime": "Ding"}) is None          # not a bell
    assert clean("hod", "Chime 1") is None
    assert clean("hod", {"at": 5}) is None                      # nothing to keep
    assert clean("hod", {"chime": "x" * 40}) is None
    assert clean("hod", {"volume": True}) is None                # a bool isn't a volume


def test_settings_are_saved_published_and_reloaded(tmp_path):
    path = tmp_path / "sounds.json"
    hub = Hub()
    sink = Sink()
    hub.add_sink(sink)
    shared = SharedSounds(hub, path)
    assert shared.take("hod", HOD) is True
    assert hub.get("sounds/hod") == HOD
    assert sink.wake.is_set()                                    # pages hear it at once
    assert json.loads(path.read_text())["hod"] == HOD

    again = Hub()
    SharedSounds(again, path).publish()
    assert again.get("sounds") == {"hod": HOD}


def test_newest_change_wins_and_repeats_are_ignored(tmp_path):
    hub = Hub()
    shared = SharedSounds(hub, tmp_path / "sounds.json")
    shared.take("ru", {"sounds": {"ru": True}, "chime": "Chime 3", "volume": 50, "at": 2_000})
    # an old request (left in Firebase) arriving later doesn't undo the newer one
    assert shared.take("ru", {"sounds": {"ru": False}, "at": 1_000}) is False
    assert hub.get("sounds/ru")["sounds"] == {"ru": True}
    assert shared.take("ru", {"sounds": {"ru": True}, "chime": "Chime 3", "volume": 50, "at": 2_000}) is False
    assert shared.take("ru", {"sounds": {"ru": False}, "volume": 25, "at": 3_000}) is True
    assert hub.get("sounds/ru") == {"sounds": {"ru": False}, "chime": "Chime 3", "volume": 25, "at": 3_000}


def test_a_change_without_a_time_is_stamped_now(tmp_path):
    shared = SharedSounds(Hub(), tmp_path / "sounds.json")
    before = int(time.time() * 1000)
    assert shared.take("newsroom", {"sound": True}) is True
    assert shared.get("newsroom")["at"] >= before


def test_a_broken_file_starts_empty(tmp_path):
    path = tmp_path / "sounds.json"
    path.write_text("{not json")
    hub = Hub()
    SharedSounds(hub, path).publish()
    assert hub.get("sounds") is None


def test_describe_for_the_log():
    assert describe(HOD) == "off: fm, lhr20, Chime 1, 50%"
    assert describe({"sound": False, "chime": "Ding", "volume": 0}) == "off, Ding, 0%"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _serve(tmp_path, hub, shared):
    from webscan.local_server import LocalServer

    port = _free_port()
    server = LocalServer(hub, tmp_path, port, 0.05, lambda client, sym: None, on_sounds=shared.take)
    hub.add_sink(server)
    server.start()
    return server, port


def _connect(port):
    from websockets.sync.client import connect

    for _ in range(100):
        try:
            return connect(f"ws://127.0.0.1:{port}/ws", user_agent_header="Mozilla/5.0 Chrome/131 Dia/1.2")
        except OSError:
            time.sleep(0.05)
    raise AssertionError("the local server didn't start")


def _patches(ws, secs):
    """Every change the page is sent for *secs*."""
    got = {}
    deadline = time.time() + secs
    while time.time() < deadline:
        try:
            msg = json.loads(ws.recv(timeout=max(0.01, deadline - time.time())))
        except TimeoutError:
            break
        if msg["t"] == "p":
            got.update(msg["d"])
    return got


def test_a_page_gets_the_settings_and_sends_its_changes(tmp_path):
    hub = Hub()
    shared = SharedSounds(hub, tmp_path / "sounds.json")
    shared.take("hod", HOD)
    server, port = _serve(tmp_path, hub, shared)
    try:
        ws = _connect(port)
        with ws:
            ws.send(json.dumps({"t": "hi", "v": 1}))
            first = json.loads(ws.recv(timeout=5))
            assert first["t"] == "s" and first["d"]["sounds"]["hod"] == HOD
            ws.send(json.dumps({"t": "b", "id": "ru", "d": {"sounds": {"ru": False}, "chime": "Chime 1",
                                                              "volume": 25, "at": 5_000}}))
            # the change comes back to every page, this one included
            got = None
            deadline = time.time() + 5
            while time.time() < deadline and got is None:
                msg = json.loads(ws.recv(timeout=5))
                if msg["t"] == "p":
                    got = msg["d"].get("sounds/ru")
            assert got == {"sounds": {"ru": False}, "chime": "Chime 1", "volume": 25, "at": 5_000}
            ws.send(json.dumps(["not", "a", "message"]))       # ignored, the page stays connected
            ws.send(json.dumps({"t": "b", "id": "gainers", "d": {"chime": "Ding"}}))
    finally:
        server.stop()
    assert shared.get("ru")["volume"] == 25
    assert shared.get("gainers") is None


def test_a_page_opened_before_the_update_gets_no_alerts_until_reloaded(tmp_path):
    """Its code chimes by its own settings (the Claude app's page, 2026-12-08), so it's
    sent no alert rows; everything else still reaches it."""
    hub = Hub()
    hub.set("hod/1-000001", {"s": "OLD", "st": "fm"})
    hub.set("gainers/ABC", {"p": 1.0})
    shared = SharedSounds(hub, tmp_path / "sounds.json")
    server, port = _serve(tmp_path, hub, shared)
    try:
        old, new = _connect(port), _connect(port)
        with old, new:
            new.send(json.dumps({"t": "hi", "v": 1}))
            old.send(json.dumps({"t": "q", "s": "ABC"}))           # old code's first message
            doc_old = json.loads(old.recv(timeout=5))["d"]
            doc_new = json.loads(new.recv(timeout=5))["d"]
            assert "hod" not in doc_old and doc_old["gainers"] == {"ABC": {"p": 1.0}}
            assert doc_new["hod"] == {"1-000001": {"s": "OLD", "st": "fm"}}
            hub.set("hod/2-000002", {"s": "NEW", "st": "sq5"}, urgent=True)
            hub.set("news/x", {"h": "headline"}, urgent=True)
            hub.set("gainers/ABC/p", 1.5, urgent=True)
            got_old, got_new = _patches(old, 0.6), _patches(new, 0.3)
            assert got_old == {"gainers/ABC/p": 1.5}
            assert got_new["hod/2-000002"] == {"s": "NEW", "st": "sq5"} and "news/x" in got_new
            # a hello that comes late (a slow page) still brings it everything
            old.send(json.dumps({"t": "hi", "v": 1}))
            again = json.loads(old.recv(timeout=5))
            assert again["t"] == "s" and "2-000002" in again["d"]["hod"]
    finally:
        server.stop()


def test_an_older_page_version_is_out_of_date():
    from webscan.local_server import _hello, held_back

    assert _hello('{"t": "hi", "v": 1}') and not _hello('{"t": "hi", "v": 0}') and not _hello('{"t": "hi"}')
    assert not _hello(None) and not _hello("junk") and not _hello('{"t": "q", "s": "A"}')
    assert held_back("hod") and held_back("ru/1-2") and held_back("news/abc")
    assert not held_back("gainers/ABC/p") and not held_back("sounds/hod") and not held_back("halts/X")


def test_browser_names_for_the_log():
    from webscan.local_server import browser_name

    assert browser_name("Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 Claude/1.0 Chrome/138 Electron/37 Safari/537.36") \
        == "Claude app"
    assert browser_name("Mozilla/5.0 AppleWebKit/537.36 Chrome/142.0 Safari/537.36 Dia/1.5") == "Dia"
    assert browser_name("Mozilla/5.0 Chrome/142.0 Safari/537.36 Edg/142.0") == "Edge"
    assert browser_name("") == "unknown browser"


def test_firebase_site_changes_reach_the_shared_settings():
    from webscan.firebase import FirebaseSink

    got: list[tuple[str, object]] = []
    sink = FirebaseSink(Hub(), rtdb=None, on_sounds=lambda panel, data: got.append((panel, data)))
    # the stream's first event: every panel's last request
    sink._on_sounds_event("put", "/", {"hod": {"chime": "Ding", "at": 1}, "ru": {"volume": 10, "at": 2}})
    sink._on_sounds_event("put", "/ru", {"volume": 20, "at": 3})
    sink._on_sounds_event("put", "/ru", None)                  # a removed request changes nothing
    sink._on_sounds_event("patch", "/ru/volume", 30)            # pages write whole settings; partial ignored
    assert got == [("hod", {"chime": "Ding", "at": 1}), ("ru", {"volume": 10, "at": 2}),
                   ("ru", {"volume": 20, "at": 3})]


def test_alert_lags_times_only_new_alerts():
    from webscan.local_server import alert_lags
    batch = {
        "hod/0000000001000-000001": {"t": 1000, "s": "ABC", "st": "sq10"},
        "ru/0000000001500-000002": {"t": 1500, "s": "XYZ", "st": "ru"},
        "ru/0000000001500-000002/p": 1.5,          # a field update, not a new alert
        "hod/0000000000900-000003": None,          # an alert dropped off the end
        "gainers/ABC": {"t": 900},
    }
    assert alert_lags(batch, 1, now_ms=2000) == [1000, 500]


def test_halts_keep_their_kinds_and_the_seconds_before_resuming():
    got = clean("halts", {"sounds": {"up": True, "down": False, "other": False, "fm": True},
                          "chime": "Ding", "volume": 50, "lead": 12.6, "at": 9})
    assert got == {"sounds": {"up": True, "down": False, "other": False}, "chime": "Ding", "volume": 50,
                   "lead": 13, "at": 9}
    assert clean("halts", {"lead": 5_000})["lead"] == 600
    assert clean("halts", {"lead": -4})["lead"] == 0
    assert clean("halts", {"lead": True}) is None                # a bool isn't seconds
    assert "lead" not in clean("hod", {"lead": 10, "volume": 5})  # only Halts has it
    assert describe(got) == "off: down, other, Ding, 50%, 13 s before"

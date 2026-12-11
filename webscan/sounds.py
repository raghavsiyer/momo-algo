"""
webscan/sounds.py

The alert sounds chosen in the bell menus, kept by the engine so every page
plays the same ones. Each page used to keep its own in its browser's storage,
so any other page showing the scanners (another browser, a tab left open, a
popped-out panel, the Firebase site) chimed by its own settings; and since
alerts sound in hidden tabs too (2026-12-07), every open page is heard. On
2026-12-08 the user's page in Dia had Running Up off and Chime 1, while a page
left open in the Claude app still had every strategy on with Chime 3.

Saved in ``~/.scalpfeed/webscan-sounds.json`` and sent to the pages at
``sounds/<panel>``:

    {"hod": {"sounds": {"fm": false, "52w": true, ...}, "chime": "Chime 1", "volume": 50, "at": 1765...},
     "ru": {"sounds": {"ru": false}, ...},
     "newsroom": {"sound": false, "chime": "Ding", "volume": 50, "at": ...}}

A page sends a panel's settings when they're changed in its bell menu (on this
PC as ``{"t": "b", "id": "hod", "d": {...}}`` on the WebSocket, from the
Firebase site at ``requests/sounds/<panel>``). The newest wins, by ``at`` (the
page's clock, ms), so an old request left in Firebase can't undo a later change
when the engine starts again.
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from pathlib import Path
from typing import Any, Optional

from webscan.hub import Hub
from webscan.settings import HOD_STRATEGIES, RUNUP_STRATEGIES, SCALPFEED_DIR

logger = logging.getLogger(__name__)

SOUNDS_PATH = SCALPFEED_DIR / "webscan-sounds.json"

# panel -> the strategy codes its bell menu lists (the News Room has one switch, "sound").
PANELS: dict[str, tuple[str, ...]] = {
    "hod": tuple(HOD_STRATEGIES),
    "ru": tuple(RUNUP_STRATEGIES),
    "newsroom": (),
    # Halts' resumption alerts: halted up / down / other, plus "lead", the seconds
    # before the resumption that the chime goes off (halts.js, 2026-12-10).
    "halts": ("up", "down", "other"),
}
MAX_CHIME_CHARS = 24
MAX_LEAD_SECS = 600


def clean(panel: str, data: Any) -> Optional[dict]:
    """*data* as a panel's sound settings, with anything unknown or malformed left
    out; None when *panel* isn't one or nothing usable is left."""
    codes = PANELS.get(panel)
    if codes is None or not isinstance(data, dict):
        return None
    out: dict[str, Any] = {}
    sounds = data.get("sounds")
    if codes and isinstance(sounds, dict):
        kept = {code: on for code, on in sounds.items() if code in codes and isinstance(on, bool)}
        if kept:
            out["sounds"] = kept
    if not codes and isinstance(data.get("sound"), bool):
        out["sound"] = data["sound"]
    chime = data.get("chime")
    if isinstance(chime, str) and 0 < len(chime) <= MAX_CHIME_CHARS:
        out["chime"] = chime
    volume = data.get("volume")
    if isinstance(volume, (int, float)) and not isinstance(volume, bool) and math.isfinite(volume):
        out["volume"] = max(0, min(100, round(volume)))
    lead = data.get("lead")
    if panel == "halts" and isinstance(lead, (int, float)) and not isinstance(lead, bool) and math.isfinite(lead):
        out["lead"] = max(0, min(MAX_LEAD_SECS, round(lead)))
    if not out:
        return None
    at = data.get("at")
    if isinstance(at, (int, float)) and not isinstance(at, bool) and math.isfinite(at) and at > 0:
        out["at"] = int(at)
    return out


class SharedSounds:
    def __init__(self, hub: Hub, path: Path = SOUNDS_PATH) -> None:
        self._hub = hub
        self._path = path
        self._lock = threading.Lock()
        self._known: dict[str, dict] = {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            data = {}
        if isinstance(data, dict):
            for panel, value in data.items():
                kept = clean(panel, value)
                if kept is not None:
                    self._known[panel] = kept

    def publish(self) -> None:
        """Put the saved settings in the hub's document (before the pages connect)."""
        with self._lock:
            known = dict(self._known)
        for panel, value in known.items():
            self._hub.set(f"sounds/{panel}", value)

    def get(self, panel: str) -> Optional[dict]:
        with self._lock:
            value = self._known.get(panel)
            return dict(value) if value is not None else None

    def take(self, panel: str, data: Any) -> bool:
        """A page's new settings for *panel*: saved and sent to every page, unless
        they're malformed or older than what's kept. True when they were taken."""
        new = clean(panel, data)
        if new is None:
            logger.debug("[webscan:sounds] ignored %s: %r", panel, data)
            return False
        new.setdefault("at", int(time.time() * 1000))
        with self._lock:
            have = self._known.get(panel) or {}
            if new["at"] < have.get("at", 0):
                return False
            merged = {**have, **new}
            if merged == have:
                return False
            self._known[panel] = merged
            text = json.dumps(self._known, indent=1, sort_keys=True)
        self._save(text)
        self._hub.set(f"sounds/{panel}", merged, urgent=True)
        logger.info("[webscan:sounds] %s: %s", panel, describe(merged))
        return True

    def _save(self, text: str) -> None:
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(text, encoding="utf-8")
            tmp.replace(self._path)
        except OSError as exc:
            logger.warning("[webscan:sounds] couldn't save %s: %s", self._path, exc)


def describe(value: dict) -> str:
    """For the log: what's off, the chime and the volume."""
    parts = []
    if "sounds" in value:
        off = [code for code, on in value["sounds"].items() if not on]
        parts.append("all on" if not off else "off: " + ", ".join(off))
    if "sound" in value:
        parts.append("on" if value["sound"] else "off")
    if "chime" in value:
        parts.append(value["chime"])
    if "volume" in value:
        parts.append(f"{value['volume']}%")
    if "lead" in value:
        parts.append(f"{value['lead']} s before")
    return ", ".join(parts)

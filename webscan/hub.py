"""
webscan/hub.py

The document the page shows, kept as one JSON tree, and the changes each
destination (the local WebSocket, Firebase) hasn't sent yet.

Changes are paths, as Firebase's multi-path updates take them:
``{"gainers/ABCD/p": 1.23, "hod/1733...-000001": {...}}``; ``None``
deletes. A destination's pending changes never hold a path and one of its
ancestors at once (Firebase refuses that): a change under a pending
ancestor is written into the ancestor's value, and a change to an
ancestor replaces the pending changes under it.
"""

from __future__ import annotations

import copy
import threading
from typing import Any, Callable, Iterable, Optional


def apply_path(tree: dict, path: str, value: Any) -> None:
    """Set (or with None, delete) *path* inside *tree*."""
    parts = [p for p in path.split("/") if p]
    if not parts:
        return
    node = tree
    for part in parts[:-1]:
        child = node.get(part)
        if not isinstance(child, dict):
            if value is None:
                return
            child = node[part] = {}
        node = child
    if value is None:
        node.pop(parts[-1], None)
    else:
        node[parts[-1]] = copy.deepcopy(value)


class Pending:
    """Changes not yet sent, normalised so no path has a pending ancestor."""

    def __init__(self) -> None:
        self.items: dict[str, Any] = {}

    def set(self, path: str, value: Any) -> None:
        parts = path.split("/")
        for i in range(1, len(parts)):
            ancestor = "/".join(parts[:i])
            if ancestor in self.items:
                base = self.items[ancestor]
                if not isinstance(base, dict):
                    if value is None:
                        return
                    base = self.items[ancestor] = {}
                apply_path(base, "/".join(parts[i:]), value)
                return
        prefix = path + "/"
        for key in [k for k in self.items if k.startswith(prefix)]:
            del self.items[key]
        self.items[path] = copy.deepcopy(value)

    def take(self, keep: Optional[Callable[[str], bool]] = None) -> dict[str, Any]:
        """Remove and return the changes (those *keep* accepts, or all)."""
        if keep is None:
            out, self.items = self.items, {}
            return out
        out = {k: v for k, v in self.items.items() if keep(k)}
        for k in out:
            del self.items[k]
        return out

    def put_back(self, older: dict[str, Any]) -> None:
        """A send failed: its changes go back under anything newer."""
        newer, self.items = self.items, {}
        for k, v in older.items():
            self.set(k, v)
        for k, v in newer.items():
            self.set(k, v)


class Sink:
    """One destination. The hub fills ``pending``; the destination sends it."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.pending = Pending()
        self.wake = threading.Event()

    def take(self, keep: Optional[Callable[[str], bool]] = None) -> dict[str, Any]:
        with self.lock:
            return self.pending.take(keep)

    def put_back(self, older: dict[str, Any]) -> None:
        with self.lock:
            self.pending.put_back(older)


class Hub:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._doc: dict[str, Any] = {}
        self._sinks: list[Sink] = []

    def add_sink(self, sink: Sink) -> None:
        with self._lock:
            self._sinks.append(sink)

    def set(self, path: str, value: Any, urgent: bool = False) -> None:
        with self._lock:
            apply_path(self._doc, path, value)
            sinks = list(self._sinks)
        for sink in sinks:
            with sink.lock:
                sink.pending.set(path, value)
            if urgent:
                sink.wake.set()

    def set_many(self, changes: Iterable[tuple[str, Any]]) -> None:
        for path, value in changes:
            self.set(path, value)

    def get(self, path: str) -> Any:
        with self._lock:
            node: Any = self._doc
            for part in [p for p in path.split("/") if p]:
                if not isinstance(node, dict) or part not in node:
                    return None
                node = node[part]
            return copy.deepcopy(node)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._doc)

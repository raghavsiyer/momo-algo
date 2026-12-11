// The engine's document, as the transport delivers it, and who to tell when
// part of it changes. Listeners are per top-level key ("gainers", "hod", "ru",
// "quotes", "status", "day") and hear once per animation frame at most, except
// for the alert keys below.

// The keys whose listeners sound the alerts (scanner.js, news in newsroom.js),
// and the shared bell settings that decide which alerts sound ("sounds",
// webscan/sounds.py). They hear as soon as the transport's message is taken in,
// not at the next animation frame: a browser runs no frames at all in a
// background tab, so an alert waiting for one stayed silent until the tab was
// shown again, and a hidden page would have kept chiming by settings changed
// elsewhere. New alerts are few, so this costs nothing; the busy keys
// ("gainers", "quotes") still wait for a frame, and a hidden tab doesn't redraw them.
const ALERT_KEYS = new Set(["hod", "ru", "news", "sounds"]);

export class Store {
  constructor() {
    this.doc = {};
    this.listeners = new Map();   // key -> Set(fn(changedSubpaths))
    this.dirty = new Map();       // key -> Set(subpath)
    this.frame = 0;
    this.soon = false;            // an alert-key flush is queued
  }

  on(key, fn) {
    if (!this.listeners.has(key)) this.listeners.set(key, new Set());
    this.listeners.get(key).add(fn);
    return () => this.listeners.get(key).delete(fn);
  }

  get(key) {
    return this.doc[key];
  }

  load(doc) {
    const before = Object.keys(this.doc);
    this.doc = doc || {};
    for (const key of new Set([...before, ...Object.keys(this.doc)])) this.mark(key, "*");
  }

  apply(path, value) {
    const parts = path.split("/").filter(Boolean);
    if (!parts.length) return;
    let node = this.doc;
    for (let i = 0; i < parts.length - 1; i++) {
      const p = parts[i];
      if (typeof node[p] !== "object" || node[p] === null) {
        if (value === null || value === undefined) { this.mark(parts[0], parts.slice(1).join("/")); return; }
        node[p] = {};
      }
      node = node[p];
    }
    const last = parts[parts.length - 1];
    if (value === null || value === undefined) delete node[last];
    else node[last] = value;
    this.mark(parts[0], parts.length > 1 ? parts.slice(1).join("/") : "*");
  }

  mark(key, sub) {
    if (!this.dirty.has(key)) this.dirty.set(key, new Set());
    this.dirty.get(key).add(sub);
    if (ALERT_KEYS.has(key)) {
      // After the rest of this message is applied, so a batch is heard once.
      if (!this.soon) { this.soon = true; queueMicrotask(() => this.flush(ALERT_KEYS)); }
    } else if (!this.frame) {
      this.frame = requestAnimationFrame(() => this.flush());
    }
  }

  // Tells the listeners of every changed key, or of only those in *keys*.
  flush(keys = null) {
    if (keys) this.soon = false;
    else this.frame = 0;
    const dirty = new Map();
    for (const [key, subs] of this.dirty) if (!keys || keys.has(key)) dirty.set(key, subs);
    for (const key of dirty.keys()) this.dirty.delete(key);
    for (const [key, subs] of dirty) {
      for (const fn of this.listeners.get(key) || []) {
        try { fn(subs); } catch (err) { console.error(err); }
      }
    }
  }
}

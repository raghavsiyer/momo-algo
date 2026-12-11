// News Room: press releases, SEC filings and trading halts for small and micro
// caps, from free feeds (webscan/newsroom.py), oldest at the top and the newest
// at the bottom, as the reference shows. A $TICKER opens in the Stock Quote panel
// with the same link colour; a headline opens the release. Rows for Top Gainers
// stocks are highlighted. The bell is off unless turned on (the user doesn't want
// notification sounds); the sliders pick the sources and the market cap.
import * as fmt from "./format.js";
import { ICONS } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";
import { CHIMES, adoptShared, bellSettings, play } from "./sound.js";
import { CAP_CHOICES, SOURCES, health, ordered, roomState, shows, sourceChoice, sourceOn } from "./newsfeed.js";

const STALE_MS = 30_000;     // the engine writes a heartbeat every 10 s
const BOTTOM_PX = 24;        // this close to the bottom counts as at the bottom

export class NewsRoomPanel {
  constructor(app) {
    this.app = app;
    this.id = "newsroom";
    this.name = "News Room";
    this.prefs = loadPrefs("newsroom", {
      sound: false,
      chime: "Ding",
      volume: 50,
      sources: {},           // code -> true or false where changed from its default (newsfeed.sourceOn)
      maxCap: 2e9,
      link: "#d3e757",
    });
    this.rows = new Map();   // key -> element (items by id, day dividers by "d:<day>")
    this.seen = new Set();
    this.unseen = 0;         // shown while scrolled up, for the "N new" pill
    this.stick = true;       // following the newest at the bottom
    this.loadedAt = Date.now();
    this.started = false;
    this.gainersSig = "";

    const { el, title } = frame({ id: "newsroom", kind: "news", app });
    this.el = el;
    this.titleEl = title;

    const tools = document.createElement("div");
    tools.className = "nr-tools";
    this.bell = tool("Sound for new headlines", () => this.toggleMenu("bell"));
    this.sliders = tool("Sources and market cap", () => this.toggleMenu("sliders"));
    this.sliders.innerHTML = ICONS.sliders;
    const gap = document.createElement("span");
    gap.className = "nr-gap";
    tools.append(this.bell, this.sliders, gap, linkButton(app, this));
    this.tools = tools;

    this.list = document.createElement("div");
    this.list.className = "nr-list scroll";
    this.empty = document.createElement("div");
    this.empty.className = "nr-empty";
    this.pill = document.createElement("button");
    this.pill.className = "pill new nr-pill";
    this.pill.hidden = true;
    this.pill.onclick = () => this.toBottom();
    const body = document.createElement("div");
    body.className = "nr-body";
    body.append(this.list, this.empty, this.pill);
    el.append(tools, body);

    this.list.addEventListener("scroll", () => {
      this.stick = this.atBottom();
      if (this.stick && this.unseen) { this.unseen = 0; this.paintPill(); }
    });
    // Attached, moved or resized by the layout: still at the bottom if it was.
    new ResizeObserver(() => { if (this.stick) this.toBottom(); }).observe(this.list);
    this.list.addEventListener("click", (ev) => {
      const sym = ev.target.closest("[data-sym]")?.dataset.sym;
      if (sym) this.app.openSymbol(this, sym);
    });

    app.store.on("news", () => this.render());
    app.store.on("newsDenied", () => this.render());
    app.store.on("newsSrc", () => {
      if (this.menuKind === "sliders") this.fillSliders();
      this.paintTitle();
    });
    app.store.on("gainers", () => {
      const sig = Object.keys(this.app.store.get("gainers") || {}).sort().join(" ");
      if (sig !== this.gainersSig) { this.gainersSig = sig; this.render(); }
    });
    app.store.on("status", () => this.paintTitle());
    // The bell settings every page shares (sound.js, webscan/sounds.py).
    app.store.on("sounds", () => {
      const changed = adoptShared(this.prefs, this.app.store.get("sounds")?.newsroom);
      this.savePrefs();
      if (!changed) return;
      this.paintBell();
      if (this.menuKind === "bell") this.fillBell();
    });
    app.transport.onState(() => this.paintTitle());
    setInterval(() => this.paintTitle(), 5_000);
    this.paintBell();
    this.paintTitle();
    this.render();
  }

  title() { return this.name; }
  savePrefs() { savePrefs("newsroom", this.prefs); }

  // The bell menu changed: saved here and sent to the engine for every page.
  shareBell() {
    this.app.transport.shareSounds("newsroom", bellSettings(this.prefs));
    this.savePrefs();
  }

  // Online while the engine is running and reachable and has a News Room; it needs
  // neither IBKR nor tastytrade. Also brings the empty note up to date.
  state() {
    const s = this.app.store.get("status");
    const up = this.app.transport.connected && s && s.on === 1 && !(s.ts && Date.now() - s.ts > STALE_MS);
    return roomState({ up, sources: this.app.store.get("newsSrc"), waitedMs: Date.now() - this.loadedAt });
  }

  paintTitle() {
    const state = this.state();
    const word = { down: "offline", none: "off" }[state] || "online";
    this.titleEl.textContent = `${this.name} - ${word}`;
    this.titleEl.title = state === "down" ? (this.app.problem() || "The scanner engine isn't running")
      : state === "none" ? "The scanner running now has no News Room; restart it" : "";
    if (this.lastCounts) this.paintEmpty(...this.lastCounts);
  }

  // -- the list ------------------------------------------------------------------------

  hot() {
    return new Set(Object.keys(this.app.store.get("gainers") || {}));
  }

  // Top Gainers and every Stock Quote panel's symbol: their news shows at any market cap.
  watched(hot) {
    const out = new Set(hot);
    for (const p of this.app.panels.values()) if (p.show && p.prefs?.symbol) out.add(p.prefs.symbol);
    return out;
  }

  render() {
    const news = this.app.store.get("news") || {};
    const hot = this.hot();
    const opts = { sources: this.prefs.sources, maxCap: Number(this.prefs.maxCap) || 0, watched: this.watched(hot) };
    const specs = [];
    let day = "";
    let fresh = 0;
    let chime = false;
    for (const [id, it] of ordered(news)) {
      const isNew = !this.seen.has(id);
      if (isNew) this.seen.add(id);
      if (!shows(it, opts)) continue;
      const d = fmt.shownDay(it.ms);
      if (d !== day) {
        day = d;
        specs.push({ key: `d:${d}`, ms: it.ms });
      }
      specs.push({ key: id, it });
      if (isNew && this.started) {
        fresh += 1;
        // Only what reached the engine after this page opened, and wasn't already out when first seen.
        if (!it.b && (it.a || it.ms) > this.loadedAt - 3000) chime = true;
      }
    }

    const keep = new Set(specs.map((s) => s.key));
    for (const [key, el] of this.rows) if (!keep.has(key)) { el.remove(); this.rows.delete(key); }
    let prev = null;
    for (const spec of specs) {
      let el = this.rows.get(spec.key);
      if (!el) { el = document.createElement("div"); this.rows.set(spec.key, el); }
      const sig = spec.it ? JSON.stringify(spec.it) : spec.key;
      if (el.dataset.sig !== sig) {
        el.dataset.sig = sig;
        if (spec.it) this.paintRow(el, spec.it); else this.paintDay(el, spec.ms);
      }
      const want = prev ? prev.nextSibling : this.list.firstChild;
      if (want !== el) this.list.insertBefore(el, want);
      prev = el;
    }
    for (const el of this.rows.values()) {
      if (el.dataset.t !== undefined) el.classList.toggle("hot", el.dataset.t.split(" ").some((t) => hot.has(t)));
    }

    this.paintEmpty(specs.length, Object.keys(news).length);
    if (this.stick) this.toBottom();
    else if (fresh) { this.unseen += fresh; this.paintPill(); }
    if (chime && this.prefs.sound) play(this.prefs.chime, this.volume());
    this.started = true;
  }

  paintRow(el, it) {
    el.className = `nr-row${it.k ? ` ${it.k}` : ""}`;
    el.dataset.t = (it.t || []).join(" ");
    const tickers = (it.t || []).map((t) => `<span class="nr-tk" data-sym="${esc(t)}">$${esc(t)}</span>`).join(" ");
    let text = esc(it.h);
    if (it.k === "halt" && it.r) text += ` · resumption ${fmt.hm(it.r)}`;
    const url = /^https?:\/\//.test(it.u || "") ? it.u : "";
    const head = url
      ? `<a class="nr-h" href="${esc(url)}" target="_blank" rel="noopener noreferrer">${text}</a>`
      : `<span class="nr-h">${text}</span>`;
    const source = SOURCES[it.s] || it.s || "";
    const when = `${source}${it.f ? ` · Form ${it.f}` : ""} · ${fmt.stamp(it.ms)}`;
    el.innerHTML = `<div class="nr-text">${tickers} ${head}</div><div class="nr-time" title="${esc(when)}">${fmt.hm(it.ms)}</div>`;
  }

  paintDay(el, ms) {
    el.className = "nr-day";
    delete el.dataset.t;
    el.textContent = fmt.dayLabel(ms);
  }

  paintEmpty(shown, total) {
    this.lastCounts = [shown, total];
    let note = "";
    if (!shown) {
      if (!total && this.state() === "none") {
        note = "The scanner running now has no News Room: it was started before the News Room " +
          "was added (or it's turned off). Restart it: close the Momo Scanner window, then " +
          "double-click the shortcut.";
      } else if (this.app.store.get("newsDenied")) {
        note = "The database doesn't share the News Room yet: its rules need deploying " +
          "(firebase deploy --only database).";
      } else if (!total) note = "Waiting for news…";
      else note = "No news for the sources and market cap chosen (the sliders button).";
    }
    this.empty.textContent = note;
    this.empty.hidden = !note;
  }

  atBottom() {
    return this.list.scrollHeight - this.list.scrollTop - this.list.clientHeight < BOTTOM_PX;
  }

  toBottom() {
    this.list.scrollTop = this.list.scrollHeight;
    this.stick = true;
    this.unseen = 0;
    this.paintPill();
  }

  paintPill() {
    this.pill.hidden = !this.unseen;
    this.pill.textContent = `${this.unseen} new`;
  }

  // -- the bell and the sliders --------------------------------------------------------------

  paintBell() {
    this.bell.innerHTML = this.prefs.sound ? ICONS.bell : ICONS.bellOff;
    this.bell.classList.toggle("on", !!this.prefs.sound);
  }

  volume() {
    const v = Number(this.prefs.volume);
    return Number.isFinite(v) ? Math.max(0, Math.min(100, v)) / 100 : 0.5;
  }

  toggleMenu(kind) {
    const same = this.menuKind === kind;
    this.closeMenu();
    if (same) return;
    const menu = document.createElement("div");
    menu.className = "bellmenu nr-menu";
    menu.addEventListener("mousedown", (e) => e.stopPropagation());
    this.menu = menu;
    this.menuKind = kind;
    if (kind === "bell") this.fillBell(); else this.fillSliders();
    this.tools.after(menu);
    const btn = kind === "bell" ? this.bell : this.sliders;
    btn.classList.add("open");
    this.outside = (e) => { if (!menu.contains(e.target) && !btn.contains(e.target)) this.closeMenu(); };
    setTimeout(() => document.addEventListener("mousedown", this.outside), 0);
  }

  closeMenu() {
    this.menu?.remove();
    this.menu = null;
    this.menuKind = null;
    this.bell.classList.remove("open");
    this.sliders.classList.remove("open");
    if (this.outside) document.removeEventListener("mousedown", this.outside);
  }

  fillBell() {
    const menu = this.menu;
    menu.replaceChildren();
    const on = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.checked = !!this.prefs.sound;
    box.onchange = () => { this.prefs.sound = box.checked; this.shareBell(); this.paintBell(); };
    on.append(box, document.createTextNode("Sound for new headlines"));
    const chime = document.createElement("label");
    chime.className = "nr-chime";
    const pick = document.createElement("select");
    for (const name of Object.keys(CHIMES)) pick.add(new Option(name, name, false, name === this.prefs.chime));
    pick.onchange = () => { this.prefs.chime = pick.value; this.shareBell(); play(pick.value, this.volume()); };
    chime.append(document.createTextNode("Chime"), pick);
    const vol = document.createElement("div");
    vol.className = "volume";
    vol.innerHTML = `${ICONS.speaker}<input type="range" min="0" max="100" step="5" aria-label="News volume"><span class="vol-n"></span>`;
    const slider = vol.querySelector("input");
    const shown = vol.querySelector(".vol-n");
    slider.value = String(Math.round(this.volume() * 100));
    shown.textContent = `${slider.value}%`;
    slider.oninput = () => { this.prefs.volume = Number(slider.value); shown.textContent = `${slider.value}%`; this.savePrefs(); };
    slider.onchange = () => { this.shareBell(); play(this.prefs.chime, this.volume()); };
    menu.append(on, chime, vol);
  }

  fillSliders() {
    const menu = this.menu;
    if (!menu) return;
    menu.replaceChildren();
    const head = (text) => {
      const h = document.createElement("div");
      h.className = "nr-mhead";
      h.textContent = text;
      menu.appendChild(h);
    };
    head("Sources");
    const status = this.app.store.get("newsSrc") || {};
    const counts = {};
    for (const it of Object.values(this.app.store.get("news") || {})) counts[it.s] = (counts[it.s] || 0) + 1;
    for (const [code, name] of Object.entries(SOURCES)) {
      const src = status[code];
      const state = health(src);
      const label = document.createElement("label");
      const box = document.createElement("input");
      box.type = "checkbox";
      box.checked = sourceOn(this.prefs.sources, code);
      box.onchange = () => {
        this.prefs.sources = { ...this.prefs.sources, [code]: sourceChoice(code, box.checked) };
        this.savePrefs();
        this.render();
      };
      const dot = document.createElement("span");
      dot.className = `nr-dot ${state}`;
      dot.title = { ok: "Working", bad: `Failing: ${src?.e || ""}`, off: src?.e || "Off", wait: "Not heard from yet" }[state];
      const nm = document.createElement("span");
      nm.className = "nr-src";
      nm.textContent = name;
      const n = document.createElement("span");
      n.className = "nr-n";
      n.textContent = counts[code] ? String(counts[code]) : "";
      label.append(box, dot, nm, n);
      menu.appendChild(label);
      if ((state === "bad" || state === "off") && src?.e) {
        const note = document.createElement("div");
        note.className = "nr-note";
        note.textContent = src.e;
        menu.appendChild(note);
      }
    }
    menu.appendChild(document.createElement("hr"));
    head("Market cap");
    const group = `nr-cap-${Math.random().toString(36).slice(2, 8)}`;
    for (const [cap, text] of CAP_CHOICES) {
      const label = document.createElement("label");
      const radio = document.createElement("input");
      radio.type = "radio";
      radio.name = group;
      radio.checked = (Number(this.prefs.maxCap) || 0) === cap;
      radio.onchange = () => { this.prefs.maxCap = cap; this.savePrefs(); this.render(); };
      label.append(radio, document.createTextNode(text));
      menu.appendChild(label);
    }
    const note = document.createElement("div");
    note.className = "nr-note plain";
    note.textContent = "Top Gainers and Stock Quote symbols show at any size.";
    menu.appendChild(note);
  }
}

function tool(title, onclick) {
  const b = document.createElement("button");
  b.className = "nr-tool";
  b.title = title;
  b.onclick = (ev) => { ev.stopPropagation(); onclick(); };
  return b;
}

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

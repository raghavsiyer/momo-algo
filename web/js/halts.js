// Halts: a watchlist of the stocks halted right now, newest halt first, from
// Nasdaq Trader's halt feed (the engine's halts/<key>, webscan/halts.py). As on
// the 5 Pillars Scan, a stock shows only while it qualifies: it's on from its
// halt and leaves when it trades again (the engine decides, from its prints).
// Regular hours only (09:30-16:00 ET); a halt from before 09:30 still on then
// shows from 09:30. No sound and no highlight when one joins; the bell chimes a set
// number of seconds before a halt resumes (halted up only, unless others are ticked).
// Each row: the ticker green when a volatility pause was halted up, red when
// down, the normal colour for news and other halts; the halt time; the resume
// time (Nasdaq's posted time, else "~" the expected end of a volatility pause),
// with a countdown once it's 60 s or less away; then the standard columns.
// Times are Pacific, as everywhere on the page.
import * as fmt from "./format.js";
import { cell } from "./colors.js";
import { ICONS, flame } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";
import { adoptShared, bellSettings, leadSecs, MAX_LEAD_SECS, play, schedule } from "./sound.js";
import { closeBellMenu, toggleBellMenu } from "./bellmenu.js";
import { COLUMN_TITLES, draggableHeader, movedShown, ordered, upgraded, visible } from "./columns.js";
import { columnsMenu } from "./colmenu.js";
import { resizableColumns } from "./colwidths.js";
import { column } from "./gainers.js";

export const COUNTDOWN_MS = 60_000;

// [key, header, width px, sortable]; drag a header to move its column (columns.js).
export const COLUMNS = [
  ["sym", "Ticker", 62, true], ["t", "Halt Time", 82, true], ["r", "Resume Time", 116, true],
  ["p", "Price", 49, true], ["v", "Volume", 62, true], ["f", "Float", 52, true],
  ["rd", "RVOL (D)", 90, true], ["tm", "Trades/min", 58, true],
  ["dv", "Dollar Volume", 66, true], ["tt", "Total Trades", 62, true],
  ["r5", "RVOL (5m)", 80, true], ["g", "Gap(%)", 61, true],
  ["c", "Change (%)", 69, true], ["ap", "ATRP (%)", 62, true], ["pad", "", 34, false],
].map(column);

// "up", "down" or "" (news and other halts, or a pause whose direction isn't known).
export function haltSide(row) {
  return row.d > 0 ? "up" : row.d < 0 ? "down" : "";
}

// What the Resume Time column shows: *at* the time (Nasdaq's posted one, else the
// expected end of a volatility pause, *expected* true), and *left* whole seconds to
// it while that's 60 or less (else null).
export function resumeTime(row, now = Date.now()) {
  const at = row.r || row.er || 0;
  let left = null;
  if (at) {
    const ms = at - now;
    if (ms > 0 && ms <= COUNTDOWN_MS) left = Math.ceil(ms / 1000);
  }
  return { at, expected: !row.r && !!row.er, left };
}

// 0:42, 1:00
export function countdown(secs) {
  return `${Math.floor(secs / 60)}:${String(secs % 60).padStart(2, "0")}`;
}

const etClock = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", weekday: "short", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

// Whether it's 09:30-16:00 ET on a weekday (holidays not known).
export function regularHours(now = Date.now()) {
  const p = Object.fromEntries(etClock.formatToParts(new Date(now)).map((x) => [x.type, x.value]));
  if (p.weekday === "Sat" || p.weekday === "Sun") return false;
  const minutes = Number(p.hour) * 60 + Number(p.minute);
  return minutes >= 570 && minutes < 960;
}

function esc(text) {
  return String(text ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
}

const TEXT_SORT = new Set(["sym"]);

// Resumption alerts (the user, 2026-12-10: "by default, just keep alerts for halt up
// checked", and "how long before the resumption (in seconds) the alert goes off").
export const ALERT_KINDS = { up: "Halted Up", down: "Halted Down", other: "Other Halts (news, direction not known)" };
export const DEFAULT_LEAD_SECS = 10;
const AHEAD_MS = 90_000;      // put on the audio clock this far ahead (timers slow in a hidden tab)
const LATE_MS = 2_000;        // a resumption this far past gets no chime (page opened late)

export function alertKind(row) {
  return haltSide(row) || "other";
}

// Chimes each halt once per resume time, *lead* seconds before it: played now when due,
// or scheduled on the audio clock when within AHEAD_MS; a scheduled one is called off if
// its halt leaves, its time moves (an extension: it chimes again for the new time) or
// its kind is switched off. *playFn* and *scheduleFn* are sound.js's play and schedule.
export class ResumeAlarms {
  constructor(playFn = play, scheduleFn = schedule) {
    this.play = playFn;
    this.schedule = scheduleFn;
    this.chimed = new Map();      // "key@at" -> at
    this.scheduled = new Map();   // "key@at" -> handle
  }

  check(data, prefs, volume, now = Date.now()) {
    const lead = leadSecs(prefs.lead ?? DEFAULT_LEAD_SECS) * 1000;
    const live = new Set();
    for (const [key, row] of Object.entries(data || {})) {
      if (!prefs.sounds?.[alertKind(row)]) continue;
      const at = resumeTime(row, now).at;
      if (!at || now > at + LATE_MS) continue;
      const id = `${key}@${at}`, fireAt = at - lead;
      live.add(id);
      if (this.chimed.has(id)) continue;
      if (this.scheduled.has(id)) {
        if (fireAt <= now) { this.scheduled.delete(id); this.chimed.set(id, at); }   // it played
        continue;
      }
      if (fireAt <= now) { this.play(prefs.chime, volume); this.chimed.set(id, at); continue; }
      if (fireAt - now <= AHEAD_MS) {
        const handle = this.schedule(prefs.chime, volume, fireAt);
        if (handle) this.scheduled.set(id, handle);
      }
    }
    for (const [id, handle] of this.scheduled) if (!live.has(id)) { handle.cancel(); this.scheduled.delete(id); }
    for (const [id, at] of this.chimed) if (at < now - 600_000) this.chimed.delete(id);
  }

  // The settings changed: what's scheduled and not yet played is called off, and
  // scheduled again (with the new chime, volume and seconds) at the next check.
  reset(now = Date.now()) {
    for (const [id, handle] of this.scheduled) {
      if (handle.at <= now) this.chimed.set(id, handle.at);   // already played
      else handle.cancel();
    }
    this.scheduled.clear();
  }
}

export class HaltsPanel {
  constructor(app) {
    this.app = app;
    this.id = "halts";
    this.name = "Halts";
    this.prefs = loadPrefs("halts", {
      sort: "t", desc: true, link: "#d3e757",
      sounds: { up: true, down: false, other: false }, chime: "Ding", volume: 50, lead: DEFAULT_LEAD_SECS,
    });
    this.strategies = ALERT_KINDS;
    this.alarms = new ResumeAlarms();
    if (!COLUMNS.some((c) => c.sortable && c.key === this.prefs.sort)) {
      this.prefs.sort = "t";         // sorted on a column since dropped (Resume Price)
      this.prefs.desc = true;
    }
    this.rows = new Map();           // halt key -> tr

    const { el, bar, title } = frame({ id: this.id, kind: "gainers", app });
    el.classList.add("haltspanel");
    this.el = el;
    this.titleEl = title;
    const wrap = document.createElement("div");
    wrap.className = "tablewrap scroll";
    this.hovering = false;
    this.frozen = null;
    wrap.addEventListener("mouseenter", () => { this.hovering = true; });
    wrap.addEventListener("mouseleave", () => { this.hovering = false; this.frozen = null; this.render(); });
    const table = document.createElement("table");
    table.className = "grid";
    this.colgroup = document.createElement("colgroup");
    this.head = document.createElement("tr");
    if (upgraded(this.prefs)) this.savePrefs();
    this.layoutColumns();
    draggableHeader(this.head, (key, to) => {
      this.prefs.cols = movedShown(this.columnList(), this.prefs.hidden, key, to);
      this.savePrefs();
      this.layoutColumns();
      this.render(true);
    });
    columnsMenu(this, bar);
    const thead = document.createElement("thead");
    thead.appendChild(this.head);
    this.tbody = document.createElement("tbody");
    table.append(this.colgroup, thead, this.tbody);
    this.note = document.createElement("div");
    this.note.className = "tg-empty";
    this.note.hidden = true;
    wrap.append(table, this.note);
    resizableColumns(table, this.prefs, () => this.savePrefs());   // drag the lines between headers (colwidths.js)
    this.bell = document.createElement("button");
    this.bell.className = "hbtn bell";
    this.bell.onclick = (ev) => { ev.stopPropagation(); toggleBellMenu(this); };
    const btns = document.createElement("div");
    btns.className = "hbtns";
    btns.append(this.bell, linkButton(app, this));
    el.append(wrap, btns);
    this.btns = btns;
    this.paintBell();
    app.store.on("sounds", () => this.takeShared());
    // Checked every second; a chime due within 90 s also goes on the audio clock, which
    // keeps time when a hidden tab's timers are slowed.
    setInterval(() => this.alarms.check(app.store.get("halts"), this.prefs, this.volume()), 1_000);

    this.tbody.addEventListener("click", (ev) => {
      const sym = ev.target.closest("[data-sym]")?.dataset.sym;
      if (sym) app.openSymbol(this, sym);
    });
    app.store.on("halts", () => this.render());
    app.store.on("haltsDenied", () => this.render());
    app.store.on("status", () => this.paintTitle());
    app.transport.onState(() => this.paintTitle());
    setInterval(() => this.render(), 1_000);          // the countdowns, and flames as they age
    setInterval(() => this.paintTitle(), 5_000);
    this.paintTitle();
  }

  title() { return this.name; }
  savePrefs() { savePrefs(this.id, this.prefs); }

  // -- the bell: which halts chime, and how long before they resume ------------------------

  volume() {
    const v = Number(this.prefs.volume);
    return Number.isFinite(v) ? Math.max(0, Math.min(100, v)) / 100 : 0.5;
  }

  paintBell() {
    const on = Object.values(this.prefs.sounds || {}).some(Boolean);
    this.bell.className = `hbtn bell ${on ? "on" : "off"}`;
    this.bell.innerHTML = on ? ICONS.bell : ICONS.bellOff;
    this.bell.title = "Resumption alerts";
  }

  // Sent to the engine, which shares it with every page (webscan/sounds.py).
  shareBell() {
    this.app.transport.shareSounds(this.id, bellSettings(this.prefs));
    this.savePrefs();
    this.alarms.reset();
  }

  takeShared() {
    const changed = adoptShared(this.prefs, this.app.store.get("sounds")?.[this.id]);
    this.savePrefs();
    if (!changed) return;
    this.alarms.reset();
    this.paintBell();
    if (this.menu) { closeBellMenu(this); toggleBellMenu(this); }
  }

  // Below the boxes: "Alert [10] seconds before it resumes".
  bellExtra(menu) {
    const row = document.createElement("label");
    row.className = "lead";
    const box = document.createElement("input");
    box.type = "number";
    box.min = "0";
    box.max = String(MAX_LEAD_SECS);
    box.step = "1";
    box.value = String(leadSecs(this.prefs.lead ?? DEFAULT_LEAD_SECS));
    box.onchange = () => {
      this.prefs.lead = leadSecs(box.value);
      box.value = String(this.prefs.lead);
      this.shareBell();
    };
    row.append(document.createTextNode("Alert"), box, document.createTextNode("seconds before it resumes"));
    menu.append(document.createElement("hr"), row);
  }

  paintTitle() {
    this.titleEl.textContent = `Halts (${this.app.online() ? "Online" : "Offline"})`;
    this.titleEl.title = this.app.problem()
      || "Stocks halted right now, 9:30 to 16:00 ET (6:30 to 13:00 PT), from Nasdaq Trader. Each leaves when it trades again.";
  }

  // Click: the column's natural direction (newest and biggest first, tickers A-Z);
  // again: flipped; a third time: back to the newest halt first.
  sortBy(key) {
    const natural = !TEXT_SORT.has(key);
    if (this.prefs.sort !== key) { this.prefs.sort = key; this.prefs.desc = natural; }
    else if (this.prefs.desc === natural) this.prefs.desc = !natural;
    else { this.prefs.sort = "t"; this.prefs.desc = true; }
    this.savePrefs();
    this.paintHeads();
    this.frozen = null;              // sort now, not when the mouse leaves (as Top Gainers)
    this.render(true);
  }

  // Every column in its saved order, and the ones shown (the columns menu hides some).
  columnList() { return ordered(COLUMNS, this.prefs.cols); }
  layoutColumns() {
    this.columns = visible(this.columnList(), this.prefs.hidden);
    this.buildHead();
  }

  // The columns menu's choice (colmenu.js): sorted by a column now hidden, back to newest first.
  setHidden(keys) {
    this.prefs.hidden = keys;
    if (keys.includes(this.prefs.sort)) { this.prefs.sort = "t"; this.prefs.desc = true; }
    this.savePrefs();
    this.layoutColumns();
    this.frozen = null;
    this.render(true);
  }

  buildHead() {
    this.colgroup.replaceChildren();
    this.head.replaceChildren();
    this.ths = new Map();
    for (const col of this.columns) {
      const c = document.createElement("col");
      c.style.width = `${col.width}px`;
      this.colgroup.appendChild(c);
      const th = document.createElement("th");
      th.dataset.key = col.key;
      th.dataset.label = col.label;
      th.title = COLUMN_TITLES[col.key] || "";
      if (col.fixed) th.dataset.fixed = "1";
      if (col.sortable) {
        th.classList.add("sortable");
        th.onclick = () => this.sortBy(col.key);
      }
      this.ths.set(col.key, th);
      this.head.appendChild(th);
    }
    this.paintHeads();
  }

  paintHeads() {
    // The normal order (newest halt first) shows no arrow, as the scanners do.
    const normal = this.prefs.sort === "t" && this.prefs.desc !== false;
    for (const col of this.columns) {
      const th = this.ths.get(col.key);
      th.innerHTML = col.label + (!normal && this.prefs.sort === col.key
        ? `<span class="sort">${this.prefs.desc ? "▼" : "▲"}</span>` : "");
    }
  }

  sortValue(row, key, now) {
    if (key === "sym") return row.s;
    if (key === "r") return resumeTime(row, now).at || NaN;
    return row[key];
  }

  render(force = false) {
    const data = this.app.store.get("halts") || {};
    const now = Date.now();
    const key = this.prefs.sort || "t", sign = this.prefs.desc === false ? 1 : -1;
    let order = Object.keys(data).sort((a, b) => {
      const va = this.sortValue(data[a], key, now), vb = this.sortValue(data[b], key, now);
      if (TEXT_SORT.has(key)) return sign * String(va ?? "").localeCompare(String(vb ?? "")) || data[b].t - data[a].t;
      const fa = Number.isFinite(va), fb = Number.isFinite(vb);
      if (fa !== fb) return fa ? -1 : 1;              // blanks last either way
      return (fa && va !== vb ? sign * (va - vb) : 0) || data[b].t - data[a].t;
    });
    if (this.hovering) {
      // Under the mouse the order holds; new halts go to the bottom.
      if (!this.frozen) this.frozen = order;
      const have = new Set(order);
      const kept = this.frozen.filter((k) => have.has(k));
      const keptSet = new Set(kept);
      order = kept.concat(order.filter((k) => !keptSet.has(k)));
      this.frozen = order;
    }
    for (const [k, tr] of this.rows) if (!data[k]) { tr.remove(); this.rows.delete(k); }
    this.note.textContent = this.app.store.get("haltsDenied")
      ? "The Halts panel needs its database rule: run firebase deploy --only database."
      : regularHours(now) ? "No stock is halted right now." : "Halts show from 9:30 to 16:00 ET (6:30 to 13:00 PT).";
    this.note.hidden = order.length > 0;
    let prev = null;
    for (const k of order) {
      let tr = this.rows.get(k);
      if (!tr) { tr = document.createElement("tr"); this.rows.set(k, tr); }
      const row = data[k];
      const resume = resumeTime(row, now);
      const level = fmt.flameLevel(row.n, now);
      const sig = JSON.stringify([row, resume, level]);
      if (tr.dataset.sig !== sig || force) {
        tr.dataset.sig = sig;
        this.paintRow(tr, row, resume, level);
      }
      const want = prev ? prev.nextSibling : this.tbody.firstChild;
      if (want !== tr) this.tbody.insertBefore(tr, want);
      prev = tr;
    }
  }

  paintRow(tr, r, resume, level) {
    const cells = {};
    const td = (key, html, cls = "", paint = null) => {
      const el = document.createElement("td");
      el.className = cls + (paint ? "" : " plain");
      el.innerHTML = html;
      if (paint) { el.style.background = paint.bg; el.style.color = paint.fg; }
      cells[key] = el;
      return el;
    };
    const side = haltSide(r);
    const why = [r.w, side ? `halted ${side}` : ""].filter(Boolean).join(" · ");
    td("sym", `<div class="symcell"><span class="symlink" data-sym="${esc(r.s)}" title="${esc(why)}">${esc(r.s)}</span>${flame(level, r.ns === 1)}</div>`,
      `sym${side ? ` halt-${side}` : ""}`);
    td("t", fmt.time(r.t), "htime");
    let when = resume.at ? `${resume.expected ? "~" : ""}${fmt.time(resume.at)}` : "";
    if (resume.left !== null) when += `<span class="cd">${countdown(resume.left)}</span>`;
    const rt = td("r", when, `htime${resume.expected ? " est" : ""}`);
    if (resume.expected) rt.title = "Expected: a volatility pause lasts 5 minutes; Nasdaq hasn't posted the time yet";
    td("p", fmt.price(r.p));
    td("v", fmt.shares(r.v), "", cell.gainerVolume(r.v));
    td("f", fmt.shares(r.f), "", cell.float(r.f));
    td("rd", fmt.rvol(r.rd));
    td("tm", fmt.count(r.tm));
    td("dv", fmt.dollars(r.dv));
    td("tt", fmt.shares(r.tt));
    td("r5", fmt.rvol(r.r5));
    td("g", fmt.pct(r.g), "", Number.isFinite(r.g) ? cell.gainerChange(r.g) : null);
    td("c", fmt.pct(r.c), "", Number.isFinite(r.c) ? cell.gainerChange(r.c) : null);
    td("ap", fmt.pct(r.ap));
    td("pad", "");
    tr.replaceChildren(...this.columns.map((col) => cells[col.key]));
  }
}

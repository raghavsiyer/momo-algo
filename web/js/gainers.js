// Top Gainers: every stock the scans return, live, sorted by change from
// close (or any column clicked). These are the stocks both scanners watch.
// An arrow shows a stock that moved itself up or down the list in the last
// minute; the ones it pushed past get none (movers.js). Inside it, the places
// the stock climbed or dropped over the last 5 minutes, as ScalpFeed's Mark
// size column counts them (the engine's "m", webscan/climb.py).
import * as fmt from "./format.js";
import { cell } from "./colors.js";
import { flame } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";
import { aggressors } from "./movers.js";
import { COLUMN_TITLES, draggableHeader, movedShown, ordered, upgraded, visible } from "./columns.js";
import { columnsMenu } from "./colmenu.js";
import { resizableColumns } from "./colwidths.js";

const ARROW_MS = 60_000;

// [key, header, width px, sortable]; drag a header to move its column (columns.js).
export const COLUMNS = [
  ["c", "Change (%)", 69, true], ["arrow", "", 24, false], ["sym", "Symbol", 62, true],
  ["p", "Price", 49, true], ["v", "Volume", 62, true], ["f", "Float", 52, true], ["rd", "RVOL (D)", 90, true],
  ["tm", "Trades/min", 58, true], ["dv", "Dollar Volume", 66, true], ["tt", "Total Trades", 62, true], ["r5", "RVOL (5m)", 80, true],
  ["g", "Gap(%)", 61, true], ["ap", "ATRP (%)", 62, true], ["pad", "", 34, false],
].map(column);

export function column([key, label, width, sortable]) {
  return { key, label, width, sortable, fixed: key === "pad" };
}

// Top Gainers' session choice (the user, 2026-12-08): Auto is the live list, whatever
// session is on; each other is that session's list, live while it's on, and otherwise
// as it stood at its last close (the engine keeps them: webscan/engine.py _note_session).
export const SESSION_CHOICES = [["auto", "Auto"], ["pre", "Premarket"], ["rth", "Regular"], ["ah", "After Hours"]];
const SESSION_NAMES = Object.fromEntries(SESSION_CHOICES);
const SESSION_CLOSES = { pre: "6:30 AM", rth: "1:00 PM", ah: "5:00 PM" };   // Pacific

// What a Top Gainers list shows for *mode*, given the session on now (status "sn") and
// the kept lists: {live: true} or {kept: the session's last list, or null when none}.
export function sessionView(mode, sessionNow, kept) {
  if (!mode || mode === "auto" || mode === sessionNow) return { live: true, kept: null };
  return { live: false, kept: (kept || {})[mode] || null };
}

// A kept list's rows by symbol, in rank order (Firebase may give the array as an object).
export function keptRows(record) {
  const rows = Object.values(record?.rows || {}).filter((r) => r && r.s);
  rows.sort((a, b) => (a.k ?? 1e9) - (b.k ?? 1e9));
  return Object.fromEntries(rows.map((r) => [r.s, r]));
}

// Top Gainers. *opts* make another list of the same stocks (pillars.js): its own
// id (and saved prefs), name, columns, default sort, which rows it keeps, and a
// line for when it has none.
export class GainersPanel {
  constructor(app, opts = {}) {
    const o = { id: "gainers", name: "Top Gainers", columns: COLUMNS, sort: "c", keeps: null, empty: "", ...opts };
    this.app = app;
    this.id = o.id;
    this.name = o.name;
    this.allColumns = o.columns;
    this.defaultSort = o.sort;
    this.keeps = o.keeps;
    this.empty = o.empty;
    this.sessions = o.sessions ?? o.id === "gainers";   // the session dropdown: Top Gainers only
    this.prefs = loadPrefs(o.id, { sort: o.sort, desc: true, link: "#d3e757", session: "auto" });
    this.rows = new Map();
    this.lastOrder = [];             // symbols by rank at the last change of order
    this.lastChange = new Map();     // their change from close then
    this.moved = new Map();          // sym -> {dir, until}

    const { el, bar, title } = frame({ id: o.id, kind: "gainers", app });
    this.el = el;
    this.titleEl = title;
    if (this.sessions) {
      const pick = document.createElement("select");
      pick.className = "tg-session";
      pick.title = "Auto: the session on now. Premarket, Regular, After Hours: that session's top gainers, " +
        "live while it's on, otherwise as they stood when it last closed.";
      for (const [value, label] of SESSION_CHOICES) pick.add(new Option(label, value));
      if (!SESSION_NAMES[this.prefs.session]) this.prefs.session = "auto";
      pick.value = this.prefs.session;
      pick.onchange = () => {
        this.prefs.session = pick.value;
        this.savePrefs();
        this.clearRows();
        this.render(true);
        this.paintTitle();
      };
      title.after(pick);
    }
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
    this.note.textContent = o.empty;
    this.note.hidden = true;
    wrap.append(table, this.note);
    resizableColumns(table, this.prefs, () => this.savePrefs());   // drag the lines between headers (colwidths.js)
    const btns = document.createElement("div");
    btns.className = "hbtns";
    btns.append(linkButton(app, this));
    el.append(wrap, btns);

    this.tbody.addEventListener("click", (ev) => {
      const sym = ev.target.closest("[data-sym]")?.dataset.sym;
      if (sym) app.openSymbol(this, sym);
    });
    app.store.on("gainers", () => this.render());
    app.store.on("status", () => {
      this.paintTitle();
      // the session changing can switch a session's list from kept to live, or back
      const live = this.view().live;
      if (live !== this.shownLive) { this.clearRows(); this.render(true); }
    });
    if (this.sessions) app.store.on("sessions", () => { this.render(); this.paintTitle(); });
    app.transport.onState(() => this.paintTitle());
    setInterval(() => { this.render(true); this.paintTitle(); }, 5_000);
    this.paintTitle();
  }

  title() { return this.name; }
  savePrefs() { savePrefs(this.id, this.prefs); }

  // Every column in its saved order, and the ones shown (the columns menu hides some).
  columnList() { return ordered(this.allColumns, this.prefs.cols); }
  layoutColumns() {
    this.columns = visible(this.columnList(), this.prefs.hidden);
    this.buildHead();
  }

  // The columns menu's choice (colmenu.js): sorted by a column now hidden, back to the
  // panel's own order.
  setHidden(keys) {
    this.prefs.hidden = keys;
    if (keys.includes(this.prefs.sort) && this.prefs.sort !== this.defaultSort) {
      this.prefs.sort = this.defaultSort;
      this.prefs.desc = true;
    }
    this.savePrefs();
    this.layoutColumns();
    this.frozen = null;
    this.render(true);
  }

  // Live rows, or the chosen session's as it last closed (sessionView).
  view() {
    const mode = this.sessions ? this.prefs.session : "auto";
    const status = this.app.store.get("status") || {};
    return { mode, ...sessionView(mode, status.sn, this.app.store.get("sessions")) };
  }

  // Start the table afresh (another session's list): no rows, arrows or held order.
  clearRows() {
    for (const tr of this.rows.values()) tr.remove();
    this.rows.clear();
    this.lastOrder = [];
    this.lastChange = new Map();
    this.moved.clear();
    this.frozen = null;
  }

  paintTitle() {
    // The dropdown beside it names the session.
    const { mode, live, kept } = this.view();
    if (live) {
      this.titleEl.textContent = `Top Gainers: ${fmt.windowTitle()} (${this.app.online() ? "Online" : "Offline"})`;
      this.titleEl.title = this.app.problem();
    } else if (kept) {
      this.titleEl.textContent = `Top Gainers: at the close, ${fmt.dayLabel(kept.at)}`;
      this.titleEl.title = `${SESSION_NAMES[mode]} as it stood at ${fmt.stamp(kept.at)}`;
    } else {
      this.titleEl.textContent = "Top Gainers: none kept yet";
      this.titleEl.title = "";
    }
  }

  // Click: the column's natural direction (biggest first, symbols A-Z); again:
  // flipped; a third time: back to the normal order (change from close on Top Gainers).
  sortBy(key) {
    const natural = key !== "sym";
    if (this.prefs.sort !== key) { this.prefs.sort = key; this.prefs.desc = natural; }
    else if (this.prefs.desc === natural) this.prefs.desc = !natural;
    else { this.prefs.sort = this.defaultSort; this.prefs.desc = true; }
    this.savePrefs();
    this.paintHeads();
    // The header is under the mouse, so the hover hold would keep the old order until
    // the mouse left the table (the user, 2026-12-08: sorting took ~2 s). A sort click
    // drops the held order; the hold then keeps the new one.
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
      th.dataset.label = col.label || (col.key === "arrow" ? "Arrows" : "");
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
    // The normal order (the panel's default column, biggest first) shows no arrow, as the
    // scanners' Time column does (the user, 2026-12-08); only a changed order shows one.
    const normal = this.prefs.sort === this.defaultSort && this.prefs.desc !== false;
    for (const col of this.columns) {
      const th = this.ths.get(col.key);
      th.innerHTML = col.label + (!normal && this.prefs.sort === col.key
        ? `<span class="sort">${this.prefs.desc ? "▼" : "▲"}</span>` : "");
    }
  }

  render(force = false) {
    const { mode, live, kept } = this.view();
    this.shownLive = live;
    const all = live ? this.app.store.get("gainers") || {} : keptRows(kept);
    const data = this.keeps ? Object.fromEntries(Object.entries(all).filter(([, r]) => this.keeps(r))) : all;
    const now = Date.now();
    const ranked = Object.keys(data).filter((s) => data[s].k).sort((a, b) => data[a].k - data[b].k);
    if (live && ranked.join() !== this.lastOrder.join()) {      // a kept list has no arrows
      const change = new Map(ranked.map((s) => [s, data[s].c]));
      if (this.lastOrder.length) {
        for (const [sym, dir] of aggressors(this.lastOrder, this.lastChange, ranked, change)) {
          this.moved.set(sym, { dir, until: now + ARROW_MS });
        }
      }
      this.lastOrder = ranked;
      this.lastChange = change;
    }
    for (const sym of this.moved.keys()) if (!data[sym]) this.moved.delete(sym);
    const key = this.prefs.sort, sign = this.prefs.desc ? -1 : 1;
    let order = Object.keys(data).sort((a, b) => {
      if (key === "sym") return sign * (a < b ? -1 : a > b ? 1 : 0);
      const va = data[a][key], vb = data[b][key];
      const fa = Number.isFinite(va), fb = Number.isFinite(vb);
      if (fa !== fb) return fa ? -1 : 1;
      return fa ? sign * (va - vb) : 0;
    });
    if (this.hovering) {
      // Under the mouse the order holds; stocks that join go to the bottom.
      if (!this.frozen) this.frozen = order;
      const have = new Set(order);
      const kept = this.frozen.filter((s) => have.has(s));
      const keptSet = new Set(kept);
      order = kept.concat(order.filter((s) => !keptSet.has(s)));
      this.frozen = order;
    }
    for (const [sym, tr] of this.rows) if (!data[sym]) { tr.remove(); this.rows.delete(sym); }
    this.note.textContent = live || kept ? this.empty
      : `No ${SESSION_NAMES[mode].toLowerCase()} list kept yet. The scanner keeps each session's top gainers ` +
        `as it closes (premarket at ${SESSION_CLOSES.pre}, regular at ${SESSION_CLOSES.rth}, after hours at ` +
        `${SESSION_CLOSES.ah}), so it needs to be running then.`;
    this.note.hidden = order.length > 0 || !this.note.textContent;
    let prev = null;
    for (const sym of order) {
      let tr = this.rows.get(sym);
      if (!tr) { tr = document.createElement("tr"); this.rows.set(sym, tr); }
      const mv = this.moved.get(sym);
      const arrow = mv && mv.until > now ? mv.dir : "";
      const row = data[sym];
      const level = fmt.flameLevel(row.n, now);
      const sig = JSON.stringify([row, arrow, level]);
      if (tr.dataset.sig !== sig || force) {
        tr.dataset.sig = sig;
        this.paintRow(tr, sym, row, arrow, level);
      }
      const want = prev ? prev.nextSibling : this.tbody.firstChild;
      if (want !== tr) this.tbody.insertBefore(tr, want);
      prev = tr;
    }
  }

  paintRow(tr, sym, r, arrow, level) {
    const cells = {};
    const td = (key, html, cls = "", paint = null) => {
      const el = document.createElement("td");
      el.className = cls + (paint ? "" : " plain");
      el.innerHTML = html;
      if (paint) { el.style.background = paint.bg; el.style.color = paint.fg; }
      cells[key] = el;
    };
    td("c", fmt.pct(r.c), "", cell.gainerChange(r.c));
    td("arrow", arrowHtml(arrow, r.m), "arrow");
    td("sym", `<div class="symcell"><span class="symlink" data-sym="${sym}">${sym}</span>${flame(level, r.ns === 1)}</div>`, "sym");
    td("p", fmt.price(r.p));
    td("v", fmt.shares(r.v), "", cell.gainerVolume(r.v));
    td("dv", fmt.dollars(r.dv));
    td("tm", fmt.count(r.tm));
    td("tt", fmt.shares(r.tt));
    td("f", fmt.shares(r.f), "", cell.float(r.f));
    td("rd", fmt.rvol(r.rd));
    td("r5", fmt.rvol(r.r5));
    td("g", fmt.pct(r.g), "", Number.isFinite(r.g) ? cell.gainerChange(r.g) : null);
    td("ap", fmt.pct(r.ap));
    td("pad", "");
    tr.replaceChildren(...this.columns.map((col) => cells[col.key]));
  }
}

// The small arrow, with the 5-minute climb beside it in small type when it points
// the same way (a stock that just jumped up but is still lower than 5 minutes ago
// gets the arrow alone).
function arrowHtml(dir, climbed) {
  if (!dir) return "";
  const n = dir === "up" ? climbed : -climbed;
  const glyph = dir === "up" ? "▲" : "▼";
  const num = Number.isFinite(n) && n > 0 ? `<span class="arr-n">${n}</span>` : "";
  return `<span class="arr ${dir}">${glyph}${num}</span>`;
}

// The two alert scanners: Small Cap - High of Day Momentum, and Running Up.
// Alerts for the same stock and strategy less than 5 s apart share a row,
// "08:28:16 am (4 in 4sec)" with the newest time; the chevron lists them.
import * as fmt from "./format.js";
import { cell } from "./colors.js";
import { ICONS, flame } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";
import { adoptShared, bellSettings, play } from "./sound.js";
import { closeBellMenu, toggleBellMenu } from "./bellmenu.js";
import { COLUMN_TITLES, draggableHeader, movedShown, ordered, upgraded, visible } from "./columns.js";
import { columnsMenu } from "./colmenu.js";
import { resizableColumns } from "./colwidths.js";

const GROUP_GAP_MS = 5000;
// A row whose newest alert is younger than this is lit (the user, 2026-12-10: "a little
// highlight on new rows ... within the last minute").
export const FRESH_MS = 60_000;

// Whether a row whose newest alert came at *t* is still new at *now*.
export function isFresh(t, now = Date.now()) {
  return Number.isFinite(t) && now - t < FRESH_MS && t <= now + 5_000;
}
const TEXT_SORT = new Set(["sym", "st"]);

export const STRATEGIES = {
  hod: {
    fm: "Former Momo Stock",
    "52w": "Squeeze Alert - 52wk Breakout",
    lmr: "Low Float - Med Rel Vol",
    lhr20: "Low Float - High Rel Vol - Price $20+",
    lvh: "Low Float Volatility Hunter",
    mmr20: "Medium Float - Med Rel Vol - Price $20+",
    mhr20: "Medium Float - High Rel Vol - Price $20+",
    mhru: "Medium Float - High Rel Vol - Price under $20",
    lhr: "Low Float - High Rel Vol",
    sq10: "Squeeze Alert - Up 10% in 10min",
    sq5: "Squeeze Alert - Up 5% in 5min",
  },
  ru: { ru: "Running Up Alerts" },
};

// [key, header, width px]; drag a header to move its column (columns.js).
const COLUMNS = [
  ["time", "Time", 82], ["sym", "Symbol", 66], ["p", "Price", 48], ["v", "Volume", 62], ["f", "Float", 62], ["rd", "RVOL (D)", 74],
  ["tm", "Trades/min", 58], ["dv", "Dollar Volume", 66], ["tt", "Total Trades", 62], ["r5", "RVOL (5m)", 78],
  ["g", "Gap(%)", 52], ["c", "Change (%)", 62], ["ap", "ATRP (%)", 58], ["st", "Strategy Name", 230],
].map(([key, label, width]) => ({ key, label, width }));

export class ScannerPanel {
  constructor(app, id) {
    this.app = app;
    this.id = id;
    this.name = id === "hod" ? "Small Cap - High of Day Momentum" : "Running Up";
    this.strategies = STRATEGIES[id];
    this.prefs = loadPrefs(`scanner-${id}`, {
      sounds: Object.fromEntries(Object.keys(this.strategies).map((k) => [k, true])),
      chime: "Chime 3",
      volume: 50,             // the bell menu's slider, 0-100
      sort: "time",           // click a header to sort by it, again to flip; newest first by default
      desc: true,
      link: "#d3e757",
    });
    this.rows = new Map();          // row key -> tr
    this.expanded = new Set();
    this.seen = new Set();
    this.loadedAt = Date.now();
    this.pending = false;

    const { el, bar, title } = frame({ id, kind: "scanner", app });
    this.el = el;
    this.titleEl = title;
    this.wrap = document.createElement("div");
    this.wrap.className = "tablewrap scroll";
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
    this.table = table;
    this.wrap.appendChild(table);
    resizableColumns(table, this.prefs, () => this.savePrefs());   // drag the lines between headers (colwidths.js)

    this.pill = document.createElement("button");
    this.pill.className = "pill new";
    this.pill.textContent = "New Events";
    this.pill.hidden = true;
    this.pill.onclick = () => { this.wrap.scrollTop = 0; this.hovering = false; this.render(); };

    this.bell = document.createElement("button");
    this.bell.className = "hbtn bell";
    this.bell.onclick = (ev) => { ev.stopPropagation(); this.toggleMenu(); };
    const btns = document.createElement("div");
    btns.className = "hbtns";                            // placed as Top Gainers' (app.css)
    btns.append(this.bell, linkButton(app, this));
    const body = document.createElement("div");
    body.style.cssText = "position:relative;flex:1 1 auto;min-height:0;display:flex;flex-direction:column";
    body.append(this.wrap, this.pill);
    el.append(body, btns);
    this.btns = btns;
    this.paintBell();

    // Rows hold still while the mouse is over them (so a click lands on the
    // stock it was aimed at) or the list is scrolled down; "New Events" shows
    // what's waiting, and leaving or clicking the pill brings it in.
    this.hovering = false;
    this.wrap.addEventListener("mouseenter", () => { this.hovering = true; });
    this.wrap.addEventListener("mouseleave", () => { this.hovering = false; if (this.pending) this.render(); });
    this.wrap.addEventListener("scroll", () => { if (!this.held() && this.pending) this.render(); });
    this.tbody.addEventListener("click", (ev) => this.onClick(ev));
    app.store.on(id, () => this.update());
    app.store.on("sounds", () => this.takeShared());
    app.store.on("status", () => this.paintTitle());
    app.transport.onState(() => this.paintTitle());
    setInterval(() => { if (!this.held()) this.render(true); }, 60_000);   // flames age
    setInterval(() => this.paintFresh(), 1_000);                           // highlights end
    setInterval(() => this.paintTitle(), 5_000);
    this.paintTitle();
  }

  title() { return this.name; }

  // Every column in its saved order, and the ones shown (the columns menu hides some).
  columnList() { return ordered(COLUMNS, this.prefs.cols); }
  layoutColumns() {
    this.columns = visible(this.columnList(), this.prefs.hidden);
    this.buildHead();
  }

  // The columns menu's choice (colmenu.js): sorted by a column now hidden, back to newest first.
  setHidden(keys) {
    this.prefs.hidden = keys;
    if (keys.includes(this.prefs.sort)) { this.prefs.sort = "time"; this.prefs.desc = true; }
    this.savePrefs();
    this.layoutColumns();
    this.render(true);
  }

  buildHead() {
    this.colgroup.replaceChildren();
    this.head.replaceChildren();
    for (const col of this.columns) {
      const c = document.createElement("col");
      c.style.width = `${col.width}px`;
      this.colgroup.appendChild(c);
      const th = document.createElement("th");
      th.dataset.key = col.key;
      th.dataset.label = col.label;
      th.title = COLUMN_TITLES[col.key] || "";
      th.classList.add("sortable");
      th.onclick = () => this.sortBy(col.key);
      this.head.appendChild(th);
    }
    this.paintHeads();
  }

  paintHeads() {
    // The normal order (newest first) shows no arrow, as the scanners do by default.
    const normal = this.prefs.sort === "time" && this.prefs.desc !== false;
    for (const th of this.head.children) {
      const key = th.dataset.key;
      th.innerHTML = th.dataset.label + (!normal && this.prefs.sort === key
        ? `<span class="sort">${this.prefs.desc ? "▼" : "▲"}</span>` : "");
    }
  }

  // Click: the column's natural direction (numbers and times biggest/newest
  // first, names A-Z); again: flipped; a third time: back to the normal order,
  // newest first by time.
  sortBy(key) {
    const natural = !TEXT_SORT.has(key);
    if (this.prefs.sort !== key) { this.prefs.sort = key; this.prefs.desc = natural; }
    else if (this.prefs.desc === natural) this.prefs.desc = !natural;
    else { this.prefs.sort = "time"; this.prefs.desc = true; }
    this.savePrefs();
    this.paintHeads();
    this.render(true);
  }

  // The alert rows (newest first from groups()) in the chosen order; a tie keeps newest first.
  sorted(groups) {
    const key = this.prefs.sort || "time";
    if (key === "time" && this.prefs.desc !== false) return groups;
    const sign = this.prefs.desc === false ? 1 : -1;
    const value = (g) => {
      const ev = g.last;
      if (key === "time") return ev.t;
      if (key === "sym") return ev.s;
      if (key === "st") return this.strategies[ev.st] || ev.st;
      return ev[key];
    };
    return groups.map((g, i) => [g, value(g), i]).sort((a, b) => {
      const [, va, ia] = a, [, vb, ib] = b;
      if (TEXT_SORT.has(key)) {
        return sign * String(va ?? "").localeCompare(String(vb ?? "")) || ia - ib;   // A-Z, or Z-A flipped
      }
      const fa = Number.isFinite(va), fb = Number.isFinite(vb);
      if (fa !== fb) return fa ? -1 : 1;           // blanks last either way
      return (fa && va !== vb ? sign * (va - vb) : 0) || ia - ib;
    }).map(([g]) => g);
  }
  savePrefs() { savePrefs(`scanner-${this.id}`, this.prefs); }

  paintTitle() {
    this.titleEl.textContent = `${this.name} (${this.app.online() ? "Online" : "Offline"})`;
    this.titleEl.title = this.app.problem();
  }

  // -- data --------------------------------------------------------------------------

  update() {
    const events = this.app.store.get(this.id) || {};
    let fresh = false;
    for (const [key, ev] of Object.entries(events)) {
      if (this.seen.has(key)) continue;
      this.seen.add(key);
      fresh = true;
      if (ev.t > this.loadedAt - 3000 && this.prefs.sounds[ev.st]) play(this.prefs.chime, this.volume());
    }
    if (this.held()) {
      this.pending = true;
      if (fresh) this.pill.hidden = false;
      return;
    }
    this.render();
  }

  held() {
    return this.hovering || this.wrap.scrollTop > 2;
  }

  groups() {
    const events = Object.entries(this.app.store.get(this.id) || {})
      .map(([key, ev]) => ({ key, ...ev }))
      .sort((a, b) => a.t - b.t || (a.key < b.key ? -1 : 1));
    const open = new Map();          // sym|st -> group
    const out = [];
    for (const ev of events) {
      const id = `${ev.s}|${ev.st}`;
      const g = open.get(id);
      if (g && ev.t - g.last.t <= GROUP_GAP_MS) {
        g.items.push(ev);
        g.last = ev;
      } else {
        const ng = { key: ev.key, items: [ev], first: ev, last: ev };
        open.set(id, ng);
        out.push(ng);
      }
    }
    out.sort((a, b) => b.last.t - a.last.t || (a.last.key < b.last.key ? 1 : -1));
    return out;
  }

  // -- rendering -----------------------------------------------------------------------

  render(force = false) {
    this.pending = false;
    this.pill.hidden = true;
    const gainers = this.app.store.get("gainers") || {};
    const specs = [];
    for (const g of this.sorted(this.groups())) {
      specs.push({ key: g.key, ev: g.last, group: g, child: false });
      if (this.expanded.has(g.key) && g.items.length > 1) {
        for (const ev of [...g.items].reverse()) specs.push({ key: `${g.key}/${ev.key}`, ev, child: true });
      }
    }
    const keep = new Set(specs.map((s) => s.key));
    for (const [key, tr] of this.rows) if (!keep.has(key)) { tr.remove(); this.rows.delete(key); }
    let prev = null;
    for (const spec of specs) {
      let tr = this.rows.get(spec.key);
      if (!tr) { tr = document.createElement("tr"); this.rows.set(spec.key, tr); }
      // The stock's newest headline now (its Top Gainers row), else as of the alert.
      const latest = gainers[spec.ev.s]?.n ? gainers[spec.ev.s] : spec.ev;
      const news = latest.n;
      const sec = latest.ns === 1;
      const sig = JSON.stringify([spec.ev, spec.group?.items.length, this.expanded.has(spec.key), news, sec,
        force ? Date.now() : 0]);
      if (tr.dataset.sig !== sig) {
        tr.dataset.sig = sig;
        this.paintRow(tr, spec, news, sec);
      }
      tr.dataset.t = String(spec.ev.t);       // a group's newest alert
      const want = prev ? prev.nextSibling : this.tbody.firstChild;
      if (want !== tr) this.tbody.insertBefore(tr, want);
      prev = tr;
    }
    this.paintFresh();
  }

  // Light the rows under a minute old; their light goes out as they pass it (every second,
  // without moving rows, so it carries on while they're held still).
  paintFresh(now = Date.now()) {
    for (const tr of this.rows.values()) tr.classList.toggle("fresh", isFresh(Number(tr.dataset.t), now));
  }

  paintRow(tr, spec, news, sec = false) {
    const ev = spec.ev;
    tr.className = spec.child ? "child" : "";
    tr.dataset.sym = ev.s;
    tr.dataset.key = spec.key;
    const row = cell.strategy(ev.st);
    const cells = {};
    const td = (key, html, cls = "", paint = null) => {
      const el = document.createElement("td");
      if (cls) el.className = cls;
      el.innerHTML = html;
      const p = paint || row;
      el.style.background = p.bg;
      el.style.color = p.fg;
      cells[key] = el;
    };
    let timeHtml = fmt.time(ev.t);
    // A late row (webscan engine._late_hod): the high came before the stock joined the list.
    if (ev.lt) {
      const at = fmt.time(ev.lt).replace(/:\d\d (?=[ap]m)/, " ");
      timeHtml += `<div class="late" title="${ev.s} made this high at ${fmt.time(ev.lt)}, before it was on Top Gainers; this row came when it joined">late · high ${at}</div>`;
    }
    if (!spec.child && spec.group.items.length > 1) {
      const n = spec.group.items.length;
      const secs = Math.floor((spec.group.last.t - spec.group.first.t) / 1000) + 1;
      const open = this.expanded.has(spec.key);
      timeHtml += `<div class="count">(${n} in ${secs}sec)<span class="chev" data-expand="${spec.key}">${open ? ICONS.chevronUp : ICONS.chevronDown}</span></div>`;
    }
    td("time", timeHtml, "time");
    td("sym", `<div class="symcell"><span class="symlink" data-sym="${ev.s}">${ev.s}</span>${flame(fmt.flameLevel(news), sec)}</div>`, "sym");
    td("p", fmt.price(ev.p));
    td("v", fmt.shares(ev.v), "", cell.scannerVolume(ev.v) || row);
    td("dv", fmt.dollars(ev.dv));
    td("tm", fmt.count(ev.tm));
    td("tt", fmt.shares(ev.tt));
    td("f", fmt.shares(ev.f), "", cell.float(ev.f) || row);
    td("rd", fmt.rvol(ev.rd));
    td("r5", fmt.rvol(ev.r5));
    td("g", fmt.pct(ev.g), "", Number.isFinite(ev.g) ? cell.scannerChange(ev.g) : row);
    td("c", fmt.pct(ev.c), "", Number.isFinite(ev.c) ? cell.scannerChange(ev.c) : row);
    td("ap", fmt.pct(ev.ap));
    td("st", this.strategies[ev.st] || ev.st, "strat");
    tr.replaceChildren(...this.columns.map((col) => cells[col.key]));
  }

  onClick(ev) {
    const chev = ev.target.closest("[data-expand]");
    if (chev) {
      const key = chev.dataset.expand;
      if (this.expanded.has(key)) this.expanded.delete(key); else this.expanded.add(key);
      this.render();
      return;
    }
    const sym = ev.target.closest("[data-sym]")?.dataset.sym;
    if (sym) this.app.openSymbol(this, sym);
  }

  // -- the bell ---------------------------------------------------------------------------

  // The bell settings every page shares (sound.js, webscan/sounds.py): chosen in any
  // page's bell menu, they're this one's too.
  takeShared() {
    const changed = adoptShared(this.prefs, this.app.store.get("sounds")?.[this.id]);
    this.savePrefs();
    if (!changed) return;
    this.paintBell();
    if (this.menu) { this.closeMenu(); this.toggleMenu(); }   // an open menu shows them
  }

  // This page's bell menu changed: saved here and sent to the engine for every page.
  shareBell() {
    this.app.transport.shareSounds(this.id, bellSettings(this.prefs));
    this.savePrefs();
  }

  paintBell() {
    const on = Object.values(this.prefs.sounds).some(Boolean);
    this.bell.className = `hbtn bell ${on ? "on" : "off"}`;
    this.bell.innerHTML = on ? ICONS.bell : ICONS.bellOff;
    this.bell.title = "Alert sounds";
  }

  volume() {
    const v = Number(this.prefs.volume);
    return Number.isFinite(v) ? Math.max(0, Math.min(100, v)) / 100 : 0.5;
  }

  toggleMenu() { toggleBellMenu(this); }       // bellmenu.js, shared with Halts
  closeMenu() { closeBellMenu(this); }
}

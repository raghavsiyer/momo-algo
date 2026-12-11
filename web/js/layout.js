// The panel layout: a tree of splits, saved in localStorage.
//   {type: "split", dir: "row"|"col", children: [...], sizes: [fractions]}
//   {type: "panel", id}
// Drag a panel by its title bar: a highlighted zone shows where it will go
// (left, right, top or bottom half of the panel under the cursor, the whole
// panel to swap, or a window edge). Drag the gaps between panels to resize.

// v2: the user's default (2026-12-02); a new key so pages that saved the old one start from it.
const KEY = "momo-layout-v2";
const MIN_PX = 80;

// Top Gainers top left, Small Cap HOD top right, Stock Quote bottom left, Running Up bottom right.
export const DEFAULT_LAYOUT = {
  type: "split", dir: "row", sizes: [0.4, 0.6], children: [
    { type: "split", dir: "col", sizes: [0.58, 0.42], children: [{ type: "panel", id: "gainers" }, { type: "panel", id: "quote" }] },
    { type: "split", dir: "col", sizes: [0.5, 0.5], children: [{ type: "panel", id: "hod" }, { type: "panel", id: "ru" }] },
  ],
};

// Where a panel missing from a saved layout goes: beside this panel, on this side.
// Others (the News Room, the Chart) go along the right edge.
const HOMES = { pillars: ["gainers", "bottom"], halts: ["ru", "bottom"] };

// The Halts panel and the News Room share one spot and swap themselves with the session
// (the user, 2026-12-10): Halts in regular hours (9:30-4:00 ET, weekdays), when it
// fills, the News Room before and after. Their title bar's menu picks Auto (that) or
// one of them, kept until changed.
export const PAIR = ["halts", "newsroom"];
export function regularHours(now = new Date()) {
  const parts = Object.fromEntries(new Intl.DateTimeFormat("en-US", {
    timeZone: "America/New_York", weekday: "short", hour: "numeric", minute: "numeric", hourCycle: "h23",
  }).formatToParts(now).map((p) => [p.type, p.value]));
  if (parts.weekday === "Sat" || parts.weekday === "Sun") return false;
  const mins = Number(parts.hour) * 60 + Number(parts.minute);
  return mins >= 9 * 60 + 30 && mins < 16 * 60;
}
const MODE_KEY = "momo-pair-mode";      // "auto", "halts" or "newsroom"
function pairMode() {
  try { return localStorage.getItem(MODE_KEY) || "auto"; } catch { return "auto"; }
}
const inSeason = () => {
  const mode = pairMode();
  if (mode === "halts" || mode === "newsroom") return mode;
  return regularHours() ? "halts" : "newsroom";
};
const partner = (id) => PAIR[1 - PAIR.indexOf(id)];

function clone(x) { return JSON.parse(JSON.stringify(x)); }

function ids(node, out = []) {
  if (!node) return out;
  if (node.type === "panel") out.push(node.id);
  else node.children.forEach((c) => ids(c, out));
  return out;
}

// Drop missing ids, collapse one-child splits, merge same-direction splits.
function normalize(node, known) {
  if (!node) return null;
  if (node.type === "panel") return known.has(node.id) ? node : null;
  let kids = [], sizes = [];
  node.children.forEach((c, i) => {
    const n = normalize(c, known);
    if (!n) return;
    const share = node.sizes?.[i] ?? 1 / node.children.length;
    if (n.type === "split" && n.dir === node.dir) {
      n.children.forEach((cc, j) => { kids.push(cc); sizes.push(share * n.sizes[j]); });
    } else { kids.push(n); sizes.push(share); }
  });
  if (!kids.length) return null;
  if (kids.length === 1) return kids[0];
  const total = sizes.reduce((a, b) => a + b, 0) || 1;
  return { type: "split", dir: node.dir, children: kids, sizes: sizes.map((s) => s / total) };
}

function remove(node, id) {
  if (!node || (node.type === "panel" && node.id === id)) return null;
  if (node.type === "split") {
    const kids = [], sizes = [];
    node.children.forEach((c, i) => {
      const n = remove(c, id);
      if (n) { kids.push(n); sizes.push(node.sizes[i]); }
    });
    return { ...node, children: kids, sizes };
  }
  return node;
}

// Put panel *id* on the *zone* side of the node holding *target* (or swap).
function insert(node, target, id, zone) {
  if (node.type === "panel") {
    if (node.id !== target) return node;
    const me = { type: "panel", id };
    const dir = zone === "left" || zone === "right" ? "row" : "col";
    const first = zone === "left" || zone === "top";
    return { type: "split", dir, sizes: [0.5, 0.5], children: first ? [me, node] : [node, me] };
  }
  return { ...node, children: node.children.map((c) => insert(c, target, id, zone)) };
}

function swap(node, a, b) {
  if (node.type === "panel") return node.id === a ? { ...node, id: b } : node.id === b ? { ...node, id: a } : node;
  return { ...node, children: node.children.map((c) => swap(c, a, b)) };
}

function edge(tree, id, zone) {
  const me = { type: "panel", id };
  const dir = zone === "left" || zone === "right" ? "row" : "col";
  const first = zone === "left" || zone === "top";
  if (!tree) return me;
  return { type: "split", dir, sizes: first ? [0.3, 0.7] : [0.7, 0.3], children: first ? [me, tree] : [tree, me] };
}

export class Layout {
  constructor(root, panels) {
    this.root = root;
    this.panels = panels;              // id -> panel object with .el, .title()
    this.known = new Set(panels.keys());
    let saved = null;
    try { saved = JSON.parse(localStorage.getItem(KEY)); } catch { saved = null; }
    this.tree = normalize(saved?.tree ?? clone(DEFAULT_LAYOUT), this.known);
    this.closed = (saved?.closed || []).filter((id) => this.known.has(id) && !ids(this.tree).includes(id));
    // The pair: one spot. A layout holding both keeps the spot of the one in season.
    const want = inSeason(), other = partner(want);
    if (ids(this.tree).includes(want) && ids(this.tree).includes(other)) {
      this.tree = normalize(remove(this.tree, other), this.known);
    }
    if (this.closed.includes(other) && !this.closed.includes(want) && !ids(this.tree).includes(want)) {
      this.closed = this.closed.filter((x) => x !== other);
      this.closed.push(want);
    }
    this.closed = this.closed.filter((x) => !(PAIR.includes(x) && this.closed.includes(partner(x)) && x !== want));
    for (const id of this.known) {
      if (ids(this.tree).includes(id) || this.closed.includes(id)) continue;
      if (PAIR.includes(id) && (ids(this.tree).includes(partner(id)) || this.closed.includes(partner(id)))) continue;
      const [near, zone] = HOMES[id] || [];
      this.tree = near && ids(this.tree).includes(near)
        ? normalize(insert(this.tree, near, id, zone), this.known)
        : edge(this.tree, id, "right");
    }
    this.popped = new Map();           // id -> {win, before}
    this.restoreEl = document.createElement("div");
    this.restoreEl.className = "restore";
    document.body.appendChild(this.restoreEl);
    this.wireDrag();
    if (ids(this.tree).includes(other)) this.tree = swap(this.tree, other, want);
    this.season = want;
    this.render();
    setInterval(() => this.followSession(), 15_000);
  }

  // At a session change, the pair's spot shows the panel for the new session.
  followSession() {
    const want = inSeason();
    if (want === this.season) return;
    this.season = want;
    const other = partner(want);
    if (ids(this.tree).includes(other) && !this.popped.has(other)) {
      this.tree = swap(this.tree, other, want);
      this.render();
    }
  }

  // The pair's menu: Auto, or a panel kept until changed back. Both panels' menus show it.
  setPairMode(mode) {
    try { localStorage.setItem(MODE_KEY, mode); } catch { /* private window */ }
    for (const id of PAIR) {                 // the one off the page too
      const el = this.panels.get(id)?.el.querySelector(".pairpick");
      if (el) el.value = mode;
    }
    this.season = null;
    this.followSession();
  }

  save() {
    localStorage.setItem(KEY, JSON.stringify({ tree: this.tree, closed: this.closed }));
  }

  // -- rendering -------------------------------------------------------------------

  render() {
    this.root.replaceChildren();
    if (this.tree) this.root.appendChild(this.build(this.tree, []));
    this.renderRestore();
    this.save();
  }

  build(node, path) {
    if (node.type === "panel") return this.panels.get(node.id).el;
    const box = document.createElement("div");
    box.className = `split ${node.dir}`;
    node.children.forEach((child, i) => {
      if (i > 0) box.appendChild(this.gutter(node, i, box));
      const cell = document.createElement("div");
      cell.className = "cell";
      cell.style.flex = `${node.sizes[i]} 1 0px`;
      cell.appendChild(this.build(child, [...path, i]));
      box.appendChild(cell);
    });
    return box;
  }

  gutter(node, i, box) {
    const g = document.createElement("div");
    g.className = "gutter";
    g.addEventListener("mousedown", (ev) => {
      ev.preventDefault();
      const cells = [...box.children].filter((c) => c.classList.contains("cell"));
      const a = cells[i - 1], b = cells[i];
      const horiz = node.dir === "row";
      const ra = a.getBoundingClientRect(), rb = b.getBoundingClientRect();
      const total = horiz ? ra.width + rb.width : ra.height + rb.height;
      const share = node.sizes[i - 1] + node.sizes[i];
      const start = horiz ? ev.clientX : ev.clientY;
      const startA = horiz ? ra.width : ra.height;
      g.classList.add("active");
      document.body.style.cursor = horiz ? "col-resize" : "row-resize";
      const move = (e) => {
        const now = horiz ? e.clientX : e.clientY;
        const pxA = Math.max(MIN_PX, Math.min(total - MIN_PX, startA + now - start));
        node.sizes[i - 1] = share * (pxA / total);
        node.sizes[i] = share - node.sizes[i - 1];
        a.style.flex = `${node.sizes[i - 1]} 1 0px`;
        b.style.flex = `${node.sizes[i]} 1 0px`;
      };
      const up = () => {
        window.removeEventListener("mousemove", move);
        window.removeEventListener("mouseup", up);
        g.classList.remove("active");
        document.body.style.cursor = "";
        this.save();
      };
      window.addEventListener("mousemove", move);
      window.addEventListener("mouseup", up);
    });
    return g;
  }

  // -- drag to dock ------------------------------------------------------------------

  wireDrag() {
    this.root.addEventListener("mousedown", (ev) => {
      const bar = ev.target.closest(".titlebar");
      if (!bar || ev.button !== 0 || ev.target.closest("button, input, select")) return;
      const panelEl = bar.closest(".panel");
      const id = panelEl?.dataset.id;
      if (!id) return;
      ev.preventDefault();
      const sx = ev.clientX, sy = ev.clientY;
      let started = false, ghost = null, zoneEl = null, drop = null;
      const begin = () => {
        started = true;
        panelEl.classList.add("dragging");
        ghost = document.createElement("div");
        ghost.className = "dock-ghost";
        ghost.textContent = this.panels.get(id).title();
        zoneEl = document.createElement("div");
        zoneEl.className = "dock-zone";
        zoneEl.style.display = "none";
        document.body.append(ghost, zoneEl);
        document.body.style.cursor = "grabbing";
      };
      const move = (e) => {
        if (!started) {
          if (Math.hypot(e.clientX - sx, e.clientY - sy) < 6) return;
          begin();
        }
        ghost.style.left = `${e.clientX + 12}px`;
        ghost.style.top = `${e.clientY + 10}px`;
        drop = this.zoneAt(e.clientX, e.clientY, id);
        if (!drop) { zoneEl.style.display = "none"; return; }
        const r = drop.rect;
        Object.assign(zoneEl.style, { display: "block", left: `${r.left}px`, top: `${r.top}px`,
          width: `${r.width}px`, height: `${r.height}px` });
      };
      const up = (e) => {
        window.removeEventListener("mousemove", move);
        window.removeEventListener("mouseup", up);
        if (!started) return;
        drop = this.zoneAt(e.clientX, e.clientY, id);
        panelEl.classList.remove("dragging");
        ghost.remove();
        zoneEl.remove();
        document.body.style.cursor = "";
        if (drop) this.dock(id, drop);
      };
      window.addEventListener("mousemove", move);
      window.addEventListener("mouseup", up);
    });
    this.root.addEventListener("mousedown", (ev) => {
      const p = ev.target.closest(".panel");
      if (!p) return;
      for (const el of this.root.querySelectorAll(".panel.focused")) if (el !== p) el.classList.remove("focused");
      p.classList.add("focused");
    }, true);
  }

  zoneAt(x, y, dragged) {
    const R = this.root.getBoundingClientRect();
    const EDGE = 18;
    const whole = (zone) => {
      const r = { left: R.left, top: R.top, width: R.width, height: R.height };
      if (zone === "left") r.width = R.width * 0.3;
      if (zone === "right") { r.left = R.right - R.width * 0.3; r.width = R.width * 0.3; }
      if (zone === "top") r.height = R.height * 0.3;
      if (zone === "bottom") { r.top = R.bottom - R.height * 0.3; r.height = R.height * 0.3; }
      return { kind: "edge", zone, rect: r };
    };
    if (x - R.left < EDGE) return whole("left");
    if (R.right - x < EDGE) return whole("right");
    if (y - R.top < EDGE) return whole("top");
    if (R.bottom - y < EDGE) return whole("bottom");
    const el = document.elementFromPoint(x, y)?.closest(".panel");
    if (!el || el.dataset.id === dragged) return null;
    const r = el.getBoundingClientRect();
    const fx = (x - r.left) / r.width, fy = (y - r.top) / r.height;
    const near = Math.min(fx, 1 - fx, fy, 1 - fy);
    let zone = "center";
    if (near < 0.3) zone = near === fx ? "left" : near === 1 - fx ? "right" : near === fy ? "top" : "bottom";
    const rect = { left: r.left, top: r.top, width: r.width, height: r.height };
    if (zone === "left") rect.width /= 2;
    if (zone === "right") { rect.left += r.width / 2; rect.width /= 2; }
    if (zone === "top") rect.height /= 2;
    if (zone === "bottom") { rect.top += r.height / 2; rect.height /= 2; }
    return { kind: "panel", target: el.dataset.id, zone, rect };
  }

  dock(id, drop) {
    if (drop.kind === "panel" && drop.zone === "center") {
      this.tree = swap(this.tree, id, drop.target);
    } else {
      const without = normalize(remove(this.tree, id), this.known);
      this.tree = drop.kind === "edge" ? edge(without, id, drop.zone)
        : normalize(insert(without, drop.target, id, drop.zone), this.known);
    }
    this.tree = normalize(this.tree, this.known);
    this.render();
  }

  // -- close, restore, pop out ----------------------------------------------------------

  close(id) {
    this.tree = normalize(remove(this.tree, id), this.known);
    if (!this.closed.includes(id)) this.closed.push(id);
    this.render();
  }

  reopen(id) {
    this.closed = this.closed.filter((x) => x !== id);
    this.tree = edge(this.tree, id, "right");
    this.render();
  }

  renderRestore() {
    const hidden = [...this.closed];
    this.restoreEl.replaceChildren();
    if (!hidden.length) return;
    const btn = document.createElement("button");
    btn.textContent = `Closed panels (${hidden.length})`;
    const menu = document.createElement("div");
    menu.className = "menu";
    menu.hidden = true;
    for (const id of hidden) {
      const item = document.createElement("button");
      item.textContent = this.panels.get(id).name;
      item.onclick = () => this.reopen(id);
      menu.appendChild(item);
    }
    btn.onclick = () => { menu.hidden = !menu.hidden; };
    this.restoreEl.append(menu, btn);
  }

  popout(id) {
    const panel = this.panels.get(id);
    const r = panel.el.getBoundingClientRect();
    const url = new URL(location.href);
    url.searchParams.set("popout", id);
    const win = window.open(url.toString(), `momo-${id}`,
      `popup,width=${Math.round(r.width)},height=${Math.round(r.height)},left=${Math.round(window.screenX + r.left + 30)},top=${Math.round(window.screenY + r.top + 30)}`);
    if (!win) return;
    const before = clone(this.tree);
    this.popped.set(id, { win, before });
    this.tree = normalize(remove(this.tree, id), this.known);
    this.render();
    const timer = setInterval(() => {
      if (!win.closed) return;
      clearInterval(timer);
      this.unpop(id);
    }, 500);
  }

  unpop(id) {
    const info = this.popped.get(id);
    this.popped.delete(id);
    if (!info || this.closed.includes(id)) return;
    const now = new Set(ids(this.tree));
    const then = new Set(ids(info.before));
    const same = [...then].every((x) => x === id || now.has(x)) && [...now].every((x) => then.has(x));
    this.tree = same ? normalize(info.before, this.known) : edge(this.tree, id, "right");
    this.render();
  }
}

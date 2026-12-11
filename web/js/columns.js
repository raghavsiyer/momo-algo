// Columns you can reorder by dragging their headers sideways. A line shows
// where the column will land; letting go moves it. The order is kept in the
// panel's prefs ("cols"), so it survives reloads. A plain click (no drag)
// still reaches the header's own click handler, so Top Gainers still sorts.

const DRAG_PX = 6;

// Header tooltips, for columns whose name doesn't say it all.
export const COLUMN_TITLES = {
  ap: "ATRP: the average true range of the last 14 one-minute bars, as a % of the last one's close",
};

// The columns in the saved order. Columns added since the order was saved go
// back where they sit by default (after the column that precedes them), and
// "fixed" columns (the blank one under Top Gainers' link button) stay last.
export function ordered(all, saved) {
  const byKey = new Map(all.map((c) => [c.key, c]));
  const movable = all.filter((c) => !c.fixed);
  let keys = (Array.isArray(saved) ? saved : []).filter((k) => byKey.has(k) && !byKey.get(k).fixed);
  keys = [...new Set(keys)];
  movable.forEach((c, i) => {
    if (keys.includes(c.key)) return;
    const before = movable.slice(0, i).reverse().find((p) => keys.includes(p.key));
    keys.splice(before ? keys.indexOf(before.key) + 1 : 0, 0, c.key);
  });
  return [...keys.map((k) => byKey.get(k)), ...all.filter((c) => c.fixed)];
}

// Changes to the default order made after orders were already saved. Each also
// moves its columns in a saved order, once (prefs.colsV counts the ones done),
// so a column dragged elsewhere stays there but these land where they now go.
const CHANGES = [
  (keys) => placedAfter(keys, "v", ["f", "rd"]),   // Float, Relative Volume(Daily Rate) right after Volume
  (keys) => placedBefore(keys, "dv", ["tm"]),      // Trades/min right before Dollar Volume
];

// Bring a panel's saved order up to date; true when the prefs changed.
export function upgraded(prefs) {
  const done = Number.isInteger(prefs.colsV) ? prefs.colsV : 0;
  if (done >= CHANGES.length) return false;
  if (Array.isArray(prefs.cols)) for (const change of CHANGES.slice(done)) prefs.cols = change(prefs.cols);
  prefs.colsV = CHANGES.length;
  return true;
}

// *keys* with *moving* (those of them it has, in that order) right after *anchor*.
export function placedAfter(keys, anchor, moving) { return placed(keys, anchor, moving, 1); }

// The same, right before *anchor*.
export function placedBefore(keys, anchor, moving) { return placed(keys, anchor, moving, 0); }

function placed(keys, anchor, moving, offset) {
  if (!keys.includes(anchor) || moving.includes(anchor)) return keys;
  const rest = keys.filter((k) => !moving.includes(k));
  rest.splice(rest.indexOf(anchor) + offset, 0, ...moving.filter((k) => keys.includes(k)));
  return rest;
}

// Let the header row's cells be dragged. onMove(key, toIndex) gets the column's
// new place among the header's cells.
export function draggableHeader(headRow, onMove) {
  let swallowClick = false;
  headRow.addEventListener("click", (ev) => {
    if (swallowClick) { ev.stopPropagation(); ev.preventDefault(); swallowClick = false; }
  }, true);
  headRow.addEventListener("mousedown", (ev) => {
    const th = ev.target.closest("th");
    if (!th || ev.button !== 0 || th.dataset.fixed === "1") return;
    const startX = ev.clientX;
    const cells = () => [...headRow.children];
    let started = false, ghost = null, line = null, target = -1;
    const begin = () => {
      started = true;
      th.classList.add("col-dragging");
      ghost = document.createElement("div");
      ghost.className = "dock-ghost";
      ghost.textContent = th.dataset.label || th.textContent.replace(/[▼▲]/g, "").trim() || "column";
      line = document.createElement("div");
      line.className = "col-drop";
      document.body.append(ghost, line);
      document.body.style.cursor = "grabbing";
    };
    const place = (x) => {
      const list = cells();
      const last = list.findLastIndex((c) => c.dataset.fixed !== "1");
      let i = 0;
      while (i <= last && x > list[i].getBoundingClientRect().left + list[i].offsetWidth / 2) i++;
      return i;
    };
    const move = (e) => {
      if (!started) {
        if (Math.abs(e.clientX - startX) < DRAG_PX) return;
        begin();
      }
      ghost.style.left = `${e.clientX + 12}px`;
      ghost.style.top = `${e.clientY + 10}px`;
      target = place(e.clientX);
      const list = cells();
      const head = headRow.getBoundingClientRect();
      const edge = target < list.length ? list[target].getBoundingClientRect().left
        : list[list.length - 1].getBoundingClientRect().right;
      Object.assign(line.style, { left: `${edge - 1}px`, top: `${head.top}px`, height: `${head.height}px` });
    };
    const up = () => {
      window.removeEventListener("mousemove", move);
      window.removeEventListener("mouseup", up);
      if (!started) return;
      swallowClick = true;
      setTimeout(() => { swallowClick = false; }, 0);
      th.classList.remove("col-dragging");
      ghost.remove();
      line.remove();
      document.body.style.cursor = "";
      const from = cells().indexOf(th);
      let to = target;
      if (to > from) to -= 1;            // the column leaves its old place first
      if (to !== from && to >= 0) onMove(th.dataset.key, to);
    };
    window.addEventListener("mousemove", move);
    window.addEventListener("mouseup", up);
  });
}

// The columns a panel shows: *all* (in their saved order) without the ones its columns
// menu hides (colmenu.js; prefs.hidden). Fixed columns always show, and so does every
// column when the list would hide them all.
export function visible(all, hidden) {
  const hide = new Set(Array.isArray(hidden) ? hidden : []);
  const out = all.filter((c) => c.fixed || !hide.has(c.key));
  return out.some((c) => !c.fixed) ? out : all;
}

// A header drag with some columns hidden: *key* to place *to* among the shown ones
// (as the header has them); the hidden ones keep their places among the rest. Returns
// the new order of every movable column, hidden ones too.
export function movedShown(all, hidden, key, to) {
  const hide = new Set(Array.isArray(hidden) ? hidden : []);
  const rest = all.filter((c) => !c.fixed && c.key !== key).map((c) => c.key);
  if (!all.some((c) => c.key === key && !c.fixed)) return all.filter((c) => !c.fixed).map((c) => c.key);
  const shown = rest.filter((k) => !hide.has(k));
  if (to < shown.length) rest.splice(rest.indexOf(shown[to]), 0, key);
  else rest.splice(shown.length ? rest.indexOf(shown[shown.length - 1]) + 1 : rest.length, 0, key);
  return rest;
}

// Move *key* to place *to* among the movable columns; returns the new key list.
export function moved(columns, key, to) {
  const keys = columns.filter((c) => !c.fixed).map((c) => c.key);
  const from = keys.indexOf(key);
  if (from < 0) return keys;
  keys.splice(from, 1);
  keys.splice(Math.min(to, keys.length), 0, key);
  return keys;
}

// Column widths you set by dragging. Grab the line between two column headers
// and drag it: the column on its left gets wider or narrower and the columns to
// its right move with the line. Double-click the line to give that column its
// own width back. Widths are kept in the panel's prefs ("widths", px by column
// key), so they survive new rows, re-renders, moved columns (columns.js) and
// reloads.
//
// Why CSS rules and not the <col> widths: the tables lay themselves out (a
// table.grid has no set width, so its table-layout: fixed doesn't apply), and
// there a column is never narrower than its widest cell, whatever its <col>
// says. A rule giving every cell of the column the same width, min-width and
// max-width does hold, below the text's width too (the text then ends in "…").
// The rules go by place (nth-child; a panel's <col>s and cells are in its
// header's order) and are rewritten whenever the header row is rebuilt, which
// is what moving a column does.
//
// A panel wider than its table stretches every column by the same factor,
// dragged ones too; while dragging, the stored width is corrected so the line
// stays under the mouse.

export const MIN_PX = 20;     // the narrowest a dragged column gets
const EDGE_PX = 5;            // this close to a header's side counts as on its line

let made = 0;

// The CSS that gives each column in *widths* its width. *keys*: the header's
// columns in order (null for one that can't be resized); *sel*: the table.
export function widthRules(sel, keys, widths) {
  const out = [];
  keys.forEach((key, i) => {
    const w = key ? Number(widths?.[key]) : NaN;
    if (!(w > 0)) return;
    out.push(`${sel} > * > tr > :nth-child(${i + 1}) { width: ${w}px; min-width: ${w}px; max-width: ${w}px; text-overflow: ellipsis; }`);
    // In a stretched table the wider of the <col> and the cells wins, so the <col> too.
    out.push(`${sel} > colgroup > col:nth-child(${i + 1}) { width: ${w}px !important; }`);
  });
  return out.join("\n");
}

// Let the columns of *table* (already in its place in the page) be resized by
// dragging the lines between its headers. *prefs*: the panel's prefs; *save*
// stores them.
export function resizableColumns(table, prefs, save) {
  const doc = table.ownerDocument, win = doc.defaultView;
  const head = table.tHead.rows[0];
  if (!prefs.widths || typeof prefs.widths !== "object" || Array.isArray(prefs.widths)) prefs.widths = {};
  table.dataset.rz = String(++made);
  const sel = `table[data-rz="${table.dataset.rz}"]`;
  const style = doc.createElement("style");
  table.before(style);
  const keys = () => [...head.cells].map((th) => (th.dataset.fixed === "1" ? null : th.dataset.key || null));
  const paint = () => { style.textContent = widthRules(sel, keys(), prefs.widths); };
  paint();
  new MutationObserver(paint).observe(head, { childList: true });

  // The header cell whose right-hand line the mouse is on, if it can be resized.
  const lineAt = (ev) => {
    const th = ev.target.closest?.("th");
    if (!th || th.parentElement !== head) return null;
    const r = th.getBoundingClientRect();
    const cell = ev.clientX >= r.right - EDGE_PX ? th
      : ev.clientX <= r.left + EDGE_PX ? th.previousElementSibling : null;
    return cell && cell.dataset.fixed !== "1" && cell.dataset.key ? cell : null;
  };

  // Make *cell*'s column *want* px wide as drawn. Where the panel stretches the
  // table, a stored width draws wider, so it's scaled until the two agree.
  const fit = (cell, key, want) => {
    for (let i = 0; i < 4; i++) {
      const had = Number(prefs.widths[key]);
      const got = cell.getBoundingClientRect().width;
      if (had > 0 && Math.abs(got - want) < 0.75) return;
      prefs.widths[key] = Math.max(1, Math.round(had > 0 && got > 0 ? had * want / got : want));
      paint();
    }
  };

  let hot = null, dragging = false, swallow = false;
  const mark = (cell) => {
    if (cell === hot) return;
    hot?.classList.remove("rz-line");
    hot = cell;
    hot?.classList.add("rz-line");
    head.classList.toggle("rz-on", !!cell);
  };
  head.addEventListener("mousemove", (ev) => { if (!dragging) mark(lineAt(ev)); });
  head.addEventListener("mouseleave", () => { if (!dragging) mark(null); });

  // A press on a line is neither a sort (the header's click) nor a column move.
  head.addEventListener("click", (ev) => {
    if (swallow) { ev.stopPropagation(); ev.preventDefault(); }
  }, true);
  head.addEventListener("mousedown", (ev) => {
    if (ev.button !== 0) return;
    const cell = lineAt(ev);
    if (!cell) return;
    ev.preventDefault();
    ev.stopPropagation();       // capture phase: columns.js's mousedown never hears it
    swallow = true;
    dragging = true;
    mark(cell);
    const key = cell.dataset.key;
    const x0 = ev.clientX, w0 = cell.getBoundingClientRect().width;
    let moved = false;
    doc.documentElement.classList.add("rz-drag");
    const move = (e) => {
      if (!moved && e.clientX === x0) return;
      moved = true;
      fit(cell, key, Math.max(MIN_PX, w0 + e.clientX - x0));
    };
    const up = () => {
      win.removeEventListener("mousemove", move);
      win.removeEventListener("mouseup", up);
      doc.documentElement.classList.remove("rz-drag");
      dragging = false;
      mark(null);
      if (moved) save();
      win.setTimeout(() => { swallow = false; }, 0);
    };
    win.addEventListener("mousemove", move);
    win.addEventListener("mouseup", up);
  }, true);

  head.addEventListener("dblclick", (ev) => {
    const cell = lineAt(ev);
    if (!cell) return;
    ev.preventDefault();
    ev.stopPropagation();
    if (!(cell.dataset.key in prefs.widths)) return;
    delete prefs.widths[cell.dataset.key];
    paint();
    save();
  });
}

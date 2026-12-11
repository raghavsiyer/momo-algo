// Each table panel's columns menu (the user, 2026-12-10: "toggle on or off any of the
// columns i want"): the button in its title bar, or a right-click on its header, opens
// a box per column, in the panel's order. Ticked columns show; the rest are kept in the
// panel's prefs ("hidden"), so they stay hidden after a reload. At least one stays.
//
// *panel* gives: el (the menu opens in it), head (its header row), columnList() (every
// column, in its saved order), prefs.hidden, and setHidden(keys) (saves and redraws).
import { ICONS } from "./icons.js";

// Names for columns whose header is blank.
const NAMES = { arrow: "Arrows (moved up or down the list)" };

export function columnsMenu(panel, bar) {
  const b = document.createElement("button");
  b.className = "tbtn cols";
  b.title = "Columns: show or hide them";
  b.innerHTML = ICONS.columns;
  b.onclick = (ev) => { ev.stopPropagation(); toggleColumnMenu(panel); };
  bar.insertBefore(b, bar.querySelector(".tbtn"));   // before pop-out and close
  panel.colButton = b;
  panel.head.addEventListener("contextmenu", (ev) => {
    ev.preventDefault();
    if (!panel.colMenu) toggleColumnMenu(panel);
  });
}

export function toggleColumnMenu(panel) {
  if (panel.colMenu) { closeColumnMenu(panel); return; }
  const menu = document.createElement("div");
  menu.className = "bellmenu colmenu";
  const cols = panel.columnList().filter((c) => !c.fixed);
  const all = document.createElement("label");
  all.className = "all";
  const allBox = document.createElement("input");
  allBox.type = "checkbox";
  all.append(allBox, document.createTextNode("Show All"));
  menu.append(all, document.createElement("hr"));
  const hidden = () => new Set(Array.isArray(panel.prefs.hidden) ? panel.prefs.hidden : []);
  const boxes = [];
  const sync = () => {
    const h = hidden();
    const shown = cols.filter((c) => !h.has(c.key)).length;
    allBox.checked = shown === cols.length;
    allBox.indeterminate = shown > 0 && shown < cols.length;
    for (const [c, box] of boxes) {
      box.checked = !h.has(c.key);
      box.disabled = box.checked && shown === 1;     // the last one shown stays
    }
  };
  for (const c of cols) {
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.onchange = () => {
      const h = hidden();
      if (box.checked) h.delete(c.key); else h.add(c.key);
      panel.setHidden([...h]);
      sync();
    };
    label.append(box, document.createTextNode(c.label || NAMES[c.key] || c.key));
    menu.appendChild(label);
    boxes.push([c, box]);
  }
  allBox.onchange = () => {
    // Show All; unticked, everything but the first column
    panel.setHidden(allBox.checked ? [] : cols.slice(1).map((c) => c.key));
    sync();
  };
  sync();
  menu.addEventListener("mousedown", (e) => e.stopPropagation());
  menu.addEventListener("contextmenu", (e) => e.preventDefault());
  panel.el.appendChild(menu);
  panel.colMenu = menu;
  panel.colOutside = (e) => {
    if (!menu.contains(e.target) && !panel.colButton?.contains(e.target)) closeColumnMenu(panel);
  };
  panel.colKey = (e) => { if (e.key === "Escape") closeColumnMenu(panel); };
  setTimeout(() => {
    document.addEventListener("mousedown", panel.colOutside);
    document.addEventListener("keydown", panel.colKey);
  }, 0);
}

export function closeColumnMenu(panel) {
  panel.colMenu?.remove();
  panel.colMenu = null;
  document.removeEventListener("mousedown", panel.colOutside);
  document.removeEventListener("keydown", panel.colKey);
}

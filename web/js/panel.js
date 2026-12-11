// What every panel shares: its frame and title bar (pop-out, close), its link
// button, and settings kept in localStorage.
import { ICONS } from "./icons.js";
import { LINK_COLORS } from "./colors.js";

export function loadPrefs(key, defaults) {
  try { return { ...defaults, ...JSON.parse(localStorage.getItem(`momo-${key}`) || "{}") }; }
  catch { return { ...defaults }; }
}
export function savePrefs(key, prefs) {
  localStorage.setItem(`momo-${key}`, JSON.stringify(prefs));
}

export function frame({ id, kind, app }) {
  const el = document.createElement("div");
  el.className = `panel ${kind}panel`;
  el.dataset.id = id;
  const bar = document.createElement("div");
  bar.className = `titlebar ${kind === "gainers" ? "tg" : kind}`;
  const title = document.createElement("span");
  title.className = "title";
  const pop = document.createElement("button");
  pop.className = "tbtn";
  pop.title = app.popoutMode ? "" : "Pop out";
  pop.innerHTML = ICONS.popout;
  pop.hidden = app.popoutMode;
  pop.onclick = () => app.layout.popout(id);
  const close = document.createElement("button");
  close.className = "tbtn";
  close.title = "Close";
  close.innerHTML = ICONS.close;
  close.onclick = () => (app.popoutMode ? window.close() : app.layout.close(id));
  bar.append(title);
  // Halts and the News Room share a spot (layout.js PAIR): Auto follows the session,
  // or pick one to keep it (the user, 2026-12-10: "auto mode and i can manually choose").
  if ((id === "halts" || id === "newsroom") && !app.popoutMode) {
    const pick = document.createElement("select");
    pick.className = "pairpick tg-session";
    pick.title = "Auto: Halts 9:30-4:00 ET, News Room otherwise";
    for (const [v, label] of [["auto", "Auto"], ["halts", "Halts"], ["newsroom", "News Room"]]) {
      const o = document.createElement("option");
      o.value = v;
      o.textContent = label;
      pick.appendChild(o);
    }
    pick.value = localStorage.getItem("momo-pair-mode") || "auto";
    pick.onchange = () => app.layout.setPairMode(pick.value);
    bar.append(pick);
  }
  bar.append(pop, close);
  el.appendChild(bar);
  return { el, bar, title };
}

// The link button: panels with the same colour share symbol clicks.
export function linkButton(app, panel) {
  const b = document.createElement("button");
  b.className = "hbtn link";
  b.innerHTML = ICONS.link;
  b.title = "Link colour: symbols clicked here open in the Stock Quote panel with the same colour";
  const paint = () => {
    const c = panel.prefs.link;
    b.classList.toggle("none", !c);
    b.style.background = c || "";
  };
  b.onclick = (ev) => {
    ev.stopPropagation();
    const i = LINK_COLORS.indexOf(panel.prefs.link);
    panel.prefs.link = LINK_COLORS[(i + 1) % LINK_COLORS.length];
    panel.savePrefs();
    paint();
  };
  paint();
  return b;
}

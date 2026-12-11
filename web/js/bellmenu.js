// The bell menu of a panel with alert kinds to pick (the two scanners, and Halts):
// Select/Unselect All, the chime, the volume, then a box for each kind. *panel*
// gives: strategies (code -> label), prefs (sounds, chime, volume), btns (the menu
// opens below them), bell, volume(), shareBell(), paintBell(), savePrefs(), and
// optionally bellExtra(menu) to add rows of its own at the bottom (Halts' seconds).
import { ICONS } from "./icons.js";
import { CHIMES, play } from "./sound.js";

export function toggleBellMenu(panel) {
  if (panel.menu) { closeBellMenu(panel); return; }
  const menu = document.createElement("div");
  menu.className = "bellmenu";
  const codes = Object.keys(panel.strategies);
  const top = document.createElement("div");
  top.className = "top";
  const all = document.createElement("label");
  all.className = "all";
  const allBox = document.createElement("input");
  allBox.type = "checkbox";
  all.append(allBox, document.createTextNode("Select/Unselect All"));
  const chime = document.createElement("button");
  chime.className = "chime";
  chime.innerHTML = `${ICONS.note}<span>${panel.prefs.chime}</span>`;
  chime.onclick = (e) => { e.preventDefault(); chimeList(panel, menu, chime); };
  top.append(all, chime);
  // Volume: a slider for this panel's chimes; letting go plays one at that volume.
  const vol = document.createElement("div");
  vol.className = "volume";
  vol.innerHTML = `${ICONS.speaker}<input type="range" min="0" max="100" step="5" aria-label="Alert volume"><span class="vol-n"></span>`;
  const slider = vol.querySelector("input");
  const shown = vol.querySelector(".vol-n");
  slider.value = String(Math.round(panel.volume() * 100));
  shown.textContent = `${slider.value}%`;
  slider.oninput = () => {
    panel.prefs.volume = Number(slider.value);
    shown.textContent = `${slider.value}%`;
    panel.savePrefs();
  };
  slider.onchange = () => { panel.shareBell(); play(panel.prefs.chime, panel.volume()); };
  menu.append(top, vol, document.createElement("hr"));
  const boxes = [];
  const sync = () => {
    const n = codes.filter((c) => panel.prefs.sounds[c]).length;
    allBox.checked = n === codes.length;
    allBox.indeterminate = n > 0 && n < codes.length;
    boxes.forEach(([c, b]) => { b.checked = !!panel.prefs.sounds[c]; });
    panel.paintBell();
  };
  for (const code of codes) {
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.onchange = () => { panel.prefs.sounds = { ...panel.prefs.sounds, [code]: box.checked }; sync(); panel.shareBell(); };
    label.append(box, document.createTextNode(panel.strategies[code]));
    menu.appendChild(label);
    boxes.push([code, box]);
  }
  allBox.onchange = () => {
    panel.prefs.sounds = { ...panel.prefs.sounds, ...Object.fromEntries(codes.map((c) => [c, allBox.checked])) };
    sync();
    panel.shareBell();
  };
  sync();
  if (panel.bellExtra) panel.bellExtra(menu);
  menu.addEventListener("mousedown", (e) => e.stopPropagation());
  panel.btns.after(menu);
  panel.menu = menu;
  panel.outside = (e) => { if (!menu.contains(e.target) && !panel.bell.contains(e.target)) closeBellMenu(panel); };
  setTimeout(() => document.addEventListener("mousedown", panel.outside), 0);
}

function chimeList(panel, menu, chime) {
  menu.querySelector(".chimelist")?.remove();
  const list = document.createElement("div");
  list.className = "chimelist";
  for (const name of Object.keys(CHIMES)) {
    const b = document.createElement("button");
    b.textContent = name;
    if (name === panel.prefs.chime) b.classList.add("sel");
    b.onclick = (e) => {
      e.preventDefault();
      panel.prefs.chime = name;
      panel.shareBell();
      chime.querySelector("span").textContent = name;
      play(name, panel.volume());
      list.remove();
    };
    list.appendChild(b);
  }
  menu.appendChild(list);
}

export function closeBellMenu(panel) {
  panel.menu?.remove();
  panel.menu = null;
  document.removeEventListener("mousedown", panel.outside);
}

import { Store } from "./store.js";
import { pickTransport } from "./transport.js";
import { Layout } from "./layout.js";
import { ScannerPanel } from "./scanner.js";
import { GainersPanel } from "./gainers.js";
import { PillarsPanel } from "./pillars.js";
import { QuotePanel } from "./quote.js";
import { NewsRoomPanel } from "./newsroom.js";
import { HaltsPanel } from "./halts.js";
import { ChartPanel } from "./chart.js";

const STALE_MS = 30_000;   // the engine writes a heartbeat every 10 s

const store = new Store();
const transport = pickTransport(store);
const popout = new URLSearchParams(location.search).get("popout");

const app = {
  store,
  transport,
  popoutMode: !!popout,
  layout: null,
  panels: new Map(),
  // Online only when the engine is running and both its feeds work; problem()
  // says what's wrong otherwise (the title's tooltip shows it).
  problem() {
    const s = store.get("status");
    if (!transport.connected) return "Can't reach the scanner";
    if (!s || s.on !== 1 || (s.ts && Date.now() - s.ts > STALE_MS)) return "The scanner engine isn't running";
    if (s.ibkr !== 1) return "No IBKR scan: is IB Gateway running?";
    if (s.tasty !== 1) return "No tastytrade prices";
    return "";
  },
  online() {
    return !this.problem();
  },
  // A symbol clicked in *from* opens in every Stock Quote and Chart panel sharing its link colour.
  openSymbol(from, sym) {
    const color = from.prefs.link;
    for (const p of this.panels.values()) {
      if (p.show && p !== from && color && p.prefs.link === color) p.show(sym);
    }
    if (popout && window.opener && !window.opener.closed) {
      try { window.opener.postMessage({ momo: "open", color, sym }, location.origin); } catch { /* closed */ }
    }
  },
};

window.addEventListener("message", (ev) => {
  if (ev.origin !== location.origin || ev.data?.momo !== "open") return;
  for (const p of app.panels.values()) if (p.show && ev.data.color && p.prefs.link === ev.data.color) p.show(ev.data.sym);
});

const make = {
  hod: () => new ScannerPanel(app, "hod"),
  ru: () => new ScannerPanel(app, "ru"),
  gainers: () => new GainersPanel(app),
  quote: () => new QuotePanel(app),
  // New in a saved layout: it goes along the right edge (layout.js).
  newsroom: () => new NewsRoomPanel(app),
  // New in a saved layout: it goes under Top Gainers (layout.js).
  pillars: () => new PillarsPanel(app),
  // New in a saved layout: it goes under Running Up (layout.js).
  halts: () => new HaltsPanel(app),
  // New in a saved layout: it goes along the right edge (layout.js).
  chart: () => new ChartPanel(app),
};

// An embedded frame (the Chart panel's, while it was TradingView's embed) takes the mouse for itself, so a drag
// across it (a gutter, a panel being docked, a column) would stop dead; while the
// mouse is held down on the page, frames let it through (app.css body.pressing).
window.addEventListener("mousedown", () => document.body.classList.add("pressing"), true);
for (const type of ["mouseup", "blur"]) window.addEventListener(type, () => document.body.classList.remove("pressing"), true);

const root = document.getElementById("app");
if (popout && make[popout]) {
  const panel = make[popout]();
  app.panels.set(popout, panel);
  document.title = `${panel.name} — Momo Scanner`;
  root.appendChild(panel.el);
  root.style.display = "flex";
} else {
  for (const [id, fn] of Object.entries(make)) app.panels.set(id, fn());
  app.layout = new Layout(root, app.panels);
}
transport.start();

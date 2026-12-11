// The News Room's rules, apart from the page so node can test them: which
// items show (sources ticked, market cap chosen, stocks on the list) and in
// what order. The engine (webscan/newsroom.py) already keeps only small caps
// at its own limit ($2B); the cap choice here narrows that further.

// Source code -> name, in the order the sliders menu lists them.
export const SOURCES = {
  ST: "Stock Titan",
  PRN: "PR Newswire",
  BW: "Business Wire",
  CNW: "Cision Canada",
  GNW: "GlobeNewswire",
  YF: "Yahoo Finance",
  NQ: "Nasdaq.com",
  ZEN: "Zendoo chat (momo-algo)",
  HALT: "Nasdaq halts",
  SEC: "SEC EDGAR",
};

// The sliders menu's market cap choices (0: everything the engine sends).
export const CAP_CHOICES = [
  [300e6, "Under $300M"],
  [500e6, "Under $500M"],
  [1e9, "Under $1B"],
  [2e9, "Under $2B"],
  [0, "Any size the engine sends"],
];

// With no share count, a stock counts as small at or under this price (the engine's default).
export const PRICE_NO_CAP = 20;

// Sources unticked until the user ticks them (the user, 2026-12-10: SEC EDGAR).
export const OFF_BY_DEFAULT = new Set(["SEC"]);

// Whether source *code* is ticked. *sources*: code -> true or false where the user
// changed it from its default.
export function sourceOn(sources, code) {
  const v = sources?.[code];
  return v === undefined ? !OFF_BY_DEFAULT.has(code) : v !== false;
}

// What to keep in the prefs for *code* ticked or not: nothing when that's its default.
export function sourceChoice(code, on) {
  return on === !OFF_BY_DEFAULT.has(code) ? undefined : on;
}

// Whether *item* shows. *sources*: as sourceOn; *maxCap*: 0 for any;
// *watched*: Set of symbols on Top Gainers or in the Quote panel, which always show.
export function shows(item, { sources = {}, maxCap = 0, watched = new Set() } = {}) {
  if (!item || !sourceOn(sources, item.s)) return false;
  const tickers = item.t || [];
  if (!tickers.length) return false;
  if (tickers.some((t) => watched.has(t))) return true;
  if (!maxCap) return true;
  return tickers.some((_, i) => {
    const cap = item.m?.[i] || 0;
    const price = item.p?.[i] || 0;
    if (cap) return cap <= maxCap;
    if (price) return price <= PRICE_NO_CAP;
    return true;                // neither known: most likely OTC or a new listing
  });
}

// Oldest first (the newest at the bottom, as the reference shows), ties by id.
export function ordered(news) {
  return Object.entries(news || {})
    .filter(([, it]) => it && Number.isFinite(it.ms))
    .sort(([a, x], [b, y]) => x.ms - y.ms || (a < b ? -1 : a > b ? 1 : 0));
}

// The status dot for a source in the sliders menu: "ok", "bad", "off" or "wait".
export function health(src) {
  if (!src) return "wait";
  if (src.off) return "off";
  if (src.ok === 1) return "ok";
  if (src.ok === 0) return "bad";
  return "wait";
}

// How long after the page opens a running engine's News Room has to say so
// (it writes its sources' health the moment it starts) before the panel says
// the engine has none.
export const ROOM_WAIT_MS = 8_000;

// The panel's state: "down" (the engine isn't reachable), "on" (its News Room
// has reported), "starting" (reachable, no report yet), or "none" (an engine with
// no News Room: started before it was added, or "newsroom_on": false). A scanner
// started before it existed said "online" over an empty list (the user, 2026-12-04).
export function roomState({ up, sources, waitedMs }) {
  if (!up) return "down";
  if (sources && Object.keys(sources).length) return "on";
  return waitedMs < ROOM_WAIT_MS ? "starting" : "none";
}

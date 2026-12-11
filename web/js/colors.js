// Cell colours, measured from the reference screenshots. Each ramp is a list
// of [value, colour] anchors with straight blends between them.

function hex(c) {
  const n = parseInt(c.slice(1), 16);
  return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
}
function css([r, g, b]) {
  return `rgb(${Math.round(r)},${Math.round(g)},${Math.round(b)})`;
}
function ramp(anchors) {
  const pts = anchors.map(([v, c]) => [v, hex(c)]);
  return (v) => {
    if (!Number.isFinite(v)) return null;
    if (v <= pts[0][0]) return pts[0][1];
    for (let i = 1; i < pts.length; i++) {
      const [v1, c1] = pts[i];
      if (v <= v1) {
        const [v0, c0] = pts[i - 1];
        const f = (v - v0) / (v1 - v0);
        return c0.map((x, k) => x + (c1[k] - x) * f);
      }
    }
    return pts[pts.length - 1][1];
  };
}

// Top Gainers' Change From Close and Gap: #7de17c at 0% to #00f415 at 100%
// (fits all 22 measured cells within 1-2 levels). Below 0, the same in red.
const gainUp = ramp([[0, "#7de17c"], [100, "#00f415"]]);
const gainDown = ramp([[-100, "#f41500"], [0, "#e17d7d"]]);
// The scanners' are darker greens: #42db49 at 15% or less to #00ef05 at 85%.
const scanUp = ramp([[15, "#42db49"], [85, "#00ef05"]]);

// Float, solid bands (the user, 2026-12-08): cyan up to 5M, bright green under 10M,
// green under 20M, pale green under 40M, very pale green under 50M, white from 50M.
const FLOAT_BANDS = [[5e6, "#00f9ff", true], [10e6, "#0dff47"], [20e6, "#3ffe57"], [40e6, "#b1ffb5"],
  [50e6, "#d4ffd6"]].map(([v, c, upTo]) => [v, hex(c), !!upTo]);
export function floatColor(v) {
  if (!Number.isFinite(v) || !(v > 0)) return null;
  for (const [edge, c, upTo] of FLOAT_BANDS) if (upTo ? v <= edge : v < edge) return c;
  return hex("#ffffff");
}

// Volume, the same bands everywhere (the user, 2026-12-08): white under 100K, light blue
// under 1M, dark blue under 10M, slate from 10M. Solid bands, no blending.
const VOLUME_BANDS = [[100e3, "#ffffff"], [1e6, "#accbf7"], [10e6, "#203c64"]].map(([v, c]) => [v, hex(c)]);
const VOLUME_TOP = hex("#303c4f");
export function volumeColor(v) {
  if (!Number.isFinite(v)) return null;
  for (const [below, c] of VOLUME_BANDS) if (v < below) return c;
  return VOLUME_TOP;
}
const tgVolume = volumeColor;
const scVolume = volumeColor;

export const STRATEGY_COLORS = {
  sq10: "#00f9ff",   // measured
  fm: "#00ffa5",     // measured
  sq5: "#ffefa5",    // measured
  ru: "#0bb65d",     // measured
  // not in the screenshots: chosen to sit with the measured ones
  "52w": "#ff9ff3",
  lmr: "#a5d8ff",
  lhr20: "#e0b0ff",
  lvh: "#8aa4c8",    // muted steel blue (the user's pick, after #ffc58f was too brown and coral #ff8a80 not liked)
  mmr20: "#d6f5a5",
  mhr20: "#b9f2d0",
  mhru: "#f5d6a5",
  lhr: "#c3a5ff",
};

function ink(rgb) {
  const [r, g, b] = rgb.map((x) => {
    x /= 255;
    return x <= 0.03928 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.22 ? "#000" : "#f1f5f9";
}

// {bg, fg} or null (leave the row's own colours)
function paint(rgb) {
  return rgb ? { bg: css(rgb), fg: ink(rgb) } : null;
}

export const cell = {
  gainerChange: (v) => paint(v >= 0 ? gainUp(v) : gainDown(v)),
  scannerChange: (v) => paint(v >= 0 ? scanUp(v) : gainDown(v)),
  float: (v) => (floatColor(v) ? paint(floatColor(v)) : null),
  gainerVolume: (v) => (Number.isFinite(v) ? paint(tgVolume(v)) : null),
  scannerVolume: (v) => (Number.isFinite(v) ? paint(scVolume(v)) : null),
  strategy: (code) => paint(hex(STRATEGY_COLORS[code] || "#d0d7e2")),
};

export const LINK_COLORS = ["#d3e757", "#00db56", "#38bdf8", "#f472b6", "#fb923c", null];

export const FLAME_COLORS = { red: "#d32f2f", orange: "#f57c00", yellow: "#fbc02d" };
// An SEC filing's flame, by the same ages (the user, 2026-12-10: "3 shades of blue, bright
// light blue, medium, and dark muted"); the glyph inside is navy instead of brown.
export const SEC_FLAME_COLORS = { red: "#5fd0ff", orange: "#2f7fe0", yellow: "#3f5a7a" };

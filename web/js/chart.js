// Chart: one stock's candles from tastytrade, drawn with TradingView's Lightweight
// Charts (web/vendor, Apache 2.0). Type a symbol, or click one in a panel with the
// same link colour (as the Stock Quote panel). The bars are the engine's, from
// tastytrade's candles (webscan/charts.py), live: the free TradingView embed this
// replaced (2026-12-10, the user: "just use tastytrade fully") showed TradingView's
// own data, 15 minutes late for US stocks. tastytrade carries Nasdaq, BX, PSX and
// FINRA's prints but not NYSE Arca, Cboe, NYSE, IEX or MEMX, so volume reads about
// half the whole market's, and a high or low made only on those can be missing.
// Extended hours (04:00-20:00 ET) as before; the studies as before, in the user's
// order (2026-12-08: "vwap, ema, and then vol"): VWAP, EMA 9, EMA 20, then volume in
// a pane of its own; then VMACD (2026-12-10, the user: "add VMACD (volatility)"), as
// their Quantower charts and momo-algo have it: MACD-V, 12, 26, 9, ATR 26. EMA 200,
// MA 50 and MA 200 too (2026-12-10, the user), in the colours and widths of their
// Quantower Key Moving Averages. Times are Pacific, as everywhere on the page.
import * as fmt from "./format.js";
import { ICONS } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";

// [label, interval the engine knows (webscan/charts.py INTERVALS)]
// 10s and 2m since 2026-12-10 (the user).
export const INTERVALS = [["10s", "10s"], ["1m", "1m"], ["2m", "2m"], ["5m", "5m"], ["15m", "15m"], ["1h", "1h"], ["D", "D"]];
// The TradingView chart's interval values, kept in saved prefs until 2026-12-10.
const OLD_INTERVALS = { 1: "1m", 5: "5m", 15: "15m", 60: "1h", D: "D" };

export const COLORS = {
  up: "#089981", down: "#f23645",
  volUp: "rgba(8, 153, 129, 0.5)", volDown: "rgba(242, 54, 69, 0.5)",
  vwap: "#2962ff", ema9: "#f7c948", ema20: "#e040fb",
  // as ScalpFeed's KeyMovingAverages draws them: MediumPurple, Orange, its red
  ema200: "#9370db", ma50: "#ffa500", ma200: "#dc1f4e",
  // MACD-V: its line and signal as TradingView's MACD; the histogram dim while it shrinks
  macd: "#2962ff", signal: "#ff6d00",
  histUp: "#089981", histUpFading: "rgba(8, 153, 129, 0.45)",
  histDown: "#f23645", histDownFading: "rgba(242, 54, 69, 0.45)",
  level: "rgba(148, 163, 184, 0.35)",
};
// MACD-V's settings (momo-algo config.py MACD_*, Quantower's built-in) and Spiroglou's
// levels: within +-50 it's ranging, past +-150 overextended.
export const MACD_V = { fast: 12, slow: 26, signal: 9, atr: 26 };
const MACD_V_LEVELS = [150, 50, 0, -50, -150];

// A typed or clicked symbol as the engine wants it: "nasdaq:xhg" -> "XHG".
export function cleanSymbol(text) {
  let sym = String(text || "").trim().toUpperCase();
  if (sym.includes(":")) sym = sym.slice(sym.lastIndexOf(":") + 1);
  sym = sym.replace(/[^A-Z0-9.\-]/g, "");
  return /^[A-Z][A-Z0-9.\-]{0,9}$/.test(sym) ? sym : "";
}

// The chart's key in the engine's document (webscan/charts.py chart_id).
export function chartId(sym, interval) {
  return `${sym.replace(/\./g, "_")}_${interval}`;
}

// The engine's chart (b: the bars as loaded, u: each changed since, 0 removed) as bars
// oldest first: {t, o, h, l, c, v}, t in epoch seconds. Firebase may give arrays as objects.
export function mergeBars(chart) {
  const byT = new Map();
  for (const row of Object.values(chart?.b || {})) {
    const r = Object.values(row || {});
    if (r.length >= 6) byT.set(Number(r[0]), r.slice(1, 6).map(Number));
  }
  for (const [t, row] of Object.entries(chart?.u || {})) {
    if (!row) byT.delete(Number(t));
    else byT.set(Number(t), Object.values(row).slice(0, 5).map(Number));
  }
  return [...byT.keys()].sort((a, b) => a - b).map((t) => {
    const [o, h, l, c, v] = byT.get(t);
    return { t, o, h, l, c, v };
  });
}

// Seconds to add to an epoch time to read *zone*'s wall clock as if it were UTC
// (the chart draws times as UTC), cached by the hour.
function offsetter(zone) {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: zone, year: "numeric", month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
  });
  const cache = new Map();
  return (t) => {
    const hour = Math.floor(t / 3600);
    let off = cache.get(hour);
    if (off === undefined) {
      const p = Object.fromEntries(parts.formatToParts(new Date(hour * 3600 * 1000)).map((x) => [x.type, x.value]));
      off = Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour % 24, +p.minute, +p.second) / 1000 - hour * 3600;
      cache.set(hour, off);
    }
    return off;
  };
}
const ptOffset = offsetter("America/Los_Angeles");
const etOffset = offsetter("America/New_York");

// Where a bar sits on the chart: intraday at its Pacific time, a daily bar on its date
// (tastytrade stamps those at midnight, ET or UTC; the UTC date is the trading date).
export function shownTime(t, interval) {
  return interval === "D" ? Math.floor(t / 86400) * 86400 : t + ptOffset(t);
}

// The VWAP of each bar from the session's first (an ET day: 04:00 premarket on), on
// (high + low + close) / 3, as TradingView's; NaN until the day has volume.
export function vwap(bars) {
  const out = [];
  let day = null, pv = 0, vol = 0;
  for (const b of bars) {
    const d = Math.floor((b.t + etOffset(b.t)) / 86400);
    if (d !== day) { day = d; pv = 0; vol = 0; }
    pv += ((b.h + b.l + b.c) / 3) * b.v;
    vol += b.v;
    out.push(vol > 0 ? pv / vol : NaN);
  }
  return out;
}

// An exponential moving average of the closes as TradingView's ta.ema: the first
// value is the simple average of the first *length*, NaN before it.
export function ema(bars, length) {
  const out = [];
  const k = 2 / (length + 1);
  let sum = 0, prev = NaN;
  bars.forEach((b, i) => {
    if (i < length - 1) { sum += b.c; out.push(NaN); return; }
    if (i === length - 1) prev = (sum + b.c) / length;
    else prev = b.c * k + prev * (1 - k);
    out.push(prev);
  });
  return out;
}

// A simple moving average of the closes, NaN before *length* bars (as pandas' rolling
// mean in momo-algo and Quantower's SMA).
export function sma(bars, length) {
  const out = [];
  let sum = 0;
  bars.forEach((b, i) => {
    sum += b.c;
    if (i >= length) sum -= bars[i - length].c;
    out.push(i >= length - 1 ? sum / length : NaN);
  });
  return out;
}

// The lines on the price chart, in the legend's order: [key, label, colour, width].
export const LINES = [
  ["vwap", "VWAP", COLORS.vwap, 2], ["ema9", "EMA 9", COLORS.ema9, 1], ["ema20", "EMA 20", COLORS.ema20, 1],
  ["ema200", "EMA 200", COLORS.ema200, 2], ["ma50", "MA 50", COLORS.ma50, 1], ["ma200", "MA 200", COLORS.ma200, 2],
];

// Each line's value at each bar.
export function studies(bars) {
  return {
    vwap: vwap(bars), ema9: ema(bars, 9), ema20: ema(bars, 20), ema200: ema(bars, 200),
    ma50: sma(bars, 50), ma200: sma(bars, 200),
  };
}

// MACD-V (Spiroglou 2022), as momo-algo's technical_analysis/indicators.py and the
// ScalpFeed MacdV: 100 * (EMA fast - EMA slow of the close) / ATR (Wilder's), its
// signal an EMA of that, the histogram the line less the signal. Seeded from the first
// bar (the EMAs at its close, the ATR at its range, the line and signal at 0), so the
// first day or so of a chart settles in, as on Quantower's.
export function macdV(bars, { fast, slow, signal, atr } = MACD_V) {
  const out = { line: [], signal: [], hist: [] };
  const step = (last, value, length) => last + ((value - last) * 2) / (length + 1);
  let f, sl, r, sig, prev;
  bars.forEach((b, i) => {
    let line;
    if (i === 0) {
      f = sl = b.c; r = b.h - b.l; sig = 0; line = 0;
    } else {
      f = step(f, b.c, fast);
      sl = step(sl, b.c, slow);
      const range = Math.max(b.h - b.l, Math.abs(b.h - prev), Math.abs(b.l - prev));
      r += (range - r) / atr;
      line = r > 0 ? (100 * (f - sl)) / r : 0;   // 0 only while every bar is flat
      sig = step(sig, line, signal);
    }
    prev = b.c;
    out.line.push(line);
    out.signal.push(sig);
    out.hist.push(line - sig);
  });
  return out;
}

// The histogram bar's colour: green above 0, red below; dim when it's shrinking.
export function histColor(hist, i) {
  const h = hist[i], before = i > 0 ? hist[i - 1] : 0;
  if (h >= 0) return h >= before ? COLORS.histUp : COLORS.histUpFading;
  return h <= before ? COLORS.histDown : COLORS.histDownFading;
}

// Decimals for prices: 4 under $1 (sub-penny steps), else 2.
export function decimals(price) {
  return Number.isFinite(price) && price < 1 ? 4 : 2;
}

// The library, loaded once a chart is wanted (it draws on a canvas, so not in the tests).
let library = null;
function lightweightCharts() {
  library ||= import("../vendor/lightweight-charts.js");
  return library;
}

export class ChartPanel {
  constructor(app) {
    this.app = app;
    this.id = "chart";
    this.name = "Chart";
    this.prefs = loadPrefs("chart", { symbol: "", interval: "1m", link: "#d3e757" });
    this.prefs.interval = OLD_INTERVALS[this.prefs.interval] || this.prefs.interval;
    if (!INTERVALS.some(([, v]) => v === this.prefs.interval)) this.prefs.interval = "1m";
    this.prefs.symbol = cleanSymbol(this.prefs.symbol);
    this.bars = [];
    this.lines = studies([]);
    this.lineSeries = {};
    this.macd = { line: [], signal: [], hist: [] };
    this.chart = null;

    const { el, title } = frame({ id: "chart", kind: "chart", app });
    this.el = el;
    this.titleEl = title;

    const strip = document.createElement("div");
    strip.className = "quote-search chart-strip";
    this.input = document.createElement("input");
    this.input.placeholder = "Stock Symbol";
    this.input.spellcheck = false;
    this.input.autocomplete = "off";
    this.input.addEventListener("keydown", (ev) => { if (ev.key === "Enter") this.submit(); });
    const glass = document.createElement("button");
    glass.className = "glass";
    glass.innerHTML = ICONS.search;
    glass.onclick = () => this.submit();
    this.intervals = document.createElement("div");
    this.intervals.className = "chart-intervals";
    for (const [label, value] of INTERVALS) {
      const b = document.createElement("button");
      b.textContent = label;
      b.dataset.interval = value;
      b.onclick = () => this.setInterval(value);
      this.intervals.appendChild(b);
    }
    strip.append(this.input, glass, this.intervals, linkButton(app, this));

    this.body = document.createElement("div");
    this.body.className = "chart-body";
    this.box = document.createElement("div");
    this.box.className = "chart-box";
    this.legend = document.createElement("div");
    this.legend.className = "chart-legend";
    this.macdLegend = document.createElement("div");
    this.macdLegend.className = "chart-legend";
    this.note = document.createElement("div");
    this.note.className = "q-empty chart-note";
    this.body.append(this.box, this.legend, this.macdLegend, this.note);
    el.append(strip, this.body);

    app.store.on("charts", (subs) => this.changed(subs));
    app.transport.onState(() => this.paintNote());
    this.paintIntervals();
    this.ask();
  }

  title() { return this.name; }
  savePrefs() { savePrefs("chart", this.prefs); }

  submit() {
    const sym = cleanSymbol(this.input.value);
    if (sym) this.show(sym);
    this.input.value = "";
    this.input.blur();
  }

  // A symbol clicked in a panel with this one's link colour (main.js openSymbol).
  show(sym) {
    sym = cleanSymbol(sym);
    if (!sym || sym === this.prefs.symbol) return;
    this.prefs.symbol = sym;
    this.savePrefs();
    this.ask();
  }

  setInterval(value) {
    if (value === this.prefs.interval) return;
    this.prefs.interval = value;
    this.savePrefs();
    this.paintIntervals();
    this.ask();
  }

  paintIntervals() {
    for (const b of this.intervals.children) b.classList.toggle("sel", b.dataset.interval === this.prefs.interval);
  }

  // Asks the engine for this stock and interval, and starts the chart over.
  ask() {
    const { symbol, interval } = this.prefs;
    this.key = symbol ? chartId(symbol, interval) : "";
    this.titleEl.textContent = symbol ? `Chart: ${symbol}` : "Chart";
    this.app.transport.requestChart?.(symbol, interval, this.key);
    this.bars = [];
    this.drawn = null;
    if (this.chart) this.clear();
    this.changed(new Set(["*"]));
  }

  // The engine's charts changed: redraw if this one did.
  changed(subs) {
    if (!this.key) { this.paintNote(); return; }
    let mine = subs.has("*");
    for (const s of subs) if (s === this.key || s.startsWith(`${this.key}/`)) { mine = true; break; }
    if (!mine) return;
    const data = (this.app.store.get("charts") || {})[this.key];
    this.data = data;
    this.paintNote();
    if (!data?.ok) return;
    this.draw(mergeBars(data));
  }

  paintNote() {
    const sym = this.prefs.symbol;
    let text = "";
    if (!sym) text = "Type a symbol, or click one in a scanner.";
    else if (!this.app.transport.connected) text = "Can't reach the scanner";
    else if (this.data?.e && !this.bars.length) text = this.data.e;
    else if (!this.data?.ok) text = `Loading ${sym} from tastytrade…`;
    this.note.textContent = text;
    this.note.hidden = !text;
    this.legend.hidden = this.macdLegend.hidden = !!text;
  }

  async draw(bars) {
    const ready = await this.make();
    if (!ready || this.key !== chartId(this.prefs.symbol, this.prefs.interval)) return;
    const interval = this.prefs.interval;
    const prev = this.bars;
    // The bars that changed: only the last one or two while it's live (update), else all (set).
    let from = 0;
    while (from < prev.length && from < bars.length && sameBar(prev[from], bars[from])) from++;
    const live = this.drawn === this.key && prev.length && from >= prev.length - 1 && bars.length - from <= 2;
    this.bars = bars;
    this.lines = studies(bars);
    this.macd = macdV(bars);
    const at = (i) => shownTime(bars[i].t, interval);
    const candle = (i) => ({ time: at(i), open: bars[i].o, high: bars[i].h, low: bars[i].l, close: bars[i].c });
    const vol = (i) => ({ time: at(i), value: bars[i].v, color: bars[i].c >= bars[i].o ? COLORS.volUp : COLORS.volDown });
    const line = (name) => (i) => (Number.isFinite(this.lines[name][i]) ? { time: at(i), value: this.lines[name][i] } : { time: at(i) });
    const macd = (name) => (i) => ({ time: at(i), value: this.macd[name][i] });
    const hist = (i) => ({ time: at(i), value: this.macd.hist[i], color: histColor(this.macd.hist, i) });
    const parts = [[this.candles, candle], [this.volume, vol],
      ...LINES.map(([key]) => [this.lineSeries[key], line(key)]),
      [this.macdHist, hist], [this.macdLine, macd("line")], [this.signalLine, macd("signal")]];
    if (live) {
      for (let i = from; i < bars.length; i++) for (const [series, point] of parts) series.update(point(i));
    } else {
      this.chart.timeScale().applyOptions({ secondsVisible: interval === "10s" });
      for (const [series, point] of parts) series.setData(bars.map((_, i) => point(i)));
      const d = decimals(bars.at(-1)?.c);
      const format = { type: "price", precision: d, minMove: 10 ** -d };
      for (const s of [this.candles, ...Object.values(this.lineSeries)]) s.applyOptions({ priceFormat: format });
      if (this.drawn !== this.key) this.chart.timeScale().scrollToRealTime();
      this.drawn = this.key;
    }
    this.paintLegend(this.hover ?? bars.length - 1);
    this.paintNote();
  }

  async make() {
    if (this.chart) return true;
    let lib;
    try { lib = await lightweightCharts(); }
    catch (err) { console.warn("chart library", err); this.note.textContent = "The chart library didn't load"; return false; }
    if (this.chart) return true;
    const { createChart, CandlestickSeries, HistogramSeries, LineSeries, ColorType, CrosshairMode } = lib;
    const chart = createChart(this.box, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "#0f172a" }, textColor: "#a6acb2",
        fontFamily: getComputedStyle(document.body).fontFamily, fontSize: 11,
        panes: { separatorColor: "#2a333b" },
      },
      grid: { vertLines: { color: "rgba(42, 51, 59, 0.6)" }, horzLines: { color: "rgba(42, 51, 59, 0.6)" } },
      rightPriceScale: { borderColor: "#2a333b" },
      timeScale: { borderColor: "#2a333b", timeVisible: true, secondsVisible: false, rightOffset: 6 },
      crosshair: { mode: CrosshairMode.Normal },
    });
    const quiet = { priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false };
    this.candles = chart.addSeries(CandlestickSeries, {
      upColor: COLORS.up, downColor: COLORS.down, borderVisible: false, wickUpColor: COLORS.up, wickDownColor: COLORS.down,
    });
    for (const [key, , color, lineWidth] of LINES) {
      this.lineSeries[key] = chart.addSeries(LineSeries, { color, lineWidth, ...quiet });
    }
    this.volume = chart.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false }, 1);
    // VMACD below volume: the histogram behind the line and its signal, with Spiroglou's levels
    const twoPlaces = { type: "price", precision: 2, minMove: 0.01 };
    this.macdHist = chart.addSeries(HistogramSeries, { priceFormat: twoPlaces, ...quiet }, 2);
    this.macdLine = chart.addSeries(LineSeries, { color: COLORS.macd, lineWidth: 1, priceFormat: twoPlaces, ...quiet }, 2);
    this.signalLine = chart.addSeries(LineSeries, { color: COLORS.signal, lineWidth: 1, priceFormat: twoPlaces, ...quiet }, 2);
    for (const price of MACD_V_LEVELS) {
      this.macdLine.createPriceLine({
        price, color: COLORS.level, lineWidth: 1, lineStyle: price === 0 ? 0 : 1, axisLabelVisible: false, title: "",
      });
    }
    const panes = chart.panes();
    panes[0]?.setStretchFactor(3);
    panes[1]?.setStretchFactor(1);
    panes[2]?.setStretchFactor(1.25);
    // The VMACD legend sits at the top of its pane, wherever that is after a resize.
    new ResizeObserver(() => this.placeMacdLegend()).observe(this.box);
    chart.subscribeCrosshairMove((param) => {
      const i = param.time === undefined ? null : this.indexAt(param.time);
      this.hover = i;
      this.paintLegend(i ?? this.bars.length - 1);
    });
    this.chart = chart;
    return true;
  }

  clear() {
    for (const s of [this.candles, this.volume, ...Object.values(this.lineSeries),
      this.macdHist, this.macdLine, this.signalLine]) s.setData([]);
    this.hover = null;
    this.legend.textContent = this.macdLegend.textContent = "";
  }

  indexAt(time) {
    const interval = this.prefs.interval;
    let lo = 0, hi = this.bars.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const t = shownTime(this.bars[mid].t, interval);
      if (t === time) return mid;
      if (t < time) lo = mid + 1; else hi = mid - 1;
    }
    return null;
  }

  // Top left, as TradingView's: the stock, then the bar under the crosshair (the last
  // one otherwise), then the studies' values there.
  paintLegend(i) {
    const b = this.bars[i];
    if (!b) { this.legend.textContent = this.macdLegend.textContent = ""; return; }
    const d = decimals(this.bars.at(-1)?.c);
    const p = (v) => (Number.isFinite(v) ? v.toFixed(d) : "–");
    const tone = b.c >= b.o ? COLORS.up : COLORS.down;
    const label = INTERVALS.find(([, v]) => v === this.prefs.interval)?.[0] || this.prefs.interval;
    const study = (name, text, color) => `<span style="color:${color}">${text} ${p(this.lines[name][i])}</span>`;
    this.legend.innerHTML =
      `<div><b>${this.prefs.symbol}</b> · ${label} · tastytrade ` +
      `<span style="color:${tone}">O ${p(b.o)} H ${p(b.h)} L ${p(b.l)} C ${p(b.c)}</span> ` +
      `Vol ${fmt.shares(b.v)}</div>` +
      `<div>${LINES.map(([key, text, color]) => study(key, text, color)).join(" ")}</div>`;
    const m = (v) => (Number.isFinite(v) ? v.toFixed(2) : "–");
    const { fast, slow, signal, atr } = MACD_V;
    this.macdLegend.innerHTML =
      `<div>VMACD ${fast} ${slow} ${signal} ATR ${atr} ` +
      `<span style="color:${histColor(this.macd.hist, i)}">${m(this.macd.hist[i])}</span> ` +
      `<span style="color:${COLORS.macd}">${m(this.macd.line[i])}</span> ` +
      `<span style="color:${COLORS.signal}">${m(this.macd.signal[i])}</span></div>`;
    this.placeMacdLegend();
  }

  // At the top left of the VMACD pane (the library lays the panes out; they can be dragged).
  placeMacdLegend() {
    const pane = this.chart?.panes()[2]?.getHTMLElement();
    if (!pane) return;
    const top = pane.getBoundingClientRect().top - this.body.getBoundingClientRect().top;
    this.macdLegend.style.top = `${Math.round(top) + 4}px`;
  }
}

function sameBar(a, b) {
  return a.t === b.t && a.o === b.o && a.h === b.h && a.l === b.l && a.c === b.c && a.v === b.v;
}

// node --test tests/web   (the Chart panel's bars and studies, web/js/chart.js)
import test from "node:test";
import assert from "node:assert/strict";
import { COLORS, INTERVALS, LINES, MACD_V, chartId, cleanSymbol, decimals, ema, histColor, macdV, mergeBars, shownTime, sma, studies, vwap } from "../../web/js/chart.js";

const et = (y, mo, d, h, mi) => {
  // an ET wall time in December (EST, UTC-5) as epoch seconds
  return Date.UTC(y, mo - 1, d, h + 5, mi) / 1000;
};

test("symbols as typed or clicked, and the chart's key", () => {
  assert.equal(cleanSymbol(" xhg "), "XHG");
  assert.equal(cleanSymbol("NASDAQ:XHG"), "XHG");          // a TradingView-style name kept in old prefs
  assert.equal(cleanSymbol("brk.b"), "BRK.B");
  assert.equal(cleanSymbol("$$$"), "");
  assert.equal(cleanSymbol("1ABC"), "");
  assert.equal(chartId("BRK.B", "D"), "BRK_B_D");
  assert.deepEqual(INTERVALS.map(([, v]) => v), ["10s", "1m", "2m", "5m", "15m", "1h", "D"]);
});

test("the bars as loaded, with each change since applied", () => {
  const chart = {
    b: [[60, 1, 2, 1, 1.5, 100], [120, 1.5, 1.6, 1.4, 1.5, 50], [180, 1.5, 1.5, 1.5, 1.5, 1]],
    u: { 120: [1.5, 1.7, 1.4, 1.65, 80], 240: [1.65, 1.7, 1.6, 1.7, 10], 180: 0 },
  };
  assert.deepEqual(mergeBars(chart), [
    { t: 60, o: 1, h: 2, l: 1, c: 1.5, v: 100 },
    { t: 120, o: 1.5, h: 1.7, l: 1.4, c: 1.65, v: 80 },
    { t: 240, o: 1.65, h: 1.7, l: 1.6, c: 1.7, v: 10 },
  ]);
  // Firebase can hand arrays back as objects
  assert.deepEqual(mergeBars({ b: { 0: { 0: 60, 1: 1, 2: 1, 3: 1, 4: 1, 5: 9 } } }), [{ t: 60, o: 1, h: 1, l: 1, c: 1, v: 9 }]);
  assert.deepEqual(mergeBars(undefined), []);
});

test("intraday bars sit at their Pacific time, daily bars on their date", () => {
  const t = et(2026, 12, 9, 9, 30);                        // 09:30 ET = 06:30 PT
  assert.equal(new Date(shownTime(t, "1m") * 1000).toISOString(), "2026-12-09T06:30:00.000Z");
  const july = Date.UTC(2026, 6, 9, 13, 30) / 1000;         // 09:30 EDT = 06:30 PDT
  assert.equal(new Date(shownTime(july, "5m") * 1000).toISOString(), "2026-07-09T06:30:00.000Z");
  const daily = Date.UTC(2026, 11, 9, 0, 0) / 1000;         // tastytrade's stamp (19:00 ET the evening before)
  assert.equal(new Date(shownTime(daily, "D") * 1000).toISOString(), "2026-12-09T00:00:00.000Z");
  assert.equal(new Date(shownTime(daily + 5 * 3600, "D") * 1000).toISOString(), "2026-12-09T00:00:00.000Z");
});

test("VWAP starts over each ET day, from the premarket", () => {
  const bar = (t, h, l, c, v) => ({ t, o: c, h, l, c, v });
  const bars = [
    bar(et(2026, 12, 8, 19, 59), 9, 9, 9, 1000),            // yesterday's last
    bar(et(2026, 12, 9, 4, 0), 3, 1, 2, 100),               // typical 2
    bar(et(2026, 12, 9, 4, 1), 5, 3, 4, 300),               // typical 4
    bar(et(2026, 12, 9, 4, 2), 5, 5, 5, 0),
  ];
  const v = vwap(bars);
  assert.equal(v[0], 9);
  assert.equal(v[1], 2);
  assert.equal(v[2], (2 * 100 + 4 * 300) / 400);
  assert.equal(v[3], v[2]);
  assert.ok(Number.isNaN(vwap([bar(1, 1, 1, 1, 0)])[0]));
});

test("EMAs as TradingView's: a simple average first, then exponential", () => {
  const bars = [1, 2, 3, 4, 5].map((c, i) => ({ t: i, o: c, h: c, l: c, c, v: 1 }));
  const e3 = ema(bars, 3);
  assert.ok(Number.isNaN(e3[0]) && Number.isNaN(e3[1]));
  assert.equal(e3[2], 2);
  assert.equal(e3[3], 4 * 0.5 + 2 * 0.5);
  assert.equal(e3[4], 5 * 0.5 + 3 * 0.5);
  assert.deepEqual(ema(bars.slice(0, 2), 9).every(Number.isNaN), true);
});

test("four decimals under $1", () => {
  assert.equal(decimals(0.2412), 4);
  assert.equal(decimals(1.5), 2);
  assert.equal(decimals(undefined), 2);
});

test("VMACD is MACD-V: 100 x the EMA spread over Wilder's ATR, as momo-algo's", () => {
  assert.deepEqual(MACD_V, { fast: 12, slow: 26, signal: 9, atr: 26 });
  const bars = [
    { t: 0, o: 10, h: 11, l: 9, c: 10, v: 1 },
    { t: 60, o: 10, h: 13, l: 10, c: 12, v: 1 },
  ];
  const m = macdV(bars, { fast: 2, slow: 3, signal: 2, atr: 2 });
  assert.deepEqual([m.line[0], m.signal[0], m.hist[0]], [0, 0, 0]);   // seeded from the first bar
  // EMAs 10 + 2 x 2/3 and 10 + 2 x 1/2; true range 3, ATR 2 + (3 - 2) / 2
  const line = (100 * (10 + 4 / 3 - 11)) / 2.5;
  assert.ok(Math.abs(m.line[1] - line) < 1e-9);
  assert.ok(Math.abs(m.signal[1] - (line * 2) / 3) < 1e-9);
  assert.ok(Math.abs(m.hist[1] - line / 3) < 1e-9);
  // flat bars: no range, so 0 rather than 0/0
  const flat = macdV([1, 2, 3].map((t) => ({ t, o: 5, h: 5, l: 5, c: 5, v: 1 })));
  assert.deepEqual(flat.line, [0, 0, 0]);
  assert.deepEqual(macdV([]), { line: [], signal: [], hist: [] });
});

test("the VMACD histogram is green above 0, red below, dim while it shrinks", () => {
  const h = [0, 2, 3, 1, -1, -3, -2];
  assert.deepEqual(h.map((_, i) => histColor(h, i)), [
    COLORS.histUp, COLORS.histUp, COLORS.histUp, COLORS.histUpFading,
    COLORS.histDown, COLORS.histDown, COLORS.histDownFading,
  ]);
});

test("simple moving averages, NaN until they have enough bars", () => {
  const bars = [1, 2, 3, 4, 5].map((c, i) => ({ t: i, o: c, h: c, l: c, c, v: 1 }));
  const m3 = sma(bars, 3);
  assert.ok(Number.isNaN(m3[0]) && Number.isNaN(m3[1]));
  assert.deepEqual(m3.slice(2), [2, 3, 4]);
  assert.ok(sma(bars, 9).every(Number.isNaN));
});

test("the price chart's lines: VWAP, EMA 9, 20, 200, MA 50, 200, in the legend's order", () => {
  assert.deepEqual(LINES.map(([key]) => key), ["vwap", "ema9", "ema20", "ema200", "ma50", "ma200"]);
  const bars = Array.from({ length: 250 }, (_, i) => ({ t: 1796900000 + i * 60, o: 10, h: 11, l: 9, c: 10 + (i % 7) / 10, v: 100 }));
  const s = studies(bars);
  for (const [key] of LINES) assert.equal(s[key].length, 250, key);
  assert.ok(Number.isNaN(s.ema200[198]) && Number.isFinite(s.ema200[199]));
  assert.ok(Number.isNaN(s.ma200[198]) && Number.isFinite(s.ma200[199]));
  assert.ok(Math.abs(s.ma50[249] - bars.slice(200).reduce((a, b) => a + b.c, 0) / 50) < 1e-9);
});

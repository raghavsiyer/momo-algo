// 5 Pillars Scan: the watched stocks (Top Gainers' list) that meet the 5 Pillars
// right now, sorted by Relative Volume (Daily Rate). The user, 2026-12-04:
// % change >= 10, Relative Volume (Daily) >= 5, price $2-$20, float under 20M.
// The fifth pillar, news, isn't required (as on Day Trade Dash, a stock can move
// before its news is out): the flame by the symbol shows which have it.
// A stock leaves as soon as it misses one and comes back when it meets them again.
// The engine's own 5 Pillars scan (webscan/settings.py pillars_scan: $2-$20, up
// 10%+) puts every candidate on the list: keep the two in step.
import * as fmt from "./format.js";
import { GainersPanel, column } from "./gainers.js";

export const PILLARS = {
  changeMin: 10,          // % up from the close
  rvolMin: 5,             // Relative Volume (Daily Rate)
  priceMin: 2,
  priceMax: 20,
  floatMax: 20e6,         // under this; a stock with no float known is left out
};

// Does a Top Gainers row (the engine's short fields) meet the four pillars?
export function meetsPillars(r, p = PILLARS) {
  return !!r && r.c >= p.changeMin && r.rd >= p.rvolMin
    && r.p >= p.priceMin && r.p <= p.priceMax
    && r.f > 0 && r.f < p.floatMax;
}

// Day Trade Dash's order: Relative Volume(Daily Rate), Symbol / News, Price,
// Volume, Float, Relative Volume(5 min %), then the rest as Top Gainers has them.
const COLUMNS = [
  ["rd", "RVOL (D)", 90, true], ["sym", "Symbol", 62, true],
  ["p", "Price", 49, true], ["v", "Volume", 62, true], ["f", "Float", 52, true],
  ["r5", "RVOL (5m)", 80, true], ["c", "Change (%)", 69, true],
  ["tm", "Trades/min", 58, true], ["dv", "Dollar Volume", 66, true], ["tt", "Total Trades", 62, true],
  ["g", "Gap(%)", 61, true], ["ap", "ATRP (%)", 62, true], ["pad", "", 34, false],
].map(column);

export class PillarsPanel extends GainersPanel {
  constructor(app) {
    super(app, {
      id: "pillars",
      name: "5 Pillars Scan",
      columns: COLUMNS,
      sort: "rd",
      keeps: (r) => meetsPillars(r),
      empty: "No stock meets the pillars right now.",
    });
    setInterval(() => this.paintTitle(), 1_000);
  }

  // "5 Pillars Scan: 10:27:36 (Online)"
  paintTitle() {
    this.titleEl.textContent = `${this.name}: ${fmt.hms()} (${this.app.online() ? "Online" : "Offline"})`;
    this.titleEl.title = this.app.problem() || "Up 10%+, Relative Volume (Daily) 5+, $2-$20, float under 20M. The flame shows news (not required).";
  }
}

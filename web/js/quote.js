// Stock Quote: price and change, company and exchange, and headlines with
// their flames. Type a symbol, or click one in a panel with the same link colour.
import * as fmt from "./format.js";
import { ICONS, flame } from "./icons.js";
import { frame, linkButton, loadPrefs, savePrefs } from "./panel.js";

const SHOWN = 5;

export class QuotePanel {
  constructor(app) {
    this.app = app;
    this.id = "quote";
    this.name = "Stock Quote";
    this.prefs = loadPrefs("quote", { symbol: "", link: "#d3e757", details: true });
    this.showAll = false;

    const { el, title } = frame({ id: "quote", kind: "quote", app });
    this.el = el;
    title.textContent = "Stock Quote";
    const search = document.createElement("div");
    search.className = "quote-search";
    this.input = document.createElement("input");
    this.input.placeholder = "Stock Symbol";
    this.input.spellcheck = false;
    this.input.autocomplete = "off";
    this.input.addEventListener("keydown", (ev) => { if (ev.key === "Enter") this.submit(); });
    const glass = document.createElement("button");
    glass.className = "glass";
    glass.innerHTML = ICONS.search;
    glass.onclick = () => this.submit();
    search.append(this.input, glass, linkButton(app, this));
    this.body = document.createElement("div");
    this.body.className = "quote-body scroll";
    el.append(search, this.body);

    this.body.addEventListener("click", (ev) => {
      if (ev.target.closest(".q-caret")) {
        this.prefs.details = !this.prefs.details;
        this.savePrefs();
        this.render();
      } else if (ev.target.closest(".q-more")) {
        this.showAll = !this.showAll;
        this.render();
      }
    });
    app.store.on("quotes", () => this.render());
    setInterval(() => this.render(), 30_000);
    // Today's headlines say how long ago they came; that text alone moves on each second.
    setInterval(() => this.tick(), 1000);
    if (this.prefs.symbol) this.show(this.prefs.symbol);
    else this.render();
  }

  title() { return this.name; }
  savePrefs() { savePrefs("quote", this.prefs); }

  submit() {
    const sym = this.input.value.trim().toUpperCase().replace(/[^A-Z.\/]/g, "");
    if (sym) this.show(sym);
    this.input.value = "";
    this.input.blur();
  }

  show(sym) {
    this.prefs.symbol = sym;
    this.savePrefs();
    this.showAll = false;
    this.app.transport.requestQuote(sym);
    this.render();
  }

  render() {
    const sym = this.prefs.symbol;
    if (!sym) {
      this.body.innerHTML = `<div class="q-empty">Type a symbol, or click one in a scanner.</div>`;
      return;
    }
    const q = (this.app.store.get("quotes") || {})[sym] || {};
    const up = !(q.d < 0);
    const tone = up ? "q-up" : "q-down";
    const price = Number.isFinite(q.p) ? fmt.price(q.p) : "";
    const chg = Number.isFinite(q.d) ? `${q.d >= 0 ? "" : "-"}${Math.abs(q.d).toFixed(2)} (${Math.abs(q.c ?? 0).toFixed(2)}%)` : "";
    // Company | country | sector, e.g. "Innventure Inc | US | Financial Services"
    const company = (q.co || q.se ? [q.nm, q.co, q.se] : [q.nm, q.ex]).filter(Boolean).join(" | ");
    const heads = q.h || [];
    const list = this.showAll ? heads : heads.slice(0, SHOWN);
    // A headline with no link (Zendoo's chat) is plain text, not a link to nowhere.
    const line = (h) => {
      const text = `${escapeHtml(h.h)} <span class="ago" data-ms="${Number(h.ms) || 0}">${fmt.newsTime(h.ms)}</span>`;
      return /^https?:\/\//.test(h.u || "")
        ? `<a href="${escapeHtml(encodeURI(h.u))}" target="_blank" rel="noopener noreferrer">${text}</a>`
        : `<span class="nolink">${text}</span>`;
    };
    const news = list.length
      ? `<ul class="q-news">${list.map((h) => `<li><span class="fl">${flame(fmt.flameLevel(h.ms), h.k === "sec")}</span>${line(h)}</li>`).join("")}</ul>`
      : `<div class="q-empty">${q.hl ? "No headlines in the last 5 trading days." : "Loading headlines…"}</div>`;
    this.body.innerHTML =
      `<div class="q-head"><span class="q-sym">${sym}</span>` +
      `<span class="q-caret" title="Show or hide details">${this.prefs.details ? ICONS.chevronUp : ICONS.chevronDown}</span>` +
      `<span class="q-price ${tone}">${price}</span><span class="q-chg ${tone}">${chg}</span></div>` +
      (this.prefs.details
        ? `<div class="q-company">${escapeHtml(company)}</div>` +
          `<div class="q-updated">${q.ts ? `Last updated on ${fmt.stamp(q.ts)}` : ""}</div>`
        : "") +
      `<div class="q-newshead"><span class="lbl">News Headline</span>` +
      (heads.length > SHOWN ? `<button class="q-more">${this.showAll ? "Less" : "More"} ${this.showAll ? ICONS.chevronUp : ICONS.chevronDown}</button>` : "") +
      `</div>${news}`;
  }

  // Brings each headline's "how long ago" up to date, touching only those that changed.
  tick() {
    const now = Date.now();
    for (const el of this.body.querySelectorAll(".q-news .ago")) {
      const text = fmt.newsTime(Number(el.dataset.ms), now);
      if (el.textContent !== text) el.textContent = text;
    }
  }
}

function escapeHtml(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

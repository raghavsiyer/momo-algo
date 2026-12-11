// node --test tests/web   (the News Room's rules, web/js/newsfeed.js, and its times)
import test from "node:test";
import assert from "node:assert/strict";
import { ROOM_WAIT_MS, health, ordered, roomState, shows, sourceChoice, sourceOn } from "../../web/js/newsfeed.js";
import { dayLabel, hm, shownDay } from "../../web/js/format.js";

const item = (t, m, p, s = "ST") => ({ h: "x", ms: 1, s, t, m, p });

test("market cap choice: under it shows, over it doesn't, unless the stock is on the list", () => {
  const opts = { maxCap: 500e6, watched: new Set(["BIGW"]) };
  assert.equal(shows(item(["TINY"], [50e6], [2]), opts), true);
  assert.equal(shows(item(["MID"], [900e6], [8]), opts), false);
  assert.equal(shows(item(["BIGW"], [90e9], [500]), opts), true);
  assert.equal(shows(item(["MID"], [900e6], [8]), { ...opts, maxCap: 0 }), true);     // any size
});

test("no share count: by price; neither known: shown; any small ticker of several will do", () => {
  const opts = { maxCap: 2e9 };
  assert.equal(shows(item(["CHEAP"], [0], [4]), opts), true);
  assert.equal(shows(item(["PRICY"], [0], [45]), opts), false);
  assert.equal(shows(item(["NEWCO"], [0], [0]), opts), true);
  assert.equal(shows(item(["HUGE", "TINY"], [50e9, 40e6], [300, 1]), opts), true);
  assert.equal(shows(item([], [], [])), false);
});

test("a source unticked hides its items", () => {
  assert.equal(shows(item(["TINY"], [50e6], [2], "BW"), { sources: { BW: false } }), false);
  assert.equal(shows(item(["TINY"], [50e6], [2], "ST"), { sources: { BW: false } }), true);
});

test("SEC EDGAR starts unticked: its filings show once it's ticked", () => {
  const filing = item(["TINY"], [50e6], [2], "SEC");
  assert.equal(sourceOn({}, "SEC"), false);
  assert.equal(shows(filing, { sources: {} }), false);
  assert.equal(shows(filing), false);
  const ticked = { SEC: sourceChoice("SEC", true) };
  assert.deepEqual(ticked, { SEC: true });
  assert.equal(shows(filing, { sources: ticked }), true);
  assert.equal(sourceChoice("SEC", false), undefined);          // back to its default: nothing kept
  assert.equal(sourceChoice("BW", true), undefined);
  assert.equal(sourceChoice("BW", false), false);
  assert.equal(sourceOn({}, "BW"), true);
});

test("oldest first, the newest at the bottom", () => {
  const news = { b: { ms: 200 }, a: { ms: 100 }, c: { ms: 200 }, bad: { ms: null } };
  assert.deepEqual(ordered(news).map(([id]) => id), ["a", "b", "c"]);
});

test("source health dots", () => {
  assert.equal(health(undefined), "wait");
  assert.equal(health({ nm: "SEC EDGAR", off: 1 }), "off");
  assert.equal(health({ ok: 1 }), "ok");
  assert.equal(health({ ok: 0, e: "HTTP 403" }), "bad");
});

test("times as the reference shows them, in Pacific", () => {
  const ms = Date.UTC(2026, 11, 3, 21, 1);                 // 13:01 PST
  assert.equal(hm(ms), "01:01 PM");
  assert.equal(hm(Date.UTC(2026, 11, 3, 17, 5)), "09:05 AM");
  assert.equal(shownDay(Date.UTC(2026, 11, 4, 5, 0)), "2026-12-03");   // 9 pm Pacific the day before
  assert.equal(dayLabel(ms), "Thu, Dec 3");
});

test("the panel says off when the engine has no News Room", () => {
  assert.equal(roomState({ up: false, sources: { ST: { ok: 1 } }, waitedMs: 60_000 }), "down");
  assert.equal(roomState({ up: true, sources: { SEC: { off: 1 } }, waitedMs: 0 }), "on");
  assert.equal(roomState({ up: true, sources: undefined, waitedMs: 1_000 }), "starting");
  assert.equal(roomState({ up: true, sources: {}, waitedMs: ROOM_WAIT_MS }), "none");
  assert.equal(roomState({ up: true, sources: null, waitedMs: 60_000 }), "none");
});

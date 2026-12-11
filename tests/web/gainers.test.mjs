// node --test tests/web   (Top Gainers' session choice, web/js/gainers.js)
import test from "node:test";
import assert from "node:assert/strict";
import { SESSION_CHOICES, keptRows, sessionView } from "../../web/js/gainers.js";

const kept = {
  pre: { day: "2026-12-08", at: 1, rows: [{ s: "BBB", k: 2, c: 40 }, { s: "AAA", k: 1, c: 90 }] },
};

test("the choices, Auto first", () => {
  assert.deepEqual(SESSION_CHOICES.map(([v]) => v), ["auto", "pre", "rth", "ah"]);
});

test("Auto, and the session that's on, are the live list", () => {
  assert.deepEqual(sessionView("auto", "rth", kept), { live: true, kept: null });
  assert.deepEqual(sessionView("pre", "pre", kept), { live: true, kept: null });
  assert.deepEqual(sessionView(undefined, "ah", kept), { live: true, kept: null });
});

test("another session is its list as it last closed, or none yet", () => {
  assert.equal(sessionView("pre", "rth", kept).kept, kept.pre);
  assert.equal(sessionView("pre", null, kept).live, false);          // overnight
  assert.deepEqual(sessionView("ah", "rth", kept), { live: false, kept: null });
  assert.deepEqual(sessionView("ah", "rth", undefined), { live: false, kept: null });
});

test("a kept list's rows by symbol in rank order, as an array or as Firebase's object", () => {
  assert.deepEqual(Object.keys(keptRows(kept.pre)), ["AAA", "BBB"]);
  assert.deepEqual(Object.keys(keptRows({ rows: { 0: kept.pre.rows[0], 1: kept.pre.rows[1] } })), ["AAA", "BBB"]);
  assert.equal(keptRows(kept.pre).AAA.c, 90);
  assert.deepEqual(keptRows(null), {});
});

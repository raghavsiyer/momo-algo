// node --test tests/web   (the 5 Pillars Scan's filter, web/js/pillars.js)
import test from "node:test";
import assert from "node:assert/strict";
import { meetsPillars } from "../../web/js/pillars.js";

// STI in the reference screenshot: $11.59, 584.59x daily volume, 1.04M float.
const sti = { c: 45.2, rd: 584.59, p: 11.59, f: 1.04e6, v: 45.81e6 };

test("a stock meeting all four pillars is kept, news or not", () => {
  assert.equal(meetsPillars(sti), true);
  assert.equal(meetsPillars({ ...sti, n: Date.now() }), true);
});

test("each pillar's edge: 10% up, 5x volume, $2 and $20 kept; 20M float out", () => {
  assert.equal(meetsPillars({ ...sti, c: 10 }), true);
  assert.equal(meetsPillars({ ...sti, c: 9.99 }), false);
  assert.equal(meetsPillars({ ...sti, rd: 5 }), true);
  assert.equal(meetsPillars({ ...sti, rd: 4.99 }), false);
  assert.equal(meetsPillars({ ...sti, p: 2 }), true);
  assert.equal(meetsPillars({ ...sti, p: 1.99 }), false);
  assert.equal(meetsPillars({ ...sti, p: 20 }), true);
  assert.equal(meetsPillars({ ...sti, p: 20.01 }), false);
  assert.equal(meetsPillars({ ...sti, f: 19.99e6 }), true);
  assert.equal(meetsPillars({ ...sti, f: 20e6 }), false);
});

test("a value not known yet keeps the stock off", () => {
  for (const key of ["c", "rd", "p", "f"]) {
    const row = { ...sti };
    delete row[key];
    assert.equal(meetsPillars(row), false, key);
  }
  assert.equal(meetsPillars({ ...sti, f: 0 }), false);
  assert.equal(meetsPillars(null), false);
});

test("down on the day is out however strong the rest", () => {
  assert.equal(meetsPillars({ ...sti, c: -12 }), false);
});

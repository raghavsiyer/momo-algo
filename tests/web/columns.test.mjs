// node --test tests/web   (column order, web/js/columns.js)
import test from "node:test";
import assert from "node:assert/strict";
import { moved, ordered, placedAfter, placedBefore, upgraded } from "../../web/js/columns.js";

const cols = (...keys) => keys.map((key) => ({ key, fixed: key === "pad" }));
const keys = (list) => list.map((c) => c.key);

test("no saved order keeps the default", () => {
  assert.deepEqual(keys(ordered(cols("a", "b", "c", "pad"), undefined)), ["a", "b", "c", "pad"]);
});

test("a saved order is kept, and the fixed column stays last", () => {
  assert.deepEqual(keys(ordered(cols("a", "b", "c", "pad"), ["c", "pad", "a", "b"])), ["c", "a", "b", "pad"]);
});

test("a column added later goes back after the one before it by default", () => {
  // saved before "x" existed; by default x follows b
  assert.deepEqual(keys(ordered(cols("a", "b", "x", "c"), ["c", "b", "a"])), ["c", "b", "x", "a"]);
  // a new first column goes first
  assert.deepEqual(keys(ordered(cols("x", "a", "b"), ["b", "a"])), ["x", "b", "a"]);
});

test("columns that no longer exist are dropped", () => {
  assert.deepEqual(keys(ordered(cols("a", "b"), ["gone", "b", "a"])), ["b", "a"]);
});

test("moving a column", () => {
  const list = cols("a", "b", "c", "d", "pad");
  assert.deepEqual(moved(list, "d", 0), ["d", "a", "b", "c"]);
  assert.deepEqual(moved(list, "a", 2), ["b", "c", "a", "d"]);
  assert.deepEqual(moved(list, "b", 99), ["a", "c", "d", "b"]);
});

test("Float and Relative Volume(Daily Rate) move after Volume, Trades/min before Dollar Volume, in a saved order, once", () => {
  const prefs = { cols: ["time", "sym", "p", "v", "dv", "tm", "tt", "f", "rd", "r5", "g", "c", "st"] };
  assert.equal(upgraded(prefs), true);
  assert.deepEqual(prefs.cols, ["time", "sym", "p", "v", "f", "rd", "tm", "dv", "tt", "r5", "g", "c", "st"]);
  // dragged elsewhere afterwards: it stays there
  prefs.cols = ["f", "time", "sym", "p", "v", "rd", "dv", "tm", "tt", "r5", "g", "c", "st"];
  assert.equal(upgraded(prefs), false);
  assert.equal(prefs.cols[0], "f");
});

test("the upgrade keeps the user's other moves, and leaves no saved order alone", () => {
  const prefs = { cols: ["c", "sym", "v", "p", "rd", "g", "f", "tt"] };
  upgraded(prefs);
  assert.deepEqual(prefs.cols, ["c", "sym", "v", "f", "rd", "p", "g", "tt"]);
  const fresh = {};
  assert.equal(upgraded(fresh), true);
  assert.equal(fresh.cols, undefined);
  assert.equal(fresh.colsV, 2);
});

test("placedAfter", () => {
  assert.deepEqual(placedAfter(["a", "b", "c", "d"], "a", ["d", "c"]), ["a", "d", "c", "b"]);
  assert.deepEqual(placedAfter(["a", "b"], "x", ["b"]), ["a", "b"]);
  assert.deepEqual(placedAfter(["a", "b", "c"], "c", ["a", "gone"]), ["b", "c", "a"]);
});

test("an order already given the first change gets only the second", () => {
  const prefs = { cols: ["c", "sym", "p", "v", "f", "rd", "dv", "tm", "tt", "r5", "g"], colsV: 1 };
  assert.equal(upgraded(prefs), true);
  assert.deepEqual(prefs.cols, ["c", "sym", "p", "v", "f", "rd", "tm", "dv", "tt", "r5", "g"]);
  assert.equal(prefs.colsV, 2);
});

test("placedBefore", () => {
  assert.deepEqual(placedBefore(["a", "b", "c", "d"], "b", ["d"]), ["a", "d", "b", "c"]);
  assert.deepEqual(placedBefore(["a", "b", "c"], "a", ["c"]), ["c", "a", "b"]);
  assert.deepEqual(placedBefore(["a", "b"], "x", ["b"]), ["a", "b"]);
});

// -- the columns menu (colmenu.js): hidden columns ------------------------------------------
import { movedShown, visible } from "../../web/js/columns.js";

test("hidden columns aren't shown, the fixed one always is, and never none", () => {
  const all = cols("a", "b", "c", "pad");
  assert.deepEqual(keys(visible(all, ["b"])), ["a", "c", "pad"]);
  assert.deepEqual(keys(visible(all, undefined)), ["a", "b", "c", "pad"]);
  assert.deepEqual(keys(visible(all, ["a", "b", "c", "pad"])), ["a", "b", "c", "pad"]);
});

test("dragging with columns hidden keeps the hidden ones in their places", () => {
  const all = cols("a", "b", "c", "d", "pad");
  // shown: a c d; drag d to the front: d a (b) c
  assert.deepEqual(movedShown(all, ["b"], "d", 0), ["d", "a", "b", "c"]);
  // shown: a c d; drag a past d (the header's last place)
  assert.deepEqual(movedShown(all, ["b"], "a", 2), ["b", "c", "d", "a"]);
  // nothing hidden: the same as moved()
  assert.deepEqual(movedShown(all, [], "a", 2), moved(all, "a", 2));
});

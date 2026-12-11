// node --test tests/web   (the Top Gainers arrow rule, web/js/movers.js)
import test from "node:test";
import assert from "node:assert/strict";
import { aggressors } from "../../web/js/movers.js";

const ch = (pairs) => new Map(Object.entries(pairs));
const arrows = (m) => Object.fromEntries([...m].sort());

test("a stock that jumps past others is the only one with an arrow", () => {
  const before = ["A", "B", "C", "D", "X", "E"];
  const after = ["A", "X", "B", "C", "D", "E"];
  const got = aggressors(before, ch({ A: 50, B: 40, C: 35, D: 30, X: 20, E: 10 }), after,
    ch({ A: 50, X: 45, B: 40, C: 35, D: 30, E: 10 }));
  assert.deepEqual(arrows(got), { X: "up" });
});

test("a stock that falls past others is the only one with an arrow", () => {
  const got = aggressors(["A", "X", "B", "C", "D"], ch({ A: 50, X: 45, B: 40, C: 35, D: 30 }),
    ["A", "B", "C", "D", "X"], ch({ A: 50, B: 40, C: 35, D: 30, X: 20 }));
  assert.deepEqual(arrows(got), { X: "down" });
});

test("in a swap, the one whose change moved is the mover", () => {
  // A fell through B: A's change dropped 5 points, B's barely moved.
  let got = aggressors(["A", "B"], ch({ A: 30, B: 28 }), ["B", "A"], ch({ A: 25, B: 28.1 }));
  assert.deepEqual(arrows(got), { A: "down" });
  // B rose past A: B's change jumped, A's held.
  got = aggressors(["A", "B"], ch({ A: 30, B: 28 }), ["B", "A"], ch({ A: 30, B: 33 }));
  assert.deepEqual(arrows(got), { B: "up" });
});

test("stocks joining or leaving the list move no one", () => {
  assert.deepEqual(arrows(aggressors(["A", "B", "C"], ch({ A: 3, B: 2, C: 1 }),
    ["N", "A", "B", "C"], ch({ N: 9, A: 3, B: 2, C: 1 }))), {});
  assert.deepEqual(arrows(aggressors(["A", "B", "C"], ch({ A: 3, B: 2, C: 1 }),
    ["A", "C"], ch({ A: 3, C: 1 }))), {});
});

test("two stocks moving on their own both get arrows", () => {
  const before = ["A", "B", "C", "D", "E", "F", "G", "H"];
  const after = ["A", "F", "B", "C", "E", "G", "H", "D"];
  const got = aggressors(before, ch({ A: 80, B: 70, C: 60, D: 50, E: 40, F: 30, G: 20, H: 10 }), after,
    ch({ A: 80, F: 75, B: 70, C: 60, E: 40, G: 20, H: 10, D: 5 }));
  assert.deepEqual(arrows(got), { D: "down", F: "up" });
});

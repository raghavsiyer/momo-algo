// node --test tests/web   (the scanners' new-row highlight, web/js/scanner.js)
import test from "node:test";
import assert from "node:assert/strict";
import { FRESH_MS, isFresh } from "../../web/js/scanner.js";

test("a row is lit for its first minute", () => {
  const now = 1_000_000_000;
  assert.equal(FRESH_MS, 60_000);
  assert.ok(isFresh(now, now));
  assert.ok(isFresh(now - 59_999, now));
  assert.ok(!isFresh(now - 60_000, now));
  assert.ok(!isFresh(NaN, now));
  assert.ok(isFresh(now + 2_000, now));         // a clock a little ahead of this one
});

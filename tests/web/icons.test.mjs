// node --test tests/web   (the news flame, web/js/icons.js)
import test from "node:test";
import assert from "node:assert/strict";
import { FLAME_COLORS, SEC_FLAME_COLORS } from "../../web/js/colors.js";
import { flame } from "../../web/js/icons.js";

const fill = (svg) => svg.match(/<circle[^>]*fill="([^"]+)"/)[1];

test("a release's flame is red, orange or yellow by age; nothing without news", () => {
  assert.equal(fill(flame("red")), FLAME_COLORS.red);
  assert.equal(fill(flame("orange")), FLAME_COLORS.orange);
  assert.equal(fill(flame("yellow")), FLAME_COLORS.yellow);
  assert.equal(flame(null), "");
  assert.equal(flame(null, true), "");
});

test("an SEC filing's flame is bright light blue, medium blue, then dark muted blue", () => {
  assert.equal(fill(flame("red", true)), SEC_FLAME_COLORS.red);
  assert.equal(fill(flame("orange", true)), SEC_FLAME_COLORS.orange);
  assert.equal(fill(flame("yellow", true)), SEC_FLAME_COLORS.yellow);
  assert.match(flame("red", true), /class="flame sec"/);
  assert.match(flame("red", true), /aria-label="filing red"/);
  assert.notEqual(SEC_FLAME_COLORS.red, SEC_FLAME_COLORS.orange);
});

// node --test tests/web   (dragged column widths, web/js/colwidths.js)
import test from "node:test";
import assert from "node:assert/strict";
import { widthRules } from "../../web/js/colwidths.js";

const SEL = 'table[data-rz="1"]';

test("no widths set, no rules", () => {
  assert.equal(widthRules(SEL, ["a", "b", "c"], {}), "");
  assert.equal(widthRules(SEL, ["a", "b", "c"], undefined), "");
});

test("a width goes to the column's place in the header", () => {
  const css = widthRules(SEL, ["a", "b", "c"], { b: 140 });
  assert.equal(css, `${SEL} > * > tr > :nth-child(2) { width: 140px; min-width: 140px; max-width: 140px; text-overflow: ellipsis; }\n`
    + `${SEL} > colgroup > col:nth-child(2) { width: 140px !important; }`);
});

test("a moved column takes its width to its new place", () => {
  assert.match(widthRules(SEL, ["b", "a", "c"], { b: 90 }), /tr > :nth-child\(1\) \{ width: 90px;/);
  assert.match(widthRules(SEL, ["a", "c", "b"], { b: 90 }), /tr > :nth-child\(3\) \{ width: 90px;/);
  assert.match(widthRules(SEL, ["a", "c", "b"], { b: 90 }), /col:nth-child\(3\) \{ width: 90px !important;/);
});

test("columns that can't be resized, or aren't there, get no rule", () => {
  assert.equal(widthRules(SEL, ["a", null], { pad: 50 }), "");
  assert.equal(widthRules(SEL, ["a", "b"], { gone: 50 }), "");
});

test("junk widths are ignored", () => {
  assert.equal(widthRules(SEL, ["a", "b", "c"], { a: 0, b: -4, c: "x" }), "");
});

// node --test tests/web   (number formats, web/js/format.js)
import test from "node:test";
import assert from "node:assert/strict";
import { ago, dollars, newsTime, rvol, shares } from "../../web/js/format.js";

test("volume, float, dollar volume and total trades: K/M, whole over 10M", () => {
  assert.equal(shares(512), "512");
  assert.equal(shares(26_550), "26.55K");
  assert.equal(shares(784_230), "784.23K");
  assert.equal(shares(9_350_000), "9.35M");
  assert.equal(shares(10_170_000), "10M");
  assert.equal(shares(21_600_000), "22M");
  assert.equal(shares(289_940_000), "290M");
  assert.equal(shares(999_996), "1.00M");          // rounding moves up a unit
  assert.equal(shares(61_650), "61.65K");
  assert.equal(dollars(72_047_872), "$72M");
  assert.equal(dollars(4_570_000), "$4.57M");
});

test("relative volumes: two decimals up to 1, whole above, in K and M", () => {
  assert.equal(rvol(0.82), "0.82");
  assert.equal(rvol(1), "1.00");
  assert.equal(rvol(1.97), "2");
  assert.equal(rvol(46.52), "47");
  assert.equal(rvol(999.6), "1K");
  assert.equal(rvol(2_346.71), "2K");
  assert.equal(rvol(270_108.92), "270K");
  assert.equal(rvol(1_896_799), "2M");
  assert.equal(rvol(NaN), "");
});

test("how long ago a headline came: seconds, then minutes, then hours", () => {
  const now = Date.UTC(2026, 11, 10, 20, 0, 0);            // 12:00 PST
  assert.equal(ago(now - 20_000, now), "20 seconds ago");
  assert.equal(ago(now - 1_000, now), "1 second ago");
  assert.equal(ago(now - 400, now), "just now");
  assert.equal(ago(now + 5_000, now), "just now");          // a little ahead of this clock
  assert.equal(ago(now - 59_999, now), "59 seconds ago");
  assert.equal(ago(now - 60_000, now), "1 minute ago");
  assert.equal(ago(now - 3 * 60_000 - 30_000, now), "3 minutes ago");
  assert.equal(ago(now - 3600_000, now), "1 hour ago");
  assert.equal(ago(now - 3 * 3600_000 - 59 * 60_000, now), "3 hours ago");
});

test("today's headlines (Pacific) say how long ago; older ones keep their date", () => {
  const now = Date.UTC(2026, 11, 10, 20, 0, 0);            // 12:00 PST on the 10th
  assert.equal(newsTime(now - 3 * 60_000, now), "(3 minutes ago)");
  assert.equal(newsTime(Date.UTC(2026, 11, 10, 8, 5, 0), now), "(11 hours ago)");   // 00:05 PST
  assert.equal(newsTime(Date.UTC(2026, 11, 10, 7, 55, 0), now), "(December 9, 2026 at 11:55:00 pm PST)");
});

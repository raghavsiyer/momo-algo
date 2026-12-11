// node --test tests/web   (the Halts panel's cells, web/js/halts.js)
import test from "node:test";
import assert from "node:assert/strict";
import { COLUMNS, countdown, haltSide, regularHours, resumeTime } from "../../web/js/halts.js";

const HALT = Date.UTC(2026, 11, 2, 15, 0, 0);          // 10:00:00 ET, Wed Dec 2
const s = (n) => n * 1000;

test("the ticker is green halted up, red halted down, plain otherwise", () => {
  assert.equal(haltSide({ d: 1 }), "up");
  assert.equal(haltSide({ d: -1 }), "down");
  assert.equal(haltSide({ rs: "T1" }), "");
  assert.equal(haltSide({ rs: "LUDP" }), "");          // a pause whose direction isn't known
});

test("the resume time: Nasdaq's, else the expected end of a pause", () => {
  const posted = { t: HALT, r: HALT + s(300) };
  assert.deepEqual(resumeTime(posted, HALT + s(60)), { at: HALT + s(300), expected: false, left: null });
  const expected = { t: HALT, er: HALT + s(300) };
  assert.deepEqual(resumeTime(expected, HALT + s(60)), { at: HALT + s(300), expected: true, left: null });
  assert.deepEqual(resumeTime({ t: HALT, rs: "T1" }, HALT + s(60)), { at: 0, expected: false, left: null });
});

test("a countdown shows from 60 s out until it's due", () => {
  const row = { t: HALT, r: HALT + s(300) };
  assert.equal(resumeTime(row, HALT + s(239)).left, null);        // 61 s out
  assert.equal(resumeTime(row, HALT + s(240)).left, 60);
  assert.equal(resumeTime(row, HALT + s(257) + 500).left, 43);    // 42.5 s rounds up
  assert.equal(resumeTime(row, HALT + s(300)).left, null);        // due (it leaves when it trades)
  assert.equal(resumeTime({ t: HALT, er: HALT + s(300) }, HALT + s(270)).left, 30);   // expected, too
  assert.equal(countdown(60), "1:00");
  assert.equal(countdown(42), "0:42");
  assert.equal(countdown(5), "0:05");
});

test("the columns: the three halt columns, then the standard ones (no resume price)", () => {
  assert.deepEqual(COLUMNS.map((c) => c.key),
    ["sym", "t", "r", "p", "v", "f", "rd", "tm", "dv", "tt", "r5", "g", "c", "ap", "pad"]);
  assert.deepEqual(COLUMNS.slice(0, 3).map((c) => c.label), ["Ticker", "Halt Time", "Resume Time"]);
});

test("regular hours are 9:30 to 16:00 ET on weekdays", () => {
  assert.equal(regularHours(Date.UTC(2026, 11, 2, 14, 29)), false);   // 09:29 ET
  assert.equal(regularHours(Date.UTC(2026, 11, 2, 14, 30)), true);
  assert.equal(regularHours(Date.UTC(2026, 11, 2, 20, 59)), true);    // 15:59
  assert.equal(regularHours(Date.UTC(2026, 11, 2, 21, 0)), false);
  assert.equal(regularHours(Date.UTC(2026, 11, 6, 15, 0)), false);    // Sunday
});

// -- resumption alerts (ResumeAlarms) ------------------------------------------------------

import { ALERT_KINDS, ResumeAlarms, alertKind } from "../../web/js/halts.js";

function alarms() {
  const played = [], scheduled = [];
  const a = new ResumeAlarms(
    (name, volume) => played.push([name, volume]),
    (name, volume, at) => {
      const h = { name, volume, at, cancelled: false, cancel() { h.cancelled = true; } };
      scheduled.push(h);
      return h;
    },
  );
  return { a, played, scheduled };
}
const PREFS = { sounds: { up: true, down: false, other: false }, chime: "Ding", lead: 10 };
const UP = { t: HALT, d: 1, r: HALT + s(300) };

test("the alert kinds: halted up, halted down, and the rest", () => {
  assert.deepEqual(Object.keys(ALERT_KINDS), ["up", "down", "other"]);
  assert.equal(alertKind({ d: 1 }), "up");
  assert.equal(alertKind({ d: -1 }), "down");
  assert.equal(alertKind({ rs: "T1" }), "other");
});

test("a halt up chimes once, lead seconds before it resumes; halts down don't by default", () => {
  const { a, played, scheduled } = alarms();
  const data = { k1: UP, k2: { t: HALT, d: -1, r: HALT + s(300) } };
  a.check(data, PREFS, 0.5, HALT + s(60));            // 4 min out: nothing yet
  assert.equal(played.length + scheduled.length, 0);
  a.check(data, PREFS, 0.5, HALT + s(220));           // 80 s out: put on the audio clock for 290 s
  assert.equal(scheduled.length, 1);
  assert.equal(scheduled[0].at, HALT + s(290));
  assert.equal(scheduled[0].name, "Ding");
  a.check(data, PREFS, 0.5, HALT + s(291));           // it played; not again
  a.check(data, PREFS, 0.5, HALT + s(299));
  assert.equal(played.length, 0);
  assert.equal(scheduled.length, 1);
  assert.equal(scheduled[0].cancelled, false);
});

test("with no audio clock yet, it plays when due", () => {
  const played = [];
  const a = new ResumeAlarms((name) => played.push(name), () => null);
  a.check({ k1: UP }, PREFS, 0.5, HALT + s(250));
  assert.equal(played.length, 0);
  a.check({ k1: UP }, PREFS, 0.5, HALT + s(290));
  a.check({ k1: UP }, PREFS, 0.5, HALT + s(291));
  assert.deepEqual(played, ["Ding"]);
});

test("an extended pause chimes again for its new time; one that left is called off", () => {
  const { a, scheduled } = alarms();
  const row = { t: HALT, d: 1, er: HALT + s(300) };
  a.check({ k1: row }, PREFS, 0.5, HALT + s(250));
  a.check({ k1: row }, PREFS, 0.5, HALT + s(295));
  a.check({ k1: { ...row, er: HALT + s(600) } }, PREFS, 0.5, HALT + s(540));
  assert.deepEqual(scheduled.map((h) => h.at), [HALT + s(290), HALT + s(590)]);
  a.check({}, PREFS, 0.5, HALT + s(545));             // it traded again: off the panel
  assert.equal(scheduled[1].cancelled, true);
});

test("a halt that resumed before the page opened gets no chime; one about to, at once", () => {
  const { a, played } = alarms();
  a.check({ k1: UP }, PREFS, 0.5, HALT + s(310));
  assert.equal(played.length, 0);
  a.check({ k2: { ...UP } }, PREFS, 0.5, HALT + s(295));
  assert.equal(played.length, 1);
});

test("turning a kind off or changing the seconds reschedules", () => {
  const { a, scheduled } = alarms();
  a.check({ k1: UP }, PREFS, 0.5, HALT + s(250));
  a.check({ k1: UP }, { ...PREFS, sounds: { up: false } }, 0.5, HALT + s(251));
  assert.equal(scheduled[0].cancelled, true);
  a.check({ k1: UP }, { ...PREFS, lead: 30 }, 0.5, HALT + s(252));
  a.reset(HALT + s(253));
  a.check({ k1: UP }, { ...PREFS, lead: 30 }, 0.5, HALT + s(254));
  assert.deepEqual(scheduled.map((h) => h.at), [HALT + s(290), HALT + s(270), HALT + s(270)]);
  assert.equal(scheduled[1].cancelled, true);
});

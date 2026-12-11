// node --test tests/web   (the bell settings every page shares, web/js/sound.js)
import test from "node:test";
import assert from "node:assert/strict";
import { adoptShared, bellSettings } from "../../web/js/sound.js";

const hodPrefs = () => ({
  sounds: { fm: true, "52w": true, ru: undefined }, chime: "Chime 3", volume: 50, sort: "time", link: "#d3e757",
});

test("a page with its own (default) settings takes the shared ones", () => {
  // the page left open in the Claude app: every strategy on, Chime 3
  const prefs = { sounds: { fm: true, "52w": true }, chime: "Chime 3", volume: 50 };
  const shared = { sounds: { fm: false, "52w": true }, chime: "Chime 1", volume: 25, at: 1_000 };
  assert.equal(adoptShared(prefs, shared), true);
  assert.deepEqual(prefs.sounds, { fm: false, "52w": true });
  assert.equal(prefs.chime, "Chime 1");
  assert.equal(prefs.volume, 25);
  assert.equal(prefs.soundsAt, 1_000);
  // the same again changes nothing (an echo of this page's own change)
  assert.equal(adoptShared(prefs, { ...shared }), false);
});

test("a change made here since isn't undone by older shared settings", () => {
  const prefs = { sounds: { ru: false }, chime: "Ding", volume: 10, soundsAt: 5_000 };
  assert.equal(adoptShared(prefs, { sounds: { ru: true }, chime: "Chime 3", volume: 50, at: 4_000 }), false);
  assert.deepEqual(prefs.sounds, { ru: false });
  assert.equal(prefs.chime, "Ding");
});

test("unknown chimes and junk are ignored, the rest is taken", () => {
  const prefs = hodPrefs();
  adoptShared(prefs, { chime: "Kazoo", volume: "loud", sounds: { fm: "no", "52w": false }, at: 1 });
  assert.equal(prefs.chime, "Chime 3");
  assert.equal(prefs.volume, 50);
  assert.equal(prefs.sounds.fm, true);
  assert.equal(prefs.sounds["52w"], false);
  assert.equal(adoptShared(prefs, null), false);
  assert.equal(adoptShared(prefs, "Chime 1"), false);
});

test("the News Room's one switch", () => {
  const prefs = { sound: true, chime: "Ding", volume: 50, sources: {}, maxCap: 2e9 };
  assert.equal(adoptShared(prefs, { sound: false, at: 7 }), true);
  assert.equal(prefs.sound, false);
  assert.equal("sounds" in prefs, false);
  const out = bellSettings(prefs, 9);
  assert.deepEqual(out, { chime: "Ding", volume: 50, at: 9, sound: false });
  assert.equal(prefs.soundsAt, 9);
});

test("a scanner's bell settings, stamped, without its other prefs", () => {
  const prefs = { sounds: { ru: false }, chime: "Chime 1", volume: 25, sort: "p", widths: { p: 40 } };
  const out = bellSettings(prefs, 123);
  assert.deepEqual(out, { chime: "Chime 1", volume: 25, at: 123, sounds: { ru: false } });
  out.sounds.ru = true;                       // a copy: the page's prefs stay as they were
  assert.equal(prefs.sounds.ru, false);
  assert.equal(prefs.soundsAt, 123);
});

test("Halts' seconds before the resumption are shared too, whole and within 0-600", () => {
  const prefs = { sounds: { up: true, down: false, other: false }, chime: "Ding", volume: 50, lead: 10 };
  assert.deepEqual(bellSettings(prefs, 5),
    { chime: "Ding", volume: 50, at: 5, sounds: { up: true, down: false, other: false }, lead: 10 });
  assert.equal(adoptShared(prefs, { lead: 30.4, at: 6 }), true);
  assert.equal(prefs.lead, 30);
  adoptShared(prefs, { lead: 9_999, at: 7 });
  assert.equal(prefs.lead, 600);
  adoptShared(prefs, { lead: "soon", at: 8 });
  assert.equal(prefs.lead, 600);
  const hod = { sounds: { fm: true }, chime: "Chime 3", volume: 50 };
  adoptShared(hod, { lead: 30, at: 9 });
  assert.equal("lead" in hod, false);               // only a panel with the setting takes it
  assert.equal("lead" in bellSettings(hod, 10), false);
});

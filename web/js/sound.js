// Alert chimes, made with Web Audio (no sound files). Browsers only allow sound
// after the page has been clicked or typed in once since it loaded, so the first
// click or key unlocks it. Once unlocked, chimes play in a background tab too.

let ctx = null;
function audio() {
  if (!ctx) ctx = new (window.AudioContext || window.webkitAudioContext)();
  if (ctx.state === "suspended") ctx.resume().catch(() => {});
  return ctx;
}

function unlock() {
  try { audio(); } catch { /* no Web Audio */ }
}
if (typeof window !== "undefined") {    // (not in the node tests)
  for (const type of ["pointerdown", "keydown"]) window.addEventListener(type, unlock, true);
}

// Each chime: [frequency Hz, start s, length s] notes.
export const CHIMES = {
  "Chime 1": [[880, 0, 0.18]],
  "Chime 2": [[660, 0, 0.12], [990, 0.11, 0.18]],
  "Chime 3": [[784, 0, 0.12], [1047, 0.1, 0.12], [1319, 0.2, 0.22]],
  "Chime 4": [[1319, 0, 0.1], [1047, 0.09, 0.1], [784, 0.18, 0.2]],
  "Chime 5": [[523, 0, 0.09], [523, 0.13, 0.09], [784, 0.26, 0.2]],
  "Ding": [[1568, 0, 0.35]],
};

let lastPlayed = 0;

// *volume* 0-1; 0.5 is the loudness the chimes always had.
export function play(name, volume = 0.5) {
  if (!(volume > 0)) return;
  const now = performance.now();
  if (now - lastPlayed < 250) return;      // a burst of alerts plays once
  lastPlayed = now;
  const notes = CHIMES[name] || CHIMES["Chime 3"];
  let a;
  try { a = audio(); } catch { return; }
  if (a.state === "running") { chime(a, notes, volume); return; }
  // Not unlocked yet, or held up: played if the sound starts within a second, not
  // later, on the next click, together with every chime that piled up meanwhile.
  a.resume().then(() => { if (performance.now() - now < 1000) chime(a, notes, volume); }, () => {});
}

// Plays *name* at *atMs* (epoch ms) on the audio clock, which keeps time in a background
// tab, where the browser slows timers to once a second or even once a minute (Halts'
// resumption alerts, halts.js). Returns {at, cancel()}, or null when sound isn't unlocked
// yet: then play() it when it's due.
export function schedule(name, volume, atMs) {
  if (!(volume > 0) || !ctx || ctx.state !== "running") return null;
  const notes = CHIMES[name] || CHIMES["Chime 3"];
  const nodes = chime(ctx, notes, volume, Math.max(0, (atMs - Date.now()) / 1000));
  return {
    at: atMs,
    cancel() {
      for (const n of nodes) {
        try { n.stop(); } catch { /* already stopped */ }
        try { n.disconnect(); } catch { /* already gone */ }
      }
    },
  };
}

// -- the bell settings every page shares (webscan/sounds.py) -------------------------------
// Every page showing the scanners chimes, hidden ones too, so they all follow the
// settings last chosen in any page's bell menu; a page used to keep only its own,
// and one left open elsewhere chimed for strategies turned off here (2026-12-08).

// What a panel's bell menu sends when it changes: its *prefs*' sound settings,
// stamped now (the newest change wins, here and in the engine).
export function bellSettings(prefs, now = Date.now()) {
  const out = { chime: prefs.chime, volume: Number(prefs.volume), at: now };
  if ("sounds" in prefs) out.sounds = { ...prefs.sounds };
  if ("sound" in prefs) out.sound = !!prefs.sound;
  if ("lead" in prefs && Number.isFinite(Number(prefs.lead))) out.lead = leadSecs(prefs.lead);
  if (!Number.isFinite(out.volume)) delete out.volume;
  prefs.soundsAt = now;
  return out;
}

// Takes the *shared* settings into a panel's *prefs*, unless this page changed its
// own since; true when any setting changed (repaint the bell, save the prefs).
export function adoptShared(prefs, shared) {
  if (!shared || typeof shared !== "object") return false;
  const at = Number(shared.at) || 0;
  if (at < (Number(prefs.soundsAt) || 0)) return false;
  const before = JSON.stringify([prefs.sounds, prefs.sound, prefs.chime, prefs.volume, prefs.lead]);
  if (prefs.sounds && shared.sounds && typeof shared.sounds === "object") {
    const sounds = { ...prefs.sounds };
    for (const [code, on] of Object.entries(shared.sounds)) if (typeof on === "boolean") sounds[code] = on;
    prefs.sounds = sounds;
  }
  if ("sound" in prefs && typeof shared.sound === "boolean") prefs.sound = shared.sound;
  if (typeof shared.chime === "string" && Object.hasOwn(CHIMES, shared.chime)) prefs.chime = shared.chime;
  const v = Number(shared.volume);
  if (shared.volume !== undefined && shared.volume !== null && Number.isFinite(v)) {
    prefs.volume = Math.max(0, Math.min(100, v));
  }
  const lead = Number(shared.lead);
  if ("lead" in prefs && shared.lead !== undefined && shared.lead !== null && Number.isFinite(lead)) {
    prefs.lead = leadSecs(lead);
  }
  prefs.soundsAt = at;
  return JSON.stringify([prefs.sounds, prefs.sound, prefs.chime, prefs.volume, prefs.lead]) !== before;
}

// Halts' "seconds before it resumes": whole seconds, 0 (at the resume time) to 600.
export const MAX_LEAD_SECS = 600;
export function leadSecs(value) {
  const n = Math.round(Number(value));
  return Number.isFinite(n) ? Math.max(0, Math.min(MAX_LEAD_SECS, n)) : 0;
}

// The notes from *delay* seconds on; returns their oscillators.
function chime(a, notes, volume, delay = 0) {
  const t0 = a.currentTime + 0.01 + delay;
  const nodes = [];
  for (const [freq, start, len] of notes) {
    const osc = a.createOscillator();
    const gain = a.createGain();
    osc.type = "sine";
    osc.frequency.value = freq;
    gain.gain.setValueAtTime(0.0001, t0 + start);
    gain.gain.exponentialRampToValueAtTime(Math.min(1, 0.5 * volume), t0 + start + 0.01);
    gain.gain.exponentialRampToValueAtTime(0.0001, t0 + start + len);
    osc.connect(gain).connect(a.destination);
    osc.start(t0 + start);
    osc.stop(t0 + start + len + 0.02);
    nodes.push(osc);
  }
  return nodes;
}

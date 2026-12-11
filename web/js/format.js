// Number and time formats as the reference screenshots show them.

// Times are shown in Pacific (the user's choice, 2026-12-03: "change the timing
// to PST"); the market's own day (flames' "today" and trading days) stays Eastern.
const ET = "America/New_York";
const SHOWN = "America/Los_Angeles";

export function price(v) {
  return Number.isFinite(v) ? v.toFixed(2) : "";
}

// v in K, M or B with *decimals* (plain numbers whole); a rounding that would
// read 1000.00K moves up to 1.00M.
function scaled(v, decimals) {
  const units = ["", "K", "M", "B"];
  let i = 0;
  while (i < 3 && Math.abs(v) >= 1000 ** (i + 1)) i++;
  const text = (k) => (v / 1000 ** k).toFixed(k ? decimals : 0);
  if (i < 3 && Math.abs(Number(text(i))) >= 1000) i++;
  return text(i) + units[i];
}

// Volume, float, dollar volume, total trades: 784.23K, 9.35M, and whole over
// 10M: 22M, 290M (the user, 2026-12-03).
export function shares(v) {
  if (!Number.isFinite(v)) return "";
  return scaled(v, Math.abs(v) > 10e6 ? 0 : 2);
}

// Relative volumes: 0.82 under 1; whole above it, in K and M: 47, 2K, 270K, 2M
// (the user, 2026-12-03).
export function rvol(v) {
  if (!Number.isFinite(v)) return "";
  return v > 1 ? scaled(v, 0) : v.toFixed(2);
}

// 2,346.71
const grouped = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
export function ratio(v) {
  return Number.isFinite(v) ? grouped.format(v) : "";
}

// $14.80M (dollar volume)
export function dollars(v) {
  return Number.isFinite(v) ? "$" + shares(v) : "";
}

// 1,234 (trades a minute)
const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
export function count(v) {
  return Number.isFinite(v) ? whole.format(v) : "";
}

// 2169.69 (change and gap: no separators)
export function pct(v) {
  return Number.isFinite(v) ? v.toFixed(2) : "";
}

const clock = new Intl.DateTimeFormat("en-US", {
  timeZone: SHOWN, hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: true,
});
const zoneName = new Intl.DateTimeFormat("en-US", { timeZone: SHOWN, timeZoneName: "short" });

// PST, or PDT in summer
export function zone(ms = Date.now()) {
  return zoneName.formatToParts(new Date(ms)).find((p) => p.type === "timeZoneName")?.value || "PT";
}

// 08:28:16 am
export function time(ms) {
  if (!ms) return "";
  const parts = Object.fromEntries(clock.formatToParts(new Date(ms)).map((p) => [p.type, p.value]));
  return `${parts.hour}:${parts.minute}:${parts.second} ${(parts.dayPeriod || "").toLowerCase()}`;
}

const longDate = new Intl.DateTimeFormat("en-US", { timeZone: SHOWN, year: "numeric", month: "long", day: "numeric" });
const dayKey = new Intl.DateTimeFormat("en-CA", { timeZone: ET, year: "numeric", month: "2-digit", day: "2-digit" });
const shownDayKey = new Intl.DateTimeFormat("en-CA", { timeZone: SHOWN, year: "numeric", month: "2-digit", day: "2-digit" });
const windowClock = new Intl.DateTimeFormat("en-US", {
  timeZone: SHOWN, hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: true,
});

export function etDay(ms) {
  return dayKey.format(new Date(ms));     // 2026-12-02
}

// "September 11, 2023 at 06:33:04 am PST"
export function stamp(ms) {
  return `${longDate.format(new Date(ms))} at ${time(ms)} ${zone(ms)}`;
}

// How long ago *ms* was: "20 seconds ago", "1 minute ago", "3 hours ago"; "just now"
// under a second (or a little ahead of this clock).
export function ago(ms, now = Date.now()) {
  const s = Math.floor((now - ms) / 1000);
  if (s < 1) return "just now";
  const [n, unit] = s < 60 ? [s, "second"] : s < 3600 ? [Math.floor(s / 60), "minute"] : [Math.floor(s / 3600), "hour"];
  return `${n} ${unit}${n === 1 ? "" : "s"} ago`;
}

// News time: "(3 minutes ago)" today (Pacific; the user, 2026-12-10, in place of
// "(05:00:00 am PST)"), "(August 29, 2023 at 03:29:00 am PDT)" before.
export function newsTime(ms, now = Date.now()) {
  if (shownDayKey.format(new Date(ms)) === shownDayKey.format(new Date(now))) return `(${ago(ms, now)})`;
  return `(${stamp(ms)})`;
}

// The News Room's times: "01:01 PM", and its day dividers: "Wed, Dec 3" (both Pacific).
const hourMinute = new Intl.DateTimeFormat("en-US", { timeZone: SHOWN, hour: "2-digit", minute: "2-digit", hour12: true });
const shortDay = new Intl.DateTimeFormat("en-US", { timeZone: SHOWN, weekday: "short", month: "short", day: "numeric" });
export function hm(ms) {
  if (!ms) return "";
  const p = Object.fromEntries(hourMinute.formatToParts(new Date(ms)).map((x) => [x.type, x.value]));
  return `${p.hour}:${p.minute} ${(p.dayPeriod || "").toUpperCase()}`;
}
export function shownDay(ms) {
  return shownDayKey.format(new Date(ms));     // 2026-12-03, Pacific
}
export function dayLabel(ms) {
  return shortDay.format(new Date(ms));
}

// A title's clock: "10:27:36" (Pacific, no am/pm, as the reference titles show it)
export function hms(ms = Date.now()) {
  const p = Object.fromEntries(windowClock.formatToParts(new Date(ms)).map((x) => [x.type, x.value]));
  return `${p.hour}:${p.minute}:${p.second}`;
}

// The Top Gainers title's trailing 5 minutes, on a 30-second step: "05:28:00 - 05:33:00"
export function windowTitle(now = Date.now()) {
  const end = Math.floor(now / 30_000) * 30_000;
  return `${hms(end - 300_000)} - ${hms(end)}`;
}

// The flame for a stock's newest headline: red under an hour old, orange
// earlier today, yellow within the last 5 trading days (weekdays), else none.
export function flameLevel(ms, now = Date.now()) {
  if (!ms) return null;
  if (now - ms < 3600_000 && ms <= now + 60_000) return "red";
  const day = etDay(ms);
  const today = etDay(now);
  if (day === today) return "orange";
  let d = new Date(today + "T12:00:00Z");
  let n = 5;
  while (n > 0) {
    d = new Date(d.getTime() - 86400_000);
    const wd = d.getUTCDay();
    if (wd !== 0 && wd !== 6) n -= 1;
  }
  return day >= d.toISOString().slice(0, 10) ? "yellow" : null;
}

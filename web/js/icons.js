// Inline SVG icons (drawn here, not copied from anywhere).
import { FLAME_COLORS, SEC_FLAME_COLORS } from "./colors.js";

const s = (body, vb = "0 0 24 24", extra = "") =>
  `<svg viewBox="${vb}" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" ${extra}>${body}</svg>`;

export const ICONS = {
  popout: s('<path d="M14 4h6v6"/><path d="M20 4l-9 9"/><path d="M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5"/>'),
  close: s('<path d="M5 5l14 14M19 5L5 19"/>'),
  bell: s('<path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15z" fill="currentColor" stroke-width="1.5"/><path d="M10 20a2 2 0 0 0 4 0" stroke-width="1.8"/>'),
  bellOff: s('<path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15z" fill="currentColor" stroke-width="1.5"/><path d="M10 20a2 2 0 0 0 4 0" stroke-width="1.8"/><path d="M3 3l18 18" stroke-width="2.4"/>'),
  link: s('<path d="M10 14a4 4 0 0 0 5.66 0l3-3a4 4 0 0 0-5.66-5.66l-1.2 1.2"/><path d="M14 10a4 4 0 0 0-5.66 0l-3 3a4 4 0 0 0 5.66 5.66l1.2-1.2"/>', "0 0 24 24", 'stroke-width="2.6"'),
  search: s('<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4.5 4.5"/>'),
  chevronDown: s('<path d="M6 9l6 6 6-6"/>'),
  chevronUp: s('<path d="M6 15l6-6 6 6"/>'),
  speaker: s('<path d="M4 9.5h3.5L12 5.5v13L7.5 14.5H4z" fill="currentColor" stroke-width="1.5"/><path d="M15.5 9a4.2 4.2 0 0 1 0 6"/><path d="M18 6.5a7.8 7.8 0 0 1 0 11"/>'),
  note: s('<path d="M9 18V5l11-2v13" stroke-width="2"/><circle cx="6.5" cy="18" r="2.5" fill="currentColor"/><circle cx="17.5" cy="16" r="2.5" fill="currentColor"/>'),
  // A table's columns, for each table panel's columns menu (colmenu.js).
  columns: s('<rect x="3.5" y="4.5" width="17" height="15" rx="2"/><path d="M9.5 4.5v15M14.5 4.5v15"/>', "0 0 24 24", 'stroke-width="1.9"'),
  // Three faders, for the News Room's sources and market cap menu.
  sliders: s('<path d="M6 3v18M12 3v18M18 3v18"/><rect x="3.5" y="13" width="5" height="3.5" rx="1" fill="currentColor" stroke-width="1.4"/>' +
    '<rect x="9.5" y="6" width="5" height="3.5" rx="1" fill="currentColor" stroke-width="1.4"/><rect x="15.5" y="15" width="5" height="3.5" rx="1" fill="currentColor" stroke-width="1.4"/>'),
};

// A round badge with a flame, in the headline age's colour: reds for a release,
// blues when the headline is an SEC filing (*sec*).
export function flame(level, sec = false) {
  if (!level) return "";
  const c = (sec ? SEC_FLAME_COLORS : FLAME_COLORS)[level];
  const glyph = sec ? "#071d33" : "#3b0a05";
  return `<svg class="flame${sec ? " sec" : ""}" viewBox="0 0 20 20" aria-label="${sec ? "filing" : "news"} ${level}"><circle cx="10" cy="10" r="9.5" fill="${c}"/>` +
    `<path d="M10.2 3.6c.4 2.3-1.6 3.4-2.6 5-1 1.5-1.3 3.4-.1 5 1 1.4 2.9 1.9 4.4 1.3 1.9-.7 2.9-2.9 2.3-4.9-.3-1-1-1.8-1.5-2.6-.1 1-.6 1.8-1.4 2.2.3-2.4-.3-4.6-1.1-6z" fill="${glyph}" opacity="0.88"/>` +
    `<path d="M10 11.2c-.9.9-1.3 1.9-.7 2.8.5.7 1.6.8 2.2.2.6-.7.4-1.7-.1-2.4-.2.4-.5.7-.9.8.1-.5-.1-1-.5-1.4z" fill="${c}" opacity="0.9"/></svg>`;
}

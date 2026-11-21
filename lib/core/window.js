'use strict';

// Weekly windows for the time gate (SCH-UI-22..26, SCH-RT-20). A window is stored as readable
// per-day ranges, so a Git diff shows the hours that changed:
// { tz: 'Europe/Kyiv', days: { mon: ['09:00-18:00'], ... } }

const { createTz } = require('./tz.js');
const { DAY_NAMES, dateKey, createCalendar } = require('./model.js');
const { message } = require('./messages.js');

const SLOTS = 48;
const RANGE_RE = /^([01]\d|2[0-3]):([0-5]\d)-(([01]\d|2[0-3]):([0-5]\d)|24:00)$/;

const PRESETS = Object.freeze({
  business: { label: 'Business hours 09:00-18:00 Mon-Fri', days: { mon: ['09:00-18:00'], tue: ['09:00-18:00'], wed: ['09:00-18:00'], thu: ['09:00-18:00'], fri: ['09:00-18:00'] } },
  quiet: { label: 'Quiet hours 22:00-08:00', days: Object.fromEntries(DAY_NAMES.map((d) => [d, ['08:00-22:00']])) },
  always: { label: 'Always', days: Object.fromEntries(DAY_NAMES.map((d) => [d, ['00:00-24:00']])) }
});

function parseRange(value) {
  const m = RANGE_RE.exec(String(value));
  if (!m) return null;
  const start = Number(m[1]) * 60 + Number(m[2]);
  const end = m[3] === '24:00' ? 1440 : Number(m[4]) * 60 + Number(m[5]);
  if (end <= start) return null;
  return { start, end };
}

function normalizeWindow(input) {
  const w = input && typeof input === 'object' ? input : {};
  const days = {};
  for (const d of DAY_NAMES) {
    const list = w.days && Array.isArray(w.days[d]) ? w.days[d].filter((r) => parseRange(r)) : [];
    if (list.length) days[d] = mergeRanges(list);
  }
  return { tz: typeof w.tz === 'string' ? w.tz : '', days };
}

function fmt(min) {
  return min === 1440 ? '24:00' : `${String(Math.floor(min / 60)).padStart(2, '0')}:${String(min % 60).padStart(2, '0')}`;
}

function mergeRanges(list) {
  const ranges = list.map(parseRange).filter(Boolean).sort((a, b) => a.start - b.start);
  const out = [];
  for (const r of ranges) {
    const last = out[out.length - 1];
    if (last && r.start <= last.end) last.end = Math.max(last.end, r.end);
    else out.push({ ...r });
  }
  return out.map((r) => `${fmt(r.start)}-${fmt(r.end)}`);
}

function validateWindow(input) {
  const issues = [];
  const w = input && typeof input === 'object' ? input : {};
  for (const d of Object.keys(w.days || {})) {
    if (!DAY_NAMES.includes(d)) issues.push({ level: 'error', code: 'SCH_E_WINDOW_DAY', key: 'SCH_E_WINDOW_DAY', params: { day: d }, field: `days.${d}`, message: message('SCH_E_WINDOW_DAY', { day: d }) });
    for (const r of Array.isArray(w.days[d]) ? w.days[d] : []) {
      if (!parseRange(r)) issues.push({ level: 'error', code: 'SCH_E_WINDOW_RANGE', key: 'SCH_E_WINDOW_RANGE', params: { value: r }, field: `days.${d}`, message: message('SCH_E_WINDOW_RANGE', { value: r }) });
    }
  }
  return issues;
}

/** 7 x 48 half-hour grid (Mon first) for the editor. */
function toGrid(window) {
  const w = normalizeWindow(window);
  return DAY_NAMES.map((d) => {
    const row = new Array(SLOTS).fill(false);
    for (const r of (w.days[d] || []).map(parseRange)) {
      for (let s = 0; s < SLOTS; s++) if (s * 30 >= r.start && s * 30 + 30 <= r.end) row[s] = true;
    }
    return row;
  });
}

function fromGrid(grid, tz) {
  const days = {};
  DAY_NAMES.forEach((d, i) => {
    const ranges = [];
    let start = null;
    for (let s = 0; s <= SLOTS; s++) {
      const on = s < SLOTS && grid[i][s];
      if (on && start === null) start = s;
      if (!on && start !== null) { ranges.push(`${fmt(start * 30)}-${fmt(s * 30)}`); start = null; }
    }
    if (ranges.length) days[d] = ranges;
  });
  return { tz: tz || '', days };
}

function createGate(window, options = {}) {
  const tzApi = createTz();
  const w = normalizeWindow(window);
  const zone = w.tz || options.defaultTz || 'process';
  const calendar = options.calendar || createCalendar([]);
  const parsed = Object.fromEntries(DAY_NAMES.map((d) => [d, (w.days[d] || []).map(parseRange)]));

  function state(ms) {
    const p = tzApi.parts(ms, zone);
    if (calendar.match(dateKey(p))) return { open: false, reason: 'excluded' };
    const day = DAY_NAMES[(p.weekday + 6) % 7];
    const min = p.hour * 60 + p.minute + p.second / 60;
    const open = parsed[day].some((r) => min >= r.start && min < r.end);
    return { open, reason: open ? 'window' : 'outside' };
  }

  /** First instant after ms where the open/closed state changes, or null within a year. */
  function nextChange(ms) {
    const current = state(ms).open;
    const p0 = tzApi.parts(ms, zone);
    for (let i = 0; i < 370; i++) {
      const date = new Date(Date.UTC(p0.year, p0.month - 1, p0.day + i));
      const f = { year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate() };
      const day = DAY_NAMES[(date.getUTCDay() + 6) % 7];
      const boundaries = new Set([0]);
      for (const r of parsed[day]) { boundaries.add(r.start); if (r.end < 1440) boundaries.add(r.end); }
      const nextDate = new Date(Date.UTC(f.year, f.month - 1, f.day + 1));
      const candidates = Array.from(boundaries).sort((a, b) => a - b).map((min) => instant(f, min))
        .concat([instant({ year: nextDate.getUTCFullYear(), month: nextDate.getUTCMonth() + 1, day: nextDate.getUTCDate() }, 0)]);
      for (const t of candidates) {
        if (t <= ms) continue;
        if (state(t).open !== current) return t;
      }
    }
    return null;
  }

  function instant(f, min) {
    const fields = { ...f, hour: Math.floor(min / 60), minute: min % 60, second: 0 };
    if (zone === 'process') return new Date(f.year, f.month - 1, f.day, fields.hour, fields.minute).getTime();
    return tzApi.localToInstant(fields, zone).ms;
  }

  return { state, nextChange, tz: zone };
}

function describeWindow(window, { hasCalendar } = {}) {
  const w = normalizeWindow(window);
  const groups = [];
  for (const d of DAY_NAMES) {
    const key = (w.days[d] || []).join(', ');
    if (!key) continue;
    const last = groups[groups.length - 1];
    if (last && last.key === key && DAY_NAMES.indexOf(last.days[last.days.length - 1]) === DAY_NAMES.indexOf(d) - 1) last.days.push(d);
    else groups.push({ key, days: [d] });
  }
  if (!groups.length) return 'Never allowed';
  const label = (d) => d[0].toUpperCase() + d.slice(1);
  const text = groups.map((g) => {
    const days = g.days.length === 7 ? 'Every day' : g.days.length > 2 ? `${label(g.days[0])}-${label(g.days[g.days.length - 1])}` : g.days.map(label).join(', ');
    return `${days} ${g.key.replace('00:00-24:00', 'all day')}`;
  }).join('; ');
  return `Allowed ${text}${hasCalendar ? ', except calendar exclusions' : ''}`;
}

module.exports = { PRESETS, SLOTS, parseRange, normalizeWindow, validateWindow, toGrid, fromGrid, createGate, describeWindow, mergeRanges };

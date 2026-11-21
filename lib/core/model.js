'use strict';

// Declarative schedule model (section 7 of the spec). The same module computes runs in
// the runtime and in the editor bundle, so preview and runtime cannot diverge (SCH-ARCH-3).

const { Cron } = require('croner');
const { createTz, WEEKDAYS, PROCESS } = require('./tz.js');

const MODES = Object.freeze(['interval', 'daily', 'monthly', 'once', 'cron']);
const DAY_NAMES = Object.freeze(['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']);
const UNIT_MS = Object.freeze({ s: 1000, m: 60000, h: 3600000 });
const TIME_RE = /^([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?$/;
const LOCAL_DATETIME_RE = /^(\d{4})-(\d{2})-(\d{2})T([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?$/;
const DATE_RE = /^(\d{4})-(\d{2})-(\d{2})$/;
const ID_RE = /^[a-z0-9]{6}$/;
const DAY_MS = 86400000;

function makeId(random = Math.random) {
  const alphabet = 'abcdefghijklmnopqrstuvwxyz0123456789';
  let id = '';
  for (let i = 0; i < 6; i++) id += alphabet[Math.floor(random() * alphabet.length)];
  return id;
}

function parseTime(value) {
  const m = TIME_RE.exec(String(value));
  if (!m) return null;
  return { hour: Number(m[1]), minute: Number(m[2]), second: m[3] === undefined ? 0 : Number(m[3]) };
}

function parseLocalDateTime(value) {
  const m = LOCAL_DATETIME_RE.exec(String(value));
  if (!m) return null;
  const f = { year: Number(m[1]), month: Number(m[2]), day: Number(m[3]), hour: Number(m[4]), minute: Number(m[5]), second: m[6] === undefined ? 0 : Number(m[6]) };
  const check = new Date(Date.UTC(f.year, f.month - 1, f.day));
  if (check.getUTCMonth() !== f.month - 1 || check.getUTCDate() !== f.day) return null;
  return f;
}

function parseDate(value) {
  const m = DATE_RE.exec(String(value));
  if (!m) return null;
  const f = { year: Number(m[1]), month: Number(m[2]), day: Number(m[3]) };
  const check = new Date(Date.UTC(f.year, f.month - 1, f.day));
  if (check.getUTCMonth() !== f.month - 1 || check.getUTCDate() !== f.day) return null;
  return f;
}

function dateKey(p) {
  return `${p.year}-${String(p.month).padStart(2, '0')}-${String(p.day).padStart(2, '0')}`;
}

function daysList(days) {
  if (days === '*' || days === undefined || days === null) return DAY_NAMES.slice();
  return DAY_NAMES.filter((d) => Array.isArray(days) && days.includes(d));
}

function cronDow(days) {
  const list = daysList(days);
  if (list.length === 7) return '*';
  return list.map((d) => WEEKDAYS.indexOf(d)).join(',');
}

/** Normalizes a schedule into the canonical key order (SCH-CFG-8: byte-stable JSON). */
function normalizeSchedule(input) {
  const s = input && typeof input === 'object' ? input : {};
  const out = {
    id: typeof s.id === 'string' ? s.id : '',
    name: typeof s.name === 'string' ? s.name : '',
    enabled: s.enabled !== false,
    mode: MODES.includes(s.mode) ? s.mode : 'daily'
  };
  switch (out.mode) {
    case 'interval': {
      const every = s.every && typeof s.every === 'object' ? s.every : {};
      out.every = { value: Number.isFinite(Number(every.value)) && every.value !== '' ? Number(every.value) : 15, unit: ['s', 'm', 'h'].includes(every.unit) ? every.unit : 'm' };
      out.align = s.align !== false;
      if (s.window && typeof s.window === 'object') {
        const w = {};
        if (s.window.from) w.from = String(s.window.from);
        if (s.window.to) w.to = String(s.window.to);
        if (s.window.days !== undefined) w.days = s.window.days === '*' ? '*' : daysList(s.window.days);
        if (Object.keys(w).length) out.window = w;
      }
      break;
    }
    case 'daily':
      out.times = Array.isArray(s.times) ? s.times.map(String) : ['10:00'];
      out.days = s.days === '*' || s.days === undefined ? '*' : daysList(s.days);
      break;
    case 'monthly':
      out.day = normalizeMonthDay(s.day);
      out.times = Array.isArray(s.times) ? s.times.map(String) : ['09:00'];
      out.months = s.months === '*' || s.months === undefined ? '*' : (Array.isArray(s.months) ? s.months.map(Number).filter((m) => m >= 1 && m <= 12).sort((a, b) => a - b) : '*');
      break;
    case 'once':
      out.at = Array.isArray(s.at) ? s.at.map(String) : (typeof s.at === 'string' ? [s.at] : []);
      break;
    case 'cron':
      out.cron = typeof s.cron === 'string' ? s.cron.trim().replace(/\s+/g, ' ') : '';
      break;
  }
  out.tz = typeof s.tz === 'string' ? s.tz : '';
  if (s.output && typeof s.output === 'object') out.output = s.output;
  return out;
}

function normalizeMonthDay(day) {
  const d = day && typeof day === 'object' ? day : { kind: 'date', date: 1 };
  switch (d.kind) {
    case 'date': return { kind: 'date', date: Number(d.date) };
    case 'lastDay': return { kind: 'lastDay' };
    case 'nthWeekday': return { kind: 'nthWeekday', n: Number(d.n), weekday: String(d.weekday) };
    case 'lastWeekday': return { kind: 'lastWeekday', weekday: String(d.weekday) };
    case 'firstWorkday': return { kind: 'firstWorkday' };
    case 'lastWorkday': return { kind: 'lastWorkday' };
    default: return { kind: String(d.kind || '') };
  }
}

/** Calendar exclusions: [{ from: 'YYYY-MM-DD', to?: 'YYYY-MM-DD', name }]. */
function createCalendar(exclusions) {
  const ranges = [];
  for (const e of Array.isArray(exclusions) ? exclusions : []) {
    if (!e || !parseDate(e.from)) continue;
    const to = e.to && parseDate(e.to) ? e.to : e.from;
    ranges.push({ from: e.from, to: to < e.from ? e.from : to, name: e.name || '' });
  }
  return {
    ranges,
    match(key) {
      for (const r of ranges) if (key >= r.from && key <= r.to) return r;
      return null;
    }
  };
}

/**
 * Compiles a normalized schedule into an iterator factory.
 * ctx: { tz: resolved zone or 'process', calendar, anchorMs }
 */
function compile(spec, ctx) {
  const tz = createTz();
  const zone = ctx.tz && ctx.tz !== PROCESS ? ctx.tz : undefined;
  const calendar = ctx.calendar || createCalendar([]);
  const cronOptions = { paused: true, timezone: zone, mode: '5-or-6-parts', domAndDow: false };
  const make = (expr) => new Cron(expr, cronOptions);
  const local = (ms) => tz.parts(ms, ctx.tz);
  const isWorkday = (p) => p.weekday >= 1 && p.weekday <= 5 && !calendar.match(dateKey(p));

  const sources = [];
  switch (spec.mode) {
    case 'interval': {
      const period = spec.every.value * UNIT_MS[spec.every.unit];
      const w = spec.window || {};
      const from = w.from ? parseTime(w.from) : null;
      const to = w.to ? parseTime(w.to) : null;
      const days = daysList(w.days);
      const inWindow = (p) => {
        if (!days.includes(DAY_NAMES[(p.weekday + 6) % 7])) return false;
        if (!from && !to) return true;
        const sec = p.hour * 3600 + p.minute * 60 + p.second;
        const a = from ? from.hour * 3600 + from.minute * 60 + from.second : 0;
        const b = to ? to.hour * 3600 + to.minute * 60 + to.second : 86399;
        return a <= b ? sec >= a && sec <= b : sec >= a || sec <= b;
      };
      const hasWindow = Boolean(w.from || w.to || (w.days && w.days !== '*' && days.length < 7));
      if (spec.align) {
        const v = spec.every.value;
        const dow = cronDow(w.days);
        let hours = '*';
        if (from && to && from.hour <= to.hour) hours = from.hour === to.hour ? String(from.hour) : `${from.hour}-${to.hour}`;
        else if (from && to) hours = `${from.hour}-23,0-${to.hour}`;
        const expr = spec.every.unit === 's' ? `*/${v} * ${hours} * * ${dow}`
          : spec.every.unit === 'm' ? `0 */${v} ${hours} * * ${dow}`
            : `0 0 */${v} * * ${dow}`;
        const cron = make(expr);
        sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))), accept: hasWindow ? (ms) => inWindow(local(ms)) : null });
      } else {
        const anchor = Number.isFinite(ctx.anchorMs) ? ctx.anchorMs : 0;
        const openCron = hasWindow ? make(`${from ? from.second : 0} ${from ? from.minute : 0} ${from ? from.hour : 0} * * ${cronDow(w.days)}`) : null;
        sources.push({
          next: (after) => anchor + Math.max(1, Math.floor((after - anchor) / period) + 1) * period,
          accept: hasWindow ? (ms) => inWindow(local(ms)) : null,
          // Jump to the next window opening instead of stepping through closed hours.
          // The opening cron has at least one weekday, so it always has a next run.
          skip: openCron ? (ms) => {
            const open = toMs(openCron.nextRun(new Date(ms)));
            return anchor + Math.max(1, Math.ceil((open - anchor) / period)) * period - 1;
          } : null
        });
      }
      break;
    }
    case 'daily': {
      const dow = cronDow(spec.days);
      for (const time of uniq(spec.times)) {
        const t = parseTime(time);
        if (!t) continue;
        const cron = make(`${t.second} ${t.minute} ${t.hour} * * ${dow}`);
        sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))) });
      }
      break;
    }
    case 'monthly': {
      const months = spec.months === '*' ? '*' : spec.months.join(',');
      const d = spec.day;
      for (const time of uniq(spec.times)) {
        const t = parseTime(time);
        if (!t) continue;
        const base = `${t.second} ${t.minute} ${t.hour}`;
        if (d.kind === 'date') {
          const cron = make(`${base} ${d.date} ${months} *`);
          sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))) });
        } else if (d.kind === 'lastDay') {
          const cron = make(`${base} L ${months} *`);
          sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))) });
        } else if (d.kind === 'nthWeekday' || d.kind === 'lastWeekday') {
          const wd = WEEKDAYS.indexOf(d.weekday);
          const cron = make(`${base} * ${months} ${wd}#${d.kind === 'lastWeekday' ? 'L' : d.n}`);
          sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))) });
        } else if (d.kind === 'firstWorkday' || d.kind === 'lastWorkday') {
          const cron = make(`${base} * ${months} 1-5`);
          const first = d.kind === 'firstWorkday';
          sources.push({
            next: (after) => toMs(cron.nextRun(new Date(after))),
            accept: (ms) => {
              const p = local(ms);
              if (!isWorkday(p)) return false;
              const dim = new Date(Date.UTC(p.year, p.month, 0)).getUTCDate();
              const range = first ? rangeInt(1, p.day - 1) : rangeInt(p.day + 1, dim);
              for (const day of range) {
                const wd = new Date(Date.UTC(p.year, p.month - 1, day)).getUTCDay();
                if (isWorkday({ year: p.year, month: p.month, day, weekday: wd })) return false;
              }
              return true;
            }
          });
        }
      }
      break;
    }
    case 'once': {
      const instants = [];
      for (const value of spec.at) {
        const f = parseLocalDateTime(value);
        if (!f) continue;
        instants.push(ctx.tz === PROCESS || !ctx.tz ? new Date(f.year, f.month - 1, f.day, f.hour, f.minute, f.second).getTime() : tz.localToInstant(f, ctx.tz).ms);
      }
      instants.sort((a, b) => a - b);
      sources.push({ next: (after) => { for (const ms of instants) if (ms > after) return ms; return null; } });
      break;
    }
    case 'cron': {
      const cron = make(spec.cron);
      sources.push({ next: (after) => toMs(cron.nextRun(new Date(after))) });
      break;
    }
    default:
      throw Object.assign(new Error(`Unknown mode ${spec.mode}`), { code: 'SCHEDULER_INVALID' });
  }
  return { sources, calendar, local, isWorkday };
}

function toMs(date) {
  return date ? date.getTime() : null;
}

function uniq(list) {
  return Array.from(new Set(list));
}

function rangeInt(a, b) {
  const out = [];
  for (let i = a; i <= b; i++) out.push(i);
  return out;
}

/**
 * Next run instants strictly after `from`.
 * options: { from, count, tz, calendar, anchorMs, horizonMs, markExcluded, maxScan }
 * Returns [{ at, excluded }]; excluded runs are calendar exclusions the runtime skips
 * (counted as skipped_excluded), so the preview can cross them out.
 */
function nextRuns(spec, options) {
  const count = options.count || 10;
  const from = options.from;
  const horizon = from + (options.horizonMs || 366 * DAY_MS);
  const compiled = options.compiled || compile(spec, options);
  const result = [];
  const maxScan = options.maxScan || 5000;
  const cursors = compiled.sources.map((source) => ({ source, value: advance(source, from, horizon, maxScan) }));
  let guard = 0;
  while (result.length < count && guard++ < 100000) {
    let best = null;
    for (const c of cursors) if (c.value !== null && (best === null || c.value < best.value)) best = c;
    if (!best) break;
    const at = best.value;
    for (const c of cursors) if (c.value === at) c.value = advance(c.source, at, horizon, maxScan);
    const excluded = Boolean(compiled.calendar.match(dateKey(compiled.local(at))));
    if (excluded && options.markExcluded === false) continue;
    result.push({ at, excluded });
  }
  return result;
}

// Leap-day schedules can wait 8 years (2096 to 2104), so "is there a next run" looks this far ahead.
const NEXT_RUN_HORIZON_MS = 9 * 366 * DAY_MS;

/** Next accepted candidate; gives up after maxScan rejected candidates (bounded preview cost). */
function advance(source, after, horizon, maxScan) {
  let t = after;
  for (let i = 0; i < maxScan; i++) {
    const next = source.next(t);
    if (next === null || next === undefined || next > horizon) return null;
    if (!source.accept || source.accept(next)) return next;
    // skip() lands just before the first run inside the next window, never before `next`.
    t = source.skip ? source.skip(next) : next;
  }
  return null;
}

/** Resolve the zone of a schedule: schedule, config node, settings/env default, process (SCH-CFG-5). */
function resolveTz(scheduleTz, defaults) {
  if (scheduleTz) return { tz: scheduleTz, source: scheduleTz === PROCESS ? 'process' : 'schedule' };
  if (defaults && defaults.config) return { tz: defaults.config, source: 'config' };
  if (defaults && defaults.settings) return { tz: defaults.settings, source: 'settings' };
  return { tz: PROCESS, source: 'process' };
}

module.exports = {
  MODES, DAY_NAMES, UNIT_MS, ID_RE, DAY_MS, NEXT_RUN_HORIZON_MS,
  makeId, parseTime, parseLocalDateTime, parseDate, dateKey, daysList,
  normalizeSchedule, normalizeMonthDay, createCalendar, compile, nextRuns, resolveTz
};

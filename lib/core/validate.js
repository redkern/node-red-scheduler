'use strict';

// Checks of table 5.4 with stable codes and quick fixes (SCH-UI-12, SCH-UI-13, SCH-UX-3).
// The same function runs in the dialog and on runtime start, so an invalid schedule never
// runs silently (SCH-UX-4).

const { Cron } = require('croner');
const { createTz, deprecatedReplacement, similarZones, PROCESS } = require('./tz.js');
const model = require('./model.js');
const { validate: validateJson } = require('./schema.js');
const scheduleSchema = require('../../schemas/schedule.json');
const { message, fix: makeFix } = require('./messages.js');

const LEVELS = Object.freeze({ error: 'error', warning: 'warning', info: 'info' });
const MINUTE_DIVISORS = Object.freeze([1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30]);
const HOUR_DIVISORS = Object.freeze([1, 2, 3, 4, 6, 8, 12]);

/** key defaults to the code; DST and cron field checks use a more specific message key. */
function issue(level, code, field, params, fix, key) {
  const out = { level, code, field, key: key || code, params: params || {}, message: message(key || code, params) };
  if (fix) out.fix = fix;
  return out;
}

function timeRangeIssue(value, field) {
  const m = /^(\d{1,2}):(\d{1,2})(?::(\d{1,2}))?$/.exec(String(value));
  if (!m) return issue(LEVELS.error, 'SCH_E_TIME_FORMAT', field, { value });
  if (Number(m[1]) > 23) return issue(LEVELS.error, 'SCH_E_FIELD_RANGE', field, { what: 'Hour', min: 0, max: 23, unit: '', value: Number(m[1]) });
  if (Number(m[2]) > 59) return issue(LEVELS.error, 'SCH_E_FIELD_RANGE', field, { what: 'Minute', min: 0, max: 59, unit: '', value: Number(m[2]) });
  if (m[3] !== undefined && Number(m[3]) > 59) return issue(LEVELS.error, 'SCH_E_FIELD_RANGE', field, { what: 'Second', min: 0, max: 59, unit: '', value: Number(m[3]) });
  if (m[1].length !== 2 || m[2].length !== 2) return issue(LEVELS.error, 'SCH_E_TIME_FORMAT', field, { value });
  return null;
}

function nearest(list, value) {
  return list.reduce((best, v) => (Math.abs(v - value) < Math.abs(best - value) ? v : best), list[0]);
}

function fixedTimes(spec) {
  if (spec.mode === 'daily' || spec.mode === 'monthly') return spec.times.slice();
  if (spec.mode === 'once') return spec.at.map((a) => a.slice(11));
  if (spec.mode === 'cron') {
    const f = spec.cron.split(' ');
    const [sec, min, hour] = f.length === 6 ? f : ['0', ...f];
    if (!/^[\d,]+$/.test(min) || !/^[\d,]+$/.test(hour) || !/^[\d,]+$/.test(sec)) return [];
    const out = [];
    for (const h of hour.split(',')) for (const m of min.split(',')) out.push(`${h.padStart(2, '0')}:${m.padStart(2, '0')}`);
    return out;
  }
  return [];
}

/** Times reach the DST check only after the format checks passed. */
function toMinutes(t) {
  const p = model.parseTime(t);
  return p.hour * 60 + p.minute + p.second / 60;
}

function fmtMinutes(min) {
  const h = Math.floor(min / 60) % 24;
  const m = Math.floor(min % 60);
  return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}`;
}

/** DST hours of a zone within a year, in wall-clock minutes: [{ kind: 'gap'|'repeat', start, end }]. */
function dstRanges(tzApi, tz, now) {
  if (!tz || tz === PROCESS) return [];
  const out = [];
  for (const t of tzApi.transitions(tz, now, now + 366 * model.DAY_MS)) {
    const diff = Math.abs(t.after - t.before);
    if (t.after > t.before) {
      const p = tzApi.parts(t.at - 1000, tz);
      const start = p.hour * 60 + p.minute + 1;
      out.push({ kind: 'gap', start, end: start + diff, at: t.at });
    } else {
      const p = tzApi.parts(t.at, tz);
      const start = p.hour * 60 + p.minute;
      out.push({ kind: 'repeat', start, end: start + diff, at: t.at });
    }
  }
  return out;
}

/**
 * Validates one schedule.
 * ctx: { now, defaults: { config, settings }, serverTz, coordination, minIntervalS, clusterMinIntervalS, calendar }
 */
function validateSchedule(input, ctx = {}) {
  const issues = [];
  const spec = model.normalizeSchedule(input);
  const now = ctx.now || Date.now();
  const tzApi = createTz();

  if (!spec.name) issues.push(issue(LEVELS.error, 'SCH_E_NAME_REQUIRED', 'name'));
  else if (Array.from(spec.name).length > 60) issues.push(issue(LEVELS.error, 'SCH_E_NAME_LENGTH', 'name'));
  if (!model.ID_RE.test(spec.id)) issues.push(issue(LEVELS.error, 'SCH_E_ID', 'id'));

  // Friendly range messages first; the schema then reports structural errors.
  if (spec.mode === 'daily' || spec.mode === 'monthly') {
    if (!spec.times.length) issues.push(issue(LEVELS.error, 'SCH_E_TIMES_REQUIRED', 'times'));
    spec.times.forEach((t, i) => { const e = timeRangeIssue(t, `times[${i}]`); if (e) issues.push(e); });
  }
  if (spec.mode === 'interval' && spec.window) {
    if (spec.window.from) { const e = timeRangeIssue(spec.window.from, 'window.from'); if (e) issues.push(e); }
    if (spec.window.to) { const e = timeRangeIssue(spec.window.to, 'window.to'); if (e) issues.push(e); }
  }
  if (spec.mode === 'monthly' && spec.day.kind === 'date' && !(spec.day.date >= 1 && spec.day.date <= 31)) {
    issues.push(issue(LEVELS.error, 'SCH_E_FIELD_RANGE', 'day.date', { what: 'Day', min: 1, max: 31, unit: '', value: spec.day.date }));
  }
  if (spec.mode === 'once') {
    if (!spec.at.length) issues.push(issue(LEVELS.error, 'SCH_E_DATES_REQUIRED', 'at'));
    spec.at.forEach((a, i) => { if (!model.parseLocalDateTime(a)) issues.push(issue(LEVELS.error, 'SCH_E_DATE_FORMAT', `at[${i}]`, { value: a })); });
  }
  if (spec.mode === 'cron') {
    const fields = spec.cron.split(' ');
    if (fields.length < 5 || fields.length > 6) {
      issues.push(issue(LEVELS.error, 'SCH_E_CRON_INVALID', 'cron', { count: spec.cron ? fields.length : 0 }, undefined, 'SCH_E_CRON_FIELDS'));
    } else {
      try {
        new Cron(spec.cron, { paused: true, mode: '5-or-6-parts' });
      } catch (error) {
        issues.push(issue(LEVELS.error, 'SCH_E_CRON_INVALID', 'cron', { detail: cronDetail(error) }));
      }
    }
  }
  if (spec.mode === 'interval') {
    const seconds = spec.every.value * model.UNIT_MS[spec.every.unit] / 1000;
    const minS = ctx.minIntervalS || 1;
    if (!Number.isInteger(spec.every.value) || spec.every.value < 1 || seconds < minS) {
      issues.push(issue(LEVELS.error, 'SCH_E_INTERVAL_MIN', 'every.value', { min: minS }));
    } else if (spec.align) {
      const max = spec.every.unit === 'h' ? 23 : 59;
      if (spec.every.value > max) {
        issues.push(issue(LEVELS.error, 'SCH_E_FIELD_RANGE', 'every.value', { what: 'Aligned interval', min: 1, max, unit: ` ${spec.every.unit === 'h' ? 'h' : spec.every.unit === 'm' ? 'min' : 's'}`, value: spec.every.value }));
      } else if (spec.every.unit !== 'h' && 60 % spec.every.value !== 0) {
        const fixValue = nearest(MINUTE_DIVISORS, spec.every.value);
        const unit = spec.every.unit === 'm' ? 'min' : 's';
        issues.push(issue(LEVELS.info, 'SCH_I_INTERVAL_UNEVEN', 'every.value', { at: ':00', gap: 60 % spec.every.value, unit },
          makeFix('value', { value: `${fixValue} ${unit}` }, { patch: { every: { value: fixValue, unit: spec.every.unit } } })));
      } else if (spec.every.unit === 'h' && 24 % spec.every.value !== 0) {
        const fixValue = nearest(HOUR_DIVISORS, spec.every.value);
        issues.push(issue(LEVELS.info, 'SCH_I_INTERVAL_UNEVEN', 'every.value', { at: '00:00', gap: 24 % spec.every.value, unit: 'h' },
          makeFix('value', { value: `${fixValue} h` }, { patch: { every: { value: fixValue, unit: 'h' } } })));
      }
    }
    if (ctx.coordination === 'cluster' && seconds < (ctx.clusterMinIntervalS || 10) && seconds >= minS) {
      const v = ctx.clusterMinIntervalS || 10;
      issues.push(issue(LEVELS.warning, 'SCH_W_CLUSTER_INTERVAL', 'every.value', {},
        makeFix('value', { value: `${v} s` }, { patch: { every: { value: v, unit: 's' } } })));
    }
  }

  // Time zone.
  const resolved = model.resolveTz(spec.tz, ctx.defaults);
  let tzValid = true;
  if (spec.tz && spec.tz !== PROCESS) {
    const replacement = deprecatedReplacement(spec.tz);
    if (!tzApi.isValid(spec.tz)) {
      tzValid = false;
      const similar = similarZones(spec.tz);
      issues.push(issue(LEVELS.error, 'SCH_E_TZ_UNKNOWN', 'tz', {},
        similar.length ? makeFix('value', { value: similar[0] }, { options: similar.map((z) => makeFix('value', { value: z }, { patch: { tz: z } })), patch: { tz: similar[0] } }) : undefined));
    } else if (replacement) {
      issues.push(issue(LEVELS.warning, 'SCH_W_TZ_DEPRECATED', 'tz', { replacement }, makeFix('replace', {}, { patch: { tz: replacement } })));
    }
  }
  if (resolved.tz === PROCESS) {
    issues.push(issue(LEVELS.info, 'SCH_I_TZ_PROCESS', 'tz', {},
      makeFix('chooseTz', {}, { patch: { tz: (ctx.defaults && (ctx.defaults.config || ctx.defaults.settings)) || 'Europe/Kyiv' } })));
  } else if (tzValid && ctx.serverTz && resolved.tz !== ctx.serverTz && canonical(resolved.tz) !== canonical(ctx.serverTz)) {
    issues.push(issue(LEVELS.info, 'SCH_I_TZ_SERVER_DIFF', 'tz', { tz: resolved.tz, server: ctx.serverTz }));
  }

  const blocking = issues.some((i) => i.level === LEVELS.error);
  if (!blocking) {
    // Unknown keys of the input are kept, so a typo in a dynamic spec is reported (SCH-ARCH-4).
    const candidate = stripEmpty(spec);
    if (input && typeof input === 'object') for (const key of Object.keys(input)) if (!(key in candidate) && key !== 'output') candidate[key] = input[key];
    const schemaErrors = validateJson(scheduleSchema, candidate);
    for (const e of schemaErrors) issues.push(issue(LEVELS.error, 'SCH_E_SCHEMA', e.path, { path: e.path, detail: e.message }));
  }

  if (!issues.some((i) => i.level === LEVELS.error)) {
    // Monthly day that does not exist in every month.
    if (spec.mode === 'monthly' && spec.day.kind === 'date' && spec.day.date >= 29) {
      issues.push(issue(LEVELS.warning, 'SCH_W_MONTH_DAY_MISSING', 'day.date', { day: spec.day.date },
        makeFix('lastDay', {}, { patch: { day: { kind: 'lastDay' } } })));
    }
    // Cron with both day-of-month and day-of-week restricted.
    if (spec.mode === 'cron') {
      const f = spec.cron.split(' ');
      const [dom, , dow] = f.length === 6 ? f.slice(3) : f.slice(2);
      if (dom !== '*' && dom !== '?' && dow !== '*' && dow !== '?') {
        const base = f.slice(0, f.length === 6 ? 3 : 2).join(' ');
        const month = f[f.length - 2];
        issues.push(issue(LEVELS.warning, 'SCH_W_CRON_DOM_DOW_OR', 'cron', { dom: domText(dom), dow: dowText(dow) },
          makeFix('split', {}, { action: 'split', specs: [{ cron: `${base} ${dom} ${month} *` }, { cron: `${base} * ${month} ${dow}` }] })));
      }
    }
    // DST hour.
    if (tzValid && resolved.tz !== PROCESS) {
      const ranges = dstRanges(tzApi, resolved.tz, now);
      const times = fixedTimes(spec);
      for (const t of Array.from(new Set(times))) {
        const min = toMinutes(t);
        const hits = ranges.filter((r) => min >= r.start && min < r.end);
        if (!hits.length) continue;
        const gap = hits.find((r) => r.kind === 'gap');
        const repeat = hits.find((r) => r.kind === 'repeat');
        const kind = gap && repeat ? 'both' : gap ? 'gap' : 'repeat';
        const safe = fmtMinutes(Math.max(...hits.map((r) => r.end)));
        const fix = spec.mode === 'daily' || spec.mode === 'monthly'
          ? makeFix('moveTo', { time: safe }, { patch: { times: spec.times.map((x) => (x === t ? safe : x)) } })
          : undefined;
        issues.push(issue(LEVELS.warning, 'SCH_W_DST_HOUR', spec.mode === 'cron' ? 'cron' : spec.mode === 'once' ? 'at' : 'times',
          { time: t.slice(0, 5), tz: resolved.tz, kind }, fix, `SCH_W_DST_HOUR_${kind}`));
      }
    }
    // Never runs. The cron and the zone were already parsed above, so compiling cannot throw here.
    const runs = model.nextRuns(spec, { from: now, count: 1, tz: resolved.tz, calendar: ctx.calendar, anchorMs: now, horizonMs: model.NEXT_RUN_HORIZON_MS });
    if (!runs.length) issues.push(issue(LEVELS.error, 'SCH_E_NEVER_RUNS', spec.mode));
  }
  return { spec, issues, tz: resolved };
}

const DOW_NAMES = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'];

function domText(dom) {
  if (/^\d+$/.test(dom)) {
    const n = Number(dom);
    const suffix = n % 10 === 1 && n !== 11 ? 'st' : n % 10 === 2 && n !== 12 ? 'nd' : n % 10 === 3 && n !== 13 ? 'rd' : 'th';
    return `the ${n}${suffix}`;
  }
  return `days ${dom}`;
}

function dowText(dow) {
  if (/^[0-7](,[0-7])*$/.test(dow)) return dow.split(',').map((d) => DOW_NAMES[Number(d)]).join(' and every ');
  return `weekday ${dow}`;
}

function canonical(tz) {
  return deprecatedReplacement(tz) || tz;
}

function stripEmpty(spec) {
  const out = { ...spec };
  if (out.output === undefined) delete out.output;
  return out;
}

function cronDetail(error) {
  return error.message.replace(/^CronPattern: /, '');
}

/**
 * Node-level checks: duplicate names, overlap protection without a done node, crowded minutes.
 * ctx: { hasDoneNode, overlapPolicy, crowded: [{ scheduleId, time, others }] }
 */
function validateNode(schedules, ctx = {}) {
  const issues = [];
  const seen = new Map();
  schedules.forEach((s, index) => {
    const key = String(s.name || '');
    if (!key) return;
    if (seen.has(key)) {
      let n = 2;
      while (schedules.some((x) => x.name === `${key}-${n}`)) n++;
      issues.push({ ...issue(LEVELS.error, 'SCH_E_NAME_DUPLICATE', `schedules[${index}].name`, {},
        makeFix('suffix', {}, { patch: { name: `${key}-${n}` } })), schedule: s.id });
    } else {
      seen.set(key, index);
    }
  });
  if (ctx.overlapPolicy && ctx.overlapPolicy !== 'allow' && ctx.hasDoneNode === false) {
    issues.push(issue(LEVELS.warning, 'SCH_W_NO_DONE_NODE', 'overlap.policy', {}, makeFix('addDoneNode', {}, { action: 'addDoneNode' })));
  }
  for (const c of ctx.crowded || []) {
    issues.push({ ...issue(LEVELS.info, 'SCH_I_CROWDED_MINUTE', 'times', { others: c.others, time: c.time },
      makeFix('timeline', {}, { action: 'timeline' })), schedule: c.scheduleId });
  }
  return issues;
}

/** Runs per day and the busiest hour for the density line (SCH-UI-10). */
function density(spec, options) {
  const from = options.from;
  if (spec.mode === 'once') {
    const left = model.nextRuns(spec, { ...options, count: 400 }).length;
    return { once: true, left };
  }
  const runs = model.nextRuns(spec, { ...options, count: 3000, horizonMs: model.DAY_MS * 7 });
  const capped = runs.length >= 3000;
  const week = runs.filter((r) => r.at < from + model.DAY_MS * 7);
  const perHour = new Map();
  for (const r of week) {
    const key = Math.floor(r.at / 3600000);
    perHour.set(key, (perHour.get(key) || 0) + 1);
  }
  const span = capped ? (runs[runs.length - 1].at - from) / model.DAY_MS : 7;
  return {
    once: false,
    capped,
    perDay: Math.round(week.length / Math.max(span, 1 / 24)),
    maxPerHour: perHour.size ? Math.max(...perHour.values()) : 0
  };
}

module.exports = { validateSchedule, validateNode, density, dstRanges, LEVELS };

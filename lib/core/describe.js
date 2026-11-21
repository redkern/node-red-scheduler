'use strict';

// English schedule descriptions built from the model, not from a generated cron (SCH-UI-8, SCH-UX-8).

const cronstrue = require('cronstrue');
const { DAY_NAMES, daysList, parseLocalDateTime } = require('./model.js');

const DAY_LABEL = Object.freeze({ mon: 'Mon', tue: 'Tue', wed: 'Wed', thu: 'Thu', fri: 'Fri', sat: 'Sat', sun: 'Sun' });
const MONTH_LABEL = Object.freeze(['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']);
const UNIT_LABEL = Object.freeze({ s: 's', m: 'min', h: 'h' });
const ORDINAL = Object.freeze(['', '1st', '2nd', '3rd', '4th', '5th']);
const WEEKDAY_FULL = Object.freeze({ mon: 'Monday', tue: 'Tuesday', wed: 'Wednesday', thu: 'Thursday', fri: 'Friday', sat: 'Saturday', sun: 'Sunday' });

function joinAnd(items) {
  if (items.length <= 1) return items.join('');
  return `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;
}

function shortTime(t) {
  return /:00$/.test(t) && t.length === 8 ? t.slice(0, 5) : t;
}

/** "Mon-Fri", "weekdays", "every day", "Mon, Wed-Fri". */
function describeDays(days, style = 'phrase') {
  const list = daysList(days);
  if (list.length === 7) return style === 'phrase' ? 'every day' : '';
  const key = list.join(',');
  if (key === 'mon,tue,wed,thu,fri') return style === 'phrase' ? 'on weekdays' : 'Mon-Fri';
  if (key === 'sat,sun') return style === 'phrase' ? 'on weekends' : 'Sat-Sun';
  const idx = list.map((d) => DAY_NAMES.indexOf(d));
  const parts = [];
  let start = idx[0];
  let prev = idx[0];
  for (let i = 1; i <= idx.length; i++) {
    if (i < idx.length && idx[i] === prev + 1) { prev = idx[i]; continue; }
    parts.push(prev - start >= 2 ? `${DAY_LABEL[DAY_NAMES[start]]}-${DAY_LABEL[DAY_NAMES[prev]]}` : rangeLabels(start, prev));
    start = idx[i];
    prev = idx[i];
  }
  const text = parts.join(', ');
  return style === 'phrase' ? `on ${text}` : text;
}

function rangeLabels(a, b) {
  const out = [];
  for (let i = a; i <= b; i++) out.push(DAY_LABEL[DAY_NAMES[i]]);
  return out.join(', ');
}

function describeMonths(months) {
  if (months === '*' || !Array.isArray(months) || months.length === 12) return '';
  return ` in ${months.map((m) => MONTH_LABEL[m - 1]).join(', ')}`;
}

function describeMonthDay(day) {
  switch (day.kind) {
    case 'date': return `On day ${day.date} of the month`;
    case 'lastDay': return 'On the last day of the month';
    case 'nthWeekday': return `On the ${ORDINAL[day.n] || `${day.n}th`} ${WEEKDAY_FULL[day.weekday] || day.weekday} of the month`;
    case 'lastWeekday': return `On the last ${WEEKDAY_FULL[day.weekday] || day.weekday} of the month`;
    case 'firstWorkday': return 'On the first workday of the month';
    case 'lastWorkday': return 'On the last workday of the month';
    default: return 'On an unknown day';
  }
}

function describeOnce(at) {
  const f = parseLocalDateTime(at);
  if (!f) return at;
  const time = `${String(f.hour).padStart(2, '0')}:${String(f.minute).padStart(2, '0')}${f.second ? `:${String(f.second).padStart(2, '0')}` : ''}`;
  return `${f.day} ${MONTH_LABEL[f.month - 1]} ${f.year} at ${time}`;
}

function describeCron(expr) {
  try {
    return cronstrue.toString(expr, { use24HourTimeFormat: true, verbose: false, throwExceptionOnParseError: true });
  } catch {
    return 'Invalid cron expression';
  }
}

/** One-sentence English description of a normalized schedule. */
function describe(spec) {
  switch (spec.mode) {
    case 'interval': {
      const v = spec.every.value;
      let text = `Every ${v === 1 ? { s: 'second', m: 'minute', h: 'hour' }[spec.every.unit] : `${v} ${UNIT_LABEL[spec.every.unit]}`}`;
      if (!spec.align) text += ' from deploy';
      const w = spec.window;
      if (w && (w.from || w.to)) text += `, ${w.from || '00:00'}-${w.to || '23:59'}`;
      if (w && w.days && w.days !== '*' && daysList(w.days).length < 7) text += `, ${describeDays(w.days, 'short')}`;
      return text;
    }
    case 'daily': {
      const times = Array.from(new Set(spec.times)).sort().map(shortTime);
      return `At ${joinAnd(times)} ${describeDays(spec.days)}`;
    }
    case 'monthly': {
      const times = Array.from(new Set(spec.times)).sort().map(shortTime);
      return `${describeMonthDay(spec.day)}${describeMonths(spec.months)} at ${joinAnd(times)}`;
    }
    case 'once': {
      if (spec.at.length === 0) return 'No dates';
      if (spec.at.length === 1) return `Once on ${describeOnce(spec.at[0])}`;
      return `On ${spec.at.length} dates: ${spec.at.slice(0, 3).map(describeOnce).join('; ')}${spec.at.length > 3 ? '; ...' : ''}`;
    }
    default: // cron: normalizeSchedule leaves no other mode
      return describeCron(spec.cron);
  }
}

/** Compact label for the canvas: "weekdays 10:00 · Kyiv" (SCH-UI-19). */
function shortLabel(spec, tz) {
  const city = tz && tz !== 'process' ? ` · ${tz.split('/').pop().replace(/_/g, ' ')}` : '';
  switch (spec.mode) {
    case 'daily': {
      const days = daysList(spec.days);
      const d = days.length === 7 ? 'daily' : days.join(',') === 'mon,tue,wed,thu,fri' ? 'weekdays' : describeDays(spec.days, 'short');
      return `${d} ${Array.from(new Set(spec.times)).sort().map(shortTime).join(',')}${city}`;
    }
    case 'interval':
      return `every ${spec.every.value}${UNIT_LABEL[spec.every.unit]}${city}`;
    case 'monthly':
      return `monthly ${spec.times.map(shortTime).join(',')}${city}`;
    case 'once':
      return `once ${spec.at[0] ? spec.at[0].replace('T', ' ') : ''}${city}`;
    default: // cron
      return `cron ${spec.cron}${city}`;
  }
}

module.exports = { describe, describeDays, describeCron, shortLabel, joinAnd };

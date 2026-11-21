'use strict';

// One source for check texts and quick-fix labels. The en-US catalog holds the same templates
// under "validation" and "fix" (scripts/check-editor.js keeps them equal), so the editor shows
// catalog texts and the runtime logs the same words (SCH-UX-6, SCH-UX-8).

const MESSAGES = Object.freeze({
  SCH_E_TIME_FORMAT: 'Time must be HH:MM, got "__value__"',
  SCH_E_FIELD_RANGE: '__what__ must be __min__-__max____unit__, got __value__',
  SCH_E_NAME_REQUIRED: 'Schedule name is required',
  SCH_E_NAME_LENGTH: 'Schedule name must be at most 60 characters',
  SCH_E_ID: 'Schedule id must be 6 characters a-z0-9',
  SCH_E_TIMES_REQUIRED: 'Add at least one time',
  SCH_E_DATES_REQUIRED: 'Add at least one date',
  SCH_E_DATE_FORMAT: 'Date must be YYYY-MM-DDTHH:MM, got "__value__"',
  SCH_E_CRON_FIELDS: 'Cron needs 5 or 6 fields, got __count__',
  SCH_E_CRON_INVALID: 'Invalid cron: __detail__',
  SCH_E_INTERVAL_MIN: 'Minimum interval is __min__ s',
  SCH_I_INTERVAL_UNEVEN: 'Count restarts at __at__, last gap is __gap__ __unit__',
  SCH_W_CLUSTER_INTERVAL: 'Each run is a Redis call from every pod',
  SCH_E_TZ_UNKNOWN: 'Unknown IANA timezone',
  SCH_W_TZ_DEPRECATED: 'Deprecated name, use __replacement__',
  SCH_I_TZ_PROCESS: 'Uses the server timezone, like core inject',
  SCH_I_TZ_SERVER_DIFF: 'Runs on __tz__ time, the server is on __server__',
  SCH_E_SCHEMA: '__path__ __detail__',
  SCH_W_MONTH_DAY_MISSING: 'No run in months without day __day__',
  SCH_W_CRON_DOM_DOW_OR: 'Cron uses OR here: runs on __dom__ and on every __dow__',
  SCH_W_DST_HOUR_both: '__time__ is skipped in spring and repeated in autumn in __tz__',
  SCH_W_DST_HOUR_gap: '__time__ is skipped on the spring DST change in __tz__',
  SCH_W_DST_HOUR_repeat: '__time__ is repeated on the autumn DST change in __tz__',
  SCH_E_NEVER_RUNS: 'This schedule will never run',
  SCH_E_NAME_DUPLICATE: 'Schedule names must be unique: commands and metrics use them',
  SCH_W_NO_DONE_NODE: 'No done node for this scheduler: runs end only by timeout',
  SCH_I_CROWDED_MINUTE: '__others__ more schedules start at __time__',
  SCH_E_WINDOW_DAY: 'Unknown day __day__',
  SCH_E_WINDOW_RANGE: 'Range must be HH:MM-HH:MM, got "__value__"',
  SCH_E_LIMIT_NO_CLUSTER: 'All pods via Redis needs a config node with Redis',
  SCH_W_LIMIT_MAX_WAIT: 'Max wait __maxWait__ s is shorter than the __interval__ interval: most extra messages will be rejected',
  SCH_I_LIMIT_REDIS_CALLS: 'Each message is one Redis call to one shard',
  SCH_E_METER_NO_CLUSTER: 'All pods via Redis needs a config node with Redis',
  SCH_W_METER_REPORT: 'Reports every __every__ s see only the last __window__',
  SCH_W_METER_KEYS: 'Up to __keys__ messages per second on the rate output',
  SCH_I_METER_POD: 'Counts this pod only: with N pods the total is about N times higher'
});

const FIXES = Object.freeze({
  value: '__value__',
  lastDay: 'Last day of month',
  split: 'Split into two schedules',
  moveTo: 'Move to __time__',
  replace: 'Replace',
  chooseTz: 'Choose a timezone',
  suffix: 'Add suffix',
  addDoneNode: 'Add done node',
  timeline: 'Open timeline',
  thisPod: 'This pod only',
  maxWaitInterval: 'Max wait = interval',
  reportWindow: 'Report every = window',
  allKeys: 'One message with all keys'
});

function format(template, params) {
  let text = template;
  for (const [k, v] of Object.entries(params || {})) text = text.split(`__${k}__`).join(String(v));
  return text;
}

function message(key, params) {
  return format(MESSAGES[key] || key, params);
}

/** Quick fix with a catalog key: { key, params, label, ...action fields }. */
function fix(key, params, extra) {
  return { key, params: params || {}, label: format(FIXES[key] || key, params), ...extra };
}

module.exports = { MESSAGES, FIXES, format, message, fix };

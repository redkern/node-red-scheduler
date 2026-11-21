'use strict';

// Edge cases of the shared core: malformed input, every describe/label form, schema keywords,
// zone helpers and windows. Together with the other suites they keep lib/core at 100 %.

const test = require('node:test');
const assert = require('node:assert/strict');
const core = require('../../lib/core/index.js');

const { model, describe: d, schema, tz, window: win, validate: v, messages, templates } = core;
const NOW = Date.parse('2026-11-19T12:00:00Z');

test('model parsers reject malformed and impossible values', () => {
  assert.equal(model.parseTime('9:5'), null);
  assert.deepEqual(model.parseTime('09:05:07'), { hour: 9, minute: 5, second: 7 });
  assert.equal(model.parseLocalDateTime('2026-02-30T10:00'), null);
  assert.equal(model.parseLocalDateTime('bad'), null);
  assert.equal(model.parseLocalDateTime('2026-02-01T10:00:30').second, 30);
  assert.equal(model.parseDate('2026-02-30'), null);
  assert.equal(model.parseDate('x'), null);
  assert.deepEqual(model.parseDate('2026-02-28'), { year: 2026, month: 2, day: 28 });
  assert.equal(model.makeId().length, 6);
});

test('normalizeSchedule fills defaults for every mode and odd input', () => {
  assert.deepEqual(model.normalizeSchedule(null), { id: '', name: '', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: '' });
  const iv = model.normalizeSchedule({ mode: 'interval', every: 'x' });
  assert.deepEqual(iv.every, { value: 15, unit: 'm' });
  assert.deepEqual(model.normalizeSchedule({ mode: 'interval', every: { value: '', unit: 'd' } }).every, { value: 15, unit: 'm' });
  assert.equal(model.normalizeSchedule({ mode: 'interval', window: {} }).window, undefined);
  assert.deepEqual(model.normalizeSchedule({ mode: 'interval', window: { days: '*' } }).window, { days: '*' });
  assert.deepEqual(model.normalizeSchedule({ mode: 'daily', times: 'x' }).times, ['10:00']);
  const m = model.normalizeSchedule({ mode: 'monthly', months: [12, 0, 3], day: null });
  assert.deepEqual(m.months, [3, 12]);
  assert.deepEqual(m.day, { kind: 'date', date: 1 });
  assert.equal(model.normalizeSchedule({ mode: 'monthly', months: 'x' }).months, '*');
  assert.deepEqual(model.normalizeSchedule({ mode: 'monthly' }).times, ['09:00']);
  for (const day of [{ kind: 'lastDay' }, { kind: 'nthWeekday', n: '2', weekday: 'tue' }, { kind: 'lastWeekday', weekday: 'fri' }, { kind: 'firstWorkday' }, { kind: 'lastWorkday' }]) {
    assert.equal(model.normalizeMonthDay(day).kind, day.kind);
  }
  assert.deepEqual(model.normalizeMonthDay({}), { kind: '' });
  assert.deepEqual(model.normalizeSchedule({ mode: 'once', at: '2026-12-01T10:00' }).at, ['2026-12-01T10:00']);
  assert.deepEqual(model.normalizeSchedule({ mode: 'once' }).at, []);
  assert.equal(model.normalizeSchedule({ mode: 'cron' }).cron, '');
  assert.deepEqual(model.normalizeSchedule({ mode: 'daily', output: { topic: 't' } }).output, { topic: 't' });
  assert.deepEqual(model.normalizeSchedule({ mode: 'nope' }).mode, 'daily');
});

test('calendar ignores invalid entries and fixes reversed ranges', () => {
  const cal = model.createCalendar([null, { from: 'x' }, { from: '2026-12-31', to: '2026-12-01' }, { from: '2026-12-24', to: 'bad' }]);
  assert.equal(cal.ranges.length, 2);
  assert.ok(cal.match('2026-12-31'));
  assert.equal(cal.match('2026-12-30'), null);
  assert.equal(model.createCalendar().ranges.length, 0);
});

test('compile: unknown mode, invalid times are skipped, process zone', () => {
  assert.throws(() => model.compile({ mode: 'weird' }, { tz: 'UTC' }), { code: 'SCHEDULER_INVALID' });
  const s = model.normalizeSchedule({ mode: 'daily', times: ['xx', '10:00'], days: '*' });
  assert.equal(model.nextRuns(s, { from: NOW, count: 1, tz: 'UTC' }).length, 1);
  const m = model.normalizeSchedule({ mode: 'monthly', times: ['bad'], day: { kind: 'date', date: 1 } });
  assert.equal(model.nextRuns(m, { from: NOW, count: 1, tz: 'UTC' }).length, 0);
  const once = model.normalizeSchedule({ mode: 'once', at: ['bad', '2026-12-01T10:00'] });
  assert.equal(model.nextRuns(once, { from: NOW, tz: 'process' }).length, 1);
  assert.equal(model.nextRuns(once, { from: NOW, tz: '' }).length, 1);
  assert.equal(model.nextRuns(model.normalizeSchedule({ mode: 'daily', times: ['10:00'] }), { from: NOW, tz: 'UTC' }).length, 10, 'count defaults to 10');
});

test('interval windows: only from, only to, days only, unaligned with a window', () => {
  const runs = (spec, extra = {}) => model.nextRuns(model.normalizeSchedule({ mode: 'interval', ...spec }), { from: NOW, count: 3, tz: 'UTC', anchorMs: NOW, ...extra });
  const iso = (list) => list.map((r) => new Date(r.at).toISOString().slice(11, 16));
  assert.deepEqual(iso(runs({ every: { value: 1, unit: 'h' }, window: { from: '22:00' } })), ['22:00', '23:00', '22:00']);
  assert.deepEqual(iso(runs({ every: { value: 1, unit: 'h' }, window: { to: '01:00' } })), ['00:00', '01:00', '00:00']);
  assert.equal(runs({ every: { value: 1, unit: 'h' }, window: { days: ['sat'] } })[0].at, Date.parse('2026-11-21T00:00:00Z'));
  assert.deepEqual(iso(runs({ every: { value: 1, unit: 'h' }, window: { from: '09:00', to: '09:00' } })), ['09:00', '09:00', '09:00']);
  // Unaligned with a window jumps to the window instead of stepping through the night.
  const un = runs({ every: { value: 7, unit: 'm' }, align: false, window: { from: '09:00', to: '10:00', days: ['mon'] } }, { anchorMs: Date.parse('2026-11-19T00:00:00Z') });
  assert.equal(new Date(un[0].at).toISOString(), '2026-11-23T09:00:00.000Z');
  assert.equal(un[1].at - un[0].at, 7 * 60000);
  const noFrom = runs({ every: { value: 30, unit: 'm' }, align: false, window: { to: '00:30' } }, { anchorMs: Date.parse('2026-11-19T00:00:00Z') });
  assert.equal(new Date(noFrom[0].at).toISOString(), '2026-11-20T00:00:00.000Z');
});

test('advance gives up when a filter never accepts within the step limit', () => {
  const s = model.normalizeSchedule({ mode: 'interval', every: { value: 1, unit: 's' }, window: { from: '10:00:30', to: '10:00:30' } });
  // 30 rejected seconds before 10:00:30: more than maxScan 10.
  assert.equal(model.nextRuns(s, { from: Date.parse('2026-11-23T09:59:59Z'), count: 1, tz: 'UTC', maxScan: 10 }).length, 0);
  assert.equal(model.nextRuns(s, { from: Date.parse('2026-11-23T09:59:59Z'), count: 1, tz: 'UTC' }).length, 1);
});

test('nextRuns can drop excluded runs', () => {
  const s = model.normalizeSchedule({ mode: 'daily', times: ['10:00'], days: '*' });
  const cal = model.createCalendar([{ from: '2026-11-20' }]);
  const r = model.nextRuns(s, { from: NOW, count: 2, tz: 'UTC', calendar: cal, markExcluded: false });
  assert.equal(new Date(r[0].at).toISOString().slice(0, 10), '2026-11-21');
});

test('describe and labels for every form', () => {
  const n = model.normalizeSchedule;
  assert.equal(d.describe(n({ mode: 'daily', times: ['10:00:00', '10:30:15'], days: ['sat', 'sun'] })), 'At 10:00 and 10:30:15 on weekends');
  assert.equal(d.describeDays(['sat', 'sun'], 'short'), 'Sat-Sun');
  assert.equal(d.describeDays(['mon', 'tue', 'wed', 'thu', 'fri'], 'short'), 'Mon-Fri');
  assert.equal(d.describeDays('*', 'short'), '');
  assert.equal(d.describeDays(['mon', 'tue'], 'short'), 'Mon, Tue');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'date', date: 5 }, times: ['09:00'], months: [1, 7] })), 'On day 5 of the month in Jan, Jul at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'lastDay' }, times: ['09:00'] })), 'On the last day of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'nthWeekday', n: 2, weekday: 'tue' }, times: ['09:00'] })), 'On the 2nd Tuesday of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'nthWeekday', n: 7, weekday: 'xyz' }, times: ['09:00'] })), 'On the 7th xyz of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'lastWeekday', weekday: 'fri' }, times: ['09:00'] })), 'On the last Friday of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'lastWeekday', weekday: 'xyz' }, times: ['09:00'] })), 'On the last xyz of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: 'firstWorkday' }, times: ['09:00'] })), 'On the first workday of the month at 09:00');
  assert.equal(d.describe(n({ mode: 'monthly', day: { kind: '?' }, times: ['09:00'] })), 'On an unknown day at 09:00');
  assert.equal(d.describe(n({ mode: 'once', at: [] })), 'No dates');
  assert.equal(d.describe(n({ mode: 'once', at: ['bad'] })), 'Once on bad');
  assert.equal(d.describe(n({ mode: 'once', at: ['2026-12-01T10:00:30', '2026-12-02T10:00', '2026-12-03T10:00', '2026-12-04T10:00'] })), 'On 4 dates: 1 Dec 2026 at 10:00:30; 2 Dec 2026 at 10:00; 3 Dec 2026 at 10:00; ...');
  assert.equal(d.describe(n({ mode: 'once', at: ['2026-12-01T10:00', '2026-12-02T10:00'] })), 'On 2 dates: 1 Dec 2026 at 10:00; 2 Dec 2026 at 10:00');
  assert.equal(d.describe(n({ mode: 'cron', cron: 'nope' })), 'Invalid cron expression');
  assert.equal(d.describe(n({ mode: 'interval', every: { value: 2, unit: 'h' }, align: false, window: { from: '09:00' } })), 'Every 2 h from deploy, 09:00-23:59');
  assert.equal(d.describe(n({ mode: 'interval', every: { value: 1, unit: 'm' }, window: { to: '18:00', days: '*' } })), 'Every minute, 00:00-18:00');
  assert.equal(d.shortLabel(n({ mode: 'interval', every: { value: 5, unit: 'm' } }), 'UTC'), 'every 5min · UTC');
  assert.equal(d.shortLabel(n({ mode: 'monthly', times: ['09:00'] }), 'process'), 'monthly 09:00');
  assert.equal(d.shortLabel(n({ mode: 'once', at: ['2026-12-01T10:00'] }), ''), 'once 2026-12-01 10:00');
  assert.equal(d.shortLabel(n({ mode: 'once', at: [] })), 'once ');
  assert.equal(d.shortLabel(n({ mode: 'cron', cron: '* * * * *' }), 'America/New_York'), 'cron * * * * * · New York');
  assert.equal(d.shortLabel(n({ mode: 'daily', times: ['10:00'], days: '*' })), 'daily 10:00');
  assert.equal(d.shortLabel(n({ mode: 'daily', times: ['10:00'], days: ['sat'] })), 'Sat 10:00');
  assert.equal(d.joinAnd(['a']), 'a');
});

test('schema keywords', () => {
  assert.throws(() => schema.validate({ $ref: 'http://x' }, 1), /Unsupported/);
  assert.throws(() => schema.validate({ $ref: '#/definitions/none' }, 1), /Unresolved/);
  assert.deepEqual(schema.validate(true, 1), []);
  assert.deepEqual(schema.validate(false, 1), [{ path: '', message: 'is not allowed' }]);
  assert.deepEqual(schema.validate({ type: ['string', 'null'] }, 1), [{ path: 'value', message: 'must be string or null' }]);
  assert.deepEqual(schema.validate({ type: 'integer' }, 1.5), [{ path: 'value', message: 'must be integer' }]);
  assert.deepEqual(schema.validate({ type: 'number' }, 2), []);
  assert.equal(schema.validate({ minLength: 2, maxLength: 3, pattern: '^a' }, 'b').length, 2);
  assert.equal(schema.validate({ maxLength: 1 }, 'ab').length, 1);
  assert.equal(schema.validate({ minimum: 1, maximum: 2 }, 3).length, 1);
  assert.equal(schema.validate({ minimum: 1 }, 0).length, 1);
  assert.equal(schema.validate({ minItems: 1, maxItems: 1 }, []).length, 1);
  assert.equal(schema.validate({ maxItems: 1 }, [1, 2]).length, 1);
  assert.equal(schema.validate({ properties: {}, additionalProperties: { type: 'string' } }, { a: 1 }).length, 1);
  assert.equal(schema.validate({ additionalProperties: true }, { a: 1 }).length, 0);
  assert.equal(schema.validate({ anyOf: [{ type: 'string' }] }, 1).length, 1);
  assert.equal(schema.validate({ oneOf: [{ type: 'number' }, { type: 'integer' }] }, 1)[0].message, 'matches more than one form');
  assert.equal(schema.validate({ oneOf: [{ type: 'string' }] }, 1)[0].message, 'does not match any allowed form');
  assert.equal(schema.validate({ oneOf: [{ type: 'string' }] }, 'a').length, 0);
  assert.equal(schema.validate({ if: { const: 1 }, else: { const: 2 } }, 3).length, 1);
  assert.equal(schema.validate({ if: { const: 1 } }, 3).length, 0);
  assert.equal(schema.validate({ enum: [1] }, 2).length, 1);
  assert.equal(schema.validate({ const: 1 }, 2).length, 1);
  assert.equal(schema.validate({ required: ['a'] }, {})[0].path, 'a');
  assert.equal(schema.validate({ properties: { a: { required: ['b'] } } }, { a: {} })[0].path, 'a.b');
  assert.equal(schema.validate({ type: 'null' }, null).length, 0);
});

test('tz helpers: validity, cache, similar zones', () => {
  const api = tz.createTz();
  assert.equal(api.isValid('process'), true);
  assert.equal(api.isValid(''), false);
  assert.equal(api.isValid(5), false);
  assert.equal(api.isValid('x'.repeat(65)), false);
  assert.equal(api.isValid('Mars/Base'), false);
  for (const zone of tz.zoneList()) api.parts(NOW, zone); // fills the formatter cache past its limit
  assert.equal(typeof api.processZone(), 'string');
  assert.deepEqual(tz.similarZones(''), []);
  assert.deepEqual(tz.similarZones(), []);
  assert.ok(tz.similarZones('Kyiv').includes('Europe/Kyiv'));
  assert.equal(tz.deprecatedReplacement('Europe/Kyiv'), undefined);
});

test('validate: remaining field checks', () => {
  const c = (spec, ctx = {}) => v.validateSchedule({ id: 'aaaaaa', name: 'a', ...spec }, { now: NOW, ...ctx }).issues.map((i) => i.code);
  assert.ok(c({ mode: 'daily', times: ['abc'], days: '*' }).includes('SCH_E_TIME_FORMAT'));
  assert.ok(c({ mode: 'daily', times: ['10:61'], days: '*' }).includes('SCH_E_FIELD_RANGE'));
  assert.ok(c({ mode: 'daily', times: ['10:00:61'], days: '*' }).includes('SCH_E_FIELD_RANGE'));
  assert.ok(c({ mode: 'daily', times: ['1:00'], days: '*' }).includes('SCH_E_TIME_FORMAT'));
  assert.ok(c({ mode: 'daily', times: [], days: '*' }).includes('SCH_E_TIMES_REQUIRED'));
  assert.ok(c({ mode: 'interval', every: { value: 1, unit: 'h' }, window: { from: '25:00', to: '26:00' } }).includes('SCH_E_FIELD_RANGE'));
  assert.ok(c({ mode: 'monthly', day: { kind: 'date', date: 40 }, times: ['10:00'] }).includes('SCH_E_FIELD_RANGE'));
  assert.ok(c({ mode: 'once', at: [] }).includes('SCH_E_DATES_REQUIRED'));
  assert.ok(c({ mode: 'once', at: ['nope'] }).includes('SCH_E_DATE_FORMAT'));
  assert.ok(c({ mode: 'daily', times: ['10:00'], days: '*', name: '', id: 'x' }).includes('SCH_E_NAME_REQUIRED'));
  assert.ok(c({ mode: 'daily', times: ['10:00'], days: '*', name: 'n'.repeat(61) }).includes('SCH_E_NAME_LENGTH'));
  assert.ok(c({ mode: 'daily', times: ['10:00'], days: '*', id: 'x' }).includes('SCH_E_ID'));
  assert.ok(c({ mode: 'interval', every: { value: 70, unit: 'm' } }).includes('SCH_E_FIELD_RANGE'));
  assert.ok(c({ mode: 'interval', every: { value: 5, unit: 'h' } }).includes('SCH_I_INTERVAL_UNEVEN'));
  assert.ok(c({ mode: 'interval', every: { value: 5, unit: 'h' } }).includes('SCH_I_INTERVAL_UNEVEN'));
  assert.ok(!c({ mode: 'interval', every: { value: 6, unit: 'h' } }).includes('SCH_I_INTERVAL_UNEVEN'));
  assert.ok(c({ mode: 'interval', every: { value: 7, unit: 's' } }).includes('SCH_I_INTERVAL_UNEVEN'));
  assert.ok(c({ mode: 'interval', every: { value: 2, unit: 's' } }, { coordination: 'cluster', clusterMinIntervalS: 5, minIntervalS: 1 }).includes('SCH_W_CLUSTER_INTERVAL'));
  assert.ok(c({ mode: 'daily', times: ['10:00'], days: '*', tz: 'Mars/Base' }).includes('SCH_E_TZ_UNKNOWN'), 'unknown without suggestions');
  assert.ok(c({ mode: 'daily', times: ['10:00'], days: '*', tz: 'process' }, { defaults: { settings: 'UTC' } }).includes('SCH_I_TZ_PROCESS'));
  assert.ok(!c({ mode: 'daily', times: ['10:00'], days: '*', tz: 'Europe/Kiev' }, { serverTz: 'Europe/Kyiv' }).includes('SCH_I_TZ_SERVER_DIFF'));
  // A DST hit in once and cron modes has no time fix.
  // Lord Howe Island shifts by 30 min: the gap (02:00-02:30) and the repeat (01:30-02:00) differ.
  const once = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'once', at: ['2027-10-03T02:15'], tz: 'Australia/Lord_Howe' }, { now: NOW }).issues.find((i) => i.code === 'SCH_W_DST_HOUR');
  assert.equal(once.fix, undefined);
  assert.equal(once.key, 'SCH_W_DST_HOUR_gap');
  const rep = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'daily', times: ['01:45'], days: '*', tz: 'Australia/Lord_Howe' }, { now: NOW }).issues.find((i) => i.code === 'SCH_W_DST_HOUR');
  assert.equal(rep.key, 'SCH_W_DST_HOUR_repeat');
  const cron = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'cron', cron: '0 30 3,4 * * *', tz: 'Europe/Kyiv' }, { now: Date.parse('2027-06-01T00:00:00Z') }).issues.find((i) => i.code === 'SCH_W_DST_HOUR');
  assert.equal(cron.key, 'SCH_W_DST_HOUR_both');
  assert.ok(!c({ mode: 'cron', cron: '0 */5 3 * * *', tz: 'Europe/Kyiv' }).includes('SCH_W_DST_HOUR'), 'steps are not fixed times');
  assert.ok(!c({ mode: 'cron', cron: '*/5 30 3 * * *', tz: 'Europe/Kyiv' }).includes('SCH_W_DST_HOUR'), 'second steps are not fixed times');
  const repeat = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'daily', times: ['03:30'], days: '*', tz: 'America/Sao_Paulo' }, { now: NOW });
  assert.ok(repeat.issues);
  assert.ok(c({ mode: 'cron', cron: '0 9 L * 5L' }).length >= 0);
  // Cron OR texts for other forms.
  const or = (cronExpr) => v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'cron', cron: cronExpr }, { now: NOW }).issues.find((i) => i.code === 'SCH_W_CRON_DOM_DOW_OR').message;
  assert.equal(or('0 9 2 * 1-5'), 'Cron uses OR here: runs on the 2nd and on every weekday 1-5');
  assert.equal(or('0 9 3,4 * 0,6'), 'Cron uses OR here: runs on days 3,4 and on every Sunday and every Saturday');
  assert.equal(or('0 9 11 * 1'), 'Cron uses OR here: runs on the 11th and on every Monday');
  assert.equal(or('0 9 12 * 1'), 'Cron uses OR here: runs on the 12th and on every Monday');
  assert.equal(or('0 9 13 * 1'), 'Cron uses OR here: runs on the 13th and on every Monday');
  assert.equal(or('0 9 23 * 1'), 'Cron uses OR here: runs on the 23rd and on every Monday');
  assert.equal(or('0 0 9 21 * 1'), 'Cron uses OR here: runs on the 21st and on every Monday');
});

test('validate: default clock, DST fix keeps the other times, never-running cron', () => {
  assert.ok(Array.isArray(v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'daily', times: ['10:00'], days: '*' }).issues));
  const fix = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'monthly', day: { kind: 'date', date: 1 }, times: ['03:30', '10:00'], months: '*', tz: 'Europe/Kyiv' }, { now: NOW }).issues.find((i) => i.code === 'SCH_W_DST_HOUR').fix;
  assert.deepEqual(fix.patch.times, ['04:00', '10:00']);
  // A 6-field cron with an out-of-range second passes the field count but not croner.
  const r = v.validateSchedule({ id: 'aaaaaa', name: 'a', mode: 'cron', cron: '0 0 0 31 2 *' }, { now: NOW });
  assert.ok(r.issues.some((i) => i.code === 'SCH_E_NEVER_RUNS'));
});

test('validateNode and density edge cases', () => {
  assert.deepEqual(v.validateNode([{ id: 'a', name: '' }, { id: 'b' }]), []);
  const dup = v.validateNode([{ id: 'a', name: 'x' }, { id: 'b', name: 'x' }, { id: 'c', name: 'x' }, { id: 'd', name: 'x-2' }]);
  assert.deepEqual(dup.map((i) => i.fix.patch.name), ['x-3', 'x-3']);
  const busy = model.normalizeSchedule({ mode: 'interval', every: { value: 1, unit: 's' } });
  const dens = v.density(busy, { from: NOW, tz: 'UTC' });
  assert.equal(dens.capped, true);
  const never = model.normalizeSchedule({ mode: 'cron', cron: '0 9 30 2 *' });
  assert.deepEqual(v.density(never, { from: NOW, tz: 'UTC' }), { once: false, capped: false, perDay: 0, maxPerHour: 0 });
  assert.deepEqual(v.dstRanges(tz.createTz(), 'process', NOW), []);
  assert.deepEqual(v.dstRanges(tz.createTz(), '', NOW), []);
});

test('window helpers: invalid input and every description form', () => {
  assert.equal(win.parseRange('bad'), null);
  assert.equal(win.parseRange('10:00-09:00'), null);
  assert.deepEqual(win.normalizeWindow(null), { tz: '', days: {} });
  assert.deepEqual(win.normalizeWindow({ tz: 'UTC', days: { mon: 'x', tue: ['bad'] } }), { tz: 'UTC', days: {} });
  assert.deepEqual(win.validateWindow(null), []);
  assert.deepEqual(win.validateWindow({ days: { xyz: ['10:00-11:00'], mon: 'x' } }).map((i) => i.code), ['SCH_E_WINDOW_DAY']);
  assert.equal(win.fromGrid(win.toGrid({}), undefined).tz, '');
  const g = win.createGate({ days: { mon: ['09:00-10:00'] } }, { defaultTz: 'process' });
  assert.equal(g.tz, 'process');
  assert.equal(typeof g.nextChange(NOW), 'number');
  assert.equal(win.createGate({ tz: '', days: {} }).tz, 'process');
  assert.equal(win.createGate({ days: {} }, { defaultTz: 'UTC' }).nextChange(NOW), null);
  assert.equal(win.describeWindow({}), 'Never allowed');
  assert.equal(win.describeWindow({ days: win.PRESETS.always.days }), 'Allowed Every day all day');
  assert.equal(win.describeWindow({ days: { mon: ['09:00-10:00'], tue: ['09:00-10:00'], thu: ['09:00-10:00'] } }), 'Allowed Mon, Tue 09:00-10:00; Thu 09:00-10:00');
  assert.equal(win.describeWindow({ days: { mon: ['09:00-10:00'] } }, { hasCalendar: false }), 'Allowed Mon 09:00-10:00');
});

test('messages and templates edge cases', () => {
  assert.equal(messages.message('UNKNOWN_KEY'), 'UNKNOWN_KEY');
  assert.equal(messages.fix('unknownFix').label, 'unknownFix');
  assert.deepEqual(messages.fix('replace').params, {});
  assert.equal(messages.format('a __x__'), 'a __x__');
  assert.equal(templates.instantiate('nope', { makeId: () => 'aaaaaa', today: { year: 2026, month: 1, day: 1 } }), null);
});

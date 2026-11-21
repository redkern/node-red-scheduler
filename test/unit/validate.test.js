'use strict';

// Every check of table 5.4: expected level, code, text and quick fix (acceptance criterion).

const test = require('node:test');
const assert = require('node:assert/strict');
const core = require('../../lib/core/index.js');

const NOW = Date.parse('2026-11-19T12:00:00Z');
const base = { id: 'aaaaaa', name: 'a', enabled: true };
function check(spec, ctx = {}) {
  return core.validate.validateSchedule({ ...base, ...spec }, { now: NOW, defaults: { config: 'Europe/Kyiv' }, serverTz: 'Europe/Kyiv', ...ctx }).issues;
}
function find(issues, code) {
  const i = issues.find((x) => x.code === code);
  assert.ok(i, `expected ${code} in ${JSON.stringify(issues.map((x) => x.code))}`);
  return i;
}

test('field out of range and invalid cron: error', () => {
  const i = find(check({ mode: 'daily', times: ['24:00'], days: '*' }), 'SCH_E_FIELD_RANGE');
  assert.equal(i.level, 'error');
  assert.equal(i.message, 'Hour must be 0-23, got 24');
  assert.equal(find(check({ mode: 'cron', cron: '61 * * * *' }), 'SCH_E_CRON_INVALID').level, 'error');
  assert.equal(i.key, 'SCH_E_FIELD_RANGE');
  assert.deepEqual(i.params, { what: 'Hour', min: 0, max: 23, unit: '', value: 24 });
  assert.equal(find(check({ mode: 'cron', cron: '* * *' }), 'SCH_E_CRON_INVALID').message, 'Cron needs 5 or 6 fields, got 3');
});

test('unknown timezone: error with similar names', () => {
  const i = find(check({ mode: 'daily', times: ['10:00'], days: '*', tz: 'Europe/Kyyv' }), 'SCH_E_TZ_UNKNOWN');
  assert.equal(i.message, 'Unknown IANA timezone');
  assert.ok(i.fix.options.some((o) => o.patch.tz === 'Europe/Kyiv'));
});

test('deprecated zone name: warning with replace', () => {
  const i = find(check({ mode: 'daily', times: ['10:00'], days: '*', tz: 'Europe/Kiev' }), 'SCH_W_TZ_DEPRECATED');
  assert.equal(i.level, 'warning');
  assert.equal(i.message, 'Deprecated name, use Europe/Kyiv');
  assert.deepEqual(i.fix.patch, { tz: 'Europe/Kyiv' });
});

test('never runs within 366 days: error', () => {
  assert.equal(find(check({ mode: 'cron', cron: '0 9 30 2 *' }), 'SCH_E_NEVER_RUNS').message, 'This schedule will never run');
  assert.equal(find(check({ mode: 'once', at: ['2020-01-01T10:00'] }), 'SCH_E_NEVER_RUNS').level, 'error');
});

test('day 29-31 in Monthly: warning with Last day of month', () => {
  const i = find(check({ mode: 'monthly', day: { kind: 'date', date: 31 }, times: ['10:00'], months: '*' }), 'SCH_W_MONTH_DAY_MISSING');
  assert.equal(i.message, 'No run in months without day 31');
  assert.deepEqual(i.fix.patch, { day: { kind: 'lastDay' } });
});

test('cron with both day-of-month and day-of-week: warning, split into two schedules', () => {
  const i = find(check({ mode: 'cron', cron: '0 9 1 * 1' }), 'SCH_W_CRON_DOM_DOW_OR');
  assert.equal(i.message, 'Cron uses OR here: runs on the 1st and on every Monday');
  assert.equal(i.fix.action, 'split');
  assert.deepEqual(i.fix.specs.map((s) => s.cron), ['0 9 1 * *', '0 9 * * 1']);
});

test('time in the DST hour: warning with a safe time', () => {
  const i = find(check({ mode: 'daily', times: ['03:30'], days: '*' }), 'SCH_W_DST_HOUR');
  assert.equal(i.message, '03:30 is skipped in spring and repeated in autumn in Europe/Kyiv');
  assert.equal(i.key, 'SCH_W_DST_HOUR_both');
  assert.equal(i.fix.label, 'Move to 04:00');
  assert.deepEqual(i.fix.patch, { times: ['04:00'] });
  assert.ok(!check({ mode: 'daily', times: ['04:30'], days: '*' }).some((x) => x.code === 'SCH_W_DST_HOUR'));
});

test('interval under 1 s: error; under 10 s in the cluster: warning', () => {
  assert.equal(find(check({ mode: 'interval', every: { value: 0, unit: 's' } }), 'SCH_E_INTERVAL_MIN').message, 'Minimum interval is 1 s');
  const w = find(check({ mode: 'interval', every: { value: 5, unit: 's' } }, { coordination: 'cluster' }), 'SCH_W_CLUSTER_INTERVAL');
  assert.equal(w.message, 'Each run is a Redis call from every pod');
  assert.deepEqual(w.fix.patch, { every: { value: 10, unit: 's' } });
  assert.ok(!check({ mode: 'interval', every: { value: 5, unit: 's' } }).some((x) => x.code === 'SCH_W_CLUSTER_INTERVAL'));
});

test('aligned interval that does not divide the hour: info', () => {
  const i = find(check({ mode: 'interval', every: { value: 7, unit: 'm' } }), 'SCH_I_INTERVAL_UNEVEN');
  assert.equal(i.level, 'info');
  assert.equal(i.message, 'Count restarts at :00, last gap is 4 min');
  assert.ok([5, 6, 10].includes(i.fix.patch.every.value));
});

test('duplicate names in a node: error with suffix', () => {
  const issues = core.validate.validateNode([{ id: 'aaaaaa', name: 'x' }, { id: 'bbbbbb', name: 'x' }]);
  const i = find(issues, 'SCH_E_NAME_DUPLICATE');
  assert.equal(i.message, 'Schedule names must be unique: commands and metrics use them');
  assert.deepEqual(i.fix.patch, { name: 'x-2' });
  assert.equal(i.schedule, 'bbbbbb');
});

test('zone differs from the server: info; process zone after migration: info', () => {
  assert.equal(find(check({ mode: 'daily', times: ['10:00'], days: '*' }, { serverTz: 'UTC' }), 'SCH_I_TZ_SERVER_DIFF').message, 'Runs on Europe/Kyiv time, the server is on UTC');
  const p = find(check({ mode: 'daily', times: ['10:00'], days: '*', tz: 'process' }), 'SCH_I_TZ_PROCESS');
  assert.equal(p.message, 'Uses the server timezone, like core inject');
  assert.deepEqual(p.fix.patch, { tz: 'Europe/Kyiv' });
});

test('overlap protection without a done node: warning', () => {
  const i = find(core.validate.validateNode([], { overlapPolicy: 'skip', hasDoneNode: false }), 'SCH_W_NO_DONE_NODE');
  assert.equal(i.message, 'No done node for this scheduler: runs end only by timeout');
  assert.equal(i.fix.action, 'addDoneNode');
});

test('5+ schedules in the same minute: info with the timeline', () => {
  const i = find(core.validate.validateNode([], { crowded: [{ scheduleId: 'aaaaaa', time: '10:00', others: 7 }] }), 'SCH_I_CROWDED_MINUTE');
  assert.equal(i.message, '7 more schedules start at 10:00');
  assert.equal(i.fix.action, 'timeline');
});

test('SCH-UI-12 only errors make a schedule invalid; valid schedules have no errors', () => {
  const ok = check({ mode: 'daily', times: ['10:00'], days: ['mon'] });
  assert.ok(!ok.some((i) => i.level === 'error'));
  for (const i of check({ mode: 'interval', every: { value: 7, unit: 'm' } })) assert.match(i.code, /^SCH_[EWI]_[A-Z_]+$/);
});

test('SCH-ARCH-4 schema rejects unknown fields', () => {
  const issues = check({ mode: 'daily', times: ['10:00'], days: '*', extra: 1 });
  assert.ok(issues.some((i) => i.code === 'SCH_E_SCHEMA' && /extra/.test(i.message)));
});

test('SCH-UI-10 density line', () => {
  const s = core.model.normalizeSchedule({ ...base, mode: 'interval', every: { value: 30, unit: 'm' } });
  assert.deepEqual(core.validate.density(s, { from: NOW, tz: 'Europe/Kyiv' }), { once: false, capped: false, perDay: 48, maxPerHour: 2 });
  const o = core.model.normalizeSchedule({ ...base, mode: 'once', at: ['2026-12-01T10:00'] });
  assert.deepEqual(core.validate.density(o, { from: NOW, tz: 'Europe/Kyiv' }), { once: true, left: 1 });
});

test('leap-day cron is valid even when the next 29 February is more than a year away', () => {
  const r = core.validate.validateSchedule({ ...base, mode: 'cron', cron: '0 0 29 2 *', tz: 'UTC' }, { now: NOW, defaults: {} });
  assert.deepEqual(r.issues.filter((i) => i.level === 'error'), []);
  const runs = core.model.nextRuns(r.spec, { from: NOW, count: 1, tz: 'UTC', horizonMs: core.model.NEXT_RUN_HORIZON_MS });
  assert.equal(new Date(runs[0].at).toISOString(), '2028-02-29T00:00:00.000Z');
});

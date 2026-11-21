'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const core = require('../../lib/core/index.js');

const { model } = core;
const KYIV = 'Europe/Kyiv';

function runs(spec, from, options = {}) {
  const s = model.normalizeSchedule({ id: 'aaaaaa', name: 'x', ...spec });
  return model.nextRuns(s, { from: Date.parse(from), count: options.count || 10, tz: options.tz || KYIV, calendar: model.createCalendar(options.calendar), anchorMs: options.anchorMs || Date.parse(from) });
}
function local(list, tz = KYIV) {
  return list.map((r) => new Date(r.at).toLocaleString('sv-SE', { timeZone: tz }) + (r.excluded ? ' X' : ''));
}

test('SCH-CFG-1 daily: several times on weekdays', () => {
  assert.deepEqual(local(runs({ mode: 'daily', times: ['18:30', '10:00'], days: ['mon', 'tue', 'wed', 'thu', 'fri'] }, '2026-11-20T00:00:00Z', { count: 4 })), [
    '2026-11-20 10:00:00', '2026-11-20 18:30:00', '2026-11-23 10:00:00', '2026-11-23 18:30:00'
  ]);
});

test('SCH-RT-2 DST spring: fixed time in the skipped hour runs right after the change (Kyiv)', () => {
  // 2026-03-29 03:00 -> 04:00 in Europe/Kyiv.
  assert.deepEqual(local(runs({ mode: 'daily', times: ['03:30'], days: '*' }, '2026-03-28T00:00:00Z', { count: 3 })), [
    '2026-03-28 03:30:00', '2026-03-29 04:00:00', '2026-03-30 03:30:00'
  ]);
});

test('SCH-RT-2 DST autumn: fixed time in the repeated hour runs once (Kyiv)', () => {
  const r = runs({ mode: 'daily', times: ['03:30'], days: '*' }, '2026-10-24T12:00:00Z', { count: 2 });
  assert.equal(r.length, 2);
  assert.equal(new Date(r[0].at).toISOString(), '2026-10-25T00:30:00.000Z'); // first occurrence, EEST
  assert.equal(new Date(r[1].at).toISOString(), '2026-10-26T01:30:00.000Z');
});

test('SCH-RT-2 DST: "every 15 min" keeps the real interval across both changes (Kyiv and Berlin)', () => {
  for (const [tz, spring, autumn] of [[KYIV, '2026-03-29T00:30:00Z', '2026-10-25T00:30:00Z'], ['Europe/Berlin', '2026-03-29T00:30:00Z', '2026-10-25T00:30:00Z']]) {
    for (const from of [spring, autumn]) {
      const r = runs({ mode: 'interval', every: { value: 15, unit: 'm' } }, from, { tz, count: 12 });
      for (let i = 1; i < r.length; i++) assert.equal(r[i].at - r[i - 1].at, 15 * 60000, `${tz} ${from} #${i}`);
    }
  }
});

test('SCH-RT-2 DST Berlin: 02:30 skipped in spring runs at 03:00 once', () => {
  assert.deepEqual(local(runs({ mode: 'daily', times: ['02:30'], days: '*' }, '2026-03-28T12:00:00Z', { tz: 'Europe/Berlin', count: 2 }), 'Europe/Berlin'), [
    '2026-03-29 03:00:00', '2026-03-30 02:30:00'
  ]);
});

test('interval aligned to the clock restarts at :00 when the step does not divide the hour', () => {
  const r = local(runs({ mode: 'interval', every: { value: 7, unit: 'm' } }, '2026-11-20T08:50:00Z', { count: 3 }));
  assert.deepEqual(r, ['2026-11-20 10:56:00', '2026-11-20 11:00:00', '2026-11-20 11:07:00']);
});

test('interval with window and days', () => {
  const r = local(runs({ mode: 'interval', every: { value: 15, unit: 'm' }, window: { from: '09:00', to: '21:00', days: ['mon', 'tue', 'wed', 'thu', 'fri'] } }, '2026-11-20T18:50:00Z', { count: 3 }));
  // The window end is inclusive: 21:00 still runs on Friday.
  assert.deepEqual(r, ['2026-11-20 21:00:00', '2026-11-23 09:00:00', '2026-11-23 09:15:00']);
});

test('interval window across midnight', () => {
  const r = local(runs({ mode: 'interval', every: { value: 1, unit: 'h' }, window: { from: '22:00', to: '02:00' } }, '2026-11-20T12:00:00Z', { count: 5 }));
  assert.deepEqual(r, ['2026-11-20 22:00:00', '2026-11-20 23:00:00', '2026-11-21 00:00:00', '2026-11-21 01:00:00', '2026-11-21 02:00:00']);
});

test('unaligned interval counts from the anchor like core inject', () => {
  const anchor = Date.parse('2026-11-20T10:00:07Z');
  const r = runs({ mode: 'interval', every: { value: 90, unit: 's' }, align: false }, '2026-11-20T10:00:07Z', { anchorMs: anchor, count: 2, tz: 'UTC' });
  assert.deepEqual(r.map((x) => new Date(x.at).toISOString()), ['2026-11-20T10:01:37.000Z', '2026-11-20T10:03:07.000Z']);
});

test('monthly kinds: day, last day, nth and last weekday, first and last workday', () => {
  const from = '2026-11-19T00:00:00Z';
  const first = (day) => local(runs({ mode: 'monthly', day, times: ['09:00'], months: '*' }, from, { count: 1 }))[0];
  assert.equal(first({ kind: 'date', date: 20 }), '2026-11-20 09:00:00');
  assert.equal(first({ kind: 'lastDay' }), '2026-11-30 09:00:00');
  assert.equal(first({ kind: 'nthWeekday', n: 2, weekday: 'tue' }), '2026-12-08 09:00:00');
  assert.equal(first({ kind: 'lastWeekday', weekday: 'fri' }), '2026-11-27 09:00:00');
  assert.equal(first({ kind: 'firstWorkday' }), '2026-12-01 09:00:00');
  assert.equal(first({ kind: 'lastWorkday' }), '2026-11-30 09:00:00');
});

test('SCH-UI-5 workday honours calendar exclusions', () => {
  const r = local(runs({ mode: 'monthly', day: { kind: 'lastWorkday' }, times: ['09:00'], months: '*' }, '2026-11-19T00:00:00Z', { count: 2, calendar: [{ from: '2026-11-30', name: 'x' }, { from: '2026-12-31', to: '2026-12-31', name: 'ny' }] }));
  assert.deepEqual(r, ['2026-11-27 09:00:00', '2026-12-30 09:00:00']);
  const f = local(runs({ mode: 'monthly', day: { kind: 'firstWorkday' }, times: ['09:00'], months: [1] }, '2026-11-19T00:00:00Z', { count: 1, calendar: [{ from: '2027-01-01', to: '2027-01-07', name: 'holidays' }] }));
  assert.deepEqual(f, ['2027-01-08 09:00:00']);
});

test('SCH-CAL-4 SCH-CFG-6 exclusions mark runs, applied in the schedule zone', () => {
  const r = runs({ mode: 'daily', times: ['23:30'], days: '*' }, '2026-12-24T00:00:00Z', { count: 3, calendar: [{ from: '2026-12-25', name: 'xmas' }], tz: 'America/New_York' });
  // From Dec 23 19:00 in New York: Dec 23, Dec 24, Dec 25 (excluded in the New York zone).
  assert.deepEqual(r.map((x) => x.excluded), [false, false, true]);
});

test('once: local ISO dates in the schedule zone, past dates never run', () => {
  const r = local(runs({ mode: 'once', at: ['2026-11-27T12:00', '2020-01-01T10:00'] }, '2026-11-19T00:00:00Z'));
  assert.deepEqual(r, ['2026-11-27 12:00:00']);
  assert.equal(runs({ mode: 'once', at: ['2020-01-01T10:00'] }, '2026-11-19T00:00:00Z').length, 0);
});

test('cron with seconds, L, W and #', () => {
  assert.deepEqual(local(runs({ mode: 'cron', cron: '0 */5 9-18 * * 1-5' }, '2026-11-20T16:52:00Z', { count: 3 })), ['2026-11-20 18:55:00', '2026-11-23 09:00:00', '2026-11-23 09:05:00']);
  assert.equal(local(runs({ mode: 'cron', cron: '0 9 L * *' }, '2026-11-19T00:00:00Z', { count: 1 }))[0], '2026-11-30 09:00:00');
  assert.equal(local(runs({ mode: 'cron', cron: '0 9 * * 5#L' }, '2026-11-19T00:00:00Z', { count: 1 }))[0], '2026-11-27 09:00:00');
  assert.equal(local(runs({ mode: 'cron', cron: '0 9 15W * *' }, '2026-11-01T00:00:00Z', { count: 1 }))[0], '2026-11-16 09:00:00');
});

test('SCH-CFG-5 several zones in one node: same wall time, different instants', () => {
  const kyiv = runs({ mode: 'daily', times: ['00:05'], days: '*' }, '2026-11-20T00:00:00Z', { count: 1 })[0].at;
  const utc = runs({ mode: 'daily', times: ['00:05'], days: '*', tz: 'UTC' }, '2026-11-20T00:00:00Z', { count: 1, tz: 'UTC' })[0].at;
  assert.equal(new Date(utc).toISOString(), '2026-11-20T00:05:00.000Z');
  assert.equal(new Date(kyiv).toISOString(), '2026-11-20T22:05:00.000Z');
});

test('SCH-CFG-5 resolveTz chain', () => {
  assert.deepEqual(model.resolveTz('UTC', { config: KYIV }), { tz: 'UTC', source: 'schedule' });
  assert.deepEqual(model.resolveTz('', { config: KYIV, settings: 'UTC' }), { tz: KYIV, source: 'config' });
  assert.deepEqual(model.resolveTz('', { settings: 'UTC' }), { tz: 'UTC', source: 'settings' });
  assert.deepEqual(model.resolveTz('', {}), { tz: 'process', source: 'process' });
  assert.deepEqual(model.resolveTz('process', { config: KYIV }), { tz: 'process', source: 'process' });
});

test('SCH-CFG-8 normalize is byte-stable and keeps a fixed key order', () => {
  const input = { tz: '', days: ['fri', 'mon'], times: ['10:00'], mode: 'daily', enabled: true, name: 'm', id: 'k3f9a1' };
  const once = JSON.stringify(model.normalizeSchedule(input));
  assert.equal(once, JSON.stringify(model.normalizeSchedule(JSON.parse(once))));
  assert.equal(once, '{"id":"k3f9a1","name":"m","enabled":true,"mode":"daily","times":["10:00"],"days":["mon","fri"],"tz":""}');
});

test('SCH-NFR-1 10 runs are cheap', () => {
  const started = Date.now();
  for (let i = 0; i < 50; i++) runs({ mode: 'interval', every: { value: 15, unit: 'm' }, window: { from: '09:00', to: '18:00', days: ['mon'] } }, '2026-11-20T00:00:00Z');
  assert.ok((Date.now() - started) / 50 < 50, 'one preview under 50 ms');
});

test('tz helpers: localToInstant gap and overlap, deprecated names, similar zones', () => {
  const tz = core.tz.createTz();
  assert.equal(new Date(tz.localToInstant({ year: 2026, month: 3, day: 29, hour: 3, minute: 30 }, KYIV).ms).toISOString(), '2026-03-29T01:00:00.000Z');
  assert.equal(new Date(tz.localToInstant({ year: 2026, month: 10, day: 25, hour: 3, minute: 30 }, KYIV).ms).toISOString(), '2026-10-25T00:30:00.000Z');
  assert.equal(core.tz.deprecatedReplacement('Europe/Kiev'), KYIV);
  assert.ok(core.tz.similarZones('Europe/Kyyv').includes(KYIV));
  assert.equal(tz.transitions(KYIV, Date.parse('2026-01-01T00:00:00Z'), Date.parse('2027-01-01T00:00:00Z')).length, 2);
});

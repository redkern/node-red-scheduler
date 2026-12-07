'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const core = require('../../lib/core/index.js');

const KYIV = 'Europe/Kyiv';

test('SCH-UI-8 descriptions', () => {
  const d = (s) => core.describe.describe(core.model.normalizeSchedule(s));
  assert.equal(d({ mode: 'interval', every: { value: 15, unit: 'm' }, window: { from: '09:00', to: '21:00', days: ['mon', 'tue', 'wed', 'thu', 'fri'] } }), 'Every 15 min, 09:00-21:00, Mon-Fri');
  assert.equal(d({ mode: 'daily', times: ['18:30', '10:00'], days: ['mon', 'tue', 'wed', 'thu', 'fri'] }), 'At 10:00 and 18:30 on weekdays');
  assert.equal(d({ mode: 'monthly', day: { kind: 'lastWorkday' }, times: ['09:00'] }), 'On the last workday of the month at 09:00');
  assert.equal(d({ mode: 'once', at: ['2026-11-27T12:00'] }), 'Once on 27 Nov 2026 at 12:00');
  assert.equal(d({ mode: 'cron', cron: '0 */5 9-18 * * 1-5' }), 'Every 5 minutes, between 09:00 and 18:59, Monday through Friday');
  assert.equal(d({ mode: 'daily', times: ['10:00'], days: ['mon', 'wed', 'thu', 'fri'] }), 'At 10:00 on Mon, Wed-Fri');
  assert.equal(core.describe.shortLabel(core.model.normalizeSchedule({ mode: 'daily', times: ['10:00'], days: ['mon', 'tue', 'wed', 'thu', 'fri'] }), KYIV), 'weekdays 10:00 · Kyiv');
});

test('SCH-UI-22 time gate windows, exclusions and next change', () => {
  const w = { tz: KYIV, days: core.window.PRESETS.business.days };
  const gate = core.window.createGate(w, { calendar: core.model.createCalendar([{ from: '2026-11-23', name: 'x' }]) });
  // Fri 2026-11-20 21:05 Kyiv: blocked; next opening skips the excluded Monday.
  const t = Date.parse('2026-11-20T19:05:00Z');
  assert.deepEqual(gate.state(t), { open: false, reason: 'outside' });
  assert.equal(new Date(gate.nextChange(t)).toISOString(), '2026-11-24T07:00:00.000Z');
  assert.deepEqual(gate.state(Date.parse('2026-11-23T10:00:00Z')), { open: false, reason: 'excluded' });
  assert.deepEqual(gate.state(Date.parse('2026-11-24T10:00:00Z')), { open: true, reason: 'window' });
  assert.equal(core.window.describeWindow(w, { hasCalendar: true }), 'Allowed Mon-Fri 09:00-18:00, except calendar exclusions');
});

test('time gate: msg at 21:05 Kyiv gets nextOpenAt next day 09:00 (acceptance)', () => {
  const gate = core.window.createGate({ tz: KYIV, days: core.window.PRESETS.quiet.days });
  const t = Date.parse('2026-11-19T19:05:00Z');
  // Quiet hours preset allows 08:00-22:00, so pick a daily 09:00-21:00 window instead.
  const g2 = core.window.createGate({ tz: KYIV, days: Object.fromEntries(core.model.DAY_NAMES.map((d) => [d, ['09:00-21:00']])) });
  assert.equal(gate.state(t).open, true);
  assert.equal(g2.state(t).open, false);
  assert.equal(new Date(g2.nextChange(t)).toISOString(), '2026-11-20T07:00:00.000Z');
});

test('grid round trip and range merge', () => {
  const grid = core.window.toGrid({ days: { mon: ['09:00-12:00', '11:00-13:30'], sun: ['22:00-24:00'] } });
  assert.deepEqual(core.window.fromGrid(grid, 'UTC'), { tz: 'UTC', days: { mon: ['09:00-13:30'], sun: ['22:00-24:00'] } });
  assert.equal(core.window.validateWindow({ days: { mon: ['10:00-09:00'] } })[0].code, 'SCH_E_WINDOW_RANGE');
});

test('SCH-MIG-4 crontab of core inject: same runs as cron of inject', () => {
  // Inject "at a specific time" and "interval between times" produce these forms.
  const forms = ['00 10 * * 1,2,3,4,5', '*/5 9-17 * * 1,2,3,4,5', '0 9-17 * * *', '30 0 * * 0,6', '*/15 * * * *'];
  const { Cron } = require('croner');
  for (const cron of forms) {
    const spec = core.model.normalizeSchedule({ id: 'aaaaaa', name: 'x', mode: 'cron', cron, tz: 'UTC' });
    const ours = core.model.nextRuns(spec, { from: Date.parse('2026-11-19T12:00:00Z'), count: 10, tz: 'UTC' }).map((r) => r.at);
    const c = new Cron(cron, { paused: true, timezone: 'UTC' });
    const ref = c.nextRuns(10, new Date('2026-11-19T12:00:00Z')).map((d) => d.getTime());
    assert.deepEqual(ours, ref, cron);
  }
});

test('a SUN-SUN cron range fires only on Sundays', () => {
  const spec = core.model.normalizeSchedule({ mode: 'cron', cron: '0 12 * * SUN-SUN', tz: 'UTC' });
  const runs = core.model.nextRuns(spec, { from: Date.parse('2026-12-07T00:00:00Z'), count: 2, tz: 'UTC' });
  assert.deepEqual(runs.map((r) => new Date(r.at).toISOString()), ['2026-12-13T12:00:00.000Z', '2026-12-20T12:00:00.000Z']);
});

test('SCH-UI-7 templates are valid schedules', () => {
  for (const t of core.templates.TEMPLATES) {
    const spec = core.templates.instantiate(t.key, { makeId: () => 'abcdef', today: { year: 2026, month: 11, day: 19 } });
    const r = core.validate.validateSchedule(spec, { now: Date.parse('2026-11-19T12:00:00Z'), defaults: { config: KYIV } });
    assert.ok(!r.issues.some((i) => i.level === 'error'), `${t.key}: ${JSON.stringify(r.issues)}`);
  }
});

test('JSON schemas: command and event', () => {
  const v = core.schema.validate;
  assert.deepEqual(v(core.schemas.command, { command: 'pause', schedule: '*', until: '2026-10-27T18:00' }), []);
  assert.ok(v(core.schemas.command, { command: 'add', spec: {} }).length > 0, 'add needs meta');
  assert.ok(v(core.schemas.command, { command: 'add', spec: {}, meta: { actor: 'a' } }).length > 0, 'meta needs source');
  assert.deepEqual(v(core.schemas.command, { command: 'add', spec: {}, meta: { actor: 'a', source: 'crm' } }), []);
  assert.ok(v(core.schemas.command, { command: 'nope' }).length > 0);
});

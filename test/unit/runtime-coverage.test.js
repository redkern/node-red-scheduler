'use strict';

// Small runtime modules: format, GCRA pruning, hub, metrics, timer, commands.

const test = require('node:test');
const assert = require('node:assert/strict');
const { createFormat } = require('../../lib/runtime/format.js');
const { createLocalGcra, intervalMs } = require('../../lib/runtime/gcra.js');
const { createHub } = require('../../lib/runtime/hub.js');
const { createRegistry } = require('../../lib/runtime/metrics.js');
const { createTimer } = require('../../lib/runtime/timer.js');
const { parseCommand, execute } = require('../../lib/runtime/commands.js');
const { createRedisMeter } = require('../../lib/runtime/meter.js');
const { quietLog } = require('../support/harness.js');

test('format: offsets, process zone, relative and durations', () => {
  const f = createFormat();
  assert.equal(f.iso(Date.parse('2026-11-19T12:00:00.045Z'), 'America/New_York', true), '2026-11-19T07:00:00.045-05:00');
  assert.match(f.iso(0, 'process'), /^19\d\d-\d\d-\d\dT/);
  assert.equal(f.hhmm(Date.parse('2026-11-19T12:05:00Z'), 'UTC'), '12:05');
  assert.match(f.hhmm(0, 'process'), /^\d\d:\d\d$/);
  const now = 1000000;
  assert.equal(f.relative(now + 3 * 86400000, now), 'in 3d');
  assert.equal(f.relative(now + 2 * 3600000, now), 'in 2h');
  assert.equal(f.relative(now + 5 * 60000, now), 'in 5m');
  assert.equal(f.relative(now - 10, now), 'in 1s');
  assert.equal(f.duration(3 * 3600000 + 5 * 60000), '3h5m');
  assert.equal(f.duration(5 * 60000), '5m');
  assert.equal(f.duration(5000), '5s');
});

test('GCRA: invalid rates and pruning of old keys', () => {
  assert.equal(intervalMs({ value: 0, per: 's' }), null);
  assert.equal(intervalMs({ value: 1, per: 'x' }), null);
  assert.equal(intervalMs(null), null);
  let t = 0;
  const g = createLocalGcra(() => t);
  for (let i = 0; i <= 10001; i++) g.reserve(`k${i}`, 1, 1, 0);
  t = 10;
  g.reserve('late', 1, 1, 0);
  assert.equal(g.size(), 1, 'expired keys are dropped once the map is large');
});

test('hub: publish failures, unregister, subscriptions, audit', async () => {
  const logs = [];
  const audits = [];
  const RED = { comms: { publish() { throw new Error('no comms'); } }, log: { audit: (e) => audits.push(e) } };
  const hub = createHub({ RED, instanceId: 'p', metrics: {}, registry: {}, log: quietLog(logs) });
  const engine = {};
  hub.register('n1', engine);
  hub.unregister('n1', {});
  assert.equal(hub.engines.size, 1, 'another engine with the same id is not removed');
  hub.unregister('n1', engine);
  assert.equal(hub.engines.size, 0);
  await new Promise((r) => setTimeout(r, 1100));
  assert.ok(logs.some((l) => l.key === 'COMMS_PUBLISH'));
  const got = [];
  const off = hub.subscribe((e) => got.push(e), { runs: true });
  const off2 = hub.subscribe(() => {});
  assert.equal(hub.wantsRuns(), true);
  hub.emitEvent({ event: 'x' });
  off(); off2();
  assert.equal(hub.wantsRuns(), false);
  assert.equal(got.length, 1);
  hub.audit({ action: 'pause', node: 'n1', schedule: null, user: null });
  assert.equal(audits[0].event, 'redkern.scheduler');
  const broken = createHub({ RED: { comms: { publish() {} }, log: { audit() { throw new Error('x'); } } }, instanceId: 'p', metrics: {}, registry: {}, log: quietLog(logs) });
  broken.audit({ action: 'run', node: 'n', schedule: 's', user: 'u' });
  assert.ok(logs.some((l) => l.key === 'AUDIT_FAILED'));
  createHub({ RED: { comms: { publish() {} } }, instanceId: 'p', metrics: {}, registry: {}, log: quietLog(logs) }).audit({ action: 'run', node: 'n' });
  hub.publish(); hub.publish();
  hub.close();
  broken.close();
});

test('metrics: series limit, removal by node, missing labels, invalid values', () => {
  const r = createRegistry();
  const c = r.counter('c_total', 'h', ['node', 'x']);
  r.counter('c_total', 'h', ['node', 'x']).inc({ node: 'n1' }); // defining twice reuses the metric
  c.inc({ node: 'n1' });
  const g = r.gauge('g', 'h', ['node']);
  g.set({ node: 'n1' }, 1);
  g.inc({ node: 'n1' }, 2);
  const plain = r.gauge('plain', 'h', ['x']);
  plain.set({ x: 1 }, 1);
  const h = r.histogram('h_seconds', 'h', [], [1]);
  h.observe({}, NaN);
  h.observe({}, 0.5);
  r.removeNode('n1');
  const text = r.render();
  assert.match(text, /c_total\{node="n1",x=""\} 2/);
  assert.doesNotMatch(text, /^g\{/m);
  assert.match(text, /h_seconds_bucket\{le="1"\} 1/);
  assert.match(text, /h_seconds_count 1/);
  const big = r.counter('big_total', 'h', ['i']);
  for (let i = 0; i < 5000; i++) big.inc({ i });
  r.gauge('g2', 'h', ['i']).set({ i: 'x' }, 1);
  r.histogram('h2', 'h', ['i']).observe({ i: 'x' }, 1);
  assert.match(r.render(), /redkern_scheduler_metric_series_dropped_total [1-9]/);
});

test('timer: due, re-arm before the target, clear', () => {
  let t = 0;
  const calls = [];
  const pending = [];
  const timer = createTimer({ now: () => t, setTimer: (fn, ms) => { pending.push(fn); return { ms, unref() {} }; }, clearTimer: () => {}, onDue: () => calls.push('due') });
  timer.set(5000);
  t = 1000;
  pending.shift()(); // woke early: re-arms
  assert.equal(timer.target, 5000);
  t = 5000;
  pending.shift()();
  assert.deepEqual(calls, ['due']);
  assert.equal(timer.target, null);
  timer.set(10000);
  timer.clear();
  timer.clear();
  const real = createTimer({ onDue: () => {} });
  real.set(Date.now() + 100000);
  real.clear();
});

test('commands: invalid until, process zone, trigger without runId, pause forS, status of all', async () => {
  const calls = [];
  const engine = {
    findEntry: (s) => (s === 'known' ? { tz: 'process' } : null),
    trigger: async () => ({ outcome: 'skipped_overlap' }),
    pause: async (s, o) => { calls.push(o); return 1; },
    status: async () => [{ id: 'a', name: 'n', spec: {} }],
    removeDynamic: async () => ({ id: 'a' })
  };
  const run = (p, tz = 'UTC') => execute(engine, parseCommand(p), { defaultTz: tz });
  await assert.rejects(run({ command: 'pause', schedule: 'known', until: '2026-02-30T10:00' }), { code: 'SCHEDULER_BAD_COMMAND' });
  const r = await run({ command: 'pause', schedule: 'known', until: '2026-12-01T10:00' });
  assert.equal(r.until, new Date(2026, 11, 1, 10, 0).toISOString());
  assert.equal((await run({ command: 'pause', schedule: 'other', until: '2026-12-01T10:00' }, '')).until, new Date(2026, 11, 1, 10, 0).toISOString());
  assert.match((await run({ command: 'pause', schedule: '*', forS: 60 })).until, /T/);
  assert.equal((await run({ command: 'pause', schedule: '*' })).until, null);
  assert.deepEqual(await run({ command: 'trigger', schedule: 'known' }), { outcome: 'skipped_overlap', runId: null });
  assert.deepEqual(await run({ command: 'status' }), [{ id: 'a', name: 'n' }]);
  assert.deepEqual(await run({ command: 'remove', schedule: 'a', meta: { actor: 'x', source: 'y' } }), { id: 'a' });
});

test('Redis meter reset deletes the key', async () => {
  const deleted = [];
  const m = createRedisMeter({ defineCommand() {}, del: async (k) => deleted.push(k) });
  await m.reset('k');
  assert.deepEqual(deleted, ['k']);
});

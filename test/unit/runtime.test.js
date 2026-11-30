'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createLocalStore, createFileAdapter, createMemoryAdapter } = require('../../lib/runtime/local-store.js');
const { createRegistry } = require('../../lib/runtime/metrics.js');
const { parseCommand } = require('../../lib/runtime/commands.js');
const { createTimer, createLongTimeout, MAX_TIMEOUT_MS } = require('../../lib/runtime/timer.js');
const { quietLog } = require('../support/harness.js');

test('SCH-RT-12 file state survives a restart; SCH-RT-13 a second live process does not write', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-state-'));
  const a = createLocalStore({ adapter: createFileAdapter({ dir, name: 'cfg', instanceId: 'host-a', log: quietLog() }), log: quietLog() });
  await a.open();
  await a.pause('n1', 'aaaaaa', { until: null, by: 'admin' });
  await a.fire({ nodeId: 'n1', sid: 'aaaaaa', scheduledFor: 1000, pod: 'host-a' });
  await a.addDynamic('n1', { spec: { id: 'dddddd', name: 'dyn' }, meta: { actor: 'x', source: 'y' } });
  await a.flush();
  // Another host with a fresh heartbeat on the shared volume: locked.
  const b = createLocalStore({ adapter: createFileAdapter({ dir, name: 'cfg', instanceId: 'host-b', log: quietLog() }), log: quietLog() });
  await b.open();
  assert.equal(b.locked, true);
  await b.pause('n1', 'zzzzzz', { by: 'b' });
  await b.flush();
  await a.close();
  // After a's close the lock is free; the state is still there.
  const c = createLocalStore({ adapter: createFileAdapter({ dir, name: 'cfg', instanceId: 'host-c', log: quietLog() }), log: quietLog() });
  await c.open();
  assert.equal(c.locked, false);
  const s = await c.getSchedule('n1', 'aaaaaa');
  assert.equal(s.paused, true);
  assert.equal(s.pausedBy, 'admin');
  assert.equal((await c.listDynamic('n1'))[0].spec.name, 'dyn');
  assert.equal((await c.getSchedule('n1', 'zzzzzz')).paused, undefined, 'the locked process did not write');
  await b.close();
  await c.close();
});

test('local store: pause with a deadline expires; lease CAS and late release', async () => {
  let now = 1000;
  const store = createLocalStore({ adapter: createMemoryAdapter(), log: quietLog(), now: () => now });
  await store.open();
  await store.pause('n', 's', { until: 5000, by: 'u' });
  assert.equal((await store.fire({ nodeId: 'n', sid: 's', scheduledFor: 2000, pod: 'p' })).outcome, 'paused');
  now = 6000;
  assert.equal((await store.fire({ nodeId: 'n', sid: 's', scheduledFor: 6000, pod: 'p' })).outcome, 'fired');
  assert.equal((await store.fire({ nodeId: 'n', sid: 's', scheduledFor: 7000, pod: 'p', excluded: true })).outcome, 'excluded');
  assert.equal((await store.acquireLease('n', 's', { runId: 'r1', maxRunMs: 1000 })).acquired, true);
  assert.equal((await store.acquireLease('n', 's', { runId: 'r2', maxRunMs: 1000 })).acquired, false);
  assert.equal((await store.releaseLease('n', 's', 'old')).released, false, 'a late done of another run does not release');
  assert.equal((await store.releaseLease('n', 's', 'r1')).released, true);
  assert.equal(await store.wasReleased('n', 's', 'r1'), true);
  await store.acquireLease('n', 's', { runId: 'r3', maxRunMs: 1000 });
  now = 8000;
  assert.equal(await store.getLease('n', 's'), null, 'lease expires after max run time');
  assert.equal(await store.wasReleased('n', 's', 'r3'), false);
  await store.close();
});

test('metrics registry renders Prometheus text 0.0.4', () => {
  const r = createRegistry();
  r.counter('x_total', 'help', ['node']).inc({ node: 'a"b' });
  r.histogram('y_seconds', 'help', ['node'], [0.1, 1]).observe({ node: 'a' }, 0.5);
  const text = r.render();
  assert.match(text, /x_total\{node="a\\"b"\} 1/);
  assert.match(text, /y_seconds_bucket\{node="a",le="0.1"\} 0/);
  assert.match(text, /y_seconds_bucket\{node="a",le="1"\} 1/);
  assert.match(text, /y_seconds_count\{node="a"\} 1/);
});

test('SCH-MSG-5 bad commands', () => {
  assert.throws(() => parseCommand('trigger'), { code: 'SCHEDULER_BAD_COMMAND' });
  assert.throws(() => parseCommand({ command: 'add', spec: {} }), { code: 'SCHEDULER_BAD_COMMAND' });
  assert.equal(parseCommand({ command: 'status' }).command, 'status');
});

test('SCH-RT-3 timer splits long waits and reports clock drift', () => {
  let t = 0;
  const scheduled = [];
  const timer = createTimer({
    now: () => t, clockDriftMs: 2000,
    setTimer: (fn, ms) => { scheduled.push({ fn, ms }); return { unref() {} }; }, clearTimer: () => {},
    onDue: () => scheduled.push('due'), onDrift: (d) => scheduled.push(`drift:${d}`)
  });
  timer.set(3 * 3600000);
  assert.equal(scheduled[0].ms, 3600000);
  t = 3600000 + 5000; // the clock jumped forward by 5 s
  scheduled[0].fn();
  assert.ok(scheduled.includes('drift:5000'));
});

test('long timeout splits delays beyond Node.js timer limit and can be cancelled', () => {
  let now = 0;
  const scheduled = [];
  const cleared = [];
  let fired = 0;
  const task = createLongTimeout(() => { fired += 1; }, MAX_TIMEOUT_MS * 2 + 20, {
    now: () => now,
    setTimer: (fn, ms) => {
      const handle = { fn, ms, unref() {} };
      scheduled.push(handle);
      return handle;
    },
    clearTimer: (handle) => cleared.push(handle)
  });

  assert.equal(scheduled[0].ms, MAX_TIMEOUT_MS);
  now = MAX_TIMEOUT_MS;
  scheduled[0].fn();
  assert.equal(scheduled[1].ms, MAX_TIMEOUT_MS);
  now += MAX_TIMEOUT_MS;
  scheduled[1].fn();
  assert.equal(scheduled[2].ms, 20);
  now += 20;
  scheduled[2].fn();
  assert.equal(fired, 1);

  const cancelled = createLongTimeout(() => { fired += 1; }, MAX_TIMEOUT_MS * 2, {
    now: () => now,
    setTimer: (fn, ms) => {
      const handle = { fn, ms, unref() {} };
      scheduled.push(handle);
      return handle;
    },
    clearTimer: (handle) => cleared.push(handle)
  });
  const current = scheduled.at(-1);
  cancelled.cancel();
  current.fn();
  assert.deepEqual(cleared, [current]);
  assert.equal(fired, 1);

  const immediate = [];
  createLongTimeout(() => { fired += 1; }, 0, {
    setTimer: (fn, ms) => {
      immediate.push({ fn, ms, unref() {} });
      return immediate.at(-1);
    },
    clearTimer() {}
  });
  assert.equal(immediate[0].ms, 0);
  immediate[0].fn();
  assert.equal(fired, 2);
});

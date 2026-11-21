'use strict';

// Engine paths not covered by the acceptance tests: per-schedule outputs, jitter, onStart,
// commands (describe, status, release, pause until), dynamic limits, state GC, config test.

const test = require('node:test');
const assert = require('node:assert/strict');
const Redis = require('ioredis');
const { createPod, sleep, redisAvailable } = require('../support/harness.js');
const { parseCommand, execute } = require('../../lib/runtime/commands.js');

const REDIS = { mode: 'standalone', host: '127.0.0.1', port: Number(process.env.REDIS_PORT || 6379), db: 0 };
const sched = (id, name, extra = {}) => ({ id, name, enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: 'UTC', ...extra });

test('engine extras', async (t) => {
  const pods = [];
  t.afterEach(async () => { for (const p of pods.splice(0)) { for (const e of p.started || []) await e.engine.close(); p.cfg.force(); await p.close().catch(() => {}); } });
  function pod(o) { const p = createPod(o); p.started = []; pods.push(p); return p; }
  async function start(p, cfg) { const e = p.engine(cfg); assert.equal(e.engine.load(), true); await e.engine.start(); p.started.push(e); return e; }

  await t.test('per-schedule outputs, onStart, jitter and a schedule-level output override', async () => {
    const p = pod({ pod: 'a' });
    const e = await start(p, {
      outputMode: 'perSchedule', outputCount: 3, commandsOutput: true, jitterS: 0.2,
      onStart: { enabled: true, delayS: 0.05 },
      schedules: [sched('aaaaaa', 'one'), sched('bbbbbb', 'two', { output: { payload: '{"x":1}', payloadType: 'json', topic: 'custom' } })]
    });
    await sleep(1500);
    const first = e.sent.find((o) => o[0] && o[0].redkern.scheduler.schedule && o[0].redkern.scheduler.schedule.name === 'one');
    const second = e.sent.find((o) => o[1]);
    assert.ok(first && second);
    assert.deepEqual(second[1].payload, { x: 1 });
    assert.equal(second[1].topic, 'custom');
    assert.ok(e.sent.some((o) => o[0] && o[0].redkern.scheduler.trigger === 'start'));
  });

  await t.test('commands: describe, status of one, pause until, release, unknown schedule, dynamic disabled', async () => {
    const p = pod({ pod: 'a' });
    const e = await start(p, { overlap: { policy: 'skip', scope: 'node', maxRunS: 60 }, schedules: [sched('aaaaaa', 'one', { every: { value: 1, unit: 'h' } })] });
    const run = (payload) => execute(e.engine, parseCommand(payload), { defaultTz: 'UTC' });
    const d = await run({ command: 'describe', spec: { mode: 'daily', times: ['10:00'], days: ['mon'] } });
    assert.equal(d.valid, true);
    assert.equal(d.next.length, 10);
    assert.equal((await run({ command: 'describe', spec: { mode: 'daily', times: ['99:00'], days: '*' } })).valid, false);
    assert.equal((await run({ command: 'status', schedule: 'one' }))[0].name, 'one');
    await assert.rejects(run({ command: 'status', schedule: 'nope' }), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    const paused = await run({ command: 'pause', schedule: 'one', until: '2099-01-01T10:00' });
    assert.equal(paused.until, '2099-01-01T10:00:00.000Z');
    await assert.rejects(run({ command: 'release', schedule: 'one' }), { code: 'SCHEDULER_NOT_RUNNING' });
    await run({ command: 'trigger', schedule: 'one' });
    const released = await run({ command: 'release', schedule: '*' });
    assert.match(released.runId, /^[0-9a-f-]{36}$/);
    await assert.rejects(run({ command: 'trigger', schedule: 'nope' }), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    await assert.rejects(run({ command: 'add', spec: { name: 'x' }, meta: { actor: 'a', source: 'b' } }), { code: 'SCHEDULER_DYNAMIC_DISABLED' });
    assert.equal((await run({ command: 'resume', schedule: '*' })).resumed, 1);
  });

  await t.test('dynamic limit, duplicate names and static ids are refused', async () => {
    const p = pod({ pod: 'a' });
    const e = await start(p, { allowDynamic: true, maxDynamic: 1, schedules: [sched('aaaaaa', 'one', { every: { value: 1, unit: 'h' } })] });
    const meta = { actor: 'a', source: 'b' };
    await assert.rejects(e.engine.addDynamic({ id: 'aaaaaa', name: 'x', mode: 'daily', times: ['10:00'], days: '*' }, meta), { code: 'SCHEDULER_STATIC_READONLY' });
    await assert.rejects(e.engine.addDynamic({ name: 'one', mode: 'daily', times: ['10:00'], days: '*' }, meta), { code: 'SCHEDULER_BAD_COMMAND' });
    await e.engine.addDynamic({ name: 'dyn', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: 'UTC' }, meta);
    await assert.rejects(e.engine.addDynamic({ name: 'dyn2', mode: 'daily', times: ['10:00'], days: '*' }, meta), { code: 'SCHEDULER_LIMIT' });
    await assert.rejects(e.engine.removeDynamic('one', meta), { code: 'SCHEDULER_STATIC_READONLY' });
    assert.match(p.registry.render(), /schedule="dynamic"/, 'dynamic schedules share one metric label');
  });

  await t.test('SCH-RT-8 state GC removes untouched state of schedules that left the flows', async (tt) => {
    if (!(await redisAvailable({ host: REDIS.host, port: REDIS.port }))) { tt.skip('Redis is not available'); return; }
    const ns = `gc${Date.now()}`;
    const p = pod({ pod: 'a', redis: REDIS, namespace: ns });
    const store = await p.cfg.redis();
    await store.pause('gone', 'zzzzzz', { by: 'x' });
    await store.touch('kept', 'aaaaaa');
    const r = new Redis({ host: REDIS.host, port: REDIS.port });
    await r.hset(`redkern:scheduler:${ns}:{gone:zzzzzz}:state`, 'touchedAt', 1);
    assert.equal(await store.gc(new Set(['kept:aaaaaa']), 60000, 'a'), 1);
    assert.equal(await r.exists(`redkern:scheduler:${ns}:{gone:zzzzzz}:state`), 0);
    assert.equal(await store.gc(new Set(), 60000, 'b'), 0, 'GC runs under a lock');
    r.disconnect();
    assert.deepEqual(await p.cfg.test(), { ok: true });
    const local = await p.cfg.localStore();
    await local.pause('gone', 'zzzzzz', {});
    assert.equal(await local.gc(new Set(), -1), 1);
  });
});

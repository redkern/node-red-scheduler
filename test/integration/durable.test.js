'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { createPod, sleep, redisAvailable, RED } = require('../support/harness.js');
const { parseCommand, execute } = require('../../lib/runtime/commands.js');

const redis = { mode: 'standalone', host: '127.0.0.1', port: Number(process.env.REDIS_PORT || 6379), db: 0 };
const schedule = { id: 'dura01', name: 'durable', enabled: true, mode: 'interval', every: { value: 1, unit: 'm' }, align: true, tz: 'UTC' };
const testRevision = (sid) => `revision:${sid}`;
const testSchedules = (...sids) => sids.map((sid) => ({ sid, revision: testRevision(sid) }));

async function eventually(fn, timeout = 5000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    const value = fn();
    if (value) return value;
    await sleep(50);
  }
  throw new Error('Timed out waiting for durable delivery');
}

test('durable delivery and cancellation', async (t) => {
  if (!(await redisAvailable(redis))) { t.skip('Redis is not available'); return; }
  const namespace = `durable${Date.now()}`;
  const a = createPod({ pod: 'a', redis, namespace, settings: { role: 'master' } });
  const b = createPod({ pod: 'b', redis, namespace, settings: { role: 'worker' } });
  const engines = [];
  t.after(async () => {
    for (const engine of engines) await engine.close();
    await a.close();
    await b.close();
  });
  const shared = await a.cfg.redis();
  const durable = shared.durable('node1', 1000);
  const other = (await b.cfg.redis()).durable('node1', 1000);
  const at = Date.now() - 10;
  const producer = a.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
  engines.push(producer.engine);
  assert.equal(producer.engine.load(), true);
  const scheduleRevision = producer.engine.entries.get(schedule.id).revision;
  await durable.reconcile([{ sid: schedule.id, revision: scheduleRevision }]);
  assert.equal(await durable.cancel('never-added'), false);
  assert.equal(await durable.enqueue({ sid: schedule.id, revision: scheduleRevision, scheduledFor: at + 2, pod: 'a', excluded: true, trigger: 'schedule', dueAt: at + 2 }), 'excluded');

  await t.test('enqueue survives producer loss and done error acknowledges only current token', async () => {
    assert.equal(await durable.enqueue({ sid: schedule.id, revision: scheduleRevision, scheduledFor: at, pod: 'a', excluded: false, trigger: 'schedule', dueAt: at }), 'queued');
    assert.equal(await other.enqueue({ sid: schedule.id, revision: scheduleRevision, scheduledFor: at, pod: 'b', excluded: false, trigger: 'schedule', dueAt: at }), 'duplicate');
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    engines.push(e.engine);
    assert.equal(e.engine.load(), true);
    await e.engine.start();
    const first = await eventually(() => e.sent[0] && e.sent[0][0].redkern.scheduler);
    const second = await eventually(() => e.sent[1] && e.sent[1][0].redkern.scheduler);
    assert.equal(first.scheduledForMs, at);
    assert.equal(second.scheduledForMs, at);
    assert.equal(second.delivery.attempt, 2);
    assert.equal((await e.engine.releaseByDone({ runId: first.runId, scheduleId: schedule.id, outcome: 'ok', delivery: first.delivery })).acked, false);
    assert.equal((await e.engine.releaseByDone({ runId: second.runId, scheduleId: schedule.id, outcome: 'error', delivery: second.delivery })).acked, true);
    assert.deepEqual(await durable.stats(schedule.id), { scheduled: 0, ready: 0, processing: 0 });
    await e.engine.close();
  });

  await t.test('heartbeat extends only the current durable token', async () => {
    const nodeId = 'node-heartbeat';
    const queue = shared.durable(nodeId, 1000);
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, nodeId);
    engines.push(e.engine);
    assert.equal(e.engine.load(), true);
    const revision = e.engine.entries.get(schedule.id).revision;
    await queue.reconcile([{ sid: schedule.id, revision }]);
    const scheduledFor = Date.now();
    await queue.enqueue({ sid: schedule.id, revision, scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    const item = (await queue.claim(schedule.id, 1))[0];
    await e.engine.start();
    const heartbeat = parseCommand({ command: 'extend', schedule: schedule.id, delivery: { id: item.id, token: item.token }, forS: 3 });
    await assert.rejects(e.engine.extendDelivery('unknown', heartbeat.delivery, 3), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    const nonDurable = b.engine({ schedules: [schedule] }, 'node-no-durable');
    assert.equal(nonDurable.engine.load(), true);
    await assert.rejects(nonDurable.engine.extendDelivery(schedule.id, heartbeat.delivery, 3), { code: 'SCHEDULER_INVALID' });
    const stale = { ...heartbeat, delivery: { ...heartbeat.delivery, token: 'stale' } };
    assert.deepEqual(await execute(e.engine, stale, { defaultTz: 'UTC' }), { extended: false });
    assert.deepEqual(await execute(e.engine, heartbeat, { defaultTz: 'UTC' }), { extended: true });
    await sleep(1300);
    assert.deepEqual(await queue.claim(schedule.id, 1), []);
    assert.equal(await queue.ack(schedule.id, item.id, item.token), true);
    assert.deepEqual(await execute(e.engine, heartbeat, { defaultTz: 'UTC' }), { extended: false });
    assert.throws(() => parseCommand({ command: 'extend', schedule: schedule.id, forS: 3 }), /delivery/);
    await e.engine.close();
  });

  await t.test('pause and revision are checked atomically before claiming queued and retry deliveries', async () => {
    const nodeId = 'node-claim-guard';
    const sid = 'guard01';
    const queue = shared.durable(nodeId, 1000);
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'v1' }]);
    await queue.enqueue({ sid, revision: 'v1', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    await shared.pause(nodeId, sid, { until: null, by: 'test' });
    assert.deepEqual(await queue.claim(sid, 1, 'v1'), []);
    assert.equal((await queue.stats(sid)).scheduled, 1);
    const state = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:state`;
    await a.cfg.redisClient.hset(state, 'pausedUntil', 'NaN');
    await assert.rejects(queue.claim(sid, 1, 'v1'), /DURABLE_PAUSE_INVALID/);
    await assert.rejects(queue.enqueue({ sid, revision: 'v1', scheduledFor: scheduledFor + 1, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor }), /DURABLE_PAUSE_INVALID/);
    await shared.resume(nodeId, sid);
    assert.deepEqual(await queue.claim(sid, 1, 'wrong'), []);
    const first = (await queue.claim(sid, 1, 'v1'))[0];
    assert.equal(first.attempts, 1);
    await shared.pause(nodeId, sid, { until: Date.now() + 1700, by: 'test' });
    await sleep(1100);
    assert.deepEqual(await queue.claim(sid, 1, 'v1'), []);
    assert.equal((await queue.stats(sid)).processing, 1);
    await sleep(700);
    const retry = (await queue.claim(sid, 1, 'v1'))[0];
    assert.equal(retry.attempts, 2);
    assert.equal(await queue.ack(sid, first.id, first.token), false);
    assert.equal(await queue.ack(sid, retry.id, retry.token), true);
  });

  await t.test('master cancellation fences stale workers and tokens survive recreation', async () => {
    const sid = 'removed1';
    await durable.reconcile([...testSchedules(sid), { sid: schedule.id, revision: scheduleRevision }]);
    await durable.enqueue({ sid, revision: testRevision(sid), scheduledFor: at + 1, pod: 'a', excluded: false, trigger: 'schedule', dueAt: at });
    const old = (await durable.claim(sid, 1))[0];
    await durable.reconcile([{ sid: schedule.id, revision: scheduleRevision }]);
    assert.equal(await other.enqueue({ sid, revision: testRevision(sid), scheduledFor: at + 2, pod: 'b', excluded: false, trigger: 'schedule', dueAt: at }), 'removed');
    assert.equal((await other.stats(sid)).processing, 0);
    await durable.reconcile([...testSchedules(sid), { sid: schedule.id, revision: scheduleRevision }]);
    await a.cfg.redisClient.del(`redkern:scheduler:${namespace}:{node1:${sid}}:fire:${at + 1}`);
    await durable.enqueue({ sid, revision: testRevision(sid), scheduledFor: at + 1, pod: 'a', excluded: false, trigger: 'schedule', dueAt: at });
    const next = (await durable.claim(sid, 1))[0];
    assert.equal(next.id, old.id);
    assert.notEqual(next.token, old.token);
    assert.equal(await durable.ack(sid, old.id, old.token), false);
    assert.equal(await durable.ack(sid, next.id, next.token), true);
  });

  await t.test('invalid queue key type fails before accepting a tick', async () => {
    const sid = 'wrong1';
    const base = `redkern:scheduler:${namespace}:{node1:${sid}}`;
    await durable.reconcile([...testSchedules(sid), { sid: schedule.id, revision: scheduleRevision }]);
    await a.cfg.redisClient.set(`${base}:delivery:data`, 'wrong type');
    await assert.rejects(durable.enqueue({ sid, revision: testRevision(sid), scheduledFor: at, pod: 'a', excluded: false, trigger: 'schedule', dueAt: at }), /DURABLE_WRONGTYPE/);
    assert.equal(await a.cfg.redisClient.exists(`${base}:fire:${at}`), 0);
    assert.equal(await a.cfg.redisClient.exists(`${base}:delivery:meta`), 0);
  });

  await t.test('mismatched revision waits until the master activates it', async () => {
    const sid = 'wait01';
    const queue = shared.durable('node-wait', 1000, 10000);
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'old' }]);
    const tick = { sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    assert.equal(await queue.enqueue(tick), 'waiting_revision');
    assert.equal(await queue.enqueue(tick), 'duplicate');
    assert.deepEqual(await queue.processWaiting(sid), []);
    assert.deepEqual(await queue.claim(sid, 1), []);
    await queue.reconcile([{ sid, revision: 'new' }]);
    assert.deepEqual(await queue.processWaiting(sid), []);
    const claimed = (await queue.claim(sid, 1))[0];
    assert.equal(JSON.parse(claimed.data).revision, 'new');
    assert.equal(claimed.id, String(scheduledFor));
    assert.equal(await queue.ack(sid, claimed.id, claimed.token), true);
    assert.equal(await queue.enqueue(tick), 'duplicate');
  });

  await t.test('an unknown schedule is not marked removed between index registration and enqueue', async () => {
    const sid = 'new-schedule';
    const nodeId = 'node-registration';
    const queue = shared.durable(nodeId, 1000, 10000);
    const index = `redkern:scheduler:${namespace}:{${nodeId}}:delivery:index`;
    const scheduledFor = Date.now();
    await a.cfg.redisClient.sadd(index, sid);
    await queue.reconcile([]);
    assert.equal(await queue.enqueue({ sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor }), 'waiting_revision');
    await queue.reconcile([{ sid, revision: 'new' }]);
    await queue.processWaiting(sid);
    const item = (await queue.claim(sid, 1))[0];
    assert.ok(item);
    assert.equal(await queue.ack(sid, item.id, item.token), true);
  });

  await t.test('held ticks expire to DLQ and old ticks are rejected', async () => {
    const sid = 'wait02';
    const queue = shared.durable('node-expiry', 1000, 1200);
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'waiting_revision');
    await sleep(1300);
    assert.equal((await queue.processWaiting(sid))[0].expired, 1);
    const dlq = await a.cfg.redisClient.hgetall(`redkern:scheduler:${namespace}:{node-expiry:${sid}}:delivery:dlq`);
    assert.equal(JSON.parse(Object.values(dlq)[0]).reason, 'hold_expired');
    assert.equal(await queue.enqueue(tick), 'too_old');
  });

  await t.test('waiting ticks expire using the producing revision hold limit', async () => {
    const sid = 'wait03';
    const nodeId = 'node-revision-expiry';
    const master = shared.durable(nodeId, 1000, 10000);
    const worker = shared.durable(nodeId, 1000, 1200);
    const scheduledFor = Date.now();
    await master.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await worker.enqueue({ sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor }), 'waiting_revision');
    await sleep(1300);
    assert.equal((await master.processWaiting(sid))[0].expired, 1);
  });

  await t.test('removed waiting ticks cannot run after the same revision is recreated', async () => {
    const sid = 'wait-removed';
    const nodeId = 'node-wait-removed';
    const queue = shared.durable(nodeId, 1000, 10000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery`;
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'waiting_revision');
    await queue.cancel(sid);
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'waiting_revision');
    await queue.reconcile([{ sid, revision: 'new' }]);
    const result = await queue.processWaiting(sid);
    assert.equal(result[0].removed, 1);
    const dlq = await a.cfg.redisClient.hgetall(`${base}:dlq`);
    assert.equal(JSON.parse(Object.values(dlq)[0]).reason, 'schedule_removed');
    const current = (await queue.claim(sid, 1))[0];
    assert.ok(current);
    assert.equal(await queue.ack(sid, current.id, current.token), true);
    assert.deepEqual(await queue.claim(sid, 1), []);
  });

  await t.test('removed schedules retire only after waiting deliveries are drained', async () => {
    const sid = 'retired';
    const queue = shared.durable('node-retired', 1000, 10000);
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'old' }]);
    await queue.enqueue({ sid, revision: 'new', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    await queue.cancel(sid);
    assert.equal(await queue.isRetired(sid), false);
    assert.equal((await queue.processWaiting(sid))[0].removed, 1);
    assert.equal(await queue.isRetired(sid), true);
    await queue.reconcile([{ sid, revision: 'new' }]);
    assert.equal(await queue.isRetired(sid), false);
  });

  await t.test('dead-letter move rejects a stale delivery token', async () => {
    const sid = 'dead01';
    const queue = shared.durable('node-dead', 1000);
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: testRevision(sid) }]);
    await queue.enqueue({ sid, revision: testRevision(sid), scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    const claimed = (await queue.claim(sid, 1))[0];
    assert.equal(await queue.deadLetter(sid, claimed.id, 'stale', 'invalid_data'), false);
    assert.equal(await queue.deadLetter(sid, claimed.id, claimed.token, 'invalid_data'), true);
    assert.equal(await queue.deadLetter(sid, claimed.id, claimed.token, 'invalid_data'), false);
    assert.deepEqual(await queue.stats(sid), { scheduled: 0, ready: 0, processing: 0 });
  });

  await t.test('a DLQ type error leaves the claimed delivery intact', async () => {
    const sid = 'deadwrong';
    const nodeId = 'node-dead-wrong';
    const queue = shared.durable(nodeId, 1000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery`;
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'active' }]);
    await queue.enqueue({ sid, revision: 'active', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    const item = (await queue.claim(sid, 1))[0];
    await a.cfg.redisClient.set(`${base}:dlq`, 'wrong type');
    await assert.rejects(queue.deadLetter(sid, item.id, item.token, 'invalid_data'), /DURABLE_DLQ_WRONGTYPE/);
    assert.equal((await queue.stats(sid)).processing, 1);
    assert.equal(await queue.ack(sid, item.id, item.token), true);
  });

  await t.test('queue corruption and tagged items cannot partially move a claimed delivery', async () => {
    const sid = 'dead-preflight';
    const nodeId = 'node-dead-preflight';
    const queue = shared.durable(nodeId, 1000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery`;
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'active' }]);
    await queue.enqueue({ sid, revision: 'active', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    const item = (await queue.claim(sid, 1))[0];
    await a.cfg.redisClient.set(`${base}:due`, 'wrong type');
    await assert.rejects(queue.deadLetter(sid, item.id, item.token, 'invalid_data'), /DURABLE_WRONGTYPE/);
    assert.equal(await a.cfg.redisClient.exists(`${base}:dlq`), 0);
    await a.cfg.redisClient.del(`${base}:due`);
    assert.equal(await queue.ack(sid, item.id, item.token), true);

    const { createCoord } = require('@redkern/node-red-kit/redis');
    const underlying = createCoord(a.cfg.redisClient).delayedQueue(base, { visibilityMs: 1000 });
    await underlying.add('tagged', Date.now(), 'data', { tags: ['tag'] });
    const tagged = (await underlying.claim(1))[0];
    await assert.rejects(queue.deadLetter(sid, tagged.id, tagged.token, 'invalid_data'), /DURABLE_QUEUE_TAGGED/);
    assert.equal(await a.cfg.redisClient.exists(`${base}:dlq`), 0);
    assert.equal(await underlying.ack(tagged.id, tagged.token), true);
  });

  await t.test('a newer revision retains a tick while an older revision owns its fire key', async () => {
    const sid = 'rollover';
    const nodeId = 'node-rollover';
    const queue = shared.durable(nodeId, 1000, 10000);
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'old', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'queued');
    const old = (await queue.claim(sid, 1))[0];
    assert.equal(await queue.enqueue({ ...tick, revision: 'new' }), 'waiting_revision');
    await queue.reconcile([{ sid, revision: 'new' }]);
    await queue.processWaiting(sid);
    assert.equal(await queue.hold(sid, old, 'old', 'a'), true);
    await queue.processWaiting(sid);
    const current = (await queue.claim(sid, 1))[0];
    assert.equal(JSON.parse(current.data).revision, 'new');
    assert.equal(await queue.ack(sid, current.id, current.token), true);
  });

  await t.test('a new active revision retains the tick already queued under the old revision', async () => {
    const sid = 'rollover-active';
    const nodeId = 'node-rollover-active';
    const queue = shared.durable(nodeId, 1000, 10000);
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'old', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'queued');
    await queue.reconcile([{ sid, revision: 'new' }]);
    assert.equal(await queue.enqueue({ ...tick, revision: 'new' }), 'waiting_revision');
    await queue.processWaiting(sid);
    const old = (await queue.claim(sid, 1))[0];
    assert.equal(await queue.hold(sid, old, 'old', 'a'), true);
    await queue.processWaiting(sid);
    const current = (await queue.claim(sid, 1))[0];
    assert.equal(JSON.parse(current.data).revision, 'new');
    assert.equal(await queue.ack(sid, current.id, current.token), true);
  });

  await t.test('a claimed stale revision waits and keeps its previous attempt count', async () => {
    const sid = 'hold01';
    const queue = shared.durable('node-hold', 1000, 10000);
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'old', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'queued');
    const first = (await queue.claim(sid, 1))[0];
    assert.equal(await queue.hold(sid, { ...first, token: 'stale' }, 'old', 'a'), false);
    assert.equal(await queue.hold(sid, first, 'old', 'a'), true);
    await queue.reconcile([{ sid, revision: 'new' }]);
    await queue.processWaiting(sid);
    assert.deepEqual(await queue.claim(sid, 1), []);
    await queue.reconcile([{ sid, revision: 'old' }]);
    await queue.processWaiting(sid);
    const next = (await queue.claim(sid, 1))[0];
    assert.equal(next.attempts, 1);
    assert.equal(await queue.ack(sid, next.id, next.token), true);
  });

  await t.test('promotion validates the whole batch before changing any delivery', async () => {
    const sid = 'batch01';
    const nodeId = 'node-batch';
    const queue = shared.durable(nodeId, 1000, 10000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}`;
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'old' }]);
    for (const time of [scheduledFor, scheduledFor + 1]) {
      assert.equal(await queue.enqueue({ sid, revision: 'new', scheduledFor: time, pod: 'a', excluded: false, trigger: 'schedule', dueAt: time }), 'waiting_revision');
    }
    await queue.reconcile([{ sid, revision: 'new' }]);
    const waiting = `${base}:delivery:waiting:new`;
    const field = `${scheduledFor + 1}:0`;
    const valid = await a.cfg.redisClient.hget(waiting, field);
    await a.cfg.redisClient.hset(`${base}:delivery:waiting:new`, `${scheduledFor + 1}:0`, '{invalid');
    await assert.rejects(queue.processWaiting(sid), /DURABLE_WAITING_DATA_INVALID/);
    await a.cfg.redisClient.hset(waiting, field, valid.replace(/"attempts":0/, '"attempts":NaN'));
    await assert.rejects(queue.processWaiting(sid), /DURABLE_WAITING_DATA_INVALID/);
    assert.equal(await a.cfg.redisClient.hlen(waiting), 2);
    assert.equal((await queue.stats(sid)).scheduled, 0);
    assert.equal(await a.cfg.redisClient.exists(`${base}:fire:${scheduledFor}`), 0);
  });

  await t.test('a held delivery retains attempts when the same tick is already waiting', async () => {
    const sid = 'hold02';
    const nodeId = 'node-held-duplicate';
    const queue = shared.durable(nodeId, 1000, 10000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery`;
    const scheduledFor = Date.now();
    const tick = { sid, revision: 'old', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor };
    await queue.reconcile([{ sid, revision: 'old' }]);
    assert.equal(await queue.enqueue(tick), 'queued');
    const first = (await queue.claim(sid, 1))[0];
    await sleep(1100);
    const second = (await queue.claim(sid, 1))[0];
    assert.equal(second.attempts, 2);
    await a.cfg.redisClient.hset(`${base}:waiting:old`, `${scheduledFor}:0`, JSON.stringify({ data: second.data, dueAt: scheduledFor, pod: 'b', attempts: 0 }));
    assert.equal(await queue.hold(sid, first, 'old', 'a'), false);
    assert.equal(await queue.hold(sid, second, 'old', 'a'), true);
    await queue.processWaiting(sid);
    const next = (await queue.claim(sid, 1))[0];
    assert.equal(next.attempts, 2);
    assert.equal(await queue.ack(sid, next.id, next.token), true);
  });

  await t.test('invalid expiry fails before adding a delivery', async () => {
    const sid = 'expiry01';
    const nodeId = 'node-bad-expiry';
    const queue = shared.durable(nodeId, 1000, Number.MAX_SAFE_INTEGER);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}`;
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'new' }]);
    await assert.rejects(queue.enqueue({ sid, revision: 'new', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: scheduledFor }), /DURABLE_INVALID_TIME/);
    assert.equal(await a.cfg.redisClient.exists(`${base}:delivery:meta`, `${base}:fire:${scheduledFor}`), 0);
  });

  await t.test('an invalid due time fails before adding a delivery', async () => {
    const sid = 'bad-due';
    const nodeId = 'node-bad-due';
    const queue = shared.durable(nodeId, 1000, 10000);
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}`;
    const scheduledFor = Date.now();
    await queue.reconcile([{ sid, revision: 'new' }]);
    await assert.rejects(queue.enqueue({ sid, revision: 'new', scheduledFor, pod: 'a', excluded: false, trigger: 'schedule', dueAt: NaN }), /DURABLE_INVALID_TIME/);
    assert.equal(await a.cfg.redisClient.exists(`${base}:delivery:meta`, `${base}:delivery:data`, `${base}:fire:${scheduledFor}`), 0);
  });

  await t.test('unacknowledged delivery moves to DLQ after the configured attempts', async () => {
    const sid = 'dead02';
    const nodeId = 'node-max-attempts';
    const spec = { ...schedule, id: sid };
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, maxAttempts: 2, schedules: [spec] }, nodeId);
    engines.push(e.engine);
    assert.equal(e.engine.load(), true);
    await e.engine.start();
    const queue = (await b.cfg.redis()).durable(nodeId, 1000);
    await queue.reconcile([{ sid, revision: e.engine.entries.get(sid).revision }]);
    const scheduledFor = Date.now();
    await queue.enqueue({ sid, revision: e.engine.entries.get(sid).revision, scheduledFor, pod: 'b', excluded: false, trigger: 'schedule', dueAt: scheduledFor });
    await eventually(() => b.logs.some((entry) => entry.key === 'DURABLE_DELIVERY_DEAD' && entry.message.includes(String(scheduledFor))), 8000);
    assert.equal(e.sent.filter((outputs) => outputs[0].redkern.scheduler.scheduledForMs === scheduledFor).length, 2);
    const dlq = await b.cfg.redisClient.hgetall(`redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery:dlq`);
    const record = JSON.parse(Object.values(dlq)[0]);
    assert.equal(record.reason, 'max_attempts');
    assert.equal(record.attempts, 2);
    assert.equal(await queue.ack(sid, String(scheduledFor), record.token), false);
    await e.engine.close();
  });

  await t.test('master fences disabled schedules and stale schedule revisions', async () => {
    const updated = { ...schedule, every: { value: 2, unit: 'm' } };
    const master = a.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [updated] }, 'node7');
    const staleWorker = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node7');
    engines.push(master.engine, staleWorker.engine);
    assert.equal(master.engine.load(), true);
    assert.equal(staleWorker.engine.load(), true);
    await master.engine.start();
    await staleWorker.engine.start();
    const staleResult = await staleWorker.engine.fire(staleWorker.engine.entries.get(schedule.id), {
      scheduledFor: Date.now(), trigger: 'schedule'
    });
    assert.equal(staleResult.outcome, 'waiting_revision');
    assert.equal(staleWorker.sent.length, 0);

    const disabledMaster = a.engine({
      coordination: 'cluster', durable: true, visibilityS: 1, schedules: [{ ...schedule, enabled: false }]
    }, 'node8');
    const oldWorker = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node8');
    engines.push(disabledMaster.engine, oldWorker.engine);
    assert.equal(disabledMaster.engine.load(), true);
    assert.equal(oldWorker.engine.load(), true);
    await disabledMaster.engine.start();
    await oldWorker.engine.start();
    const disabledResult = await oldWorker.engine.fire(oldWorker.engine.entries.get(schedule.id), {
      scheduledFor: Date.now(), trigger: 'schedule'
    });
    assert.equal(disabledResult.outcome, 'removed');
    assert.equal(oldWorker.sent.length, 0);
  });

  await t.test('removing the master cancels pending work despite an active worker', async () => {
    const e = a.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node2');
    const worker = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node2');
    engines.push(e.engine, worker.engine);
    assert.equal(e.engine.load(), true);
    assert.equal(worker.engine.load(), true);
    await e.engine.start();
    await worker.engine.start();
    const queue = shared.durable('node2', 1000);
    const revision = e.engine.entries.get(schedule.id).revision;
    const future = Date.now() + 60000;
    await queue.enqueue({ sid: schedule.id, revision, scheduledFor: future, pod: 'a', excluded: false, trigger: 'schedule', dueAt: future });
    await e.engine.close({ removed: true });
    assert.equal((await queue.stats(schedule.id)).scheduled, 0);
    assert.equal(await queue.enqueue({ sid: schedule.id, revision, scheduledFor: future + 1, pod: 'b', excluded: false, trigger: 'schedule', dueAt: future }), 'removed');
    const sent = worker.sent.length;
    const outcome = await worker.engine.fire(worker.engine.entries.get(schedule.id), { scheduledFor: future + 2, trigger: 'schedule' });
    assert.equal(outcome.outcome, 'removed');
    const stale = await worker.engine.fire(worker.engine.entries.get(schedule.id), {
      scheduledFor: future, trigger: 'schedule', delivery: { id: String(future), token: 'stale', attempt: 1 }
    });
    assert.equal(stale.outcome, 'output_failed');
    assert.equal(worker.sent.length, sent);
  });

  await t.test('durable mode requires an explicit master or worker role', async () => {
    const p = createPod({ pod: 'unconfigured', redis, namespace });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try { assert.equal(e.engine.load(), false); } finally { await p.close(); }
  });

  await t.test('durable retry and hold settings reject invalid values', async () => {
    const p = createPod({ pod: 'invalid-settings', redis, namespace, settings: { role: 'master' } });
    try {
      for (const settings of [{ maxAttempts: 0 }, { maxAttempts: 1.5 }, { maxHoldS: 0 }, { maxHoldS: Number.MAX_SAFE_INTEGER }]) {
        const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule], ...settings });
        assert.equal(e.engine.load(), false);
        assert.ok(p.logs.some((entry) => entry.key === 'SCHEDULER_INVALID'));
        await e.engine.close();
      }
    } finally { await p.close(); }
  });

  await t.test('worker continues from the last master state after master stops', async () => {
    const master = a.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node3');
    const worker = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node3');
    engines.push(master.engine, worker.engine);
    assert.equal(master.engine.load(), true);
    assert.equal(worker.engine.load(), true);
    await master.engine.start();
    await worker.engine.start();
    await master.engine.close();
    const scheduledFor = Date.now();
    const result = await worker.engine.fire(worker.engine.entries.get(schedule.id), { scheduledFor, trigger: 'schedule' });
    assert.equal(result.outcome, 'queued');
    const msg = await eventually(() => worker.sent[0] && worker.sent[0][0].redkern.scheduler);
    assert.equal((await worker.engine.releaseByDone({ runId: msg.runId, scheduleId: schedule.id, delivery: msg.delivery, outcome: 'ok' })).acked, true);
  });

  await t.test('malformed durable payloads are logged and never fired', async () => {
    const sid = 'bad001';
    const spec = { ...schedule, id: sid, every: { value: 1, unit: 'h' } };
    const nodeId = 'node4';
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [spec] }, nodeId);
    engines.push(e.engine);
    assert.equal(e.engine.load(), true, b.logs.map((entry) => entry.message).join('\n'));
    await e.engine.start();
    const queue = (await b.cfg.redis()).durable(nodeId, 1000);
    await durable.reconcile([{ sid: schedule.id, revision: scheduleRevision }]);
    await queue.reconcile([{ sid, revision: e.engine.entries.get(sid).revision }]);
    const previousErrorCount = b.logs.filter((entry) => entry.key === 'DURABLE_DELIVERY_DEAD').length;
    const badJsonAt = Date.now() - 5;
    const badShapeAt = badJsonAt + 1;
    await queue.enqueue({ sid, revision: e.engine.entries.get(sid).revision, scheduledFor: badJsonAt, pod: 'b', excluded: false, trigger: 'schedule', dueAt: badJsonAt });
    await queue.enqueue({ sid, revision: e.engine.entries.get(sid).revision, scheduledFor: badShapeAt, pod: 'b', excluded: false, trigger: 'schedule', dueAt: badShapeAt });
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery:data`;
    await b.cfg.redisClient.hset(base, String(badJsonAt), '{invalid');
    await b.cfg.redisClient.hset(base, String(badShapeAt), JSON.stringify({ scheduledFor: null, trigger: 'schedule' }));
    await eventually(() => b.logs.filter((entry) => entry.key === 'DURABLE_DELIVERY_DEAD').length >= previousErrorCount + 2);
    await sleep(1200);
    assert.equal(e.sent.length, 0);
    const dlq = await b.cfg.redisClient.hgetall(`redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery:dlq`);
    assert.deepEqual(Object.values(dlq).map((value) => JSON.parse(value).reason).sort(), ['invalid_data', 'invalid_data']);
    assert.deepEqual(await queue.stats(sid), { scheduled: 0, ready: 0, processing: 0 });
    await e.engine.close();
  });

  await t.test('durable acknowledgements reject incomplete fencing metadata', async () => {
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node5');
    engines.push(e.engine);
    assert.equal(e.engine.load(), true);
    await e.engine.start();
    await assert.rejects(
      e.engine.releaseByDone({ runId: 'run', scheduleId: schedule.id, delivery: { id: 'delivery' } }),
      { code: 'SCHEDULER_INVALID' }
    );
    await e.engine.close();
  });

  await t.test('unexpected durable queue outcomes fail explicitly', async () => {
    const p = createPod({ pod: 'unexpected', redis, namespace, settings: { role: 'master' } });
    const queue = {
      enqueue: async () => 'unexpected',
      list: async () => [],
      reconcile: async () => [],
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => [],
      isActive: async () => true
    };
    p.cfg.store = async () => ({
      getSchedule: async () => ({}),
      touch: async () => {},
      durable: () => queue
    });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await assert.rejects(
        e.engine.fire(e.engine.entries.get(schedule.id), { scheduledFor: Date.now(), trigger: 'schedule' }),
        /Unexpected durable enqueue outcome: unexpected/
      );
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('revision and inactive warnings are rate limited without hiding outcomes', async () => {
    const p = createPod({ pod: 'warning-limit', redis, namespace, settings: { role: 'worker' } });
    let time = Date.now();
    let outcome = 'waiting_revision';
    const queue = { enqueue: async () => outcome, list: async () => [] };
    p.cfg.store = async () => ({ getSchedule: async () => ({}), touch: async () => {}, durable: () => queue });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node-warning', { now: () => time });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      const fire = () => e.engine.fire(e.engine.entries.get(schedule.id), { scheduledFor: time, trigger: 'schedule' });
      assert.equal((await fire()).outcome, 'waiting_revision');
      assert.equal((await fire()).outcome, 'waiting_revision');
      assert.equal(p.logs.filter((entry) => entry.key === 'DURABLE_REVISION_WAITING').length, 1);
      outcome = 'removed';
      assert.equal((await fire()).outcome, 'removed');
      assert.equal((await fire()).outcome, 'removed');
      assert.equal(p.logs.filter((entry) => entry.key === 'DURABLE_SCHEDULE_INACTIVE').length, 1);
      time += 60000;
      assert.equal((await fire()).outcome, 'removed');
      assert.equal(p.logs.filter((entry) => entry.key === 'DURABLE_SCHEDULE_INACTIVE').length, 2);
      time -= 1;
      assert.equal((await fire()).outcome, 'removed');
      assert.equal(p.logs.filter((entry) => entry.key === 'DURABLE_SCHEDULE_INACTIVE').length, 3);
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('durable catch-up enqueue keeps the scheduled time without jitter', async () => {
    const p = createPod({ pod: 'catchup', redis, namespace, settings: { role: 'master' } });
    const enqueued = [];
    const queue = {
      enqueue: async (item) => { enqueued.push(item); return 'queued'; },
      list: async () => [],
      reconcile: async () => [],
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => [],
      isActive: async () => true
    };
    p.cfg.store = async () => ({
      getSchedule: async () => ({}),
      touch: async () => {},
      durable: () => queue
    });
    const scheduledFor = Date.now();
    const e = p.engine(
      { coordination: 'cluster', durable: true, visibilityS: 1, jitterS: 2, schedules: [schedule] },
      'node1',
      { random: () => 0.5 }
    );
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      const result = await e.engine.fire(e.engine.entries.get(schedule.id), { scheduledFor, trigger: 'catchup' });
      assert.equal(result.outcome, 'queued');
      assert.equal(enqueued[0].dueAt, scheduledFor);
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('master polling reports deliveries cancelled by reconciliation', async () => {
    const p = createPod({ pod: 'reconcile', redis, namespace, settings: { role: 'master' } });
    let reconciliations = 0;
    let offset = 0;
    const queue = {
      enqueue: async () => 'queued',
      list: async () => [],
      reconcile: async () => (++reconciliations === 1 ? [] : ['orphan']),
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => [],
      isActive: async () => true
    };
    p.cfg.store = async () => ({
      getSchedule: async () => ({}),
      touch: async () => {},
      durable: () => queue
    });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] }, 'node1', { now: () => Date.now() + offset });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      assert.equal(reconciliations, 1);
      offset = 31000;
      await eventually(() => p.logs.some((entry) => entry.key === 'DURABLE_SCHEDULE_REMOVED'));
      assert.ok(p.logs.some((entry) => entry.message.includes('orphan')));
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('polling avoids redundant reconciliation and skips retired schedules', async () => {
    const p = createPod({ pod: 'poll-cost', redis, namespace, settings: { role: 'master' } });
    let reconciliations = 0;
    let retiredScans = 0;
    const queue = {
      list: async () => [schedule.id, 'retired'],
      reconcile: async () => { reconciliations++; return []; },
      processWaiting: async (sid) => { if (sid === 'retired') retiredScans++; return []; },
      isRetired: async () => true,
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => []
    };
    p.cfg.store = async () => ({ getSchedule: async () => ({}), touch: async () => {}, durable: () => queue });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await sleep(2200);
      assert.equal(reconciliations, 1);
      assert.equal(retiredScans, 1);
      assert.match(p.registry.render(), /redkern_scheduler_durable_index_entries\{node="[^"]+"\} 2/);
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('worker polling uses its local schedules without scanning the shared index', async () => {
    const p = createPod({ pod: 'worker-cost', redis, namespace, settings: { role: 'worker' } });
    const claimed = [];
    const queue = {
      list: async () => { throw new Error('worker should not scan index'); },
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async (sid, count, revision) => { claimed.push({ sid, count, revision }); return []; }
    };
    p.cfg.store = async () => ({ getSchedule: async () => ({}), touch: async () => {}, durable: () => queue });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await eventually(() => claimed.length > 0);
      assert.equal(claimed[0].sid, schedule.id);
      assert.equal(claimed[0].revision, e.engine.entries.get(schedule.id).revision);
      assert.ok(!p.logs.some((entry) => entry.message.includes('worker should not scan index')));
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('master reports expired and removed waiting deliveries', async () => {
    const p = createPod({ pod: 'waiting-dead', redis, namespace, settings: { role: 'master' } });
    const events = [];
    p.hub.subscribe((event) => events.push(event));
    const processed = new Set();
    const queue = {
      list: async () => [schedule.id, 'removed1'],
      reconcile: async () => [],
      processWaiting: async (sid) => {
        if (processed.has(sid)) return [];
        processed.add(sid);
        return [{ sid, revision: 'old', expired: sid === schedule.id ? 2 : 0, removed: sid === 'removed1' ? 1 : 0 }];
      },
      isRetired: async () => true,
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => [],
      isActive: async () => true
    };
    p.cfg.store = async () => ({ getSchedule: async () => ({}), touch: async () => {}, durable: () => queue });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await eventually(() => events.filter((event) => event.event === 'delivery.dead').length === 2);
      assert.deepEqual(events.filter((event) => event.event === 'delivery.dead').map((event) => event.reason).sort(), ['hold_expired', 'schedule_removed']);
      assert.equal(p.logs.filter((entry) => entry.key === 'DURABLE_WAITING_DEAD').length, 2);
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('stale tokens and an individual delivery error do not abort the claim batch', async () => {
    const p = createPod({ pod: 'batch-errors', redis, namespace, settings: { role: 'worker' } });
    const scheduledFor = Date.now();
    let claimed = false;
    let e;
    const data = (time, revision) => JSON.stringify({ scheduledFor: time, trigger: 'schedule', revision, holdUntil: time + 86400000 });
    const queue = {
      list: async () => [schedule.id],
      stats: async () => ({ scheduled: 0, processing: 4 }),
      isActive: async () => true,
      hold: async () => false,
      deadLetter: async (sid, id) => {
        if (id === String(scheduledFor + 2)) throw new Error('injected DLQ failure');
        return false;
      },
      claim: async () => {
        if (claimed) return [];
        claimed = true;
        const revision = e.engine.entries.get(schedule.id).revision;
        return [
          { id: String(scheduledFor), token: 'a', attempts: 1, data: data(scheduledFor, 'f'.repeat(64)) },
          { id: String(scheduledFor + 1), token: 'b', attempts: 1, data: '{' },
          { id: String(scheduledFor + 2), token: 'c', attempts: 1, data: '{' },
          { id: String(scheduledFor + 3), token: 'd', attempts: 1, data: data(scheduledFor + 3, revision) }
        ];
      }
    };
    p.cfg.store = async () => ({ getSchedule: async () => ({}), touch: async () => {}, recordOutcome: async () => {}, durable: () => queue });
    e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await eventually(() => e.sent.length === 1);
      for (const key of ['DURABLE_HOLD_STALE', 'DURABLE_DLQ_STALE', 'DURABLE_DELIVERY_FAILED']) {
        assert.ok(p.logs.some((entry) => entry.key === key), key);
      }
    } finally {
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('closing during startup prevents durable polling', async () => {
    const p = createPod({ pod: 'closing-start', redis, namespace, settings: { role: 'worker' } });
    let resolveStore;
    let requestedStore;
    const storeReady = new Promise((resolve) => { resolveStore = resolve; });
    const storeRequested = new Promise((resolve) => { requestedStore = resolve; });
    let listCalls = 0;
    const queue = {
      enqueue: async () => 'queued',
      list: async () => { listCalls++; return []; },
      reconcile: async () => [],
      stats: async () => ({ scheduled: 0, processing: 0 }),
      claim: async () => [],
      isActive: async () => true
    };
    p.cfg.store = async () => {
      requestedStore();
      return storeReady;
    };
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      const starting = e.engine.start();
      await storeRequested;
      await e.engine.close();
      resolveStore({
        getSchedule: async () => ({}),
        touch: async () => {},
        durable: () => queue
      });
      await starting;
      assert.equal(listCalls, 0);
    } finally {
      resolveStore({
        getSchedule: async () => ({}),
        touch: async () => {},
        durable: () => queue
      });
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('closing during a delivery prevents sends and stops the claim batch', async () => {
    const p = createPod({ pod: 'closing-delivery', redis, namespace, settings: { role: 'worker' } });
    const originalEvaluate = RED.util.evaluateNodeProperty;
    let releaseEvaluation;
    let evaluationStarted;
    const evaluationGate = new Promise((resolve) => { releaseEvaluation = resolve; });
    const waitingForEvaluation = new Promise((resolve) => { evaluationStarted = resolve; });
    let pausedEvaluation = false;
    RED.util.evaluateNodeProperty = (value, type, node, msg, callback) => {
      if (!pausedEvaluation) {
        pausedEvaluation = true;
        evaluationStarted();
        evaluationGate.then(() => callback(null, value));
      } else {
        callback(null, value);
      }
    };
    const scheduledFor = Date.now();
    const queue = {
      enqueue: async () => 'queued',
      list: async () => [schedule.id],
      reconcile: async () => [],
      stats: async () => ({ scheduled: 0, processing: 2 }),
      claim: async () => [1, 2].map((n) => ({
        id: String(scheduledFor + n),
        token: `token-${n}`,
        attempts: 1,
        data: JSON.stringify({ scheduledFor: scheduledFor + n, trigger: 'schedule', revision: e.engine.entries.get(schedule.id).revision, holdUntil: scheduledFor + n + 86400000 })
      })),
      isActive: async () => true
    };
    p.cfg.store = async () => ({
      getSchedule: async () => ({}),
      touch: async () => {},
      durable: () => queue
    });
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await waitingForEvaluation;
      const closing = e.engine.close();
      releaseEvaluation();
      await closing;
      assert.equal(e.sent.length, 0);
    } finally {
      RED.util.evaluateNodeProperty = originalEvaluate;
      releaseEvaluation();
      await e.engine.close();
      await p.close();
    }
  });

  await t.test('removing a dynamic durable schedule cancels its pending deliveries', async () => {
    const nodeId = 'node6';
    const e = a.engine({ coordination: 'cluster', durable: true, visibilityS: 1, allowDynamic: true, schedules: [schedule] }, nodeId);
    engines.push(e.engine);
    assert.equal(e.engine.load(), true);
    await e.engine.start();
    const spec = await e.engine.addDynamic(
      { id: 'dyn001', name: 'dynamic', enabled: true, mode: 'interval', every: { value: 1, unit: 'm' }, align: true, tz: 'UTC' },
      { actor: 'test', source: 'coverage' }
    );
    const queue = (await a.cfg.redis()).durable(nodeId, 1000);
    await queue.reconcile([{ sid: spec.id, revision: e.engine.entries.get(spec.id).revision }]);
    const future = Date.now() + 60000;
    await queue.enqueue({ sid: spec.id, revision: e.engine.entries.get(spec.id).revision, scheduledFor: future, pod: 'a', excluded: false, trigger: 'schedule', dueAt: future });
    await e.engine.removeDynamic(spec.id, { actor: 'test', source: 'coverage' });
    assert.deepEqual(await queue.stats(spec.id), { scheduled: 0, ready: 0, processing: 0 });
    await e.engine.close();
  });

  await t.test('Redis outage skips durable ticks rather than firing locally', async () => {
    const probe = net.createServer();
    await new Promise((resolve) => probe.listen(0, '127.0.0.1', resolve));
    const port = probe.address().port;
    await new Promise((resolve) => probe.close(resolve));
    const down = createPod({ pod: 'down', redis: { ...redis, port }, namespace: `${namespace}down`, settings: { role: 'worker' } });
    const e = down.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      const result = await e.engine.fire(e.engine.entries.get(schedule.id), { scheduledFor: Date.now(), trigger: 'schedule' });
      assert.equal(result.outcome, 'skipped_error');
      assert.equal(e.sent.length, 0);
    } finally {
      await e.engine.close();
      down.cfg.force();
      await down.close();
    }
  });
});

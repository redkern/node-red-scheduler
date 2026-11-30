'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { createPod, sleep, redisAvailable, RED } = require('../support/harness.js');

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
    assert.equal(staleResult.outcome, 'removed');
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
    const spec = { ...schedule, id: sid };
    const nodeId = 'node4';
    const e = b.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [spec] }, nodeId);
    engines.push(e.engine);
    assert.equal(e.engine.load(), true, b.logs.map((entry) => entry.message).join('\n'));
    await e.engine.start();
    const queue = (await b.cfg.redis()).durable(nodeId, 1000);
    await durable.reconcile([{ sid: schedule.id, revision: scheduleRevision }]);
    await queue.reconcile([{ sid, revision: e.engine.entries.get(sid).revision }]);
    const previousErrorCount = b.logs.filter((entry) => entry.key === 'DURABLE_DATA_INVALID').length;
    const badJsonAt = Date.now() - 5;
    const badShapeAt = badJsonAt + 1;
    await queue.enqueue({ sid, revision: e.engine.entries.get(sid).revision, scheduledFor: badJsonAt, pod: 'b', excluded: false, trigger: 'schedule', dueAt: badJsonAt });
    await queue.enqueue({ sid, revision: e.engine.entries.get(sid).revision, scheduledFor: badShapeAt, pod: 'b', excluded: false, trigger: 'schedule', dueAt: badShapeAt });
    const base = `redkern:scheduler:${namespace}:{${nodeId}:${sid}}:delivery:data`;
    await b.cfg.redisClient.hset(base, String(badJsonAt), '{invalid');
    await b.cfg.redisClient.hset(base, String(badShapeAt), JSON.stringify({ scheduledFor: null, trigger: 'schedule' }));
    await eventually(() => b.logs.filter((entry) => entry.key === 'DURABLE_DATA_INVALID').length >= previousErrorCount + 2);
    await sleep(1200);
    assert.equal(e.sent.length, 0);
    assert.ok(b.logs.filter((entry) => entry.key === 'DURABLE_DATA_INVALID').length >= 2);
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
    const e = p.engine({ coordination: 'cluster', durable: true, visibilityS: 1, schedules: [schedule] });
    try {
      assert.equal(e.engine.load(), true);
      await e.engine.start();
      await eventually(() => p.logs.some((entry) => entry.key === 'DURABLE_SCHEDULE_REMOVED'));
      assert.ok(p.logs.some((entry) => entry.message.includes('orphan')));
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
        data: JSON.stringify({ scheduledFor: scheduledFor + n, trigger: 'schedule' })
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

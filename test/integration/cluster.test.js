'use strict';

// Cluster acceptance with three "pods" (own instance id, own clock, own Redis connection) and a
// real Redis (section 11). SCH_SOAK_S=1000 runs the full soak of the acceptance criterion.

const test = require('node:test');
const assert = require('node:assert/strict');
const Redis = require('ioredis');
const { createPod, sleep, redisAvailable } = require('../support/harness.js');

const REDIS = { mode: 'standalone', host: '127.0.0.1', port: Number(process.env.REDIS_PORT || 6379), db: 0 };
const SOAK_S = Number(process.env.SCH_SOAK_S || 12);
const open = new Set();

/** Pods are closed even when an assertion fails, so a failure never hangs the run. */
function pod(options) {
  const p = createPod(options);
  const engines = [];
  const original = p.engine.bind(p);
  p.engine = (...args) => { const e = original(...args); engines.push(e); return e; };
  p.dispose = async () => {
    for (const e of engines) await e.engine.close();
    p.cfg.force();
    await p.close().catch(() => {});
  };
  open.add(p);
  return p;
}

async function flush(namespace) {
  const r = new Redis({ host: REDIS.host, port: REDIS.port });
  const keys = await r.keys(`redkern:scheduler:${namespace}:*`);
  if (keys.length) await r.del(...keys);
  r.disconnect();
}

function every1s(extra = {}) {
  return { coordination: 'cluster', schedules: [{ id: 'sec001', name: 'tick', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: 'UTC' }], ...extra };
}

test('cluster', { skip: false }, async (t) => {
  if (!(await redisAvailable({ host: REDIS.host, port: REDIS.port }))) { t.skip('Redis is not available'); return; }

  await t.test(`SCH-RT-6 3 pods with clock skew ±2 s: every second exactly once for ${SOAK_S} s`, async () => {
    const ns = `t${Date.now()}a`;
    await flush(ns);
    const pods = [pod({ pod: 'pod-a', redis: REDIS, namespace: ns, skewMs: -2000 }), pod({ pod: 'pod-b', redis: REDIS, namespace: ns }), pod({ pod: 'pod-c', redis: REDIS, namespace: ns, skewMs: 2000 })];
    const engines = pods.map((p) => p.engine(every1s()));
    for (const e of engines) { assert.equal(e.engine.load(), true); await e.engine.start(); }
    await sleep(SOAK_S * 1000 + 2500);
    for (const e of engines) await e.engine.close();
    const fired = engines.flatMap((e) => e.sent.map((out) => out[0].redkern.scheduler.scheduledForMs));
    const unique = new Set(fired);
    assert.equal(fired.length, unique.size, 'no duplicates');
    const sorted = Array.from(unique).sort((a, b) => a - b);
    for (let i = 1; i < sorted.length; i++) assert.equal(sorted[i] - sorted[i - 1], 1000, 'no gaps');
    assert.ok(sorted.length >= SOAK_S, `fired ${sorted.length} runs`);
    assert.ok(new Set(engines.flatMap((e) => e.sent.map((o) => o[0].redkern.scheduler.pod))).size >= 1);
    const dup = pods.map((p) => p.registry.render()).join('\n');
    assert.match(dup, /outcome="skipped_duplicate"/);
    for (const p of pods) await p.close();
  });

  await t.test('SCH-SB-6 pause in the cluster stops runs on all pods; SCH-RT-15 done from another pod releases', async () => {
    const ns = `t${Date.now()}b`;
    await flush(ns);
    const pods = [pod({ pod: 'pod-a', redis: REDIS, namespace: ns }), pod({ pod: 'pod-b', redis: REDIS, namespace: ns })];
    const engines = pods.map((p) => p.engine(every1s({ overlap: { policy: 'skip', scope: 'schedule', maxRunS: 30 } })));
    for (const e of engines) { e.engine.load(); await e.engine.start(); }
    await sleep(2300);
    const all = () => engines.flatMap((e) => e.sent.map((o) => o[0]));
    assert.equal(all().length, 1, 'overlap skip: one run holds the lease');
    const run = all()[0].redkern.scheduler;
    const other = engines.find((e) => !e.sent.length) || engines[1];
    const released = await other.engine.releaseByDone({ runId: run.runId, scheduleId: run.schedule.id, outcome: 'ok' });
    assert.equal(released.released, true, 'released from the other pod');
    const late = await other.engine.releaseByDone({ runId: run.runId, scheduleId: run.schedule.id, outcome: 'ok' });
    assert.equal(late.released, false, 'a late done does not release');
    await sleep(1300);
    assert.equal(all().length, 2, 'the next run started after release');
    await engines[0].engine.pause('*', { actor: 'test' });
    await engines[0].engine.releaseRun('sec001', { actor: 'test' }).catch(() => {});
    const before = all().length;
    await sleep(2500);
    assert.equal(all().length, before, 'no runs while paused, on any pod');
    assert.match(pods.map((p) => p.registry.render()).join('\n'), /outcome="skipped_paused"/);
    await engines[1].engine.resume('*', { actor: 'test' });
    await sleep(2500);
    assert.ok(all().length > before, 'runs again after resume');
    for (const e of engines) await e.engine.close();
    for (const p of pods) await p.close();
  });

  await t.test('SCH-RT-14 queue one: the queued run starts right after done; run timeout without done', async () => {
    const ns = `t${Date.now()}c`;
    await flush(ns);
    const single = pod({ pod: 'pod-a', redis: REDIS, namespace: ns });
    const e = single.engine(every1s({ overlap: { policy: 'queue', scope: 'schedule', maxRunS: 4 } }));
    e.engine.load(); await e.engine.start();
    await sleep(1300);
    assert.equal(e.sent.length, 1);
    await sleep(1000);
    assert.equal(e.sent.length, 1, 'one run queued, not started');
    const run = e.sent[0][0].redkern.scheduler;
    await e.engine.releaseByDone({ runId: run.runId, scheduleId: 'sec001' });
    await sleep(200);
    assert.equal(e.sent.length, 2);
    assert.equal(e.sent[1][0].redkern.scheduler.trigger, 'queued');
    await sleep(4800);
    assert.match(single.registry.render(), /redkern_scheduler_run_timeouts_total\{node="sched",schedule="tick"\} [1-9]/);
    await e.engine.close();
    await single.close();
  });

  await t.test('SCH-RT-10 catchup-once after all pods were down: exactly one run', async () => {
    const ns = `t${Date.now()}d`;
    await flush(ns);
    const r = new Redis({ host: REDIS.host, port: REDIS.port });
    const last = Date.now() - 30 * 60000;
    await r.hset(`redkern:scheduler:${ns}:{node1:min001}:state`, 'lastScheduledFor', last);
    r.disconnect();
    const spec = { coordination: 'cluster', misfire: { policy: 'catchup-once', graceS: 3600 }, schedules: [{ id: 'min001', name: 'minutely', enabled: true, mode: 'interval', every: { value: 1, unit: 'm' }, align: true, tz: 'UTC' }] };
    const pods = [pod({ pod: 'pod-a', redis: REDIS, namespace: ns }), pod({ pod: 'pod-b', redis: REDIS, namespace: ns }), pod({ pod: 'pod-c', redis: REDIS, namespace: ns })];
    const engines = pods.map((p) => p.engine(spec));
    await Promise.all(engines.map(async (e) => { e.engine.load(); await e.engine.start(); }));
    await sleep(300);
    const catchups = engines.flatMap((e) => e.sent).filter((o) => o[0].redkern.scheduler.trigger === 'catchup');
    assert.equal(catchups.length, 1);
    for (const e of engines) await e.engine.close();
    for (const p of pods) await p.close();
  });

  await t.test('SCH-RT-9 Redis down: skip with metric and yellow status; fire-local runs degraded', async () => {
    const down = { ...REDIS, port: 6390 };
    const a = pod({ pod: 'pod-a', redis: down, namespace: 'down' });
    const skip = a.engine(every1s());
    skip.engine.load(); await skip.engine.start();
    const b = pod({ pod: 'pod-b', redis: down, namespace: 'down' });
    const local = b.engine(every1s({ onCoordinationError: 'fire-local' }));
    local.engine.load(); await local.engine.start();
    await sleep(2300);
    assert.equal(skip.sent.length, 0);
    assert.match(a.registry.render(), /outcome="skipped_error"/);
    assert.match(a.registry.render(), /redkern_scheduler_coordination_errors_total/);
    assert.ok(skip.k.statuses.some((s) => s.text === 'degraded: no Redis' && s.state === 'warn'));
    assert.ok(local.sent.length >= 1);
    assert.equal(local.sent[0][0].redkern.scheduler.coordination, 'degraded');
    await skip.engine.close(); await local.engine.close();
    a.cfg.force(); b.cfg.force();
    await a.close(); await b.close();
  });

  await t.test('SCH-MSG-6 dynamic schedules in Redis are seen by the other pods', async () => {
    const ns = `t${Date.now()}e`;
    await flush(ns);
    const pods = [pod({ pod: 'pod-a', redis: REDIS, namespace: ns }), pod({ pod: 'pod-b', redis: REDIS, namespace: ns })];
    const engines = pods.map((p) => p.engine({ coordination: 'cluster', allowDynamic: true, schedules: [] }));
    for (const e of engines) { e.engine.load(); await e.engine.start(); }
    await assert.rejects(engines[0].engine.addDynamic({ name: 'bad', mode: 'daily', times: ['25:00'], days: '*' }, { actor: 'a', source: 's' }), { code: 'SCHEDULER_INVALID' });
    const spec = await engines[0].engine.addDynamic({ id: 'dyn001', name: 'promo-7', enabled: true, mode: 'interval', every: { value: 10, unit: 's' }, align: true, tz: 'UTC' }, { actor: 'crm', source: 'campaigns' });
    assert.equal(spec.id, 'dyn001');
    await engines[1].engine.status();
    const list = await pods[1].cfg.redis().then((s) => s.listDynamic('node1'));
    assert.equal(list[0].meta.source, 'campaigns');
    await assert.rejects(engines[0].engine.removeDynamic('nope', { actor: 'a', source: 'b' }), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    await engines[0].engine.removeDynamic('promo-7', { actor: 'crm', source: 'campaigns' });
    for (const e of engines) await e.engine.close();
    for (const p of pods) await p.close();
  });

  t.afterEach(async () => {
    for (const p of open) await p.dispose();
    open.clear();
  });

});

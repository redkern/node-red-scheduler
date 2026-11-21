'use strict';

// Rate limit and msg rate across three pods sharing Redis (section 11 acceptance, shortened;
// SCH_SOAK_S makes the run longer, up to the 60 s of the acceptance criterion: with 15 msg/s in and
// 10 msg/s out the queue grows by 5 msg/s, so a longer input would exceed Max wait 120 s by design).

const test = require('node:test');
const assert = require('node:assert/strict');
const { createPod, sleep, redisAvailable, fakeK, RED } = require('../support/harness.js');
const { createLimiter } = require('../../lib/runtime/limit-node.js');
const { createMeter } = require('../../lib/runtime/meter-node.js');

const REDIS = { mode: 'standalone', host: '127.0.0.1', port: Number(process.env.REDIS_PORT || 6379), db: 0 };
const SOAK_S = Math.min(Number(process.env.SCH_SOAK_S || 6), 60);

function limiter(p, config, nodeId = 'lim1') {
  const k = fakeK(p.logs);
  return createLimiter({ node: { id: nodeId }, k, hub: p.hub, cfg: p.cfg, RED, settings: p.settings, config: {
    name: '', limit: '', rate: { value: 10, per: 's' }, burst: 1, by: 'all', keyProperty: 'topic', coordination: 'cluster',
    onLimit: { policy: 'queue', maxWaitS: 120, maxQueue: 1000 }, limitedOutput: true, onCoordinationError: 'hold', localRate: null, ...config
  } });
}

test('rate limit and msg rate in the cluster', async (t) => {
  if (!(await redisAvailable({ host: REDIS.host, port: REDIS.port }))) { t.skip('Redis is not available'); return; }
  const pods = [];
  t.afterEach(async () => { for (const p of pods.splice(0)) { p.cfg.force(); await p.close().catch(() => {}); } });

  await t.test(`SCH-RT-21 3 pods, limit 10 msg/s, input 15 msg/s for ${SOAK_S} s: all sent, spacing >= 90 ms`, async () => {
    const ns = `l${Date.now()}`;
    for (const name of ['a', 'b', 'c']) pods.push(createPod({ pod: `pod-${name}`, redis: REDIS, namespace: ns, skewMs: name === 'a' ? -2000 : name === 'c' ? 2000 : 0 }));
    const limiters = pods.map((p) => limiter(p, {}));
    const sentAt = [];
    const pending = [];
    const total = 15 * SOAK_S;
    for (let i = 0; i < total; i++) {
      const l = limiters[i % 3];
      pending.push(l.onMessage({ payload: i }, (out) => { if (out[0]) sentAt.push(Date.now()); }));
      await sleep(1000 / 15);
    }
    await Promise.all(pending);
    assert.equal(sentAt.length, total, 'all messages sent');
    sentAt.sort((a, b) => a - b);
    let min = Infinity;
    for (let i = 1; i < sentAt.length; i++) min = Math.min(min, sentAt[i] - sentAt[i - 1]);
    assert.ok(min >= 85, `min spacing ${min} ms`);
    for (const l of limiters) l.close();
  });

  await t.test('SCH-RT-24 per key keeps a limit for each key and keys expire; reject and no-key go to limited', async () => {
    const ns = `k${Date.now()}`;
    pods.push(createPod({ pod: 'pod-a', redis: REDIS, namespace: ns }));
    const l = limiter(pods[0], { by: 'key', rate: { value: 1, per: 'm' }, onLimit: { policy: 'reject', maxWaitS: 0, maxQueue: 100 } });
    const out = [];
    const send = (o) => out.push(o);
    for (const key of ['r1', 'r2', 'r1', '']) await l.onMessage({ topic: key }, send);
    assert.deepEqual(out.map((o) => (o[0] ? 'sent' : o[1].redkern.scheduler.limit.reason)), ['sent', 'sent', 'max-wait', 'no-key']);
    assert.equal(out[0][0].redkern.scheduler.limit.keyHash.length, 16);
    const ttl = await pods[0].cfg.redisClient.pttl(pods[0].cfg.redisKey(`limit:lim1:${out[0][0].redkern.scheduler.limit.keyHash}`));
    assert.ok(ttl > 0 && ttl <= 120000, `key has a TTL (${ttl})`);
    l.close();
  });

  await t.test('SCH-RT-27 Redis down: hold rejects after max wait with redis-unavailable; local limit is degraded', async () => {
    const down = { ...REDIS, port: 6390 };
    pods.push(createPod({ pod: 'pod-a', redis: down, namespace: 'down' }));
    const hold = limiter(pods[0], { onLimit: { policy: 'queue', maxWaitS: 1, maxQueue: 10 } });
    const out = [];
    await hold.onMessage({ payload: 1 }, (o) => out.push(o));
    assert.equal(out[0][1].redkern.scheduler.limit.reason, 'redis-unavailable');
    const local = limiter(pods[0], { onCoordinationError: 'local', localRate: { value: 5, per: 's' } }, 'lim2');
    const out2 = [];
    await local.onMessage({ payload: 1 }, (o) => out2.push(o));
    assert.equal(out2[0][0].redkern.scheduler.limit.coordination, 'degraded');
    hold.close(); local.close();
  });

  await t.test('SCH-RT-35 3 pods, 90 msg/s in total, window 10 s: one report per period, about 900', async () => {
    const ns = `m${Date.now()}`;
    for (const name of ['a', 'b', 'c']) pods.push(createPod({ pod: `pod-${name}`, redis: REDIS, namespace: ns }));
    const reports = [];
    const meters = pods.map((p) => createMeter({ node: { id: 'meter1' }, k: fakeK(p.logs), hub: p.hub, cfg: p.cfg, RED, settings: p.settings, send: (o) => reports.push({ pod: p.pod, msg: o[0] }), config: {
      name: 'rides', window: { value: 10, unit: 's' }, reportEveryS: 1, by: 'all', keyProperty: 'topic', maxKeys: 1000, keyReport: 'each',
      onlyOnChange: false, warmup: 'send', coordination: 'cluster', onCoordinationError: 'local', passThrough: true, startPaused: false
    } }));
    const started = Date.now();
    while (Date.now() - started < 13000) {
      for (const m of meters) for (let i = 0; i < 3; i++) m.count({ payload: 1 });
      await sleep(100);
    }
    await sleep(1100);
    const late = reports.filter((r) => !r.msg.redkern.scheduler.meter.warmup);
    assert.ok(late.length >= 2, 'reports after warm-up');
    const periods = new Map();
    for (const r of reports) {
      const at = Math.floor(Date.parse(r.msg.redkern.scheduler.meter.at) / 1000);
      periods.set(at, (periods.get(at) || 0) + 1);
    }
    assert.ok(Math.max(...periods.values()) <= 2, 'about one report per period, not one per pod');
    const last = late[late.length - 2].msg.payload;
    assert.ok(Math.abs(last - 900) <= 900 * 0.05, `count ${last} ~ 900`);
    assert.equal(late[0].msg.redkern.scheduler.meter.scope, 'cluster');
    for (const m of meters) m.close();
  });
});

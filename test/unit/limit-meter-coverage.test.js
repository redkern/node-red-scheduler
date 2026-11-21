'use strict';

// Rate limit and msg rate edge paths with a fake config node (no Redis).

const test = require('node:test');
const assert = require('node:assert/strict');
const { createPod, fakeK, RED, sleep } = require('../support/harness.js');
const { createLimiter } = require('../../lib/runtime/limit-node.js');
const { createMeter, OVERFLOW_KEY } = require('../../lib/runtime/meter-node.js');

const pods = [];
function pod() { const p = createPod({ pod: 'a' }); pods.push(p); return p; }
// Runtime timers are unref'd; this keeps the loop alive while a test waits on them.
const keepAlive = setInterval(() => {}, 1000);
test.after(async () => { clearInterval(keepAlive); for (const p of pods) await p.close().catch(() => {}); });

function fakeCfg(over = {}) {
  return { limits: [{ id: 'l1', name: 'shared', rate: { value: 100, per: 's' }, burst: 1 }], redisKey: (s) => `t:${s}`, ...over };
}

function limiter(p, config, cfg = fakeCfg(), k = fakeK(p.logs)) {
  const l = createLimiter({ node: { id: 'lim1' }, k, hub: p.hub, cfg, RED, settings: p.settings, config: {
    name: '', limit: '', rate: { value: 100, per: 's' }, burst: 1, by: 'all', keyProperty: 'topic', coordination: 'none',
    onLimit: { policy: 'queue', maxWaitS: 5, maxQueue: 100 }, limitedOutput: false, onCoordinationError: 'hold', localRate: null, ...config
  } });
  l.k = k;
  return l;
}

test('limit: configuration errors', () => {
  const p = pod();
  assert.throws(() => limiter(p, { limit: 'missing' }), { code: 'SCHEDULER_INVALID' });
  assert.throws(() => limiter(p, { rate: { value: 0, per: 's' } }), { code: 'SCHEDULER_INVALID' });
});

test('limit: named limit in the cluster, plain output, msg.redkern conflicts', async () => {
  const p = pod();
  const keys = [];
  const cfg = fakeCfg({ gcra: async () => ({ reserve: async (key) => { keys.push(key); return { ok: true, waitMs: 0 }; } }) });
  const l = limiter(p, { limit: 'l1', coordination: 'cluster', by: 'key' }, cfg);
  const out = [];
  await l.onMessage({ topic: 'a' }, (m) => out.push(m));
  assert.match(keys[0], /^t:limit:shared:/);
  assert.equal(out[0].redkern.scheduler.limit.name, 'shared');
  await l.onMessage({ topic: 'b', redkern: { scheduler: 'x' } }, (m) => out.push(m));
  assert.equal(out[1].redkern.scheduler.limit.coordination, 'cluster');
  await assert.rejects(l.onMessage({ topic: 'c', redkern: 5 }, () => {}), { code: 'MSG_REDKERN_INVALID' });
  l.close();
});

test('limit: rejections without the limited output are logged', async () => {
  const p = pod();
  const l = limiter(p, { onLimit: { policy: 'reject', maxWaitS: 0, maxQueue: 100 }, rate: { value: 1, per: 'm' } });
  const out = [];
  await l.onMessage({}, (m) => out.push(m));
  await l.onMessage({ redkern: [] }, (m) => out.push(m));
  assert.equal(out.length, 1);
  assert.ok(p.logs.some((x) => x.key === 'LIMIT_max-wait'));
  const lo = limiter(p, { limitedOutput: true, onLimit: { policy: 'reject', maxWaitS: 0, maxQueue: 100 }, rate: { value: 1, per: 'm' } });
  const sent = [];
  await lo.onMessage({}, (m) => sent.push(m));
  await lo.onMessage({ redkern: 'x' }, (m) => sent.push(m));
  assert.deepEqual(sent[1], [null, { redkern: 'x' }]);
  l.close(); lo.close();
});

test('limit: full queue, reset, close with queued messages', async () => {
  const p = pod();
  const l = limiter(p, { rate: { value: 1, per: 'm' }, onLimit: { policy: 'queue', maxWaitS: 600, maxQueue: 2 } });
  const pending = [l.onMessage({}, () => {}), l.onMessage({}, () => {}), l.onMessage({}, () => {})];
  await pending[2];
  assert.ok(p.logs.some((x) => x.key === 'LIMIT_queue-full'));
  assert.equal(l.queueSize, 2);
  await l.onMessage({ reset: true }, () => {});
  assert.equal(l.queueSize, 0);
  await Promise.all(pending);
  const more = [l.onMessage({}, () => {}), l.onMessage({}, () => {})];
  await sleep(10);
  l.close();
  await Promise.all(more);
  assert.ok(p.logs.some((x) => x.key === 'LIMIT_DROPPED_CLOSE'));
  const one = limiter(p, { rate: { value: 1, per: 'm' }, onLimit: { policy: 'queue', maxWaitS: 600, maxQueue: 2 } });
  const single = [one.onMessage({}, () => {}), one.onMessage({}, () => {})];
  await sleep(10);
  one.close();
  await Promise.all(single);
});

test('limit: Redis errors, local fallback, recovery, status texts', async () => {
  const p = pod();
  let fail = true;
  const cfg = fakeCfg({ gcra: async () => ({ reserve: async () => { if (fail) throw new Error('down'); return { ok: true, waitMs: 0 }; } }) });
  const local = limiter(p, { coordination: 'cluster', onCoordinationError: 'local', localRate: { value: 1, per: 'm' }, onLimit: { policy: 'reject', maxWaitS: 0, maxQueue: 10 } }, cfg);
  const out = [];
  await local.onMessage({}, (m) => out.push(m));
  await local.onMessage({}, (m) => out.push(m));
  assert.equal(out.length, 1);
  assert.equal(out[0].redkern.scheduler.limit.coordination, 'degraded');
  local.renderStatus();
  assert.deepEqual(local.k.lastStatus(), { state: 'warn', text: 'local limit 1/m' });
  fail = false;
  await local.onMessage({}, (m) => out.push(m));
  local.renderStatus();
  assert.equal(local.k.lastStatus().state, 'ok');
  // local without a local rate holds like hold.
  fail = true;
  const hold = limiter(p, { coordination: 'cluster', onCoordinationError: 'local', onLimit: { policy: 'queue', maxWaitS: 0.2, maxQueue: 10 } }, cfg);
  const h = hold.onMessage({}, () => {});
  await sleep(10);
  hold.renderStatus();
  assert.match(hold.k.lastStatus().text, /^no Redis, holding/);
  await h;
  // close during the Redis back-off ends the loop.
  const closing = limiter(p, { coordination: 'cluster', onLimit: { policy: 'queue', maxWaitS: 10, maxQueue: 10 } }, cfg);
  const c = closing.onMessage({}, () => {});
  await sleep(20);
  closing.close();
  await c;
  local.close(); hold.close();
});

function meter(p, config, cfg = fakeCfg(), clock = { t: Date.now() }) {
  const sent = [];
  const k = fakeK(p.logs);
  const m = createMeter({ node: { id: 'm1' }, k, hub: p.hub, cfg, RED, settings: p.settings, now: () => clock.t, send: (o) => sent.push(o), config: {
    name: '', window: { value: 2, unit: 's' }, reportEveryS: 1, by: 'all', keyProperty: 'topic', maxKeys: 3, keyReport: 'each',
    onlyOnChange: false, warmup: 'send', coordination: 'none', onCoordinationError: 'skip', passThrough: false, startPaused: false, ...config
  } });
  return { m, sent, k, clock, step(ms = 1000) { clock.t += ms; m._tick(); } };
}

test('meter: per-key each reports, only on change, key types, overflow', async () => {
  const p = pod();
  const x = meter(p, { by: 'key', onlyOnChange: true });
  const getter = RED.util.getMessageProperty;
  x.m.count({ topic: 'a' });
  x.m.count({ topic: { o: 1 } });
  x.m.count({ topic: null });
  RED.util.getMessageProperty = () => { throw new Error('bad'); };
  try { x.m.count({}); } finally { RED.util.getMessageProperty = getter; }
  x.m.count({ topic: 'overflow' });
  assert.ok(x.m.buffers.has(OVERFLOW_KEY));
  x.step();
  const first = x.sent.map((m) => m.topic).sort();
  assert.deepEqual(first, ['(overflow)', 'a', '{"o":1}']);
  assert.equal(x.sent[0].redkern.scheduler.meter.name, 'm1');
  x.sent.length = 0;
  x.step();
  assert.equal(x.sent.length, 0, 'unchanged counts are not sent again');
  x.m.control({ redkern: { scheduler: { meter: { command: 'report', key: 'a' } } } });
  assert.deepEqual(x.sent.map((m) => m.topic), ['a']);
  x.m.close();
});

test('meter: control commands and paused reports', () => {
  const p = pod();
  const x = meter(p, { by: 'key', keyReport: 'all' });
  x.m.count({ topic: 'a' });
  assert.equal(x.m.control({ payload: 1 }), false);
  assert.equal(x.m.control({ speed_pause: true }), true);
  assert.deepEqual(x.k.lastStatus(), { state: 'paused', text: 'paused' });
  x.step();
  assert.equal(x.sent.length, 0);
  x.m.count({ topic: 'b' });
  x.m.control({ speed_resume: true });
  x.m.control({ redkern: { scheduler: { meter: { command: 'reset', key: 'a' } } } });
  x.m.control({ redkern: { scheduler: { meter: { command: 'reset', key: 'zz' } } } });
  x.m.control({ speed_reset: true });
  x.m.control({ redkern: { scheduler: { meter: { command: 'report' } } } });
  assert.equal(x.sent[0].topic, 'm1');
  x.m.control({ redkern: { scheduler: { meter: { command: 'other' } } } });
  x.m.close();
  x.m._tick();
  const all = meter(p, {});
  all.m.control({ redkern: { scheduler: { meter: { command: 'report' } } } });
  assert.equal(all.sent[0].topic, 'm1');
  all.m.close();
});

test('meter: cluster ticks, Redis failure with local reports, recovery, cluster reset', async () => {
  const p = pod();
  let fail = false;
  const resets = [];
  const audits = [];
  p.hub.audit = (a) => audits.push(a);
  const cfg = fakeCfg({ meter: async () => ({
    tick: async (key, o) => { if (fail) throw new Error('down'); return { sum: 7 + o.count, reporter: true }; },
    reset: async (key) => { resets.push(key); throw new Error('reset failed'); }
  }) });
  const x = meter(p, { coordination: 'cluster', onCoordinationError: 'local', passThrough: true, name: 'rides' }, cfg);
  x.m.control({ redkern: { scheduler: { meter: { command: 'report' } } } });
  assert.equal(x.sent.length, 0, 'no shared number before the first tick');
  x.m.count({});
  x.step();
  await sleep(5);
  assert.equal(x.sent[0][0].payload, 8);
  assert.equal(x.sent[0][0].redkern.scheduler.meter.scope, 'cluster');
  fail = true;
  x.m.count({});
  x.step();
  await sleep(5);
  const last = x.sent[x.sent.length - 1][0];
  assert.equal(last.redkern.scheduler.meter.coordination, 'degraded');
  x.clock.t += 1000;
  x.m.control({ speed_pause: true });
  x.m.control({ speed_resume: true });
  x.step();
  await sleep(5);
  assert.match(x.k.lastStatus().text, /^no Redis, pod/);
  fail = false;
  x.step();
  await sleep(5);
  x.m.control({ speed_reset: true });
  await sleep(5);
  assert.equal(resets.length, 1);
  assert.equal(audits[0].action, 'meter.reset');
  x.m.close();
  // skip mode: no local reports while Redis is down.
  fail = true;
  const s = meter(p, { coordination: 'cluster', onCoordinationError: 'skip' }, cfg);
  s.step();
  await sleep(5);
  assert.equal(s.sent.length, 0);
  s.m.close();
});

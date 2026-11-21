'use strict';

// State stores and the config runtime: file lock edge cases, context store, Redis store paths.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const Redis = require('ioredis');
const { createLocalStore, createFileAdapter, createContextAdapter, createMemoryAdapter, processAlive } = require('../../lib/runtime/local-store.js');
const { createRedisStore } = require('../../lib/runtime/redis-store.js');
const { createConfigRuntime } = require('../../lib/runtime/config-runtime.js');
const { quietLog, SETTINGS, redisAvailable } = require('../support/harness.js');

const tmp = () => fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-store-'));

test('processAlive: invalid pids, running, missing and foreign processes', () => {
  assert.equal(processAlive(0), false);
  assert.equal(processAlive('x'), false);
  assert.equal(processAlive(process.pid), true);
  assert.equal(processAlive(123, () => { throw Object.assign(new Error('x'), { code: 'ESRCH' }); }), false);
  assert.equal(processAlive(123, () => { throw Object.assign(new Error('x'), { code: 'EPERM' }); }), true);
});

test('file adapter: unreadable, null and old-version files start empty; stale and dead locks are taken over', async () => {
  const dir = tmp();
  const logs = [];
  fs.writeFileSync(path.join(dir, 'a.json'), '{bad');
  const a = createFileAdapter({ dir, name: 'a', instanceId: 'h', log: quietLog(logs) });
  assert.equal((await a.open()).version, 1);
  assert.ok(logs.some((l) => l.key === 'STATE_FILE_UNREADABLE'));
  assert.ok(a.lastWriteAt > 0);
  // The same process opens it again (redeploy before the old close): it keeps the lock.
  const again = createFileAdapter({ dir, name: 'a', instanceId: 'h', log: quietLog() });
  await again.open();
  assert.equal(again.owner, true);
  await again.close();
  await a.close();
  fs.writeFileSync(path.join(dir, 'b.json'), 'null');
  const b = createFileAdapter({ dir, name: 'b', instanceId: 'h', log: quietLog() });
  assert.deepEqual((await b.open()).schedules, {});
  await b.close();
  fs.writeFileSync(path.join(dir, 'c.json'), '{"version":2}');
  // A lock of this host whose process is gone: taken over at once.
  fs.writeFileSync(path.join(dir, 'c.lock'), JSON.stringify({ instanceId: 'h', pid: 999999, heartbeatAt: Date.now() }));
  const c = createFileAdapter({ dir, name: 'c', instanceId: 'h', log: quietLog(), isAlive: () => false });
  assert.equal((await c.open()).version, 1);
  assert.equal(c.owner, true);
  // Another process replaced the lock meanwhile: close leaves it.
  fs.writeFileSync(path.join(dir, 'c.lock'), JSON.stringify({ instanceId: 'x', pid: 1, heartbeatAt: Date.now() }));
  await c.close();
  assert.ok(fs.existsSync(path.join(dir, 'c.lock')));
  // A lock of another host with an old heartbeat: stale, taken over.
  fs.writeFileSync(path.join(dir, 'c.lock'), JSON.stringify({ instanceId: 'x', pid: 1, heartbeatAt: 0 }));
  const d = createFileAdapter({ dir, name: 'c', instanceId: 'h', log: quietLog() });
  await d.open();
  assert.equal(d.owner, true);
  await d.close();
  await d.close();
});

test('file adapter: heartbeat failure is logged', async (t) => {
  t.mock.timers.enable({ apis: ['setInterval'] });
  const dir = tmp();
  const logs = [];
  const a = createFileAdapter({ dir, name: 'h', instanceId: 'h', log: quietLog(logs) });
  await a.open();
  fs.rmSync(dir, { recursive: true, force: true });
  t.mock.timers.tick(5000);
  assert.ok(logs.some((l) => l.key === 'STATE_LOCK_HEARTBEAT'));
  await a.close();
});

test('context adapter with and without a named store; errors propagate', async () => {
  const data = new Map();
  const context = {
    get(key, store, cb) { if (typeof store === 'function') { cb = store; store = 'default'; } cb(null, data.get(`${store}/${key}`)); },
    set(key, value, store, cb) { if (typeof store === 'function') { cb = store; store = 'default'; } data.set(`${store}/${key}`, value); cb(null); }
  };
  for (const store of [undefined, 'file']) {
    const ad = createContextAdapter({ context, key: 'k', store });
    const s = createLocalStore({ adapter: ad, log: quietLog() });
    await s.open();
    await s.pause('n', 's', { by: 'u' });
    await s.flush();
    assert.ok(ad.lastWriteAt > 0);
    const again = createLocalStore({ adapter: createContextAdapter({ context, key: 'k', store }), log: quietLog() });
    await again.open();
    assert.equal((await again.getSchedule('n', 's')).paused, true);
    await s.close();
    await again.close();
  }
  const failing = createContextAdapter({ context: { get(key, cb) { cb(new Error('down')); } }, key: 'k' });
  await assert.rejects(failing.open(), /down/);
});

test('local store: expired leases dropped on open, dynamic remove, GC skips lease state and known schedules, save errors are logged', async () => {
  let now = 1000;
  const mem = createMemoryAdapter();
  await mem.save({ version: 1, schedules: { 'n:lease:x': {}, 'n:old': { touchedAt: 0 }, 'n:known': {} }, leases: { 'n:a': null, 'n:b': { runId: 'r', expiresAt: 10 }, 'n:c': { runId: 'r', expiresAt: 99999 } }, dynamic: { n: { d1: { spec: { id: 'd1' } } } } });
  const s = createLocalStore({ adapter: mem, log: quietLog(), now: () => now });
  await s.open();
  assert.equal(await s.getLease('n', 'a'), null);
  assert.equal(await s.getLease('n', 'b'), null);
  assert.equal((await s.getLease('n', 'c')).runId, 'r');
  assert.equal(await s.removeDynamic('n', 'd1'), true);
  assert.equal(await s.removeDynamic('n', 'none'), false);
  assert.equal(await s.removeDynamic('m', 'none'), false);
  assert.equal(await s.gc(new Set(['n:known']), 100), 1);
  assert.equal(await s.gc(new Set(), 100000), 0);
  assert.equal(await s.forceRelease('n', 'zz'), null);
  await s.recordOutcome('n', 's', { lastOutcome: 'ok' });
  await s.fire({ nodeId: 'n', sid: 's', scheduledFor: 50, pod: 'p' });
  await s.fire({ nodeId: 'n', sid: 's', scheduledFor: 40, pod: 'p' });
  assert.equal((await s.getSchedule('n', 's')).lastScheduledFor, 50);
  await s.close();
  const logs = [];
  const broken = createLocalStore({ adapter: { kind: 'x', owner: true, open: async () => ({ version: 1, schedules: {}, leases: {}, dynamic: {} }), save: async () => { throw new Error('disk full'); }, close: async () => {} }, log: quietLog(logs) });
  await broken.open();
  await broken.touch('n', 's');
  await new Promise((r) => setTimeout(r, 1100));
  assert.ok(logs.some((l) => l.key === 'STATE_SAVE_FAILED'));
  await broken.close().catch(() => {});
});

test('config runtime: defaults, state kinds, open failure, cluster errors', async () => {
  const base = { settings: { ...SETTINGS }, instanceId: 'h', ioredis: Redis, log: quietLog() };
  const def = createConfigRuntime({ ...base, userDir: tmp() });
  assert.equal(def.id, null);
  assert.equal(def.timezone, '');
  assert.equal(def.redisClient, null);
  assert.deepEqual(def.windows, []);
  await assert.rejects(def.store('cluster'), { code: 'SCHEDULER_NO_CLUSTER' });
  const store = await def.localStore();
  assert.equal(store.kind, 'file');
  assert.match(store.file, /redkern-scheduler\/default\.json$/);
  await def.close();
  const viaSettings = createConfigRuntime({ ...base, id: 'cfg.1', settings: { ...SETTINGS, stateDir: tmp() }, state: { kind: 'file' }, limits: [{ id: 'l', name: 'x', rate: { value: 1, per: 's' } }], windows: [{ id: 'w', name: 'w', days: { mon: ['09:00-10:00'] } }] });
  assert.equal(viaSettings.limits[0].burst, 1);
  assert.match((await viaSettings.localStore()).file, /cfg_1\.json$/);
  await viaSettings.close();
  const noDir = createConfigRuntime({ ...base, settings: { ...SETTINGS } });
  assert.match((await noDir.localStore()).file, /^redkern-scheduler/);
  await noDir.close();
  fs.rmSync('redkern-scheduler', { recursive: true, force: true });
  const ctx = createConfigRuntime({ ...base, id: 'c', state: { kind: 'context', contextStore: '' }, context: { get(k, cb) { cb(null, undefined); }, set(k, v, cb) { cb(null); } } });
  assert.equal((await ctx.localStore()).kind, 'context');
  await ctx.close();
  const file = path.join(tmp(), 'not-a-dir');
  fs.writeFileSync(file, 'x');
  const bad = createConfigRuntime({ ...base, settings: { ...SETTINGS, stateDir: path.join(file, 'sub') } });
  await assert.rejects(bad.localStore());
  await assert.rejects(bad.localStore(), 'a failed open is retried, not cached');
  await bad.close();
  const noNs = createConfigRuntime({ ...base, redis: { mode: 'standalone', host: '127.0.0.1', port: 6390 } });
  await assert.rejects(noNs.redis(), { code: 'SCHEDULER_INVALID' });
  await noNs.close();
});

test('config runtime against Redis: cluster mode, TLS and a failing connect do not throw', async (t) => {
  const logs = [];
  const base = { settings: { ...SETTINGS }, instanceId: 'h', ioredis: Redis, log: quietLog(logs), namespace: 'cfgtest' };
  const tls = createConfigRuntime({ ...base, id: 'tls00000', redis: { mode: 'standalone', host: '127.0.0.1', port: 6390, tls: true, username: 'u', password: 'p' } });
  await tls.redis();
  assert.ok(logs.some((l) => l.key));
  tls.force();
  await tls.close();
  const cl = createConfigRuntime({ ...base, redis: { mode: 'cluster', nodes: [{ host: '127.0.0.1', port: 6390 }] } });
  await cl.redis();
  cl.force();
  await cl.close();
  if (!(await redisAvailable())) { t.skip('Redis is not available'); return; }
  const ok = createConfigRuntime({ ...base, id: 'ok000000', redis: { mode: 'standalone', host: '127.0.0.1', port: 6379 } });
  assert.equal((await ok.redis()).kind, 'redis');
  assert.ok(ok.redisClient);
  await ok.close();
});

test('Redis store: expired pause, empty values, node scope, malformed dynamic entries, GC of untouched keys', async (t) => {
  if (!(await redisAvailable())) { t.skip('Redis is not available'); return; }
  const client = new Redis({ host: '127.0.0.1', port: 6379 });
  const handle = { client, connect: async () => {} };
  const logs = [];
  const ns = `st${Date.now()}`;
  let now = Date.now();
  const s = createRedisStore({ handle, namespace: ns, fireKeyTtlMs: 60000, log: quietLog(logs), nowFn: () => now });
  await s.open();
  await s.pause('n', 's', { until: now + 1000 });
  now += 2000;
  assert.equal((await s.getSchedule('n', 's')).paused, undefined);
  await s.pause('n', 's', {});
  assert.equal((await s.getSchedule('n', 's')).pausedBy, '');
  assert.equal(await s.resume('n', 's'), true);
  assert.equal(await s.resume('n', 's'), false);
  await s.recordOutcome('n', 's', { lastOutcome: null, lastDurationMs: undefined, x: 1 });
  await s.recordOutcome('n', 's', {});
  assert.equal((await s.fire({ nodeId: 'n', sid: 's', scheduledFor: 1, pod: 'p', excluded: true })).outcome, 'excluded');
  assert.equal((await s.acquireLease('n', 'node', { runId: 'r1', pod: 'p', startedAt: 1, maxRunMs: 60000 })).acquired, true);
  assert.equal((await s.getLease('n', 'node')).runId, 'r1');
  assert.equal(await s.getLease('n', 'nothing'), null);
  assert.equal((await s.forceRelease('n', 'node')).runId, 'r1');
  assert.equal(await s.forceRelease('n', 'node'), null);
  assert.equal(await s.wasReleased('n', 'node', 'r1'), true);
  assert.deepEqual(await s.listDynamic('empty'), []);
  await client.hset(`redkern:scheduler:${ns}:{n}:dynamic`, 'bad', '{nope', 'ok', JSON.stringify({ spec: { id: 'ok' } }));
  assert.equal((await s.listDynamic('n')).length, 1);
  assert.ok(logs.some((l) => l.key === 'DYNAMIC_MALFORMED'));
  await client.sadd(`redkern:scheduler:${ns}:{index}`, 'gone:x');
  assert.equal(await s.gc(new Set(['n:s']), 1000, 'p'), 1, 'a schedule without touchedAt is collected');
  await s.flush();
  await s.close();
  client.disconnect();
});


test('config runtime: a failing local store close does not stop close; default GCRA clock', async () => {
  const { createLocalGcra } = require('../../lib/runtime/gcra.js');
  assert.equal(createLocalGcra().reserve('k', 1000, 1, 0).ok, true);
  const cfg = createConfigRuntime({ id: 'c', timezone: '', namespace: '', calendar: [], windows: [], limits: [], state: { kind: 'memory' }, redis: null, settings: SETTINGS, instanceId: 'p', ioredis: Redis, log: quietLog(), userDir: os.tmpdir() });
  const store = await cfg.store('none');
  store.close = async () => { throw new Error('close failed'); };
  await cfg.close();
});

'use strict';

// Long-running durable acceptance on a real Redis Cluster. Set SCH_DURABLE_REDIS_NODES to
// a JSON array of cluster nodes and SCH_DURABLE_SOAK_S=1000 for the release-duration run.

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { fork } = require('node:child_process');
const { redisAvailable } = require('../support/harness.js');
const Redis = require('ioredis');
const { createDurableStore } = require('../../lib/runtime/durable-store.js');

const SOAK_S = Number(process.env.SCH_DURABLE_SOAK_S || 30);
let REDIS_NODES = [];
try { REDIS_NODES = JSON.parse(process.env.SCH_DURABLE_REDIS_NODES || '[]'); } catch { /* validated below */ }

function startPod(name, role, skewMs, namespace) {
  const flow = [
    { id: 'cfg1', type: 'redkern-scheduler-config', timezone: 'UTC', namespace, redisMode: 'cluster', redisNodes: JSON.stringify(REDIS_NODES), stateStore: 'memory' },
    { id: 's1', type: 'redkern-scheduler', name: 'durable-soak', config: 'cfg1', coordination: 'cluster', durable: true, visibilityS: 5, schedules: [{ id: 'sec001', name: 'tick', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: '' }], wires: [['capture']] },
    { id: 'capture', type: 'helper' },
    { id: 'done', type: 'redkern-scheduler-done', scheduler: 's1', passOn: true, wires: [['out']] },
    { id: 'out', type: 'helper' }
  ];
  const child = fork(path.join(__dirname, '../support/durable-pod-process.js'), [], {
    execArgv: ['--require', path.join(__dirname, '../support/pod-preload.js')],
    env: {
      ...process.env,
      POD_HOSTNAME: name,
      POD_SKEW_MS: String(skewMs),
      POD_FLOW: JSON.stringify(flow),
      REDKERN_SCHEDULER_ROLE: role
    },
    stdio: ['ignore', 'ignore', 'inherit', 'ipc']
  });
  const pod = { name, role, child, runs: [], ready: null };
  pod.ready = new Promise((resolve, reject) => {
    child.on('message', (message) => {
      if (message.type === 'ready') resolve();
      if (message.type === 'error') reject(new Error(`${name}: ${message.message}`));
      if (message.type === 'run') pod.runs.push(message.meta);
      if (message.type === 'held') pod.held = message.meta;
    });
    child.on('exit', (code, signal) => {
      if (!pod.readyDone && code) reject(new Error(`${name} exited with code ${code}`));
      pod.exit = { code, signal };
    });
  });
  pod.ready.then(() => { pod.readyDone = true; });
  return pod;
}

async function eventually(fn, timeoutMs, message) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const result = fn();
    if (result) return result;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(message);
}

test('durable Redis Cluster: revision waiting, recovery and DLQ use one slot', async (t) => {
  if (REDIS_NODES.length < 3 || !(await redisAvailable(REDIS_NODES[0]))) {
    t.skip('Set SCH_DURABLE_REDIS_NODES to a reachable Redis Cluster');
    return;
  }
  const client = new Redis.Cluster(REDIS_NODES, { redisOptions: { maxRetriesPerRequest: 1 } });
  t.after(() => client.disconnect());
  const namespace = `durable_cluster_${Date.now()}`;
  const store = createDurableStore({
    client, namespace, nodeId: 'node1',
    visibilityMs: 1000, fireKeyTtlMs: 1000, maxHoldMs: 2000
  });
  const sid = 'job001';
  const scheduledFor = Date.now();
  await store.reconcile([{ sid, revision: 'old' }]);
  assert.equal(await store.enqueue({ sid, revision: 'new', scheduledFor, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: scheduledFor }), 'waiting_revision');
  await store.reconcile([{ sid, revision: 'new' }]);
  await store.processWaiting(sid);
  const first = (await store.claim(sid, 1))[0];
  assert.equal(JSON.parse(first.data).revision, 'new');
  await new Promise((resolve) => setTimeout(resolve, 1100));
  const retry = (await store.claim(sid, 1))[0];
  assert.equal(retry.attempts, 2);
  assert.equal(await store.deadLetter(sid, first.id, first.token, 'max_attempts'), false);
  assert.equal(await store.deadLetter(sid, retry.id, retry.token, 'max_attempts'), true);
  assert.deepEqual(await store.stats(sid), { scheduled: 0, ready: 0, processing: 0 });

  const pausedAt = Date.now();
  assert.equal(await store.enqueue({ sid, revision: 'new', scheduledFor: pausedAt, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: pausedAt }), 'queued');
  const state = `redkern:scheduler:${namespace}:{node1:${sid}}:state`;
  await client.hset(state, 'paused', '1');
  assert.deepEqual(await store.claim(sid, 1, 'new'), []);
  await client.hdel(state, 'paused');
  assert.deepEqual(await store.claim(sid, 1, 'old'), []);
  const resumed = (await store.claim(sid, 1, 'new'))[0];
  assert.equal(await store.ack(sid, resumed.id, resumed.token), true);

  const heldAt = Date.now();
  assert.equal(await store.enqueue({ sid, revision: 'future', scheduledFor: heldAt, pod: 'worker', excluded: false, trigger: 'schedule', dueAt: heldAt }), 'waiting_revision');
  await new Promise((resolve) => setTimeout(resolve, 2100));
  assert.equal((await store.processWaiting(sid))[0].expired, 1);
});

test(`durable Redis Cluster: 3 Node-RED processes, ±2 s clocks, active consumer killed during ${SOAK_S} s soak`, {
  timeout: (SOAK_S + 90) * 1000,
}, async (t) => {
  if (REDIS_NODES.length < 3 || REDIS_NODES.some((node) => !node || typeof node.host !== 'string' || !Number.isInteger(Number(node.port)))) {
    t.skip('Set SCH_DURABLE_REDIS_NODES to at least three reachable Redis Cluster nodes');
    return;
  }
  if (!(await redisAvailable(REDIS_NODES[0]))) { t.skip('Redis Cluster is not available'); return; }

  const namespace = `durable_soak_${Date.now()}`;
  const pods = [
    startPod('durable-a', 'master', -2000, namespace),
    startPod('durable-b', 'worker', 0, namespace),
    startPod('durable-c', 'worker', 2000, namespace)
  ];
  let killedPod = null;
  t.after(async () => {
    for (const pod of pods) {
      if (pod.child.exitCode === null && pod.child.signalCode === null) {
        if (pod === killedPod) continue;
        pod.child.send('stop');
      }
    }
    await Promise.all(pods.filter((pod) => pod !== killedPod).map((pod) => new Promise((resolve) => {
      if (pod.child.exitCode !== null || pod.child.signalCode !== null) return resolve();
      pod.child.once('exit', resolve);
      setTimeout(() => { if (pod.child.exitCode === null && pod.child.signalCode === null) pod.child.kill('SIGKILL'); resolve(); }, 5000).unref();
    })));
  });

  await Promise.all(pods.map((pod) => pod.ready));
  const startedAt = Date.now();
  await new Promise((resolve) => setTimeout(resolve, (SOAK_S / 2) * 1000));

  assert.ok(pods.some((pod) => pod.runs.length > 0), 'at least one process must have handled durable deliveries before failover');
  for (const pod of pods) pod.child.send('hold-next');
  const active = await eventually(() => pods.find((pod) => pod.held), 10000, 'no process received a delivery to hold');
  const held = active.held;
  for (const pod of pods) if (pod !== active) pod.child.send('release-holds');
  assert.ok(held.delivery && held.delivery.id && held.delivery.token, 'held message has durable delivery fencing metadata');
  active.child.kill('SIGKILL');
  killedPod = active;
  const killedAt = Date.now();

  const recovered = await eventually(() => {
    for (const pod of pods) {
      if (pod === active) continue;
      const retry = pod.runs.find((run) => run.scheduledForMs === held.scheduledForMs && run.delivery && run.delivery.attempt > held.delivery.attempt);
      if (retry) return { pod, retry };
    }
    return null;
  }, 20000, 'another process did not reclaim the in-flight delivery after visibility timeout');
  assert.ok(recovered.pod.runs.some((run) => run.delivery.id === held.delivery.id && run.delivery.attempt > held.delivery.attempt),
    'the same durable queue item is reclaimed with an incremented attempt');

  const elapsed = Date.now() - startedAt;
  const remainingMs = SOAK_S * 1000 - elapsed;
  if (remainingMs > 0) await new Promise((resolve) => setTimeout(resolve, remainingMs));
  for (const pod of pods) if (pod !== active) pod.child.send('stop');
  await Promise.all(pods.filter((pod) => pod !== active).map((pod) => new Promise((resolve) => pod.child.once('exit', resolve))));
  const endedAt = Date.now();

  const allRuns = pods.flatMap((pod) => pod.runs);
  const bySchedule = new Map();
  for (const run of allRuns) {
    const attempts = bySchedule.get(run.scheduledForMs) || [];
    attempts.push(run);
    bySchedule.set(run.scheduledForMs, attempts);
  }
  const unique = Array.from(bySchedule.keys()).sort((a, b) => a - b);
  const inner = unique.filter((ms) => ms > startedAt + 5000 && ms < endedAt - 5000);
  assert.ok(inner.length >= SOAK_S - 15, `completed schedule ticks: ${inner.length}`);
  for (let i = 1; i < inner.length; i++) {
    assert.equal(inner[i] - inner[i - 1], 1000, `gap after ${new Date(inner[i - 1]).toISOString()}`);
  }
  assert.ok(unique.some((ms) => ms > killedAt + 2000), 'new durable ticks continue after the process is killed');
  assert.ok(bySchedule.get(held.scheduledForMs).some((run) => run.delivery.attempt > held.delivery.attempt),
    'the held tick is delivered again after process loss');
  const lags = allRuns.map((run) => run.lagMs).sort((a, b) => a - b);
  const p99 = lags[Math.min(lags.length - 1, Math.floor(lags.length * 0.99))];
  t.diagnostic(`acked deliveries ${allRuns.length}, unique ticks ${unique.length}, killed ${active.name} (${active.role}), recovered by ${recovered.pod.name}, lag p99 ${p99} ms`);
});

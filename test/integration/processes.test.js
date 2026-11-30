'use strict';

// Acceptance (section 11): three Node-RED processes using Redis coordination, a schedule every
// second, clocks of the pods ±2 s apart: 0 duplicates and 0 gaps; killing the busiest pod does
// not stop the runs. This uses standalone Redis; SCH_SOAK_S=1000 runs the full criterion.

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { fork } = require('node:child_process');
const { redisAvailable } = require('../support/harness.js');

const SOAK_S = Number(process.env.SCH_SOAK_S || 30);
const PORT = Number(process.env.REDIS_PORT || 6379);

function startPod(name, skewMs, ns) {
  const flow = [
    { id: 'cfg1', type: 'redkern-scheduler-config', timezone: 'UTC', namespace: ns, redisMode: 'standalone', redisHost: '127.0.0.1', redisPort: PORT, redisDb: 0, stateStore: 'memory' },
    { id: 's1', type: 'redkern-scheduler', name: 'soak', config: 'cfg1', coordination: 'cluster', schedules: [{ id: 'sec001', name: 'tick', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: '' }], wires: [['out']] },
    { id: 'out', type: 'helper' }
  ];
  const child = fork(path.join(__dirname, '../support/pod-process.js'), [], {
    execArgv: ['--require', path.join(__dirname, '../support/pod-preload.js')],
    env: { ...process.env, POD_HOSTNAME: name, POD_SKEW_MS: String(skewMs), POD_FLOW: JSON.stringify(flow) },
    stdio: ['ignore', 'ignore', 'inherit', 'ipc']
  });
  const pod = { name, child, runs: [], ready: null };
  pod.ready = new Promise((resolve, reject) => {
    child.on('message', (m) => {
      if (m.type === 'ready') resolve();
      if (m.type === 'error') reject(new Error(m.message));
      if (m.type === 'run') pod.runs.push(m.meta);
    });
    child.on('exit', (code) => { if (code) reject(new Error(`${name} exited ${code}`)); });
  });
  return pod;
}

test(`3 Node-RED processes, ±2 s clocks, every second for ${SOAK_S} s, one pod killed half way`, { timeout: (SOAK_S + 60) * 1000 }, async (t) => {
  if (!(await redisAvailable({ host: '127.0.0.1', port: PORT }))) { t.skip('Redis is not available'); return; }
  const ns = `p${Date.now()}`;
  const pods = [startPod('pod-a', -2000, ns), startPod('pod-b', 0, ns), startPod('pod-c', 2000, ns)];
  await Promise.all(pods.map((p) => p.ready));
  const started = Date.now();
  await new Promise((r) => setTimeout(r, (SOAK_S / 2) * 1000));
  const active = [...pods].sort((a, b) => b.runs.length - a.runs.length)[0];
  assert.ok(active.runs.length > 0, 'at least one pod must have handled runs before failover');
  active.child.kill('SIGKILL');
  const killedAt = Date.now();
  await new Promise((r) => setTimeout(r, (SOAK_S / 2) * 1000));
  for (const p of pods) if (p !== active) p.child.send('stop');
  await new Promise((r) => setTimeout(r, 1500));

  const all = pods.flatMap((p) => p.runs.map((m) => m.scheduledForMs));
  const unique = Array.from(new Set(all)).sort((a, b) => a - b);
  assert.equal(all.length, unique.length, 'no duplicates');
  // The first and the last seconds can be partial because the pods start and stop at different times.
  const inner = unique.filter((ms) => ms > started + 3000 && ms < Date.now() - 3000);
  for (let i = 1; i < inner.length; i++) assert.equal(inner[i] - inner[i - 1], 1000, `gap after ${new Date(inner[i - 1]).toISOString()}`);
  assert.ok(inner.length >= SOAK_S - 8, `runs: ${inner.length}`);
  assert.ok(pods.some((p) => p !== active && p.runs.some((m) => m.scheduledForMs > killedAt + 2000)),
    'a surviving pod continues runs after the active pod is killed');
  const lags = pods.flatMap((p) => p.runs.map((m) => m.lagMs)).sort((a, b) => a - b);
  const p99 = lags[Math.min(lags.length - 1, Math.floor(lags.length * 0.99))];
  t.diagnostic(`runs ${unique.length}, per pod ${pods.map((p) => p.runs.length).join('/')}, killed ${active.name}, lag p99 ${p99} ms`);
  assert.ok(p99 <= 200, `SCH-NFR-2 fire lag p99 ${p99} ms`);
});

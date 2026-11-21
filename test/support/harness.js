'use strict';

// Test harness: engines, limiters and meters without a Node-RED runtime, so the cluster tests
// can run three "pods" with their own instance ids and clocks against one Redis.

const Redis = require('ioredis');
const { util } = require('@node-red/util');
const { createRegistry, createSchedulerMetrics } = require('../../lib/runtime/metrics.js');
const { createHub } = require('../../lib/runtime/hub.js');
const { createConfigRuntime } = require('../../lib/runtime/config-runtime.js');
const { createEngine } = require('../../lib/runtime/engine.js');

const SETTINGS = Object.freeze({
  tz: '', namespace: '', minIntervalS: 1, clusterMinIntervalS: 10, maxDynamicPerNode: 50, defaultMaxRunS: 3600,
  clockDriftMs: 2000, fireKeyTtlS: 600, stateGcHours: 24, stateDir: '', limitMaxQueue: 10000, meterMaxKeys: 10000
});

function quietLog(sink) {
  const log = (level) => (message, opts) => { if (sink) sink.push({ level, message: String(message && message.message ? message.message : message), key: opts && opts.key }); };
  return { error: log('error'), warn: log('warn'), info: log('info'), debug: log('debug'), dispose() {} };
}

function fakeK(logs) {
  const statuses = [];
  return {
    log: quietLog(logs),
    status: Object.assign((state, text) => statuses.push({ state, text }), { dispose() {} }),
    statuses,
    lastStatus() { return statuses[statuses.length - 1] || null; }
  };
}

const RED = {
  util,
  comms: { publish() {} },
  log: { audit() {} },
  settings: {}
};

function createPod({ pod, redis = null, namespace = 'test', state = 'memory', calendar = [], timezone = 'UTC', skewMs = 0, settings = {}, limits = [] }) {
  const registry = createRegistry();
  const metrics = createSchedulerMetrics(registry);
  const logs = [];
  const hub = createHub({ RED, instanceId: pod, metrics, registry, log: quietLog(logs) });
  const merged = { ...SETTINGS, ...settings };
  const cfg = createConfigRuntime({
    id: `cfg${pod}`.padEnd(8, '0'), timezone, namespace, calendar, windows: [], limits, state: { kind: state },
    redis, settings: merged, instanceId: pod, ioredis: Redis, log: quietLog(logs), userDir: '/tmp'
  });
  const now = () => Date.now() + skewMs;
  return {
    pod, hub, cfg, registry, logs, now, settings: merged,
    engine(nodeConfig, nodeId = 'node1', opts = {}) {
      const k = fakeK(logs);
      const sent = [];
      const config = {
        name: 'sched', schedules: [], props: [{ p: 'payload' }, { p: 'topic', vt: 'str' }], payload: '', payloadType: 'date', topic: '',
        outputMode: 'single', commandsOutput: false, outputCount: 1, coordination: 'none',
        overlap: { policy: 'allow', scope: 'schedule', maxRunS: 3600 }, misfire: { policy: 'skip', graceS: 300 },
        onStart: { enabled: false, delayS: 0.1 }, onCoordinationError: 'skip', jitterS: 0, allowDynamic: false, maxDynamic: 50,
        ...nodeConfig
      };
      const node = opts.node || { id: nodeId, z: 'flow1' };
      const engine = createEngine({ node, k, hub, cfg, settings: merged, config, RED, now: opts.now || now, random: opts.random, sendMessage: (out) => sent.push(out) });
      return { engine, k, sent, node, config };
    },
    async close() {
      await cfg.close();
      hub.close();
    }
  };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function redisAvailable(url = { host: '127.0.0.1', port: 6379 }) {
  const client = new Redis({ ...url, lazyConnect: true, maxRetriesPerRequest: 0, retryStrategy: () => null, connectTimeout: 500 });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.ping();
    return true;
  } catch {
    return false;
  } finally {
    client.disconnect();
  }
}

module.exports = { createPod, sleep, redisAvailable, fakeK, quietLog, RED, SETTINGS };

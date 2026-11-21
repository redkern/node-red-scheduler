'use strict';

// Runtime behind redkern-scheduler-config (and the implicit default without a config node,
// SCH-ARCH-2): default zone, calendar, named windows and limits, state store and optional
// Redis for the cluster (SCH-UI-27, SCH-RT-7, SCH-RT-12).

const path = require('node:path');
const { createRedisClient } = require('@redkern/node-red-kit/redis');
const { createCalendar } = require('../core/model.js');
const { normalizeWindow } = require('../core/window.js');
const { createLocalStore, createFileAdapter, createContextAdapter, createMemoryAdapter } = require('./local-store.js');
const { createRedisStore } = require('./redis-store.js');
const { createRedisGcra } = require('./gcra.js');
const { createRedisMeter } = require('./meter.js');

const NAMESPACE_RE = /^[A-Za-z0-9_.-]{1,64}$/;

/**
 * options: { id, name, timezone, namespace, calendar, windows, limits, state: { kind, contextStore },
 *   redis: null | { mode, host, port, nodes, db, tls, username, password }, settings, instanceId,
 *   ioredis, log, context, userDir }
 */
function createConfigRuntime(options) {
  const calendar = createCalendar(options.calendar);
  const windows = (options.windows || []).map((w) => ({ id: w.id, name: w.name, window: normalizeWindow(w) }));
  const limits = (options.limits || []).map((l) => ({ id: l.id, name: l.name, rate: l.rate, burst: Number(l.burst) || 1 }));
  const namespace = options.namespace || '';
  const cluster = Boolean(options.redis);
  let local;
  let localOpen;
  let redisHandle;
  let redisStore;
  let redisOpen;
  let gcra;
  let meter;

  function stateName() {
    return options.id ? options.id.replace(/[^A-Za-z0-9_-]/g, '_') : 'default';
  }

  function stateDir() {
    return options.settings.stateDir || path.join(options.userDir || '.', 'redkern-scheduler');
  }

  function localStore() {
    if (!local) {
      const kind = options.state && options.state.kind ? options.state.kind : 'file';
      const adapter = kind === 'memory'
        ? createMemoryAdapter()
        : kind === 'context'
          ? createContextAdapter({ context: options.context, key: `redkern_scheduler_${stateName()}`, store: options.state.contextStore || undefined })
          : createFileAdapter({ dir: stateDir(), name: stateName(), instanceId: options.instanceId, log: options.log });
      local = createLocalStore({ adapter, log: options.log });
      localOpen = local.open().catch((error) => {
        // Forget the failed store, so the next start creates and opens a new one.
        local = undefined;
        localOpen = undefined;
        throw error;
      });
    }
    return localOpen.then(() => local);
  }

  function redis() {
    if (!cluster) return Promise.reject(Object.assign(new Error('No cluster configured'), { code: 'SCHEDULER_NO_CLUSTER' }));
    if (!NAMESPACE_RE.test(namespace)) {
      return Promise.reject(Object.assign(new Error('Namespace is required in cluster mode'), { code: 'SCHEDULER_INVALID' }));
    }
    if (!redisHandle) {
      const r = options.redis;
      redisHandle = createRedisClient({
        ioredis: options.ioredis,
        domain: 'scheduler',
        configId: (options.id || 'default-config').replace(/[^A-Za-z0-9_-]/g, '_').padEnd(8, '0'),
        role: 'shared',
        mode: r.mode === 'cluster' ? 'cluster' : 'standalone',
        host: r.host,
        port: r.port,
        nodes: r.nodes,
        db: r.db,
        tls: r.tls ? {} : undefined,
        username: r.username || undefined,
        password: r.password || undefined,
        connectTimeout: 5000,
        commandTimeout: 2000,
        logger: options.log
      });
      redisStore = createRedisStore({ handle: redisHandle, namespace, fireKeyTtlMs: options.settings.fireKeyTtlS * 1000, log: options.log });
      gcra = createRedisGcra(redisHandle.client);
      meter = createRedisMeter(redisHandle.client);
    }
    if (!redisOpen) {
      // The first connect is awaited, but a failure does not fail the node: while Redis is
      // down the commands fail fast (no offline queue), ioredis keeps reconnecting and the
      // nodes take their "Redis is down" path (SCH-RT-9, SCH-RT-27, SCH-RT-37).
      redisOpen = redisStore.open().then(() => true, (error) => {
        options.log.warn(`Redis connect failed: ${error.message}`, { key: error.code || 'REDIS_CONNECT' });
        return false;
      });
    }
    return redisOpen.then(() => redisStore);
  }

  return {
    id: options.id || null,
    name: options.name || '',
    timezone: options.timezone || '',
    namespace,
    cluster,
    calendar,
    windows,
    limits,
    redisKey(suffix) {
      return `redkern:scheduler:${namespace}:{${suffix}}`;
    },
    store(coordination) {
      return coordination === 'cluster' ? redis() : localStore();
    },
    localStore,
    redis,
    gcra() { return redis().then(() => gcra); },
    meter() { return redis().then(() => meter); },
    get redisClient() { return redisHandle ? redisHandle.client : null; },
    /** Test connection button: PING and a probe SET in the namespace (SCH-UI-27). */
    async test() {
      await redis();
      const client = redisHandle.client;
      const pong = await client.ping();
      const key = `redkern:scheduler:${namespace}:{probe}:${options.instanceId}`;
      await client.set(key, String(Date.now()), 'PX', 10000);
      await client.del(key);
      return { ok: pong === 'PONG' };
    },
    async close() {
      const tasks = [];
      if (local) tasks.push(local.close().catch(() => {}));
      if (redisHandle) tasks.push(redisHandle.close().catch(() => redisHandle.force()));
      await Promise.all(tasks);
      local = undefined;
      localOpen = undefined;
      redisHandle = undefined;
      redisOpen = undefined;
    },
    force() {
      if (redisHandle) redisHandle.force();
    }
  };
}

module.exports = { createConfigRuntime, NAMESPACE_RE };

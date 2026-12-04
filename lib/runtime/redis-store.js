'use strict';

// Cluster state in Redis (SCH-RT-6..10, SCH-RT-14, SCH-RT-15). Every script touches keys of one
// hash tag, so it works on Redis Cluster (KIT-RDS-8). All keys that may accumulate carry a TTL,
// because the shared ElastiCache uses volatile-lru (SCH-RT-8).

const { defineScripts } = require('@redkern/node-red-kit/redis');
const { createDurableStore } = require('./durable-store.js');

const SCRIPTS = {
  schPause: {
    numberOfKeys: 1,
    lua: `
redis.call('HSET', KEYS[1], 'paused', '1', 'pausedAt', ARGV[1], 'pausedBy', ARGV[2])
if ARGV[3] == '' then redis.call('HDEL', KEYS[1], 'pausedUntil')
else redis.call('HSET', KEYS[1], 'pausedUntil', ARGV[3]) end
return 1
`
  },
  schFire: {
    numberOfKeys: 2,
    // KEYS: state hash, fire key. ARGV: pod, ttlMs, scheduledFor, excluded
    lua: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if redis.call('HGET', KEYS[1], 'paused') == '1' then
  local untilMs = tonumber(redis.call('HGET', KEYS[1], 'pausedUntil') or '0')
  if untilMs == 0 or untilMs > now then return {'paused', ''} end
  redis.call('HDEL', KEYS[1], 'paused', 'pausedUntil', 'pausedBy', 'pausedAt')
end
if ARGV[4] == '1' then return {'excluded', ''} end
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', ARGV[2]) then
  local last = tonumber(redis.call('HGET', KEYS[1], 'lastScheduledFor') or '0')
  if tonumber(ARGV[3]) > last then redis.call('HSET', KEYS[1], 'lastScheduledFor', ARGV[3]) end
  redis.call('HSET', KEYS[1], 'lastFiredAt', now, 'lastPod', ARGV[1], 'touchedAt', now)
  return {'fired', ARGV[1]}
end
return {'duplicate', redis.call('GET', KEYS[2]) or ''}
`
  },
  schAcquire: {
    numberOfKeys: 1,
    // KEYS: lease. ARGV: runId, pod, startedAt, maxRunMs, scheduleId
    lua: `
if redis.call('EXISTS', KEYS[1]) == 1 then return {0, redis.call('HGET', KEYS[1], 'runId') or ''} end
redis.call('HSET', KEYS[1], 'runId', ARGV[1], 'pod', ARGV[2], 'startedAt', ARGV[3], 'maxRunMs', ARGV[4], 'schedule', ARGV[5])
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return {1, ARGV[1]}
`
  },
  schRelease: {
    numberOfKeys: 2,
    // KEYS: lease, release marker. ARGV: runId, markerTtlMs, force
    lua: `
local runId = redis.call('HGET', KEYS[1], 'runId')
if not runId then return {0, '', '', ''} end
if ARGV[3] ~= '1' and runId ~= ARGV[1] then return {0, runId, '', ''} end
local startedAt = redis.call('HGET', KEYS[1], 'startedAt') or ''
local schedule = redis.call('HGET', KEYS[1], 'schedule') or ''
redis.call('DEL', KEYS[1])
redis.call('SET', KEYS[2], runId, 'PX', ARGV[2])
return {1, runId, startedAt, schedule}
`
  },
  schGcLock: {
    numberOfKeys: 1,
    lua: `
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then return 1 end
return 0
`
  }
};

function createRedisStore({ handle, namespace, fireKeyTtlMs, log, nowFn = () => Date.now() }) {
  const client = handle.client;
  defineScripts(client, SCRIPTS);
  const base = `redkern:scheduler:${namespace}`;
  const tag = (nodeId, sid) => `${base}:{${nodeId}:${sid}}`;
  const nodeTag = (nodeId) => `${base}:{${nodeId}}`;
  const leaseKey = (nodeId, scope) => (scope === 'node' ? `${nodeTag(nodeId)}:run:node` : `${tag(nodeId, scope)}:run`);
  const releasedKey = (nodeId, scope) => (scope === 'node' ? `${nodeTag(nodeId)}:released:node` : `${tag(nodeId, scope)}:released`);
  const indexKey = `${base}:{index}`;

  function decodeState(hash) {
    const out = {};
    for (const [k, v] of Object.entries(hash)) { // hgetall returns {} for a missing key
      if (k === 'paused') out.paused = v === '1';
      else if (['pausedUntil', 'pausedAt', 'lastFiredAt', 'lastScheduledFor', 'touchedAt'].includes(k)) out[k] = Number(v);
      else out[k] = v;
    }
    return out;
  }

  return {
    kind: 'redis',
    cluster: true,
    locked: false,
    namespace,
    async open() {
      await handle.connect();
    },
    durable(nodeId, visibilityMs, maxHoldMs = 86400000) {
      return createDurableStore({ client, namespace, nodeId, visibilityMs, fireKeyTtlMs, maxHoldMs });
    },
    async getSchedule(nodeId, sid) {
      const state = decodeState(await client.hgetall(`${tag(nodeId, sid)}:state`));
      if (state.paused && state.pausedUntil && state.pausedUntil <= nowFn()) {
        delete state.paused; delete state.pausedUntil; delete state.pausedBy; delete state.pausedAt;
      }
      return state;
    },
    async touch(nodeId, sid) {
      await client.hset(`${tag(nodeId, sid)}:state`, 'touchedAt', nowFn());
      await client.sadd(indexKey, `${nodeId}:${sid}`);
    },
    async fire({ nodeId, sid, scheduledFor, pod, excluded }) {
      const [outcome, owner] = await client.schFire(`${tag(nodeId, sid)}:state`, `${tag(nodeId, sid)}:fire:${scheduledFor}`,
        pod, fireKeyTtlMs, scheduledFor, excluded ? '1' : '0');
      return { outcome, owner };
    },
    async recordOutcome(nodeId, sid, patch) {
      const flat = [];
      for (const [k, v] of Object.entries(patch)) flat.push(k, v === null || v === undefined ? '' : String(v));
      if (flat.length) await client.hset(`${tag(nodeId, sid)}:state`, ...flat);
    },
    async pause(nodeId, sid, { until, by }) {
      const key = `${tag(nodeId, sid)}:state`;
      await client.schPause(key, nowFn(), by || '', until || '');
      await client.sadd(indexKey, `${nodeId}:${sid}`);
    },
    async resume(nodeId, sid) {
      const removed = await client.hdel(`${tag(nodeId, sid)}:state`, 'paused', 'pausedUntil', 'pausedBy', 'pausedAt');
      return removed > 0;
    },
    async acquireLease(nodeId, scope, lease) {
      const [ok, current] = await client.schAcquire(leaseKey(nodeId, scope), lease.runId, lease.pod, lease.startedAt, lease.maxRunMs, lease.scheduleId || '');
      return { acquired: Number(ok) === 1, current: Number(ok) === 1 ? null : { runId: current } };
    },
    async getLease(nodeId, scope) {
      const key = leaseKey(nodeId, scope);
      const [hash, ttl] = await Promise.all([client.hgetall(key), client.pttl(key)]);
      if (!hash || !hash.runId) return null;
      return { runId: hash.runId, pod: hash.pod, startedAt: Number(hash.startedAt), maxRunMs: Number(hash.maxRunMs), scheduleId: hash.schedule, expiresAt: nowFn() + Math.max(0, Number(ttl)) };
    },
    async releaseLease(nodeId, scope, runId) {
      const [ok, , startedAt, scheduleId] = await client.schRelease(leaseKey(nodeId, scope), releasedKey(nodeId, scope), runId, fireKeyTtlMs, '0');
      return { released: Number(ok) === 1, lease: Number(ok) === 1 ? { runId, startedAt: Number(startedAt), scheduleId } : null };
    },
    async forceRelease(nodeId, scope) {
      const [ok, runId, startedAt, scheduleId] = await client.schRelease(leaseKey(nodeId, scope), releasedKey(nodeId, scope), '', fireKeyTtlMs, '1');
      return Number(ok) === 1 ? { runId, startedAt: Number(startedAt), scheduleId } : null;
    },
    async wasReleased(nodeId, scope, runId) {
      return (await client.get(releasedKey(nodeId, scope))) === runId;
    },
    async listDynamic(nodeId) {
      const hash = await client.hgetall(`${nodeTag(nodeId)}:dynamic`);
      const out = [];
      for (const value of Object.values(hash)) {
        try { out.push(JSON.parse(value)); } catch { log.warn('Skipped a malformed dynamic schedule', { key: 'DYNAMIC_MALFORMED' }); }
      }
      return out;
    },
    async addDynamic(nodeId, entry) {
      await client.hset(`${nodeTag(nodeId)}:dynamic`, entry.spec.id, JSON.stringify(entry));
    },
    async removeDynamic(nodeId, sid) {
      const removed = await client.hdel(`${nodeTag(nodeId)}:dynamic`, sid);
      await client.del(`${tag(nodeId, sid)}:state`);
      await client.srem(indexKey, `${nodeId}:${sid}`);
      return removed > 0;
    },
    async gc(known, gcMs, pod) {
      const locked = await client.schGcLock(`${base}:{gc}:lock`, pod, Math.min(gcMs, 3600000));
      if (Number(locked) !== 1) return 0;
      let removed = 0;
      for (const member of await client.smembers(indexKey)) {
        if (known.has(member)) continue;
        const sep = member.indexOf(':');
        const key = `${tag(member.slice(0, sep), member.slice(sep + 1))}:state`;
        const touchedAt = Number(await client.hget(key, 'touchedAt') || 0);
        if (touchedAt < nowFn() - gcMs) {
          await client.del(key);
          await client.srem(indexKey, member);
          removed++;
        }
      }
      return removed;
    },
    async flush() {},
    async close() {}
  };
}

module.exports = { createRedisStore, SCRIPTS };

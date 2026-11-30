'use strict';

const { createCoord, defineScripts } = require('@redkern/node-red-kit/redis');
const initialized = new WeakSet();

const SCRIPTS = {
  schDurableEnqueue: {
    numberOfKeys: 3,
    lua: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expected = {
  {KEYS[1], 'hash'}, {KEYS[2], 'string'},
  {KEYS[3] .. ':meta', 'hash'}, {KEYS[3] .. ':data', 'hash'},
  {KEYS[3] .. ':due', 'zset'}, {KEYS[3] .. ':control', 'string'}
}
for _, item in ipairs(expected) do
  local kind = redis.call('TYPE', item[1]).ok
  if kind ~= 'none' and kind ~= item[2] then return redis.error_reply('DURABLE_WRONGTYPE') end
end
if redis.call('GET', KEYS[3] .. ':control') ~= ARGV[7] then return 'removed' end
if redis.call('HGET', KEYS[1], 'paused') == '1' then
  local untilMs = tonumber(redis.call('HGET', KEYS[1], 'pausedUntil') or '0')
  if untilMs == 0 or untilMs > now then return 'paused' end
  redis.call('HDEL', KEYS[1], 'paused', 'pausedUntil', 'pausedBy', 'pausedAt')
end
if ARGV[4] == '1' then return 'excluded' end
if redis.call('EXISTS', KEYS[2]) == 1 then return 'duplicate' end
local id = ARGV[3]
if redis.call('HEXISTS', KEYS[3] .. ':meta', id) == 1 then return 'duplicate' end
redis.call('HSET', KEYS[3] .. ':meta', id, cjson.encode({tags = {}, attempts = 0}))
redis.call('HSET', KEYS[3] .. ':data', id, ARGV[5])
redis.call('ZADD', KEYS[3] .. ':due', ARGV[6], id)
redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2])
local last = tonumber(redis.call('HGET', KEYS[1], 'lastScheduledFor') or '0')
if tonumber(id) > last then redis.call('HSET', KEYS[1], 'lastScheduledFor', id) end
redis.call('HSET', KEYS[1], 'touchedAt', now)
return 'queued'
`
  },
  schDurableCancel: {
    numberOfKeys: 1,
    lua: `
redis.call('SET', KEYS[1] .. ':control', 'removed')
return redis.call('DEL', KEYS[1] .. ':due', KEYS[1] .. ':proc', KEYS[1] .. ':data', KEYS[1] .. ':meta')
`
  }
};

function createDurableStore({ client, namespace, nodeId, visibilityMs, fireKeyTtlMs }) {
  if (!initialized.has(client)) {
    defineScripts(client, SCRIPTS);
    initialized.add(client);
  }
  const coord = createCoord(client);
  const base = `redkern:scheduler:${namespace}`;
  const index = `${base}:{${nodeId}}:delivery:index`;
  const tag = (sid) => `${base}:{${nodeId}:${sid}}`;
  const queueKey = (sid) => `${tag(sid)}:delivery`;
  const queue = (sid) => coord.delayedQueue(queueKey(sid), { visibilityMs });
  const cancel = async (sid) => Number(await client.schDurableCancel(queueKey(sid))) > 0;

  return {
    async enqueue({ sid, revision, scheduledFor, pod, excluded, trigger, dueAt }) {
      const data = JSON.stringify({ scheduledFor, trigger });
      return client.schDurableEnqueue(
        `${tag(sid)}:state`, `${tag(sid)}:fire:${scheduledFor}`, queueKey(sid),
        pod, fireKeyTtlMs, scheduledFor, excluded ? '1' : '0', data, dueAt, revision
      );
    },
    claim(sid, count) { return queue(sid).claim(count); },
    ack(sid, id, token) { return queue(sid).ack(id, token); },
    stats(sid) { return queue(sid).stats(); },
    async list() { return client.smembers(index); },
    async reconcile(schedules) {
      const active = new Set(schedules.map(({ sid }) => sid));
      for (const { sid, revision } of schedules) {
        await client.sadd(index, sid);
        await client.set(`${queueKey(sid)}:control`, revision);
      }
      const cancelled = [];
      for (const sid of await client.smembers(index)) {
        if (!active.has(sid) && await cancel(sid)) cancelled.push(sid);
      }
      return cancelled;
    },
    cancel,
    async isActive(sid, revision) { return await client.get(`${queueKey(sid)}:control`) === revision; }
  };
}

module.exports = { createDurableStore };

'use strict';

const { createCoord, defineScripts, queueScriptLibrary } = require('@redkern/node-red-kit/redis');
const initialized = new WeakSet();

const SCRIPTS = {
  schDurableEnqueue: {
    numberOfKeys: 3,
    lua: `${queueScriptLibrary}
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local ttl = tonumber(ARGV[2])
local hold = tonumber(ARGV[8])
local scheduled = tonumber(ARGV[3])
local due = tonumber(ARGV[6])
if not ttl or not hold or not scheduled or not due or ttl ~= ttl or hold ~= hold or scheduled ~= scheduled or due ~= due
  or ttl < 1 or hold < 1 or ttl ~= math.floor(ttl) or hold ~= math.floor(hold)
  or scheduled < 0 or scheduled ~= math.floor(scheduled) or due < 0 or due ~= math.floor(due)
  or due > 9007199254740991 or ttl > 9007199254740991 - now or scheduled > 9007199254740991 - hold then
  return redis.error_reply('DURABLE_INVALID_TIME')
end
local expected = {
  {KEYS[1], 'hash'}, {KEYS[2], 'string'},
  {KEYS[3] .. ':control', 'string'},
  {KEYS[3] .. ':generation', 'string'},
  {KEYS[3] .. ':waiting:revisions', 'set'}, {KEYS[3] .. ':waiting:' .. ARGV[7], 'hash'},
  {KEYS[3] .. ':waiting:due:' .. ARGV[7], 'zset'}
}
for _, item in ipairs(expected) do
  local kind = redis.call('TYPE', item[1]).ok
  if kind ~= 'none' and kind ~= item[2] then return redis.error_reply('DURABLE_WRONGTYPE') end
end
if not q_valid_types(KEYS[3]) then return redis.error_reply('DURABLE_WRONGTYPE') end
local control = redis.call('GET', KEYS[3] .. ':control')
if control == 'removed' then return 'removed' end
local generation = tonumber(redis.call('GET', KEYS[3] .. ':generation') or '0')
if not generation or generation ~= generation or generation < 0 or generation > 9007199254740991 or generation ~= math.floor(generation) then
  return redis.error_reply('DURABLE_GENERATION_INVALID')
end
if redis.call('HGET', KEYS[1], 'paused') == '1' then
  local untilMs = tonumber(redis.call('HGET', KEYS[1], 'pausedUntil') or '0')
  if not untilMs or untilMs ~= untilMs or untilMs < 0 or untilMs > 9007199254740991 then
    return redis.error_reply('DURABLE_PAUSE_INVALID')
  end
  if untilMs == 0 or untilMs > now then return 'paused' end
  redis.call('HDEL', KEYS[1], 'paused', 'pausedUntil', 'pausedBy', 'pausedAt')
end
if ARGV[4] == '1' then return 'excluded' end
local last = tonumber(redis.call('HGET', KEYS[1], 'lastScheduledFor') or '0')
if tonumber(ARGV[3]) < last - tonumber(ARGV[8]) then return 'too_old' end
if tonumber(ARGV[3]) + tonumber(ARGV[8]) <= now then return 'too_old' end
local id = ARGV[3]
local fireRevision = redis.call('GET', KEYS[2])
local marker = ARGV[7] .. ':' .. generation
if fireRevision == marker then return 'duplicate' end
if control ~= ARGV[7] or q_exists(KEYS[3], id) then
  local waiting = KEYS[3] .. ':waiting:' .. ARGV[7]
  local field = id .. ':' .. generation
  local value = cjson.encode({data = ARGV[5], dueAt = due, holdUntil = scheduled + hold, pod = ARGV[1], attempts = 0, generation = generation})
  if redis.call('HSETNX', waiting, field, value) == 0 then return 'duplicate' end
  redis.call('ZADD', KEYS[3] .. ':waiting:due:' .. ARGV[7], scheduled + hold, field)
  redis.call('SADD', KEYS[3] .. ':waiting:revisions', ARGV[7])
  return 'waiting_revision'
end
q_put_untagged(KEYS[3], id, ARGV[5], due, 0)
redis.call('SET', KEYS[2], marker, 'PX', ARGV[2])
if tonumber(id) > last then redis.call('HSET', KEYS[1], 'lastScheduledFor', id) end
redis.call('HSET', KEYS[1], 'touchedAt', now)
return 'queued'
`
  },
  schDurablePromote: {
    numberOfKeys: 1,
    lua: `${queueScriptLibrary}
local base = KEYS[1]
local tag = string.gsub(base, ':delivery$', '')
local waiting = base .. ':waiting:' .. ARGV[1]
local waitingDue = base .. ':waiting:due:' .. ARGV[1]
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local ttl = tonumber(ARGV[3])
if not ttl or ttl < 1 or ttl > 9007199254740991 - now then
  return redis.error_reply('DURABLE_INVALID_TIME')
end
local state = tag .. ':state'
local expected = {
  {waiting, 'hash'}, {waitingDue, 'zset'}, {base .. ':waiting:revisions', 'set'},
  {base .. ':dlq', 'hash'}, {state, 'hash'}, {base .. ':control', 'string'},
  {base .. ':generation', 'string'}
}
for _, item in ipairs(expected) do
  local kind = redis.call('TYPE', item[1]).ok
  if kind ~= 'none' and kind ~= item[2] then return redis.error_reply('DURABLE_WRONGTYPE') end
end
if not q_valid_types(base) then return redis.error_reply('DURABLE_WRONGTYPE') end
local active = redis.call('GET', base .. ':control') == ARGV[1]
local generation = tonumber(redis.call('GET', base .. ':generation') or '0')
if not generation or generation ~= generation or generation < 0 or generation > 9007199254740991 or generation ~= math.floor(generation) then
  return redis.error_reply('DURABLE_GENERATION_INVALID')
end
local last = tonumber(redis.call('HGET', state, 'lastScheduledFor') or '0')
if not last or last ~= last or math.abs(last) > 9007199254740991 then return redis.error_reply('DURABLE_WATERMARK_INVALID') end
local paused = redis.call('HGET', state, 'paused') == '1'
local clearPause = false
if paused then
  local untilMs = tonumber(redis.call('HGET', state, 'pausedUntil') or '0')
  if not untilMs or untilMs ~= untilMs or untilMs < 0 or untilMs > 9007199254740991 then
    return redis.error_reply('DURABLE_PAUSE_INVALID')
  end
  if untilMs > 0 and untilMs <= now then
    clearPause = true
    paused = false
  end
end
local ids = redis.call('ZRANGE', waitingDue, 0, 99)
local expired, promoted, removed = 0, 0, 0
local values = {}
for _, field in ipairs(ids) do
  local id, fieldGeneration = string.match(field, '^(%d+):(%d+)$')
  if not id then return redis.error_reply('DURABLE_WAITING_DATA_INVALID') end
  local raw = redis.call('HGET', waiting, field)
  if not raw then return redis.error_reply('DURABLE_WAITING_DATA_MISSING') end
  local ok, value = pcall(cjson.decode, raw)
  if not ok or type(value) ~= 'table' or type(value.data) ~= 'string'
    or type(value.pod) ~= 'string' or type(value.dueAt) ~= 'number' or value.dueAt ~= value.dueAt
    or math.abs(value.dueAt) > 9007199254740991
    or type(value.holdUntil) ~= 'number' or value.holdUntil ~= value.holdUntil or math.abs(value.holdUntil) > 9007199254740991
    or type(value.generation) ~= 'number' or value.generation ~= tonumber(fieldGeneration)
    or not tonumber(id) or tonumber(id) > 9007199254740991
    or (value.attempts ~= nil and (type(value.attempts) ~= 'number' or value.attempts ~= value.attempts
      or value.attempts < 0 or value.attempts > 9007199254740991 or value.attempts ~= math.floor(value.attempts))) then
    return redis.error_reply('DURABLE_WAITING_DATA_INVALID')
  end
  local kind = redis.call('TYPE', tag .. ':fire:' .. id).ok
  if kind ~= 'none' and kind ~= 'string' then return redis.error_reply('DURABLE_WRONGTYPE') end
  values[field] = value
end
if clearPause then redis.call('HDEL', state, 'paused', 'pausedUntil', 'pausedBy', 'pausedAt') end
for _, field in ipairs(ids) do
  local id = string.match(field, '^(%d+):%d+$')
  local value = values[field]
  if value.generation ~= generation or value.holdUntil <= now then
    local reason = value.generation ~= generation and 'schedule_removed' or 'hold_expired'
    redis.call('HSET', base .. ':dlq', id .. ':' .. reason .. ':' .. ARGV[1] .. ':' .. value.generation, cjson.encode({
      id = id, data = value.data, revision = ARGV[1], attempts = value.attempts or 0, reason = reason, failedAt = now
    }))
    redis.call('HDEL', waiting, field)
    redis.call('ZREM', waitingDue, field)
    if reason == 'hold_expired' then expired = expired + 1 else removed = removed + 1 end
  elseif active and not paused then
    local fire = tag .. ':fire:' .. id
    local queued = q_exists(base, id)
    if not queued then
      q_put_untagged(base, id, value.data, value.dueAt, value.attempts or 0)
      redis.call('SET', fire, ARGV[1] .. ':' .. generation, 'PX', ARGV[3])
      if tonumber(id) > last then
        last = tonumber(id)
        redis.call('HSET', state, 'lastScheduledFor', id)
      end
      redis.call('HSET', state, 'touchedAt', now)
      promoted = promoted + 1
    end
    if not queued then
      redis.call('HDEL', waiting, field)
      redis.call('ZREM', waitingDue, field)
    end
  end
end
if redis.call('HLEN', waiting) == 0 then redis.call('SREM', base .. ':waiting:revisions', ARGV[1]) end
return {promoted, expired, removed}
`
  },
  schDurableCancel: {
    numberOfKeys: 1,
    lua: `${queueScriptLibrary}
local control = redis.call('GET', KEYS[1] .. ':control')
if control ~= 'removed' then redis.call('INCR', KEYS[1] .. ':generation') end
redis.call('SET', KEYS[1] .. ':control', 'removed')
return q_clear_untagged(KEYS[1])
`
  },
  schDurableDeadLetter: {
    numberOfKeys: 1,
    lua: `${queueScriptLibrary}
local base = KEYS[1]
local dlq = base .. ':dlq'
local kind = redis.call('TYPE', dlq).ok
if kind ~= 'none' and kind ~= 'hash' then return redis.error_reply('DURABLE_DLQ_WRONGTYPE') end
if not q_valid_types(base) then return redis.error_reply('DURABLE_WRONGTYPE') end
local item = q_claimed(base, ARGV[1], ARGV[2])
if not item then return 0 end
if not item.untagged then return redis.error_reply('DURABLE_QUEUE_TAGGED') end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('HSET', dlq, ARGV[1] .. ':' .. ARGV[2], cjson.encode({
  id = ARGV[1], token = ARGV[2], data = item.data or cjson.null,
  attempts = ARGV[3] == 'max_attempts' and item.attempts - 1 or item.attempts, reason = ARGV[3], failedAt = now
}))
q_remove(base, ARGV[1])
return 1
`
  },
  schDurableHold: {
    numberOfKeys: 1,
    lua: `${queueScriptLibrary}
local base = KEYS[1]
local waiting = base .. ':waiting:' .. ARGV[3]
local waitingDue = base .. ':waiting:due:' .. ARGV[3]
local revisions = base .. ':waiting:revisions'
local expected = {{waiting, 'hash'}, {waitingDue, 'zset'}, {revisions, 'set'}, {base .. ':generation', 'string'}}
for _, item in ipairs(expected) do
  local kind = redis.call('TYPE', item[1]).ok
  if kind ~= 'none' and kind ~= item[2] then return redis.error_reply('DURABLE_WRONGTYPE') end
end
if not q_valid_types(base) then return redis.error_reply('DURABLE_WRONGTYPE') end
local item = q_claimed(base, ARGV[1], ARGV[2])
if not item then return 0 end
if not item.untagged then return redis.error_reply('DURABLE_QUEUE_TAGGED') end
local data = item.data
if not data then return redis.error_reply('DURABLE_WAITING_DATA_MISSING') end
local id, due, holdUntil = tonumber(ARGV[1]), tonumber(ARGV[4]), tonumber(ARGV[6])
if not id or not due or not holdUntil or type(item.attempts) ~= 'number' or item.attempts < 1 then
  return redis.error_reply('DURABLE_WAITING_DATA_INVALID')
end
local attempts = item.attempts - 1
local generation = tonumber(redis.call('GET', base .. ':generation') or '0')
if not generation or generation ~= generation or generation < 0 or generation > 9007199254740991 or generation ~= math.floor(generation) then
  return redis.error_reply('DURABLE_GENERATION_INVALID')
end
local field = ARGV[1] .. ':' .. generation
local existing = redis.call('HGET', waiting, field)
if existing then
  local ok, value = pcall(cjson.decode, existing)
  if not ok or type(value) ~= 'table' or value.data ~= data
    or type(value.attempts) ~= 'number' then
    return redis.error_reply('DURABLE_WAITING_CONFLICT')
  end
  attempts = math.max(attempts, value.attempts)
end
local value = cjson.encode({data = data, dueAt = due, holdUntil = holdUntil, pod = ARGV[5], attempts = attempts, held = true, generation = generation})
redis.call('HSET', waiting, field, value)
redis.call('ZADD', waitingDue, holdUntil, field)
redis.call('SADD', revisions, ARGV[3])
q_remove(base, ARGV[1])
return 1
`
  },
  schDurableClaim: {
    numberOfKeys: 3,
    lua: `${queueScriptLibrary}
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if ARGV[3] ~= '' and redis.call('GET', KEYS[3]) ~= ARGV[3] then return {} end
if redis.call('HGET', KEYS[2], 'paused') == '1' then
  local untilMs = tonumber(redis.call('HGET', KEYS[2], 'pausedUntil') or '0')
  if not untilMs or untilMs ~= untilMs or untilMs < 0 or untilMs > 9007199254740991 then
    return redis.error_reply('DURABLE_PAUSE_INVALID')
  end
  if untilMs == 0 or untilMs > now then return {} end
end
return q_claim(KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2]), now)
`
  },
  schDurableRetired: {
    numberOfKeys: 1,
    lua: `
return (redis.call('GET', KEYS[1] .. ':control') == 'removed'
  and redis.call('SCARD', KEYS[1] .. ':waiting:revisions') == 0) and 1 or 0
`
  }
};

function createDurableStore({ client, namespace, nodeId, visibilityMs, fireKeyTtlMs, maxHoldMs = 86400000 }) {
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
  const ttl = Math.max(fireKeyTtlMs, maxHoldMs);

  return {
    async enqueue({ sid, revision, scheduledFor, pod, excluded, trigger, dueAt }) {
      const data = JSON.stringify({ scheduledFor, trigger, revision, holdUntil: scheduledFor + maxHoldMs });
      await client.sadd(index, sid);
      return client.schDurableEnqueue(
        `${tag(sid)}:state`, `${tag(sid)}:fire:${scheduledFor}`, queueKey(sid),
        pod, ttl, scheduledFor, excluded ? '1' : '0', data, dueAt, revision, maxHoldMs
      );
    },
    async claim(sid, count, revision = '') {
      const rows = await client.schDurableClaim(queueKey(sid), `${tag(sid)}:state`, `${queueKey(sid)}:control`, count, visibilityMs, revision);
      return rows.map(([id, data, token, attempts, dueAt]) => ({ id, data, token, attempts, dueAt: Number(dueAt) }));
    },
    ack(sid, id, token) { return queue(sid).ack(id, token); },
    extend(sid, id, token, ms) { return queue(sid).extend(id, token, ms); },
    async deadLetter(sid, id, token, reason) {
      return await client.schDurableDeadLetter(queueKey(sid), id, token, reason) === 1;
    },
    async hold(sid, item, revision, pod) {
      const { holdUntil } = JSON.parse(item.data);
      return await client.schDurableHold(queueKey(sid), item.id, item.token, revision, item.dueAt, pod, holdUntil) === 1;
    },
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
        if (!active.has(sid) && await client.exists(`${queueKey(sid)}:control`) && await cancel(sid)) cancelled.push(sid);
      }
      return cancelled;
    },
    cancel,
    async isActive(sid, revision) { return await client.get(`${queueKey(sid)}:control`) === revision; },
    async isRetired(sid) { return await client.schDurableRetired(queueKey(sid)) === 1; },
    async processWaiting(sid) {
      const base = queueKey(sid);
      const results = [];
      for (const revision of await client.smembers(`${base}:waiting:revisions`)) {
        const [, expired, removed] = await client.schDurablePromote(base, revision, maxHoldMs, ttl);
        if (expired || removed) results.push({ sid, revision, expired, removed });
      }
      return results;
    }
  };
}

module.exports = { createDurableStore };

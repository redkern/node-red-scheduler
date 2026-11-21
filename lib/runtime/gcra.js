'use strict';

// GCRA for redkern-scheduler-limit (SCH-RT-21..28). One key per limit holds the theoretical
// arrival time (TAT); the reservation returns how long the pod has to hold the message.

const { createHash } = require('node:crypto');
const { defineScripts } = require('@redkern/node-red-kit/redis');

const PERIOD_MS = Object.freeze({ s: 1000, m: 60000, h: 3600000, d: 86400000 });

const SCRIPTS = {
  schGcra: {
    numberOfKeys: 1,
    // ARGV: intervalMs, burst, maxWaitMs. Returns {1, waitMs} or {0, waitMs}.
    lua: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
local T = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local maxWait = tonumber(ARGV[3])
if not T or T <= 0 or not burst or burst < 1 then return redis.error_reply('INVALID_GCRA_CONFIG') end
local tau = T * (burst - 1)
local tat = tonumber(redis.call('GET', KEYS[1]) or '0')
if tat < now then tat = now end
local wait = tat - tau - now
if wait < 0 then wait = 0 end
if wait > maxWait then return {0, tostring(wait)} end
local nextTat = tat + T
redis.call('SET', KEYS[1], string.format('%.3f', nextTat), 'PX', math.ceil(nextTat - now + T))
return {1, tostring(wait)}
`
  }
};

function intervalMs(rate) {
  const value = Number(rate && rate.value);
  const per = PERIOD_MS[rate && rate.per];
  if (!(value > 0) || !per) return null;
  return per / value;
}

/** In-memory GCRA: the per-pod limit (coordination none) and the degraded fallback. */
function createLocalGcra(now = () => Date.now()) {
  const tats = new Map();
  return {
    reserve(key, T, burst, maxWaitMs) {
      const t = now();
      const tau = T * (burst - 1);
      let tat = tats.get(key) || 0;
      if (tat < t) tat = t;
      const wait = Math.max(0, tat - tau - t);
      if (wait > maxWaitMs) return { ok: false, waitMs: wait };
      tats.set(key, tat + T);
      if (tats.size > 10000) {
        for (const [k, v] of tats) if (v < t) tats.delete(k);
      }
      return { ok: true, waitMs: wait };
    },
    size() { return tats.size; }
  };
}

function createRedisGcra(client) {
  defineScripts(client, SCRIPTS);
  return {
    async reserve(key, T, burst, maxWaitMs) {
      const [ok, wait] = await client.schGcra(key, T, burst, Math.max(0, maxWaitMs));
      return { ok: Number(ok) === 1, waitMs: Number(wait) };
    }
  };
}

/** 16 hex characters of sha1: the per-key value can be a rider id, so it never appears raw (SCH-MSG-10). */
function keyHash(value) {
  return createHash('sha1').update(String(value)).digest('hex').slice(0, 16);
}

module.exports = { createLocalGcra, createRedisGcra, intervalMs, keyHash, PERIOD_MS, SCRIPTS };

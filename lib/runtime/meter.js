'use strict';

// Sliding-window counters for redkern-scheduler-meter (SCH-RT-31..37).

const { defineScripts } = require('@redkern/node-red-kit/redis');

const UNIT_MS = Object.freeze({ s: 1000, m: 60000, h: 3600000 });
const MAX_CELLS = 600;

/** Cell is 1 s for windows up to 10 min, otherwise window / 600 (SCH-RT-31). */
function geometry(window) {
  const windowMs = window.value * UNIT_MS[window.unit];
  const cellMs = windowMs <= 600000 ? 1000 : Math.ceil(windowMs / MAX_CELLS / 1000) * 1000;
  return { windowMs, cellMs, cells: Math.max(1, Math.round(windowMs / cellMs)) };
}

/** Ring buffer of closed cells with an incrementally maintained sum. */
function createBuffer(cells) {
  const ring = new Array(cells).fill(0);
  let head = 0;
  let sum = 0;
  let current = 0;
  let filled = 0;
  return {
    add(n = 1) { current += n; },
    /** Closes `steps` cells; extra steps after a late timer are zero cells (SCH-RT-32). */
    shift(steps = 1) {
      for (let i = 0; i < Math.min(steps, cells + 1); i++) {
        const value = i === 0 ? current : 0;
        sum -= ring[head];
        ring[head] = value;
        sum += value;
        head = (head + 1) % cells;
        filled = Math.min(cells, filled + 1);
      }
      current = 0;
    },
    get sum() { return sum; },
    get pending() { return current; },
    get filled() { return filled; },
    reset() { ring.fill(0); sum = 0; current = 0; filled = 0; head = 0; }
  };
}

const SCRIPTS = {
  schMeter: {
    numberOfKeys: 1,
    // ARGV: cellMs, cells, count, reportEveryMs, ttlMs. Returns {sum, reporter, nowMs}.
    lua: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cellMs = tonumber(ARGV[1])
local cells = tonumber(ARGV[2])
local count = tonumber(ARGV[3])
local cell = math.floor(now / cellMs)
if count > 0 then redis.call('HINCRBY', KEYS[1], 'c' .. cell, count) end
local sum = 0
local fields = redis.call('HKEYS', KEYS[1])
for i = 1, #fields do
  local f = fields[i]
  if string.sub(f, 1, 1) == 'c' then
    local idx = tonumber(string.sub(f, 2))
    if idx <= cell - cells - 1 then
      redis.call('HDEL', KEYS[1], f)
    elseif idx < cell then
      sum = sum + tonumber(redis.call('HGET', KEYS[1], f))
    end
  end
end
local period = math.floor(now / tonumber(ARGV[4]))
local reporter = 0
local last = tonumber(redis.call('HGET', KEYS[1], 'rp') or '-1')
if period > last then
  redis.call('HSET', KEYS[1], 'rp', period)
  reporter = 1
end
redis.call('PEXPIRE', KEYS[1], ARGV[5])
return {sum, reporter, now}
`
  }
};

function createRedisMeter(client) {
  defineScripts(client, SCRIPTS);
  return {
    async tick(key, { cellMs, cells, count, reportEveryMs }) {
      const [sum, reporter, now] = await client.schMeter(key, cellMs, cells, count, reportEveryMs, cells * cellMs + 2 * cellMs);
      return { sum: Number(sum), reporter: Number(reporter) === 1, now: Number(now) };
    },
    async reset(key) {
      await client.del(key);
    }
  };
}

module.exports = { geometry, createBuffer, createRedisMeter, UNIT_MS, SCRIPTS };

'use strict';

// redkern-scheduler-limit: GCRA rate limit shared by all pods through Redis (SCH-RT-21..30).

const { createLocalGcra, intervalMs, keyHash } = require('./gcra.js');

const BACKOFF_MIN_MS = 500;
const BACKOFF_MAX_MS = 5000;

/**
 * deps: { node, k, hub, cfg, config, RED, settings, now }
 * config: { name, limit, rate, burst, by, keyProperty, coordination, onLimit, limitedOutput, onCoordinationError, localRate }
 */
function createLimiter(deps) {
  const { node, k, hub, cfg, config, RED } = deps;
  const now = deps.now || (() => Date.now());
  const nodeLabel = config.name || node.id;
  const named = config.limit ? cfg.limits.find((l) => l.name === config.limit || l.id === config.limit) : null;
  const rate = named ? named.rate : config.rate;
  const burst = named ? named.burst : config.burst;
  const limitName = named ? named.name : node.id;
  const T = intervalMs(rate);
  const localT = config.localRate ? intervalMs(config.localRate) : null;
  const maxWaitMs = config.onLimit.policy === 'reject' ? 0 : config.onLimit.maxWaitS * 1000;
  const maxQueue = Math.min(config.onLimit.maxQueue, deps.settings.limitMaxQueue);
  const local = createLocalGcra(now);
  const degradedLocal = createLocalGcra(now);
  const queue = []; // { msg, send, done, arrivedAt, key, timer, state }
  const timers = new Set();
  let gcra = null;
  let degraded = false;
  let closed = false;
  let lastStatus = 0;
  let statusTimer;
  let sentSinceStatus = 0;
  let statusWindowStart = now();

  if (!named && config.limit) {
    throw Object.assign(new Error(`Named limit "${config.limit}" not found in the config node`), { code: 'SCHEDULER_INVALID' });
  }
  if (!T) throw Object.assign(new Error('Rate must be greater than 0'), { code: 'SCHEDULER_INVALID' });

  function limitKey(hash) {
    const name = named ? named.name : node.id;
    return cfg.redisKey(hash ? `limit:${name}:${hash}` : `limit:${name}`);
  }

  function count(outcome) {
    hub.metrics.limitMessages.inc({ node: nodeLabel, limit: limitName, outcome });
  }

  function refreshQueueGauge() {
    hub.metrics.limitQueue.set({ node: nodeLabel, limit: limitName }, queue.length);
    scheduleStatus();
  }

  function scheduleStatus() {
    if (statusTimer || closed) return;
    const wait = Math.max(0, 1000 - (now() - lastStatus));
    statusTimer = setTimeout(() => { statusTimer = undefined; renderStatus(); }, wait);
    statusTimer.unref();
  }

  function renderStatus() {
    lastStatus = now();
    const elapsed = Math.max(1, (lastStatus - statusWindowStart) / 1000);
    const perS = Math.round((sentSinceStatus / elapsed) * 10) / 10;
    sentSinceStatus = 0;
    statusWindowStart = lastStatus;
    if (degraded) {
      if (config.onCoordinationError === 'local' && localT) k.status('warn', `local limit ${fmtRate(config.localRate)}`);
      else k.status('warn', `no Redis, holding ${queue.length}`);
      return;
    }
    k.status('ok', `${perS}/s · queue ${queue.length}`);
  }

  function fmtRate(r) {
    return `${r.value}/${r.per}`;
  }

  function later(fn, ms) {
    const t = setTimeout(() => { timers.delete(t); if (!closed) fn(); }, ms);
    t.unref();
    timers.add(t);
    return t;
  }

  function reject(item, reason) {
    const idx = queue.indexOf(item);
    if (idx >= 0) queue.splice(idx, 1);
    count(`rejected_${reason === 'max-wait' ? 'wait' : reason === 'queue-full' ? 'queue' : reason === 'no-key' ? 'key' : 'redis'}`);
    refreshQueueGauge();
    if (config.limitedOutput) {
      const meta = ensureMeta(item.msg);
      if (meta) Object.assign(meta, { rejected: true, reason });
      item.send([null, item.msg]);
    } else {
      k.log.warn(`Message rejected: ${reason}`, { key: `LIMIT_${reason}` });
    }
    item.resolve();
  }

  function ensureMeta(msg) {
    if (msg.redkern !== undefined && (msg.redkern === null || typeof msg.redkern !== 'object' || Array.isArray(msg.redkern))) return null;
    if (!msg.redkern) msg.redkern = {};
    if (!msg.redkern.scheduler || typeof msg.redkern.scheduler !== 'object') msg.redkern.scheduler = {};
    msg.redkern.scheduler.limit = { name: named ? named.name : (config.name || node.id), waitMs: 0, coordination: 'none' };
    return msg.redkern.scheduler.limit;
  }

  function release(item, waitMs, coordination) {
    const meta = ensureMeta(item.msg);
    if (!meta) { item.reject(Object.assign(new Error('msg.redkern is not an object'), { code: 'MSG_REDKERN_INVALID' })); return; }
    meta.waitMs = Math.round(waitMs);
    meta.coordination = coordination;
    if (item.hash) meta.keyHash = item.hash;
    item.timer = later(() => {
      const idx = queue.indexOf(item);
      if (idx >= 0) queue.splice(idx, 1);
      refreshQueueGauge();
      count('sent');
      sentSinceStatus++;
      hub.metrics.limitWait.observe({ node: nodeLabel, limit: limitName }, (now() - item.arrivedAt) / 1000);
      item.send(config.limitedOutput ? [item.msg, null] : item.msg);
      item.resolve();
    }, Math.max(0, waitMs));
  }

  async function reserve(item) {
    const remaining = maxWaitMs - (now() - item.arrivedAt);
    if (config.coordination === 'none') {
      const r = local.reserve(item.key, T, burst, Math.max(0, remaining));
      if (r.ok) release(item, r.waitMs, 'none'); else reject(item, 'max-wait');
      return;
    }
    let backoff = BACKOFF_MIN_MS;
    // close() clears the back-off timers, so a closed limiter never comes back into this loop.
    for (;;) {
      try {
        if (!gcra) gcra = await cfg.gcra();
        const left = maxWaitMs - (now() - item.arrivedAt);
        const r = await gcra.reserve(item.key, T, burst, Math.max(0, left));
        if (degraded) { degraded = false; scheduleStatus(); }
        if (r.ok) release(item, r.waitMs, 'cluster'); else reject(item, 'max-wait');
        return;
      } catch (error) {
        if (!degraded) {
          degraded = true;
          hub.metrics.coordinationErrors.inc({ node: nodeLabel, code: error.code || 'REDIS_ERROR' });
          k.log.warn(`Rate limit Redis unavailable: ${error.message}`, { key: 'LIMIT_REDIS' });
          scheduleStatus();
        }
        if (config.onCoordinationError === 'local' && localT) {
          const left = maxWaitMs - (now() - item.arrivedAt);
          const r = degradedLocal.reserve(item.key, localT, 1, Math.max(0, left));
          if (r.ok) release(item, r.waitMs, 'degraded'); else reject(item, 'max-wait');
          return;
        }
        if (now() - item.arrivedAt + backoff > maxWaitMs) { reject(item, 'redis-unavailable'); return; }
        await new Promise((resolve) => later(resolve, backoff));
        backoff = Math.min(backoff * 2, BACKOFF_MAX_MS);
      }
    }
  }

  return {
    async onMessage(msg, send) {
      if (msg.reset) {
        // Like core delay: drop the pod queue; slots in Redis stay taken (SCH-RT-30).
        for (const item of queue.splice(0)) { clearTimeout(item.timer); timers.delete(item.timer); item.resolve(); }
        refreshQueueGauge();
        return;
      }
      await new Promise((resolve, rejectPromise) => {
        const item = { msg, send, arrivedAt: now(), resolve, reject: rejectPromise };
        if (config.by === 'key') {
          let value;
          try { value = RED.util.getMessageProperty(msg, config.keyProperty); } catch { value = undefined; }
          if (value === undefined || value === null || value === '') { queue.push(item); reject(item, 'no-key'); return; }
          item.hash = keyHash(value);
          item.key = config.coordination === 'none' ? item.hash : limitKey(item.hash);
        } else {
          item.key = config.coordination === 'none' ? 'all' : limitKey();
        }
        if (queue.length >= maxQueue) { queue.push(item); reject(item, 'queue-full'); return; }
        queue.push(item);
        refreshQueueGauge();
        reserve(item).catch(rejectPromise);
      });
    },
    get queueSize() { return queue.length; },
    renderStatus,
    close() {
      closed = true;
      if (statusTimer) clearTimeout(statusTimer);
      for (const t of timers) clearTimeout(t);
      timers.clear();
      const dropped = queue.splice(0);
      if (dropped.length) {
        // Like core delay: the queue is dropped on close (SCH-RT-29).
        count('dropped_close');
        if (dropped.length > 1) hub.metrics.limitMessages.inc({ node: nodeLabel, limit: limitName, outcome: 'dropped_close' }, dropped.length - 1);
        k.log.warn(`Dropped ${dropped.length} queued messages on close`, { key: 'LIMIT_DROPPED_CLOSE' });
      }
      for (const item of dropped) item.resolve();
      hub.metrics.limitQueue.set({ node: nodeLabel, limit: limitName }, 0);
    }
  };
}

module.exports = { createLimiter };

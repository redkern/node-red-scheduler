'use strict';

// redkern-scheduler-meter: messages per sliding window, per pod or for all pods (SCH-RT-31..38).

const { geometry, createBuffer } = require('./meter.js');

const NONE_KEY = '(none)';
const OVERFLOW_KEY = '(overflow)';

/**
 * deps: { node, k, hub, cfg, config, RED, settings, now, send }
 * config: { name, window, reportEveryS, by, keyProperty, maxKeys, keyReport, onlyOnChange, warmup,
 *   coordination, onCoordinationError, passThrough, startPaused }
 */
function createMeter(deps) {
  const { node, k, hub, cfg, config, RED } = deps;
  const now = deps.now || (() => Date.now());
  const nodeLabel = config.name || node.id;
  const geo = geometry(config.window);
  const reportEveryMs = config.reportEveryS * 1000;
  const maxKeys = Math.min(config.maxKeys, deps.settings.meterMaxKeys);
  const perKey = config.by === 'key';
  const cluster = config.coordination === 'cluster' && !perKey;
  const buffers = new Map();
  const lastReported = new Map();
  let paused = Boolean(config.startPaused);
  let startedAt = now();
  let lastCellAt = Math.floor(now() / geo.cellMs) * geo.cellMs;
  let lastReportAt = Math.floor(now() / 1000) * 1000;
  let timer;
  let closed = false;
  let degraded = false;
  let meterClient = null;
  let clusterSum = null;
  let clusterPending = 0;
  let lastStatusAt = 0;
  let overflowWarned = false;
  const windowLabel = `${config.window.value} ${config.window.unit === 's' ? 's' : config.window.unit === 'm' ? 'min' : 'h'}`;

  if (!perKey) buffers.set('', createBuffer(geo.cells));

  function bufferFor(key) {
    let b = buffers.get(key);
    if (b) return b;
    // One slot stays for (overflow), so a node never holds more than maxKeys buffers.
    if (buffers.size >= (buffers.has(OVERFLOW_KEY) ? maxKeys : maxKeys - 1)) {
      hub.metrics.meterOverflow.inc({ node: nodeLabel });
      if (!overflowWarned) {
        overflowWarned = true;
        k.log.warn(`More than ${maxKeys} keys: new keys are counted under ${OVERFLOW_KEY}`, { key: 'METER_OVERFLOW' });
      }
      key = OVERFLOW_KEY;
      b = buffers.get(key);
      if (b) return b;
    }
    b = createBuffer(geo.cells);
    buffers.set(key, b);
    hub.metrics.meterKeys.set({ node: nodeLabel }, buffers.size);
    return b;
  }

  function keyOf(msg) {
    let value;
    try { value = RED.util.getMessageProperty(msg, config.keyProperty); } catch { value = undefined; }
    if (value === undefined || value === null || value === '') return NONE_KEY;
    return typeof value === 'object' ? JSON.stringify(value) : String(value);
  }

  function warmupState() {
    const elapsed = now() - startedAt;
    return { warmup: elapsed < geo.windowMs, elapsed: Math.max(geo.cellMs, elapsed) };
  }

  function buildReport(key, count, scope, coordination) {
    const w = warmupState();
    let value = count;
    let extrapolated = false;
    if (w.warmup && config.warmup === 'extrapolate') {
      value = Math.round(count * geo.windowMs / w.elapsed);
      extrapolated = true;
    }
    return {
      payload: value,
      topic: perKey ? key : (config.name || node.id),
      redkern: {
        scheduler: {
          meter: {
            name: config.name || node.id,
            window: { value: config.window.value, unit: config.window.unit },
            count: value,
            perSecond: Math.round((value / (geo.windowMs / 1000)) * 1000) / 1000,
            warmup: w.warmup,
            extrapolated,
            scope,
            coordination,
            at: new Date(now()).toISOString()
          }
        }
      }
    };
  }

  function emit(reports) {
    for (const msg of reports) deps.send(config.passThrough ? [msg, null] : msg);
  }

  function report(force = false, onlyKey = null) {
    if (paused && !force) return;
    const w = warmupState();
    if (w.warmup && config.warmup === 'skip' && !force) return;
    if (cluster && !degraded) {
      if (clusterSum === null) return;
      const msg = buildReport('', clusterSum, 'cluster', 'cluster');
      if (changed('', msg.payload, force)) emit([msg]);
      return;
    }
    const scope = 'pod';
    const coordination = cluster ? 'degraded' : 'none';
    if (!perKey) {
      const msg = buildReport('', buffers.get('').sum, scope, coordination);
      if (changed('', msg.payload, force)) emit([msg]);
      return;
    }
    const counts = {};
    const toDelete = [];
    for (const [key, b] of buffers) {
      if (onlyKey !== null && key !== onlyKey) continue;
      counts[key] = b.sum;
      if (b.sum === 0 && b.pending === 0 && b.filled >= geo.cells) toDelete.push(key);
    }
    if (config.keyReport === 'all') {
      let total = 0;
      for (const c of Object.values(counts)) total += c;
      const msg = buildReport('', total, scope, coordination);
      msg.payload = { total: msg.payload, keys: counts };
      msg.topic = config.name || node.id;
      emit([msg]);
    } else {
      const out = [];
      for (const [key, c] of Object.entries(counts)) {
        const msg = buildReport(key, c, scope, coordination);
        if (changed(key, msg.payload, force)) out.push(msg);
      }
      emit(out);
    }
    // A key whose window became empty gets its last report with 0 and is dropped (SCH-RT-34).
    for (const key of toDelete) { buffers.delete(key); lastReported.delete(key); }
    hub.metrics.meterKeys.set({ node: nodeLabel }, buffers.size);
  }

  function changed(key, value, force) {
    if (!config.onlyOnChange || force) { lastReported.set(key, value); return true; }
    if (lastReported.get(key) === value) return false;
    lastReported.set(key, value);
    return true;
  }

  function statusText() {
    const unit = config.window.value === 1 ? (config.window.unit === 's' ? 's' : config.window.unit === 'm' ? 'min' : 'h') : windowLabel;
    if (perKey) return `${buffers.size} keys`;
    const n = cluster && !degraded && clusterSum !== null ? clusterSum : buffers.get('').sum;
    return `${n} / ${unit}`;
  }

  function updateStatus() {
    if (now() - lastStatusAt < 1000) return;
    lastStatusAt = now();
    if (paused) { k.status('paused', 'paused'); return; }
    // Only a node counting all messages coordinates, so the shared buffer exists here.
    if (degraded) { k.status('warn', `no Redis, pod ${buffers.get('').sum}`); return; }
    if (warmupState().warmup) { k.status('warn', `warm-up ${statusText()}`); return; }
    k.status('ok', statusText());
  }

  /** due: a report interval ended on this tick (decided before the async call). */
  async function clusterTick(due) {
    const count = clusterPending;
    clusterPending = 0;
    try {
      if (!meterClient) meterClient = await cfg.meter();
      const r = await meterClient.tick(cfg.redisKey(`meter:${node.id}`), { cellMs: geo.cellMs, cells: geo.cells, count, reportEveryMs });
      if (degraded) {
        degraded = false;
        startedAt = now(); // the shared number is incomplete until the window fills (SCH-RT-37)
      }
      clusterSum = r.sum;
      if (r.reporter) report();
    } catch (error) {
      clusterPending += count;
      if (!degraded) {
        degraded = true;
        hub.metrics.coordinationErrors.inc({ node: nodeLabel, code: error.code || 'REDIS_ERROR' });
        k.log.warn(`Meter Redis unavailable: ${error.message}`, { key: 'METER_REDIS' });
      }
      if (config.onCoordinationError === 'local' && due) report();
    }
  }

  function onTimer() {
    timer = undefined;
    if (closed) return;
    const t = now();
    const steps = Math.floor((t - lastCellAt) / geo.cellMs);
    if (steps > 0) {
      for (const b of buffers.values()) b.shift(steps);
      lastCellAt += steps * geo.cellMs;
    }
    const due = t - lastReportAt >= reportEveryMs - 5;
    if (due) lastReportAt = Math.floor(t / 1000) * 1000;
    if (cluster) clusterTick(due).finally(updateStatus);
    else if (due) report();
    updateStatus();
    arm();
  }

  // Called at creation and from onTimer after its closed check.
  function arm() {
    // One timer per node, aligned to the second boundary (SCH-RT-32).
    const t = now();
    const wait = 1000 - (t % 1000) + 2;
    timer = setTimeout(onTimer, wait);
    timer.unref();
  }

  arm();
  updateStatus();

  return {
    /** Returns true when the message is a control message and must not be counted. */
    control(msg) {
      const c = msg && msg.redkern && msg.redkern.scheduler && msg.redkern.scheduler.meter && msg.redkern.scheduler.meter.command
        ? msg.redkern.scheduler.meter : null;
      let command = c ? c.command : null;
      if (!command) {
        if (msg.speed_reset) command = 'reset';
        else if (msg.speed_pause) command = 'pause';
        else if (msg.speed_resume) command = 'resume';
      }
      if (!command) return false;
      const key = c && c.key !== undefined ? String(c.key) : null;
      if (command === 'reset') {
        if (key !== null) { const b = buffers.get(key); if (b) b.reset(); } else for (const b of buffers.values()) b.reset();
        startedAt = now();
        if (cluster && key === null) {
          cfg.meter().then((m) => m.reset(cfg.redisKey(`meter:${node.id}`))).catch(() => {});
          clusterSum = 0;
          hub.audit({ action: 'meter.reset', node: node.id, schedule: null, user: 'msg' });
        }
      } else if (command === 'pause') {
        paused = true;
      } else if (command === 'resume') {
        paused = false;
        startedAt = now();
      } else if (command === 'report') {
        report(true, key);
      }
      lastStatusAt = 0;
      updateStatus();
      return true;
    },
    count(msg) {
      hub.metrics.meterMessages.inc({ node: nodeLabel });
      if (paused) return;
      bufferFor(perKey ? keyOf(msg) : '').add(1);
      if (cluster) clusterPending++;
    },
    get buffers() { return buffers; },
    close() {
      closed = true;
      if (timer) clearTimeout(timer);
      buffers.clear();
      hub.metrics.meterKeys.set({ node: nodeLabel }, 0);
    },
    _tick: onTimer
  };
}

module.exports = { createMeter, NONE_KEY, OVERFLOW_KEY };

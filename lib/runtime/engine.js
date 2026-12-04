'use strict';

// Runtime of one redkern-scheduler node (section 8): timers, coordination, overlap leases,
// misfire, onStart, manual runs, dynamic schedules and status.

const { createHash, randomUUID } = require('node:crypto');
const core = require('../core/index.js');
const { createTimer, createLongTimeout } = require('./timer.js');
const { createFormat } = require('./format.js');

const { model, describe: d, validate: v, tz: tzMod } = core;
const TIMEOUT_STATUS_MS = 60000;
const DEGRADED_STATUS_MS = 60000;
const QUEUE_RETRY_MS = 1000;
const LEASE_TIMEOUT_GRACE_MS = 250;
const DURABLE_WARNING_INTERVAL_MS = 60000;
const DURABLE_RECONCILE_INTERVAL_MS = 30000;

/**
 * deps: { node, k, hub, cfg, settings, config (normalized node config), RED, defaults, now, random, sendMessage }
 */
function createEngine(deps) {
  const { node, k, hub, cfg, settings, config } = deps;
  const maxAttempts = config.maxAttempts === undefined ? 5 : config.maxAttempts;
  const maxHoldS = config.maxHoldS === undefined ? 86400 : config.maxHoldS;
  const now = deps.now || (() => Date.now());
  const random = deps.random || Math.random;
  const fmt = createFormat();
  const tzApi = tzMod.createTz();
  const pod = hub.instanceId;
  const nodeLabel = config.name || node.id;
  const entries = new Map(); // sid -> entry
  const pendingQueued = new Map(); // scope -> { entry, trigger, scheduledFor }
  const ownRuns = new Map(); // runId -> { scope, sid, startedAt, timer }
  const timers = new Set();
  const pendingEnqueues = new Set();
  const durableWarnings = new Map();
  const durableRetired = new Set();
  let durableReconciled = null;
  let durableReconciledAt = 0;
  let store = null;
  let durable = null;
  let durablePoll = null;
  let coordination = config.coordination;
  let invalid = null;
  let degradedUntil = 0;
  let timeoutUntil = 0;
  let manualUntil = 0;
  let closed = false;

  const timer = createTimer({
    clockDriftMs: settings.clockDriftMs,
    now,
    onDue: () => tick().catch((error) => k.log.error(`Tick failed: ${error.message}`, { key: 'TICK_FAILED' })),
    onDrift: (drift) => {
      k.log.warn(`Clock moved by ${Math.round(drift)} ms, recomputing schedules`, { key: 'CLOCK_DRIFT' });
      recomputeAll();
    }
  });

  function later(fn, ms) {
    let task;
    task = createLongTimeout(() => {
      timers.delete(task);
      if (!closed) fn();
    }, ms, { now });
    timers.add(task);
    return task;
  }

  function defaultsTz() {
    return { config: cfg.timezone || '', settings: settings.tz || '' };
  }

  function scheduleTz(spec) {
    return model.resolveTz(spec.tz, defaultsTz()).tz;
  }

  function scopeKey(sid) {
    return config.overlap.scope === 'node' ? 'node' : sid;
  }

  function addEntry(spec, extra = {}) {
    const normalized = model.normalizeSchedule(spec);
    const zone = scheduleTz(normalized);
    const compiled = model.compile(normalized, { tz: zone, calendar: cfg.calendar, anchorMs: extra.anchorMs || now() });
    const entry = {
      spec: normalized,
      tz: zone,
      compiled,
      description: d.describe(normalized),
      dynamic: Boolean(extra.dynamic),
      meta: extra.meta || null,
      addedAt: extra.addedAt || null,
      output: extra.output || 0,
      next: null,
      nextExcluded: false,
      state: {},
      done: false
    };
    entries.set(normalized.id, entry);
    entry.revision = durableRevision(entry);
    computeNext(entry, now());
    return entry;
  }

  function computeNext(entry, after) {
    if (!entry.spec.enabled) { entry.next = null; return; }
    const runs = model.nextRuns(entry.spec, { from: after, count: 1, compiled: entry.compiled, horizonMs: model.NEXT_RUN_HORIZON_MS });
    entry.next = runs.length ? runs[0].at : null;
    entry.nextExcluded = runs.length ? runs[0].excluded : false;
    // Validation rejects schedules without a next run, so only a once schedule gets here.
    if (entry.next === null) entry.done = true;
    hub.metrics.nextFire.set({ node: nodeLabel, schedule: metricName(entry) }, entry.next === null ? 0 : entry.next / 1000);
  }

  function metricName(entry) {
    return entry.dynamic ? 'dynamic' : entry.spec.name;
  }

  function durableRevision(entry) {
    const definition = {
      spec: entry.spec,
      tz: entry.tz,
      dynamic: entry.dynamic,
      output: entry.output,
      outputCount: config.outputCount,
      props: config.props,
      payload: config.payload,
      payloadType: config.payloadType,
      topic: config.topic,
      jitterS: config.jitterS,
      misfire: config.misfire,
      visibilityS: config.visibilityS,
      maxAttempts,
      maxHoldS,
      calendar: cfg.calendar
    };
    return createHash('sha256').update(JSON.stringify(definition)).digest('hex');
  }

  function recomputeAll() {
    const t = now();
    for (const entry of entries.values()) computeNext(entry, t);
    arm();
  }

  function arm() {
    if (closed) return;
    let target = null;
    for (const entry of entries.values()) if (entry.next !== null && (target === null || entry.next < target)) target = entry.next;
    // Refresh the relative status text and, in the cluster, dynamic schedules and pauses.
    const refresh = now() + (coordination === 'cluster' ? 60000 : target !== null && target - now() < 3600000 ? 60000 : 3600000);
    timer.set(target === null ? refresh : Math.min(target, refresh));
    updateStatus();
  }

  // Only the node timer calls tick, and close clears that timer.
  async function tick() {
    const t = now();
    if (coordination === 'cluster') await refreshShared().catch(() => {});
    const due = [];
    for (const entry of entries.values()) if (entry.next !== null && entry.next <= t + 5) due.push({ entry, at: entry.next, excluded: entry.nextExcluded });
    for (const { entry } of due) computeNext(entry, Math.max(entry.next, t));
    arm();
    await Promise.all(due.map(({ entry, at, excluded }) => fire(entry, { scheduledFor: at, trigger: 'schedule', excluded })
      .catch((error) => k.log.error(`Fire failed: ${error.message}`, { key: 'FIRE_FAILED' }))));
  }

  /** Reload pause state and dynamic schedules shared through Redis. */
  async function refreshShared() {
    for (const entry of entries.values()) entry.state = await store.getSchedule(node.id, entry.spec.id);
    if (config.allowDynamic) await loadDynamic();
  }

  async function loadDynamic() {
    const list = await store.listDynamic(node.id);
    const ids = new Set(list.map((x) => x.spec.id));
    for (const [sid, entry] of entries) if (entry.dynamic && !ids.has(sid)) entries.delete(sid);
    for (const item of list) {
      const existing = entries.get(item.spec.id);
      if (existing && existing.dynamic && JSON.stringify(existing.spec) === JSON.stringify(model.normalizeSchedule(item.spec))) continue;
      if (existing && !existing.dynamic) continue;
      try {
        addEntry(item.spec, { dynamic: true, meta: item.meta, addedAt: item.addedAt });
      } catch (error) {
        k.log.warn(`Dynamic schedule ${item.spec.id} is invalid: ${error.message}`, { key: 'DYNAMIC_INVALID' });
      }
    }
  }

  function countFire(entry, outcome) {
    hub.metrics.fires.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : '', outcome });
  }

  function warnDurable(entry, key, message) {
    const time = now();
    for (const [id, at] of durableWarnings) {
      if (time - at >= DURABLE_WARNING_INTERVAL_MS || time < at) durableWarnings.delete(id);
    }
    const id = `${entry.spec.id}:${key}`;
    if (durableWarnings.has(id)) return;
    durableWarnings.set(id, time);
    k.log.warn(message, { key });
  }

  function setDegraded(error) {
    degradedUntil = now() + DEGRADED_STATUS_MS;
    hub.metrics.coordinationErrors.inc({ node: nodeLabel, code: error.code || 'REDIS_ERROR' });
    k.log.warn(`Coordination failed: ${error.message}`, { key: error.code || 'COORDINATION_FAILED' });
    hub.emitEvent(eventBase('error', null, { code: 'SCHEDULER_REDIS_UNAVAILABLE', outcome: 'coordination' }));
  }

  /**
   * Fires a run. trigger: schedule | manual | catchup | command | start | queued.
   */
  async function fire(entry, { scheduledFor, trigger, excluded = false, actor = null, source = null, queuedRunId = null, delivery = null }) {
    if (closed) return { outcome: 'closed' };
    let coord = coordination === 'cluster' ? 'cluster' : 'none';
    const viaFireKey = !delivery && (trigger === 'schedule' || trigger === 'catchup');
    if (viaFireKey && entry) {
      let res;
      try {
        if (durable) {
          const jitter = trigger === 'schedule' ? Math.floor(random() * config.jitterS * 1000) : 0;
          const task = durable.enqueue({ sid: entry.spec.id, revision: entry.revision, scheduledFor, pod, excluded, trigger, dueAt: scheduledFor + jitter });
          pendingEnqueues.add(task);
          let outcome;
          try { outcome = await task; } finally { pendingEnqueues.delete(task); }
          res = { outcome };
        } else {
          res = await store.fire({ nodeId: node.id, sid: entry.spec.id, scheduledFor, pod, excluded });
        }
      } catch (error) {
        setDegraded(error);
        if (!durable && config.onCoordinationError === 'fire-local' && !excluded) {
          coord = 'degraded';
          res = { outcome: 'fired' };
        } else {
          countFire(entry, 'skipped_error');
          updateStatus();
          return { outcome: 'skipped_error' };
        }
      }
      if (res.outcome === 'paused') { countFire(entry, 'skipped_paused'); entry.state.paused = true; skipEvent(entry, 'paused', scheduledFor); updateStatus(); return res; }
      if (res.outcome === 'excluded') { countFire(entry, 'skipped_excluded'); skipEvent(entry, 'excluded', scheduledFor); return res; }
      if (res.outcome === 'duplicate') { countFire(entry, 'skipped_duplicate'); return res; }
      if (res.outcome === 'queued') { countFire(entry, 'queued'); return res; }
      if (res.outcome === 'waiting_revision') {
        countFire(entry, 'waiting_revision');
        warnDurable(entry, 'DURABLE_REVISION_WAITING', `Durable schedule ${entry.spec.id} is waiting for its master revision`);
        return res;
      }
      if (res.outcome === 'too_old') {
        countFire(entry, 'too_old');
        k.log.warn(`Durable tick for schedule ${entry.spec.id} is too old`, { key: 'DURABLE_TICK_TOO_OLD' });
        return res;
      }
      if (res.outcome === 'removed') {
        countFire(entry, 'skipped_removed');
        warnDurable(entry, 'DURABLE_SCHEDULE_INACTIVE', `Durable schedule ${entry.spec.id} is not active on the master`);
        return { outcome: 'removed' };
      }
      if (durable) throw new Error(`Unexpected durable enqueue outcome: ${res.outcome}`);
    }
    if (!delivery && config.jitterS > 0 && trigger === 'schedule') {
      const delay = Math.floor(random() * config.jitterS * 1000);
      await new Promise((resolve) => later(resolve, delay));
      if (closed) return { outcome: 'closed' };
    }
    const runId = queuedRunId || randomUUID();
    const scope = entry ? scopeKey(entry.spec.id) : 'node';
    const maxRunMs = config.overlap.maxRunS * 1000;
    if (config.overlap.policy !== 'allow') {
      let acquired;
      try {
        acquired = await store.acquireLease(node.id, scope, { runId, pod, startedAt: now(), maxRunMs, scheduleId: entry ? entry.spec.id : '' });
      } catch (error) {
        setDegraded(error);
        countFire(entry, 'skipped_error');
        return { outcome: 'skipped_error' };
      }
      if (!acquired.acquired) {
        if (config.overlap.policy === 'queue' && !pendingQueued.has(scope)) {
          pendingQueued.set(scope, { entry, trigger: 'queued', scheduledFor, since: now() });
          countFire(entry, 'queued');
          later(() => retryQueued(scope), QUEUE_RETRY_MS);
          return { outcome: 'queued' };
        }
        countFire(entry, 'skipped_overlap');
        skipEvent(entry, 'overlap', scheduledFor);
        return { outcome: 'skipped_overlap' };
      }
      const run = { scope, sid: entry ? entry.spec.id : null, startedAt: now(), maxRunMs };
      run.timer = later(() => checkTimeout(runId), maxRunMs + LEASE_TIMEOUT_GRACE_MS);
      ownRuns.set(runId, run);
      hub.metrics.runsActive.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : '' }, 1);
    }
    const sent = await send(entry, { scheduledFor, trigger, runId, coord, delivery });
    if (!sent && delivery) return { outcome: 'output_failed' };
    if (entry) {
      entry.state.lastFiredAt = now();
      entry.state.lastPod = pod;
      if (!viaFireKey && store) store.recordOutcome(node.id, entry.spec.id, { lastFiredAt: now(), lastPod: pod }).catch(() => {});
      hub.metrics.lastFire.set({ node: nodeLabel, schedule: metricName(entry) }, now() / 1000);
    }
    const outcome = delivery ? (delivery.attempt > 1 ? 'redelivered' : 'durable_fired') : trigger === 'schedule' || trigger === 'queued' || trigger === 'command' ? 'fired' : trigger;
    countFire(entry, outcome);
    hub.metrics.fireLag.observe({ node: nodeLabel }, Math.max(0, now() - scheduledFor) / 1000);
    hub.emitEvent(eventBase(trigger === 'manual' ? 'run.manual' : 'run.fired', entry, { runId, outcome: trigger, actor, source }));
    if (trigger === 'manual') manualUntil = now() + 5000;
    updateStatus();
    hub.publish();
    return { outcome: 'fired', runId };
  }

  async function pollDurable() {
    if (closed) return;
    try {
      if (settings.role === 'master') {
        if (config.allowDynamic) await loadDynamic();
        const cancelled = await reconcileDurable();
        for (const sid of cancelled) k.log.warn(`Cancelled pending deliveries of removed schedule ${sid}`, { key: 'DURABLE_SCHEDULE_REMOVED' });
      }
      let pending = 0;
      const sids = settings.role === 'master' ? await durable.list() : Array.from(entries.keys());
      if (settings.role === 'master') hub.metrics.durableIndexEntries.set({ node: nodeLabel }, sids.length);
      for (const sid of sids) {
        const entry = entries.get(sid);
        if (entry && entry.spec.enabled) durableRetired.delete(sid);
        else if (durableRetired.has(sid)) continue;
        if (settings.role === 'master') {
          for (const result of await durable.processWaiting(sid)) {
            for (const [reason, count] of [['hold_expired', result.expired], ['schedule_removed', result.removed]]) {
              if (!count) continue;
              hub.metrics.durableDead.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : 'removed', reason }, count);
              k.log.error(`${count} durable ticks for schedule ${sid} moved to DLQ: ${reason}`, { key: 'DURABLE_WAITING_DEAD' });
              hub.emitEvent(eventBase('delivery.dead', entry, { reason, after: result }));
            }
          }
        }
        if (!entry || !entry.spec.enabled) {
          if (settings.role === 'master' && await durable.isRetired(sid)) durableRetired.add(sid);
          continue;
        }
        const stats = await durable.stats(sid);
        pending += stats.scheduled + stats.processing;
        if (closed) continue;
        const items = await durable.claim(sid, 10, entry.revision);
        for (const item of items) {
          if (closed) break;
          try {
            let data;
            try { data = JSON.parse(item.data); } catch { data = null; }
            if (!data || !Number.isSafeInteger(data.scheduledFor) || String(data.scheduledFor) !== item.id || !['schedule', 'catchup'].includes(data.trigger)
                || !Number.isSafeInteger(data.holdUntil) || data.holdUntil <= data.scheduledFor
                || typeof data.revision !== 'string' || !/^[a-f0-9]{64}$/.test(data.revision)) {
              await deadLetter(entry, item, 'invalid_data');
            } else if (data.revision !== entry.revision) {
              if (!(await durable.hold(sid, item, data.revision, pod))) {
                k.log.warn(`Stale hold token for schedule ${sid}, delivery ${item.id}`, { key: 'DURABLE_HOLD_STALE' });
              }
            } else if (item.attempts > maxAttempts) {
              await deadLetter(entry, item, 'max_attempts');
            } else {
              await fire(entry, {
                scheduledFor: data.scheduledFor, trigger: data.trigger,
                delivery: { id: item.id, token: item.token, attempt: item.attempts }
              });
            }
          } catch (error) {
            k.log.error(`Durable delivery ${item.id} failed: ${error.message}`, { key: 'DURABLE_DELIVERY_FAILED' });
          }
        }
      }
      hub.metrics.durablePending.set({ node: nodeLabel }, pending);
    } catch (error) {
      durableReconciled = null;
      durableRetired.clear();
      setDegraded(error);
    } finally {
      if (!closed) later(startDurablePoll, 1000);
    }
  }

  async function reconcileDurable() {
    const active = [];
    const disabled = [];
    for (const entry of entries.values()) {
      if (entry.spec.enabled) active.push({ sid: entry.spec.id, revision: entry.revision });
      else disabled.push(entry.spec.id);
    }
    const signature = JSON.stringify({ active, disabled });
    const time = now();
    if (signature === durableReconciled && time >= durableReconciledAt && time - durableReconciledAt < DURABLE_RECONCILE_INTERVAL_MS) return [];
    const cancelled = [];
    for (const sid of disabled) if (await durable.cancel(sid)) cancelled.push(sid);
    cancelled.push(...await durable.reconcile(active));
    durableReconciled = signature;
    durableReconciledAt = time;
    return cancelled;
  }

  async function deadLetter(entry, item, reason) {
    if (!(await durable.deadLetter(entry.spec.id, item.id, item.token, reason))) {
      k.log.warn(`Stale dead-letter token for schedule ${entry.spec.id}, delivery ${item.id}`, { key: 'DURABLE_DLQ_STALE' });
      return;
    }
    hub.metrics.durableDead.inc({ node: nodeLabel, schedule: metricName(entry), reason });
    k.log.error(`Durable delivery ${item.id} for schedule ${entry.spec.id} moved to DLQ: ${reason}`, { key: 'DURABLE_DELIVERY_DEAD' });
    hub.emitEvent(eventBase('delivery.dead', entry, { reason, after: { id: item.id, attempts: item.attempts } }));
  }

  function startDurablePoll() {
    durablePoll = pollDurable();
  }

  async function retryQueued(scope) {
    const pending = pendingQueued.get(scope);
    if (!pending) return; // close clears pendingQueued
    let lease = null;
    try { lease = await store.getLease(node.id, scope); } catch { /* retry */ }
    if (!lease) {
      pendingQueued.delete(scope);
      await fire(pending.entry, { scheduledFor: pending.scheduledFor, trigger: 'queued' });
      return;
    }
    if (now() - pending.since > config.overlap.maxRunS * 1000 * 2) {
      pendingQueued.delete(scope);
      return;
    }
    later(() => retryQueued(scope), QUEUE_RETRY_MS);
  }

  async function checkTimeout(runId) {
    // finishRun clears this timer, so the run is still registered here.
    const run = ownRuns.get(runId);
    ownRuns.delete(runId);
    let released = false;
    try { released = await store.wasReleased(node.id, run.scope, runId); } catch { /* treat as timeout */ }
    const entry = run.sid ? entries.get(run.sid) : null;
    hub.metrics.runsActive.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : '' }, -1);
    if (released) return;
    timeoutUntil = now() + TIMEOUT_STATUS_MS;
    hub.metrics.runTimeouts.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : '' });
    k.log.warn(`Run ${runId} reached max run time ${Math.round(run.maxRunMs / 1000)} s without a done node`, { key: 'RUN_TIMEOUT' });
    hub.emitEvent(eventBase('run.timeout', entry, { runId, outcome: 'timeout' }));
    updateStatus();
    if (pendingQueued.has(run.scope)) retryQueued(run.scope);
  }

  async function buildOutput(entry, { scheduledFor, trigger }) {
    const o = entry && entry.spec.output ? entry.spec.output : null;
    const props = o && Array.isArray(o.props) ? o.props : config.props;
    const payload = o && o.payload !== undefined ? o.payload : config.payload;
    const payloadType = o && o.payloadType ? o.payloadType : config.payloadType;
    const topic = o && o.topic !== undefined ? o.topic : config.topic;
    const msg = {};
    for (const prop of props) {
      let value;
      let type;
      if (prop.p === 'payload' && prop.v === undefined) { value = payload; type = payloadType; }
      else if (prop.p === 'topic' && prop.v === undefined) { value = topic; type = prop.vt || 'str'; }
      else { value = prop.v; type = prop.vt || 'str'; }
      if (prop.p === 'topic' && type === 'str' && (value === '' || value === undefined)) {
        value = entry ? entry.spec.name : '';
      }
      if (type === 'date') {
        deps.RED.util.setMessageProperty(msg, prop.p, trigger === 'schedule' || trigger === 'catchup' ? scheduledFor : now(), true);
        continue;
      }
      if (type === 'jsonata') throw Object.assign(new Error('JSONata is not supported'), { code: 'SCHEDULER_INVALID' });
      const evaluated = await new Promise((resolve, reject) => {
        deps.RED.util.evaluateNodeProperty(value, type, node, msg, (error, result) => (error ? reject(error) : resolve(result)));
      });
      deps.RED.util.setMessageProperty(msg, prop.p, evaluated, true);
    }
    return msg;
  }

  async function send(entry, { scheduledFor, trigger, runId, coord, delivery }) {
    let msg;
    try {
      msg = await buildOutput(entry, { scheduledFor, trigger });
    } catch (error) {
      k.log.error(`Cannot build message: ${error.message}`, { key: 'OUTPUT_FAILED' });
      return false;
    }
    const zone = entry ? entry.tz : scheduleTz({ tz: '' });
    const firedAt = now();
    if (msg.redkern !== undefined && (msg.redkern === null || typeof msg.redkern !== 'object' || Array.isArray(msg.redkern))) {
      k.log.error('msg.redkern is not an object', { key: 'MSG_REDKERN_INVALID' });
      return false;
    }
    if (!msg.redkern) msg.redkern = {};
    msg.redkern.scheduler = {
      node: config.name || '',
      nodeId: node.id,
      schedule: entry ? { id: entry.spec.id, name: entry.spec.name, mode: entry.spec.mode, description: entry.description, dynamic: entry.dynamic } : null,
      scheduledFor: fmt.iso(scheduledFor, zone),
      scheduledForMs: scheduledFor,
      firedAt: fmt.iso(firedAt, zone, true),
      lagMs: Math.max(0, firedAt - scheduledFor),
      tz: zone === tzMod.PROCESS ? tzApi.processZone() : zone,
      trigger,
      runId,
      pod,
      coordination: coord,
      overlap: { policy: config.overlap.policy, maxRunS: config.overlap.maxRunS, scope: config.overlap.scope },
      nextAt: entry && entry.next !== null ? fmt.iso(entry.next, zone) : null
    };
    if (delivery) msg.redkern.scheduler.delivery = delivery;
    if (closed && delivery) return false;
    if (delivery && !(await durable.isActive(entry.spec.id, entry.revision))) return false;
    const outputs = new Array(config.outputCount).fill(null);
    outputs[entry ? entry.output : 0] = msg;
    deps.sendMessage(outputs);
    return true;
  }

  function skipEvent(entry, reason, scheduledFor) {
    if (!hub.wantsRuns()) return;
    hub.emitEvent(eventBase('run.skipped', entry, { outcome: reason, reason, scheduledFor }));
  }

  function eventBase(event, entry, extra = {}) {
    return {
      event,
      at: new Date(now()).toISOString(),
      node: { id: node.id, name: config.name || '', z: node.z || '' },
      schedule: entry ? { id: entry.spec.id, name: entry.spec.name, dynamic: entry.dynamic } : null,
      actor: extra.actor || null,
      source: extra.source || null,
      reason: extra.reason || null,
      before: extra.before || null,
      after: extra.after || null,
      runId: extra.runId || null,
      outcome: extra.outcome || null,
      code: extra.code || null,
      pod
    };
  }

  function updateStatus() {
    if (closed) return;
    const t = now();
    if (invalid) { k.status('error', invalid); return; }
    if (store && store.locked) { k.status('warn', 'state locked'); return; }
    if (degradedUntil > t) { k.status('warn', 'degraded: no Redis'); return; }
    if (timeoutUntil > t) { k.status('warn', 'run timeout'); return; }
    if (manualUntil > t) { k.status('ok', 'triggered manually'); return; }
    const list = Array.from(entries.values()).filter((e) => e.spec.enabled);
    if (!list.length) {
      const all = Array.from(entries.values());
      if (all.length && all.every((e) => !e.spec.enabled)) k.status('idle', 'disabled');
      else k.status('idle', config.onStart.enabled ? 'on start only' : 'manual only');
      return;
    }
    const active = list.filter((e) => !e.done);
    if (!active.length) { k.status('idle', 'done'); return; }
    if (active.every((e) => e.state.paused)) {
      const until = Math.min(...active.map((e) => e.state.pausedUntil || Infinity));
      k.status('paused', Number.isFinite(until) ? `paused until ${fmt.hhmm(until, active[0].tz)}` : 'paused');
      return;
    }
    const running = Array.from(ownRuns.values()).sort((a, b) => a.startedAt - b.startedAt)[0];
    if (running) { k.status('ok', `running ${fmt.duration(t - running.startedAt)}`); return; }
    const next = active.filter((e) => e.next !== null && !e.state.paused).sort((a, b) => a.next - b.next)[0];
    if (!next) { k.status('idle', 'done'); return; }
    k.status('ok', `next ${fmt.hhmm(next.next, next.tz)}, ${fmt.relative(next.next, t)}`);
  }

  async function catchUp() {
    if (config.misfire.policy !== 'catchup-once') return;
    const graceMs = config.misfire.graceS * 1000;
    const t = now();
    for (const entry of entries.values()) {
      if (!entry.spec.enabled) continue;
      const last = entry.state.lastScheduledFor;
      if (!last) continue;
      const runs = model.nextRuns(entry.spec, { from: Math.max(last, t - graceMs), count: 1000, compiled: entry.compiled, horizonMs: Math.min(graceMs, t - Math.max(last, t - graceMs)) })
        .filter((r) => r.at <= t);
      const missed = runs[runs.length - 1];
      if (missed && missed.at > last) {
        k.log.info(`Catching up missed run of ${entry.spec.name} planned at ${new Date(missed.at).toISOString()}`, { key: 'CATCHUP' });
        await fire(entry, { scheduledFor: missed.at, trigger: 'catchup', excluded: missed.excluded });
      }
    }
  }

  return {
    get entries() { return entries; },
    get store() { return store; },
    get coordination() { return coordination; },
    get config() { return config; },
    get pendingQueued() { return pendingQueued; },
    /** Validates and loads static schedules; returns false when the node is invalid (SCH-UX-4). */
    load() {
      const t = now();
      if (config.durable && (coordination !== 'cluster' || config.overlap.policy !== 'allow' || config.onCoordinationError !== 'skip'
        || !Number.isSafeInteger(config.visibilityS) || config.visibilityS < 1 || config.visibilityS > 604800
        || !Number.isSafeInteger(maxAttempts) || maxAttempts < 1
        || !Number.isSafeInteger(maxHoldS) || maxHoldS < 1 || maxHoldS > Math.floor(Number.MAX_SAFE_INTEGER / 1000)
        || !['master', 'worker'].includes(settings.role))) {
        invalid = 'SCHEDULER_INVALID';
        k.log.error('Durable delivery requires cluster coordination, overlap allow, Redis error skip, visibility of 1-604800 seconds, positive maxAttempts and maxHoldS, and REDKERN_SCHEDULER_ROLE master or worker', { key: 'SCHEDULER_INVALID' });
      }
      const names = new Set();
      for (const spec of config.schedules) {
        const result = v.validateSchedule(spec, {
          now: t, defaults: defaultsTz(), coordination, minIntervalS: settings.minIntervalS,
          clusterMinIntervalS: settings.clusterMinIntervalS, calendar: cfg.calendar
        });
        const errors = result.issues.filter((i) => i.level === 'error');
        if (names.has(result.spec.name)) errors.push({ code: 'SCH_E_NAME_DUPLICATE', message: 'Schedule names must be unique' });
        names.add(result.spec.name);
        if (errors.length) {
          invalid = 'SCHEDULER_INVALID';
          k.log.error(`Schedule "${result.spec.name || result.spec.id}" is invalid: ${errors.map((e) => `${e.code} ${e.message}`).join('; ')}`, { key: 'SCHEDULER_INVALID' });
        }
      }
      if (invalid) { updateStatus(); return false; }
      config.schedules.forEach((spec, index) => addEntry(spec, { output: config.outputMode === 'perSchedule' ? index : 0 }));
      return true;
    },
    async start() {
      store = await cfg.store(coordination);
      if (config.durable) durable = store.durable(node.id, config.visibilityS * 1000, maxHoldS * 1000);
      try {
        for (const entry of entries.values()) {
          entry.state = await store.getSchedule(node.id, entry.spec.id);
          store.touch(node.id, entry.spec.id).catch(() => {});
        }
        if (config.allowDynamic) await loadDynamic();
        if (durable && settings.role === 'master') {
          await reconcileDurable();
        }
      } catch (error) {
        // Redis down at start: keep the timers; runs take the onCoordinationError path.
        setDegraded(error);
      }
      await catchUp();
      if (durable) startDurablePoll();
      if (config.onStart.enabled) {
        later(() => fire(null, { scheduledFor: now(), trigger: 'start' }).catch((error) => k.log.error(error.message, { key: 'START_FAILED' })), Math.round(config.onStart.delayS * 1000));
      }
      recomputeAll();
      // Kit marks a successful start with its own status; show the schedule status after it.
      later(updateStatus, 20);
    },
    fire,
    /** Manual run from the button, the sidebar or a trigger command (SCH-UI-20). */
    async trigger(sid, { trigger = 'manual', actor = null, source = null } = {}) {
      const entry = sid ? findEntry(sid) : null;
      if (sid && !entry) throw Object.assign(new Error(`Unknown schedule ${sid}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      return fire(entry, { scheduledFor: now(), trigger, actor, source });
    },
    findEntry,
    async pause(sid, { until = null, forS = null, actor = null, source = null, reason = null } = {}) {
      const targets = sid === '*' ? Array.from(entries.values()) : [findEntry(sid)];
      if (targets.some((e) => !e)) throw Object.assign(new Error(`Unknown schedule ${sid}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      const untilMs = forS ? now() + forS * 1000 : until;
      for (const entry of targets) {
        await store.pause(node.id, entry.spec.id, { until: untilMs, by: actor });
        entry.state = { ...entry.state, paused: true, pausedUntil: untilMs || undefined, pausedBy: actor, pausedAt: now() };
        hub.metrics.paused.set({ node: nodeLabel, schedule: metricName(entry) }, 1);
        hub.emitEvent(eventBase('schedule.paused', entry, { actor, source, reason, after: { pausedUntil: untilMs ? new Date(untilMs).toISOString() : null } }));
      }
      if (untilMs) later(() => { for (const e of targets) if (e.state.pausedUntil && e.state.pausedUntil <= now()) { e.state.paused = false; hub.metrics.paused.set({ node: nodeLabel, schedule: metricName(e) }, 0); } updateStatus(); hub.publish(); }, Math.max(0, untilMs - now()) + 10);
      updateStatus();
      hub.publish();
      return targets.length;
    },
    async resume(sid, { actor = null, source = null, reason = null } = {}) {
      const targets = sid === '*' ? Array.from(entries.values()) : [findEntry(sid)];
      if (targets.some((e) => !e)) throw Object.assign(new Error(`Unknown schedule ${sid}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      for (const entry of targets) {
        await store.resume(node.id, entry.spec.id);
        entry.state = { ...entry.state, paused: false, pausedUntil: undefined, pausedBy: undefined };
        hub.metrics.paused.set({ node: nodeLabel, schedule: metricName(entry) }, 0);
        hub.emitEvent(eventBase('schedule.resumed', entry, { actor, source, reason }));
      }
      updateStatus();
      hub.publish();
      return targets.length;
    },
    /** Manual lease release from the sidebar or the release command (SCH-RT-15). */
    async releaseRun(sid, { actor = null, source = null } = {}) {
      const entry = sid ? findEntry(sid) : null;
      if (sid && !entry) throw Object.assign(new Error(`Unknown schedule ${sid}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      const scope = entry ? scopeKey(entry.spec.id) : 'node';
      const lease = await store.forceRelease(node.id, scope);
      if (!lease) throw Object.assign(new Error('No run in progress'), { code: 'SCHEDULER_NOT_RUNNING' });
      finishRun(lease.runId, entry, lease.startedAt, { actor, source, outcome: 'released' });
      return { runId: lease.runId };
    },
    async extendDelivery(scheduleId, delivery, forS) {
      if (!durable) throw Object.assign(new Error('Durable delivery is not enabled'), { code: 'SCHEDULER_INVALID' });
      if (!entries.has(scheduleId)) throw Object.assign(new Error(`Unknown schedule ${scheduleId}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      const extended = await durable.extend(scheduleId, delivery.id, delivery.token, forS * 1000);
      if (!extended) k.log.warn(`Stale durable extension for schedule ${scheduleId}`, { key: 'DURABLE_EXTEND_STALE' });
      return { extended };
    },
    /** Called by a done node on any flow; works across pods in the cluster (SCH-RT-17). */
    async releaseByDone({ runId, scheduleId, outcome, delivery }) {
      const entry = scheduleId ? entries.get(scheduleId) : null;
      if (delivery) {
        if (!durable || !scheduleId || !delivery.id || !delivery.token) {
          throw Object.assign(new Error('Invalid durable delivery metadata'), { code: 'SCHEDULER_INVALID' });
        }
        const acked = await durable.ack(scheduleId, delivery.id, delivery.token);
        if (!acked) k.log.warn(`Stale durable acknowledgement for schedule ${scheduleId}`, { key: 'DURABLE_ACK_STALE' });
        return { released: false, durationMs: null, acked };
      }
      const scope = config.overlap.scope === 'node' ? 'node' : scheduleId;
      if (config.overlap.policy === 'allow') return { released: false, durationMs: null, noLease: true };
      const result = await store.releaseLease(node.id, scope, runId);
      if (!result.released) return { released: false, durationMs: null };
      const durationMs = result.lease && result.lease.startedAt ? now() - result.lease.startedAt : null;
      finishRun(runId, entry, result.lease ? result.lease.startedAt : null, { outcome: outcome || 'ok' });
      return { released: true, durationMs };
    },
    async status() {
      const out = [];
      for (const entry of entries.values()) {
        let state = entry.state;
        try { state = await store.getSchedule(node.id, entry.spec.id); entry.state = state; } catch { /* keep cached */ }
        let lease = null;
        try { lease = await store.getLease(node.id, scopeKey(entry.spec.id)); } catch { /* ignore */ }
        out.push({
          id: entry.spec.id,
          name: entry.spec.name,
          mode: entry.spec.mode,
          enabled: entry.spec.enabled,
          dynamic: entry.dynamic,
          description: entry.description,
          tz: entry.tz,
          spec: entry.spec,
          meta: entry.meta,
          addedAt: entry.addedAt,
          next: entry.next,
          nextAt: entry.next ? fmt.iso(entry.next, entry.tz) : null,
          done: entry.done,
          paused: Boolean(state.paused),
          pausedUntil: state.pausedUntil || null,
          pausedBy: state.pausedBy || null,
          pausedAt: state.pausedAt || null,
          lastFiredAt: state.lastFiredAt || null,
          lastPod: state.lastPod || null,
          lastOutcome: state.lastOutcome || null,
          lastDurationMs: state.lastDurationMs ? Number(state.lastDurationMs) : null,
          run: lease
        });
      }
      return out;
    },
    async addDynamic(spec, meta) {
      if (!config.allowDynamic) throw Object.assign(new Error('Dynamic schedules are disabled'), { code: 'SCHEDULER_DYNAMIC_DISABLED' });
      const dynamicCount = Array.from(entries.values()).filter((e) => e.dynamic).length;
      if (dynamicCount >= config.maxDynamic) throw Object.assign(new Error(`At most ${config.maxDynamic} dynamic schedules`), { code: 'SCHEDULER_LIMIT' });
      const s = { ...spec };
      if (!s.id) s.id = model.makeId(random);
      if (entries.has(s.id) && !entries.get(s.id).dynamic) throw Object.assign(new Error('A static schedule has this id'), { code: 'SCHEDULER_STATIC_READONLY' });
      if (Array.from(entries.values()).some((e) => e.spec.name === s.name && e.spec.id !== s.id)) {
        throw Object.assign(new Error('Schedule names must be unique'), { code: 'SCHEDULER_BAD_COMMAND' });
      }
      const result = v.validateSchedule(s, { now: now(), defaults: defaultsTz(), coordination, minIntervalS: settings.minIntervalS, clusterMinIntervalS: settings.clusterMinIntervalS, calendar: cfg.calendar });
      const errors = result.issues.filter((i) => i.level === 'error');
      if (errors.length) throw Object.assign(new Error(errors.map((e) => e.message).join('; ')), { code: 'SCHEDULER_INVALID', issues: errors });
      const before = entries.get(s.id) ? entries.get(s.id).spec : null;
      const entry = { spec: result.spec, meta, addedAt: now() };
      await store.addDynamic(node.id, entry);
      addEntry(result.spec, { dynamic: true, meta, addedAt: entry.addedAt });
      hub.emitEvent(eventBase('schedule.added', entries.get(s.id), { actor: meta.actor, source: meta.source, reason: meta.reason, before, after: result.spec }));
      arm();
      hub.publish();
      return result.spec;
    },
    async removeDynamic(sid, meta) {
      const entry = findEntry(sid);
      if (!entry) throw Object.assign(new Error(`Unknown schedule ${sid}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      if (!entry.dynamic) throw Object.assign(new Error('Static schedules live in the flow'), { code: 'SCHEDULER_STATIC_READONLY' });
      await store.removeDynamic(node.id, entry.spec.id);
      entries.delete(entry.spec.id);
      if (durable && settings.role === 'master') {
        if (durablePoll) await durablePoll;
        await reconcileDurable();
      }
      hub.metrics.nextFire.remove({ node: nodeLabel, schedule: 'dynamic' });
      hub.emitEvent(eventBase('schedule.removed', entry, { actor: meta.actor, source: meta.source, reason: meta.reason, before: entry.spec, after: null }));
      arm();
      hub.publish();
      return entry.spec;
    },
    describeSpec(spec) {
      const s = { id: 'prev00', name: 'preview', ...spec };
      const result = v.validateSchedule(s, { now: now(), defaults: defaultsTz(), coordination, minIntervalS: settings.minIntervalS, clusterMinIntervalS: settings.clusterMinIntervalS, calendar: cfg.calendar });
      const errors = result.issues.filter((i) => i.level === 'error');
      if (errors.length) return { valid: false, issues: result.issues };
      const zone = result.tz.tz;
      const runs = model.nextRuns(result.spec, { from: now(), count: 10, tz: zone, calendar: cfg.calendar, anchorMs: now() });
      return {
        valid: true,
        description: d.describe(result.spec),
        tz: zone,
        issues: result.issues,
        next: runs.map((r) => ({ at: fmt.iso(r.at, zone), excluded: r.excluded }))
      };
    },
    setInvalid(code) { invalid = code; updateStatus(); },
    updateStatus,
    async close({ removed = false } = {}) {
      closed = true;
      timer.clear();
      for (const t of timers) t.cancel();
      timers.clear();
      for (const run of ownRuns.values()) if (run.timer) run.timer.cancel();
      ownRuns.clear();
      pendingQueued.clear();
      if (durablePoll) await durablePoll;
      await Promise.allSettled(pendingEnqueues);
      if (durable && removed && settings.role === 'master') {
        const cancelled = await durable.reconcile([]);
        for (const sid of cancelled) k.log.warn(`Cancelled pending deliveries of removed schedule ${sid}`, { key: 'DURABLE_SCHEDULE_REMOVED' });
      }
      for (const entry of entries.values()) {
        hub.metrics.nextFire.remove({ node: nodeLabel, schedule: metricName(entry) });
      }
    }
  };

  function findEntry(ref) {
    if (entries.has(ref)) return entries.get(ref);
    for (const entry of entries.values()) if (entry.spec.name === ref) return entry;
    return null;
  }

  function finishRun(runId, entry, startedAt, { actor = null, source = null, outcome = 'ok' } = {}) {
    const own = ownRuns.get(runId);
    if (own) {
      own.timer.cancel();
      timers.delete(own.timer);
      ownRuns.delete(runId);
      hub.metrics.runsActive.inc({ node: nodeLabel, schedule: entry ? metricName(entry) : '' }, -1);
    }
    const durationMs = startedAt ? now() - startedAt : null;
    if (durationMs !== null) hub.metrics.runDuration.observe({ node: nodeLabel, schedule: entry ? metricName(entry) : '' }, durationMs / 1000);
    if (entry && store) {
      entry.state.lastOutcome = outcome;
      entry.state.lastDurationMs = durationMs;
      store.recordOutcome(node.id, entry.spec.id, { lastOutcome: outcome, lastDurationMs: durationMs === null ? '' : durationMs }).catch(() => {});
    }
    hub.emitEvent(eventBase('run.released', entry, { runId, outcome, actor, source }));
    const scope = own ? own.scope : entry ? scopeKey(entry.spec.id) : 'node';
    if (pendingQueued.has(scope)) retryQueued(scope);
    updateStatus();
    hub.publish();
  }
}

module.exports = { createEngine };

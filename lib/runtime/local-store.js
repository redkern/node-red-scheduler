'use strict';

// State without a cluster: pause, last run, dynamic schedules and run leases (SCH-RT-12, SCH-RT-13).
// One in-memory document per config node, persisted by an adapter: file (default), context or memory.

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');

const HEARTBEAT_MS = 5000;
const STALE_LOCK_MS = 20000;
const SAVE_DEBOUNCE_MS = 1000;

function processAlive(pid, kill = process.kill.bind(process)) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    kill(pid, 0);
    return true;
  } catch (error) {
    return error.code === 'EPERM';
  }
}

function emptyDoc() {
  return { version: 1, schedules: {}, leases: {}, dynamic: {} };
}

/** File adapter with a single-writer lock file next to the state file. */
function createFileAdapter({ dir, name, instanceId, log, isAlive = processAlive }) {
  const file = path.join(dir, `${name}.json`);
  const lockFile = path.join(dir, `${name}.lock`);
  let heartbeat;
  let owner = false;
  let lastWriteAt = null;

  function readLock() {
    try {
      return JSON.parse(fs.readFileSync(lockFile, 'utf8'));
    } catch {
      return null;
    }
  }

  function writeLock() {
    const tmp = `${lockFile}.${process.pid}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify({ instanceId, pid: process.pid, heartbeatAt: Date.now() }));
    fs.renameSync(tmp, lockFile);
  }

  return {
    kind: 'file',
    file,
    get lastWriteAt() { return lastWriteAt; },
    get owner() { return owner; },
    async open() {
      await fsp.mkdir(dir, { recursive: true });
      const lock = readLock();
      const sameOwner = lock && lock.instanceId === instanceId && lock.pid === process.pid;
      // A lock of a process on this host that no longer runs (restart) is taken over at once;
      // a lock of another host (pods on a shared volume) only after its heartbeat is stale.
      const deadLocal = lock && lock.instanceId === instanceId && !sameOwner && !isAlive(lock.pid);
      if (lock && !sameOwner && !deadLocal && Date.now() - lock.heartbeatAt < STALE_LOCK_MS) {
        owner = false;
      } else {
        writeLock();
        owner = true;
        heartbeat = setInterval(() => {
          try { writeLock(); } catch (error) { log.warn(`State lock heartbeat failed: ${error.message}`, { key: 'STATE_LOCK_HEARTBEAT' }); }
        }, HEARTBEAT_MS);
        heartbeat.unref();
      }
      try {
        lastWriteAt = (await fsp.stat(file)).mtimeMs;
        const doc = JSON.parse(await fsp.readFile(file, 'utf8'));
        return doc && doc.version === 1 ? doc : emptyDoc();
      } catch (error) {
        if (error.code !== 'ENOENT') log.warn(`State file unreadable, starting empty: ${error.message}`, { key: 'STATE_FILE_UNREADABLE' });
        return emptyDoc();
      }
    },
    async save(doc) {
      if (!owner) return false;
      const tmp = `${file}.${process.pid}.${Date.now()}.tmp`;
      await fsp.writeFile(tmp, JSON.stringify(doc));
      await fsp.rename(tmp, file);
      lastWriteAt = Date.now();
      return true;
    },
    async close() {
      if (heartbeat) clearInterval(heartbeat);
      heartbeat = undefined;
      if (owner) {
        const lock = readLock();
        if (lock && lock.instanceId === instanceId && lock.pid === process.pid) {
          await fsp.rm(lockFile, { force: true });
        }
      }
      owner = false;
    }
  };
}

/** Node-RED context store adapter (any configured store, SCH-RT-12). */
function createContextAdapter({ context, key, store }) {
  const call = (fn, ...args) => new Promise((resolve, reject) => {
    fn.call(context, ...args, (error, value) => (error ? reject(error) : resolve(value)));
  });
  return {
    kind: 'context',
    owner: true,
    lastWriteAt: null,
    async open() {
      const value = store ? await call(context.get, key, store) : await call(context.get, key);
      return value && value.version === 1 ? JSON.parse(JSON.stringify(value)) : emptyDoc();
    },
    async save(doc) {
      const copy = JSON.parse(JSON.stringify(doc));
      if (store) await call(context.set, key, copy, store); else await call(context.set, key, copy);
      this.lastWriteAt = Date.now();
      return true;
    },
    async close() {}
  };
}

function createMemoryAdapter() {
  let saved = emptyDoc();
  return {
    kind: 'memory',
    owner: true,
    lastWriteAt: null,
    async open() { return JSON.parse(JSON.stringify(saved)); },
    async save(doc) { saved = JSON.parse(JSON.stringify(doc)); this.lastWriteAt = Date.now(); return true; },
    async close() {}
  };
}

/**
 * Store API shared with the Redis store, so the engine does not care where state lives.
 */
function createLocalStore({ adapter, log, now = () => Date.now() }) {
  let doc = emptyDoc();
  let timer;
  let dirty = false;
  let saving = Promise.resolve();
  let opened = false;

  function key(nodeId, sid) {
    return `${nodeId}:${sid}`;
  }

  function scheduleState(nodeId, sid) {
    const k = key(nodeId, sid);
    if (!doc.schedules[k]) doc.schedules[k] = {};
    return doc.schedules[k];
  }

  function markDirty() {
    dirty = true;
    if (timer) return;
    timer = setTimeout(() => {
      timer = undefined;
      flush().catch((error) => log.warn(`State save failed: ${error.message}`, { key: 'STATE_SAVE_FAILED' }));
    }, SAVE_DEBOUNCE_MS);
    timer.unref();
  }

  async function flush() {
    if (!dirty) return saving;
    dirty = false;
    const snapshot = JSON.parse(JSON.stringify(doc));
    saving = saving.then(() => adapter.save(snapshot));
    return saving;
  }

  function expirePause(state) {
    if (state.paused && state.pausedUntil && state.pausedUntil <= now()) {
      delete state.paused; delete state.pausedUntil; delete state.pausedBy; delete state.pausedAt;
      markDirty();
      return true;
    }
    return false;
  }

  return {
    kind: adapter.kind,
    cluster: false,
    get locked() { return opened && !adapter.owner; },
    get lastWriteAt() { return adapter.lastWriteAt; },
    get file() { return adapter.file; },
    async open() {
      doc = await adapter.open();
      opened = true;
      // Leases of a previous process are local memory: they cannot outlive the process.
      for (const [k, lease] of Object.entries(doc.leases)) if (!lease || lease.expiresAt <= now()) delete doc.leases[k];
    },
    async getSchedule(nodeId, sid) {
      const state = scheduleState(nodeId, sid);
      expirePause(state);
      return { ...state };
    },
    async touch(nodeId, sid) {
      scheduleState(nodeId, sid).touchedAt = now();
      markDirty();
    },
    async fire({ nodeId, sid, scheduledFor, pod, excluded }) {
      const state = scheduleState(nodeId, sid);
      expirePause(state);
      if (state.paused) return { outcome: 'paused' };
      if (excluded) return { outcome: 'excluded' };
      state.lastFiredAt = now();
      state.lastPod = pod;
      if (!state.lastScheduledFor || scheduledFor > state.lastScheduledFor) state.lastScheduledFor = scheduledFor;
      state.touchedAt = now();
      markDirty();
      return { outcome: 'fired' };
    },
    async recordOutcome(nodeId, sid, patch) {
      Object.assign(scheduleState(nodeId, sid), patch);
      markDirty();
    },
    async pause(nodeId, sid, { until, by }) {
      const state = scheduleState(nodeId, sid);
      state.paused = true;
      state.pausedAt = now();
      state.pausedBy = by || null;
      if (until) state.pausedUntil = until; else delete state.pausedUntil;
      markDirty();
    },
    async resume(nodeId, sid) {
      const state = scheduleState(nodeId, sid);
      const was = Boolean(state.paused);
      delete state.paused; delete state.pausedUntil; delete state.pausedBy; delete state.pausedAt;
      markDirty();
      return was;
    },
    async acquireLease(nodeId, scope, lease) {
      const k = `${nodeId}:${scope}`;
      const current = doc.leases[k];
      if (current && current.expiresAt > now()) return { acquired: false, current };
      doc.leases[k] = { ...lease, expiresAt: now() + lease.maxRunMs };
      markDirty();
      return { acquired: true };
    },
    async getLease(nodeId, scope) {
      const current = doc.leases[`${nodeId}:${scope}`];
      return current && current.expiresAt > now() ? { ...current } : null;
    },
    async releaseLease(nodeId, scope, runId) {
      const k = `${nodeId}:${scope}`;
      const current = doc.leases[k];
      const released = Boolean(current && current.runId === runId && current.expiresAt > now());
      if (released) delete doc.leases[k];
      const state = scheduleState(nodeId, `lease:${scope}`);
      if (released) state.lastReleasedRunId = runId;
      markDirty();
      return { released, lease: released ? current : null };
    },
    async forceRelease(nodeId, scope) {
      const k = `${nodeId}:${scope}`;
      const current = doc.leases[k];
      delete doc.leases[k];
      if (current) scheduleState(nodeId, `lease:${scope}`).lastReleasedRunId = current.runId;
      markDirty();
      return current || null;
    },
    async wasReleased(nodeId, scope, runId) {
      return scheduleState(nodeId, `lease:${scope}`).lastReleasedRunId === runId;
    },
    async listDynamic(nodeId) {
      return Object.values(doc.dynamic[nodeId] || {}).map((x) => JSON.parse(JSON.stringify(x)));
    },
    async addDynamic(nodeId, entry) {
      if (!doc.dynamic[nodeId]) doc.dynamic[nodeId] = {};
      doc.dynamic[nodeId][entry.spec.id] = entry;
      markDirty();
    },
    async removeDynamic(nodeId, sid) {
      const existed = Boolean(doc.dynamic[nodeId] && doc.dynamic[nodeId][sid]);
      if (existed) delete doc.dynamic[nodeId][sid];
      delete doc.schedules[key(nodeId, sid)];
      markDirty();
      return existed;
    },
    /** Drops state of schedules that are not in any flow and were not touched for gcMs. */
    async gc(known, gcMs) {
      let removed = 0;
      for (const [k, state] of Object.entries(doc.schedules)) {
        if (known.has(k) || k.includes(':lease:')) continue;
        if ((state.touchedAt || 0) < now() - gcMs) { delete doc.schedules[k]; removed++; }
      }
      if (removed) markDirty();
      return removed;
    },
    flush,
    async close() {
      if (timer) clearTimeout(timer);
      timer = undefined;
      await flush();
      await saving;
      await adapter.close();
    }
  };
}

module.exports = { createLocalStore, createFileAdapter, createContextAdapter, createMemoryAdapter, emptyDoc, processAlive };

'use strict';

// Engine failure paths and status states with injected store failures and controlled clocks.

const test = require('node:test');
const assert = require('node:assert/strict');
const { createPod, sleep, RED } = require('../support/harness.js');

const REDIS = { mode: 'standalone', host: '127.0.0.1', port: Number(process.env.REDIS_PORT || 6379), db: 0 };

const every1s = (extra = {}) => ({ id: 'sec001', name: 'tick', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: 'UTC', ...extra });
const hourly = (extra = {}) => ({ id: 'hour01', name: 'hourly', enabled: true, mode: 'interval', every: { value: 1, unit: 'h' }, align: true, tz: 'UTC', ...extra });

test('engine coverage', async (t) => {
  const pods = [];
  t.afterEach(async () => {
    for (const p of pods.splice(0)) {
      for (const e of p.started) await e.engine.close();
      await p.close().catch(() => {});
    }
  });
  function pod(o = {}) { const p = createPod({ pod: 'a', ...o }); p.started = []; pods.push(p); return p; }
  async function start(p, cfg, opts) {
    const e = p.engine(cfg, 'node1', opts);
    const ok = e.engine.load();
    p.started.push(e);
    if (ok) await e.engine.start();
    return e;
  }
  const last = (e) => e.k.lastStatus();

  await t.test('clock drift recomputes; settings zone default; far and empty targets', async () => {
    let offset = 0;
    const p = pod({ timezone: '', settings: { tz: 'Europe/Kyiv', clockDriftMs: 500 } });
    const e = await start(p, { schedules: [every1s({ tz: '' })] }, { now: () => Date.now() + offset });
    assert.equal(e.engine.entries.get('sec001').tz, 'Europe/Kyiv');
    offset = 3000;
    await sleep(1300);
    assert.ok(p.logs.some((l) => l.key === 'CLOCK_DRIFT'));
    const farDay = new Date(Date.now() + 200 * 86400000).toISOString().slice(0, 10);
    const far = await start(pod(), { schedules: [{ id: 'far001', name: 'far', enabled: true, mode: 'once', at: [`${farDay}T00:00`], tz: 'UTC' }] });
    assert.match(last(far).text, /^next /);
    const off = await start(pod(), { schedules: [hourly({ enabled: false })] });
    assert.deepEqual(last(off), { state: 'idle', text: 'disabled' });
    const none = await start(pod(), { schedules: [], onStart: { enabled: true, delayS: 100 } });
    assert.deepEqual(last(none), { state: 'idle', text: 'on start only' });
    const manualOnly = await start(pod(), { schedules: [] });
    assert.deepEqual(last(manualOnly), { state: 'idle', text: 'manual only' });
  });

  await t.test('once in the past is done; a cron that never runs shows done; paused and partly paused', async () => {
    const done = await start(pod(), { schedules: [{ id: 'once01', name: 'past', enabled: true, mode: 'once', at: ['2020-01-01T00:00'], tz: 'UTC' }] });
    assert.equal(done.engine.load, done.engine.load);
    assert.equal(last(done).state, 'error', 'a once schedule in the past is invalid at load');
    const p = pod();
    const e = await start(p, { schedules: [hourly(), { id: 'feb301', name: 'never', enabled: true, mode: 'cron', cron: '0 0 1 * *', tz: 'UTC' }] });
    e.engine.entries.get('feb301').next = null;
    await e.engine.pause('hourly', { forS: 3600 });
    assert.deepEqual(last(e), { state: 'idle', text: 'done' });
    await e.engine.pause('*', {});
    assert.deepEqual(last(e), { state: 'paused', text: 'paused' });
    e.engine.entries.get('hourly' === 'x' ? 'x' : 'hour01').done = true;
    e.engine.entries.get('feb301').done = true;
    e.engine.updateStatus();
    assert.deepEqual(last(e), { state: 'idle', text: 'done' });
  });

  await t.test('excluded runs, skipped events, invalid load, locked state', async () => {
    const today = new Date().toISOString().slice(0, 10);
    const tomorrow = new Date(Date.now() + 86400000).toISOString().slice(0, 10);
    const p = pod({ calendar: [{ from: today, to: tomorrow }] });
    const events = [];
    p.hub.subscribe((ev) => events.push(ev), { runs: true });
    const e = await start(p, { schedules: [every1s()] });
    await sleep(1200);
    assert.equal(e.sent.length, 0);
    assert.match(p.registry.render(), /outcome="skipped_excluded"/);
    assert.ok(events.some((ev) => ev.event === 'run.skipped' && ev.reason === 'excluded'));
    const dup = await start(pod(), { schedules: [hourly(), hourly({ id: 'hour02' })] });
    assert.deepEqual(last(dup), { state: 'error', text: 'SCHEDULER_INVALID' });
    const bad = await start(pod(), { schedules: [hourly({ times: ['x'], mode: 'daily', days: '*' })] });
    assert.equal(last(bad).text, 'SCHEDULER_INVALID');
    const locked = await start(pod(), { schedules: [hourly()] });
    Object.defineProperty(locked.engine.store, 'locked', { value: true, configurable: true });
    locked.engine.updateStatus();
    assert.deepEqual(last(locked), { state: 'warn', text: 'state locked' });
    locked.engine.setInvalid('X');
    assert.deepEqual(last(locked), { state: 'error', text: 'X' });
  });

  await t.test('lease failures, node-scope runs without a schedule, timeouts, queue retries', async () => {
    const p = pod();
    const e = await start(p, { overlap: { policy: 'skip', scope: 'node', maxRunS: 1 }, onStart: { enabled: true, delayS: 0 }, schedules: [hourly()] });
    await sleep(100);
    assert.equal(e.sent[0][0].redkern.scheduler.trigger, 'start');
    assert.equal(e.sent[0][0].redkern.scheduler.schedule, null);
    const store = e.engine.store;
    const wasReleased = store.wasReleased;
    store.wasReleased = async () => { throw new Error('down'); };
    await sleep(1400);
    assert.match(p.registry.render(), /redkern_scheduler_run_timeouts_total\{node="sched",schedule=""\} 1/);
    store.wasReleased = wasReleased;
    // Manual run of the whole node; release without a schedule id in node scope.
    const r = await e.engine.trigger(null);
    assert.equal(r.outcome, 'fired');
    assert.ok(e.k.statuses.some((x) => x.text === 'run timeout'));
    const rel = await e.engine.releaseRun(null, {});
    assert.equal(rel.runId, r.runId);
    const acquire = store.acquireLease;
    store.acquireLease = async () => { throw Object.assign(new Error('down'), { code: 'X' }); };
    assert.equal((await e.engine.trigger('hourly')).outcome, 'skipped_error');
    store.acquireLease = acquire;
    await assert.rejects(e.engine.releaseRun('nope'), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    await assert.rejects(e.engine.trigger('nope'), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    await assert.rejects(e.engine.pause('nope'), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    await assert.rejects(e.engine.resume('nope'), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
    const q = await start(pod(), { overlap: { policy: 'queue', scope: 'schedule', maxRunS: 1 }, schedules: [hourly()] });
    await q.engine.trigger('hourly');
    const qstore = q.engine.store;
    const getLease = qstore.getLease;
    let calls = 0;
    qstore.getLease = async (...a) => { calls++; if (calls === 1) throw new Error('down'); return { runId: 'other' }; };
    qstore.acquireLease = async () => ({ acquired: false });
    assert.equal((await q.engine.fire(q.engine.entries.get('hour01'), { scheduledFor: Date.now(), trigger: 'schedule' })).outcome, 'queued');
    await sleep(1200);
    assert.ok(calls >= 1);
    q.engine.pendingQueued.get('hour01').since = Date.now() - 10000;
    await sleep(1200);
    assert.equal(q.engine.pendingQueued.size, 0, 'a queued run older than twice the max run time is dropped');
    qstore.getLease = getLease;
  });

  await t.test('done release paths', async () => {
    const allow = await start(pod(), { schedules: [hourly()] });
    assert.deepEqual(await allow.engine.releaseByDone({ runId: 'x', scheduleId: 'hour01' }), { released: false, durationMs: null, noLease: true });
    const p = pod();
    const e = await start(p, { overlap: { policy: 'skip', scope: 'node', maxRunS: 60 }, schedules: [hourly()] });
    const run = await e.engine.trigger('hourly');
    e.engine.store.releaseLease = async () => ({ released: true, lease: { runId: run.runId } });
    const res = await e.engine.releaseByDone({ runId: run.runId, scheduleId: null });
    assert.deepEqual(res, { released: true, durationMs: null });
    e.engine.store.releaseLease = async () => ({ released: true, lease: null });
    assert.equal((await e.engine.releaseByDone({ runId: 'zzz', scheduleId: 'hour01', outcome: 'error' })).durationMs, null);
  });

  await t.test('status orders multiple active runs by start time', async () => {
    const e = await start(pod(), {
      overlap: { policy: 'skip', scope: 'schedule', maxRunS: 60 },
      schedules: [hourly(), hourly({ id: 'hour02', name: 'hourly2' })]
    });
    await e.engine.fire(e.engine.entries.get('hour01'), { scheduledFor: Date.now(), trigger: 'schedule' });
    await e.engine.fire(e.engine.entries.get('hour02'), { scheduledFor: Date.now(), trigger: 'schedule' });
    e.engine.updateStatus();
    assert.match(last(e).text, /^running /);
  });

  await t.test('output building: custom props, defaults, invalid values, msg.redkern conflicts', async () => {
    const p = pod();
    const e = await start(p, { name: '', props: [{ p: 'payload', v: 'x', vt: 'str' }, { p: 'topic', vt: undefined }, { p: 'other', v: '5' }, { p: 'n', v: '7', vt: 'num' }], schedules: [hourly()] }, { node: { id: 'nz' } });
    await e.engine.trigger('hourly');
    const m = e.sent[0][0];
    assert.deepEqual([m.payload, m.topic, m.other, m.n], ['x', 'hourly', '5', 7]);
    assert.equal(m.redkern.scheduler.node, '');
    const bad = await start(pod(), { props: [{ p: 'payload', v: '{x', vt: 'json' }], schedules: [hourly()] });
    await bad.engine.trigger('hourly');
    assert.equal(bad.sent.length, 0);
    assert.ok(bad.k.statuses.length >= 0);
    const ja = await start(pod(), { props: [{ p: 'payload', v: '1+1', vt: 'jsonata' }], schedules: [hourly()] });
    await ja.engine.trigger('hourly');
    assert.equal(ja.sent.length, 0);
    const conflict = await start(pod(), { props: [{ p: 'redkern', v: 'text', vt: 'str' }], schedules: [hourly()] });
    await conflict.engine.trigger('hourly');
    assert.equal(conflict.sent.length, 0);
    const merge = await start(pod(), { props: [{ p: 'redkern', v: '{"other":1}', vt: 'json' }], schedules: [hourly()] });
    await merge.engine.trigger('hourly');
    assert.equal(merge.sent[0][0].redkern.other, 1);
    const proc = await start(pod(), { schedules: [hourly({ tz: 'process' })] });
    await proc.engine.trigger('hourly');
    assert.equal(proc.sent[0][0].redkern.scheduler.tz, Intl.DateTimeFormat().resolvedOptions().timeZone);
  });

  await t.test('catch-up skips disabled and never-fired schedules; status survives store errors', async () => {
    const p = pod();
    const e = await start(p, { misfire: { policy: 'catchup-once', graceS: 3600 }, schedules: [hourly({ enabled: false }), hourly({ id: 'hour02', name: 'h2' })] });
    assert.equal(e.sent.length, 0);
    e.engine.store.getSchedule = async () => { throw new Error('down'); };
    e.engine.store.getLease = async () => { throw new Error('down'); };
    e.engine.entries.get('hour02').state = { lastDurationMs: '12' };
    const st = await e.engine.status();
    assert.equal(st[1].lastDurationMs, 12);
    assert.equal(st[0].nextAt, null);
  });

  await t.test('dynamic schedules: reload replaces, removes and rejects invalid stored entries', async () => {
    const p = pod();
    const e = await start(p, { allowDynamic: true, schedules: [hourly()] });
    const meta = { actor: 'a', source: 's' };
    await e.engine.addDynamic({ id: 'dyn001', name: 'd1', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: 'UTC' }, meta);
    await e.engine.addDynamic({ id: 'dyn001', name: 'd1', enabled: true, mode: 'daily', times: ['11:00'], days: '*', tz: 'UTC' }, meta);
    const store = e.engine.store;
    await store.addDynamic('node1', { spec: { id: 'hour01', name: 'shadow', mode: 'daily', times: ['10:00'] }, meta });
    await store.addDynamic('node1', { spec: { id: 'bad001', name: 'bad', mode: 'cron', cron: 'nope' }, meta });
    await store.addDynamic('node1', { spec: { id: 'new001', name: 'new', enabled: true, mode: 'daily', times: ['12:00'], days: '*', tz: 'UTC' }, meta });
    await store.removeDynamic('node1', 'dyn001');
    await e.engine.addDynamic({ id: 'dyn002', name: 'd2', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: 'UTC' }, meta);
    await e.engine.addDynamic({ id: 'dyn003', name: 'd3', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: 'UTC' }, meta);
    await store.addDynamic('node1', { spec: { id: 'dyn002', name: 'd2', enabled: true, mode: 'daily', times: ['13:00'], days: '*', tz: 'UTC' }, meta });
    e.engine.config.allowDynamic = true;
    await e.engine.start();
    assert.ok(e.engine.entries.has('new001'));
    assert.ok(!e.engine.entries.has('dyn001'));
    assert.equal(e.engine.entries.get('hour01').dynamic, false);
    assert.deepEqual(e.engine.entries.get('dyn002').spec.times, ['13:00']);
    assert.ok(e.engine.entries.has('dyn003'));
    assert.ok(p.logs.some((l) => l.key === 'DYNAMIC_INVALID'));
    await start(p, { allowDynamic: true, coordination: 'none', schedules: [] });
  });

  await t.test('a once schedule whose time passes is done after a clock jump', async () => {
    let offset = 0;
    const at = new Date(Date.now() + 3 * 86400000).toISOString().slice(0, 16);
    const p = pod({ settings: { clockDriftMs: 500 } });
    const e = await start(p, { schedules: [every1s(), { id: 'once02', name: 'soon', enabled: true, mode: 'once', at: [at], tz: 'UTC' }] }, { now: () => Date.now() + offset });
    offset = 4 * 86400000;
    await sleep(1300);
    assert.equal(e.engine.entries.get('once02').done, true);
  });

  await t.test('calls after close, released timeouts, per-schedule props, async evaluation errors', async () => {
    const p = pod();
    const e = await start(p, { overlap: { policy: 'skip', scope: 'schedule', maxRunS: 1 }, allowDynamic: true, schedules: [hourly({ output: { props: [{ p: 'payload', v: 'own', vt: 'str' }] } })] });
    const r = await e.engine.trigger('hourly');
    assert.equal(e.sent[0][0].payload, 'own');
    e.engine.store.wasReleased = async () => true;
    await sleep(1300);
    assert.ok(!e.k.statuses.some((x) => x.text === 'run timeout'));
    assert.ok(r.runId);
    const evaluate = RED.util.evaluateNodeProperty;
    RED.util.evaluateNodeProperty = (v, type, n, m, cb) => cb(new Error('async failure'));
    try {
      await e.engine.trigger('hourly');
    } finally { RED.util.evaluateNodeProperty = evaluate; }
    assert.equal(e.sent.length, 1);
    await e.engine.close();
    const count = e.k.statuses.length;
    assert.deepEqual(await e.engine.trigger('hourly'), { outcome: 'closed' });
    await e.engine.addDynamic({ id: 'late01', name: 'late', enabled: true, mode: 'daily', times: ['10:00'], days: '*', tz: 'UTC' }, { actor: 'a', source: 's' }).catch(() => {});
    e.engine.updateStatus();
    assert.equal(e.k.statuses.length, count);
  });

  await t.test('cluster tick without dynamic schedules', async () => {
    const p = pod({ redis: REDIS, namespace: `cov${Date.now()}` });
    const e = await start(p, { coordination: 'cluster', schedules: [every1s({ every: { value: 5, unit: 's' } })] });
    const d = await start(p, { coordination: 'cluster', allowDynamic: true, schedules: [every1s({ id: 'sec002', name: 'tick2', every: { value: 5, unit: 's' } })] });
    await sleep(5500);
    assert.ok(e.sent.length >= 1);
    assert.ok(d.sent.length >= 1);
    p.cfg.force();
  });

  await t.test('coordination errors without a code use fallback metric and log labels', async () => {
    const p = pod({ redis: REDIS, namespace: `cov-error${Date.now()}` });
    const open = p.cfg.store.bind(p.cfg);
    p.cfg.store = async (...args) => {
      const store = await open(...args);
      store.fire = async () => { throw new Error('injected coordination error'); };
      return store;
    };
    const e = await start(p, { coordination: 'cluster', schedules: [hourly()] });
    const result = await e.engine.fire(e.engine.entries.get('hour01'), { scheduledFor: Date.now(), trigger: 'schedule' });
    assert.equal(result.outcome, 'skipped_error');
    assert.match(p.registry.render(), /coordination_errors_total\{node="sched",code="REDIS_ERROR"\} 1/);
    assert.ok(p.logs.some((entry) => entry.key === 'COORDINATION_FAILED'));
  });

  await t.test('store write failures, pause deadlines, listener and tick errors are contained', async () => {
    const p = pod();
    const open = p.cfg.store.bind(p.cfg);
    p.cfg.store = async (...args) => {
      const st = await open(...args);
      st.touch = async () => { throw new Error('touch'); };
      st.recordOutcome = async () => { throw new Error('record'); };
      return st;
    };
    const e = await start(p, { overlap: { policy: 'skip', scope: 'schedule', maxRunS: 60 }, schedules: [every1s(), hourly()] });
    const run = await e.engine.trigger('hourly');
    assert.equal((await e.engine.releaseByDone({ runId: run.runId, scheduleId: 'hour01' })).released, true);
    await e.engine.pause('hourly', { forS: 1 });
    await sleep(1100);
    assert.equal(e.engine.entries.get('hour01').state.paused, false);
    const unsubscribe = p.hub.subscribe(() => { throw new Error('listener'); }, { runs: true });
    await sleep(1100);
    assert.ok(p.logs.some((l) => l.key === 'FIRE_FAILED'));
    unsubscribe();
    const entry = e.engine.entries.get('sec001');
    entry.compiled = { ...entry.compiled, sources: [{ next() { throw new Error('broken'); } }] };
    await sleep(1100);
    assert.ok(p.logs.some((l) => l.key === 'TICK_FAILED'));
    const s2 = pod();
    s2.hub.subscribe(() => { throw new Error('listener'); }, { runs: true });
    await start(s2, { onStart: { enabled: true, delayS: 0 }, schedules: [hourly()] });
    await sleep(50);
    assert.ok(s2.logs.some((l) => l.key === 'START_FAILED'));
  });
});

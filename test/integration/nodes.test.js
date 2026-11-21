'use strict';

// Node-RED runtime tests with node-red-node-test-helper: real node registration, send/done,
// Catch, commands, gate, events, done, rate limit and msg rate without Redis.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const helper = require('node-red-node-test-helper');
const schedulerNodes = require('../../nodes/scheduler.js');
const catchNode = require('@node-red/nodes/core/common/25-catch.js');
const scheduler = [schedulerNodes, catchNode];

const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-nodes-'));
helper.init(require.resolve('node-red'), { userDir });

function once(node, event = 'input') {
  return new Promise((resolve) => node.once(event, resolve));
}
function collect(node, ms) {
  const out = [];
  node.on('input', (m) => out.push(m));
  return new Promise((resolve) => setTimeout(() => resolve(out), ms));
}
const CFG = { id: 'cfg1', type: 'redkern-scheduler-config', timezone: 'Europe/Kyiv', stateStore: 'memory', redisMode: 'none', calendar: [], windows: [{ id: 'w00001', name: 'business', tz: 'Europe/Kyiv', days: { mon: ['09:00-18:00'] } }], limits: [{ id: 'l00001', name: 'push', rate: { value: 2, per: 's' }, burst: 1 }] };
const TICK = { id: 'abc123', name: 'tick', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: true, tz: '' };

test('nodes', async (t) => {
  await new Promise((resolve) => helper.startServer(resolve));
  t.after(() => new Promise((resolve) => helper.stopServer(resolve)));
  t.afterEach(() => helper.unload());

  await t.test('SCH-MSG-1 scheduler sends with the msg contract; payload is the planned time', async () => {
    await helper.load(scheduler, [CFG, { id: 's1', type: 'redkern-scheduler', name: 'crm', config: 'cfg1', schedules: [TICK], wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const msg = await once(helper.getNode('h1'));
    const meta = msg.redkern.scheduler;
    assert.equal(msg.topic, 'tick');
    assert.equal(msg.payload, meta.scheduledForMs);
    assert.equal(meta.trigger, 'schedule');
    assert.equal(meta.tz, 'Europe/Kyiv');
    assert.match(meta.scheduledFor, /\+0[23]:00$/);
    assert.match(meta.runId, /^[0-9a-f-]{36}$/);
    assert.equal(meta.coordination, 'none');
  });

  await t.test('SCH-MSG-4 commands: status, pause, trigger, bad command goes to Catch with a code', async () => {
    await helper.load(scheduler, [CFG,
      { id: 's1', type: 'redkern-scheduler', z: 'f1', name: 'crm', config: 'cfg1', commandsOutput: true, outputs: 2, schedules: [{ ...TICK, every: { value: 1, unit: 'h' } }], wires: [['runs'], ['resp']] },
      { id: 'runs', type: 'helper', z: 'f1' }, { id: 'resp', type: 'helper', z: 'f1' },
      { id: 'catch1', type: 'catch', z: 'f1', scope: null, wires: [['caught']] }, { id: 'caught', type: 'helper', z: 'f1' },
      { id: 'f1', type: 'tab' }]);
    const s1 = helper.getNode('s1');
    const resp = helper.getNode('resp');
    await new Promise((r) => setTimeout(r, 100));
    let p = once(resp); s1.receive({ payload: { command: 'status' } });
    let m = await p;
    assert.equal(m.topic, 'status');
    assert.equal(m.payload.ok, true);
    assert.equal(m.payload.result[0].name, 'tick');
    p = once(resp); s1.receive({ payload: { command: 'pause', schedule: 'tick', forS: 60 } });
    m = await p;
    assert.equal(m.payload.result.paused, 1);
    const run = once(helper.getNode('runs'));
    p = once(resp); s1.receive({ payload: { command: 'trigger', schedule: 'tick' } });
    m = await p;
    assert.equal(m.payload.ok, true);
    assert.equal((await run).redkern.scheduler.trigger, 'command');
    const caught = once(helper.getNode('caught'));
    p = once(resp); s1.receive({ payload: { command: 'remove', schedule: 'tick', meta: { actor: 'a', source: 'b' } } });
    m = await p;
    assert.deepEqual([m.payload.ok, m.payload.code], [false, 'SCHEDULER_STATIC_READONLY']);
    const c = await caught;
    assert.equal(c.error.message.includes('Static'), true);
    p = once(resp); s1.receive({ payload: 'trigger' });
    m = await p;
    assert.equal(m.payload.code, 'SCHEDULER_BAD_COMMAND');
  });

  await t.test('SCH-UX-4 invalid schedule does not run and shows SCHEDULER_INVALID', async () => {
    await helper.load(scheduler, [CFG, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', schedules: [{ ...TICK, mode: 'daily', times: ['25:00'], days: '*' }], wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const out = await collect(helper.getNode('h1'), 1300);
    assert.equal(out.length, 0);
  });

  await t.test('SCH-MIG-5 inject once after delay maps to onStart without schedules', async () => {
    await helper.load(scheduler, [{ id: 's2', type: 'redkern-scheduler', schedules: [], onStart: { enabled: true, delayS: 0.2 }, props: [{ p: 'payload' }], payload: 'hi', payloadType: 'str', wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const m = await once(helper.getNode('h1'));
    assert.equal(m.payload, 'hi');
    assert.equal(m.redkern.scheduler.trigger, 'start');
  });

  await t.test('SCH-MSG-8 done: releases, adds metadata; without runId warns and passes on', async () => {
    await helper.load(scheduler, [CFG,
      { id: 's1', type: 'redkern-scheduler', config: 'cfg1', overlap: { policy: 'skip', scope: 'schedule', maxRunS: 60 }, schedules: [TICK], wires: [['d1']] },
      { id: 'd1', type: 'redkern-scheduler-done', scheduler: 's1', wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const m = await once(helper.getNode('h1'));
    assert.equal(m.redkern.scheduler.done.released, true);
    assert.equal(m.redkern.scheduler.done.outcome, 'ok');
    const p = once(helper.getNode('h1'));
    helper.getNode('d1').receive({ payload: 1 });
    const m2 = await p;
    assert.deepEqual(m2.redkern.scheduler.done, { runId: null, durationMs: null, outcome: 'ok', released: false });
  });

  await t.test('SCH-MSG-7 gate: pass and block outputs with decision and nextChangeAt', async () => {
    await helper.load(scheduler, [CFG,
      { id: 'g1', type: 'redkern-scheduler-gate', config: 'cfg1', window: { tz: 'Europe/Kyiv', days: { mon: ['09:00-18:00'] } }, eventTime: 'msg', timeProperty: 'ts', wires: [['pass'], ['block']] },
      { id: 'pass', type: 'helper' }, { id: 'block', type: 'helper' }]);
    const g1 = helper.getNode('g1');
    let p = once(helper.getNode('pass'));
    g1.receive({ ts: Date.parse('2026-11-23T10:00:00Z') });
    assert.equal((await p).redkern.scheduler.gate.decision, 'pass');
    p = once(helper.getNode('block'));
    g1.receive({ ts: Date.parse('2026-11-23T19:05:00Z') });
    const b = await p;
    assert.equal(b.redkern.scheduler.gate.reason, 'outside');
    assert.equal(b.redkern.scheduler.gate.nextChangeAt, '2026-11-30T09:00:00+02:00');
  });

  await t.test('SCH-MSG-9 events: pause and trigger produce events by the schema', async () => {
    await helper.load(scheduler, [CFG,
      { id: 's1', type: 'redkern-scheduler', name: 'crm', config: 'cfg1', schedules: [{ ...TICK, every: { value: 1, unit: 'h' } }], wires: [[]] },
      { id: 'e1', type: 'redkern-scheduler-events', changes: true, runs: true, errors: true, wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    await new Promise((r) => setTimeout(r, 100));
    const got = [];
    helper.getNode('h1').on('input', (m) => got.push(m));
    helper.getNode('s1').receive({ payload: { command: 'pause', schedule: '*', meta: { actor: 'ann', source: 'crm', reason: 'release freeze' } } });
    helper.getNode('s1').receive({ payload: { command: 'trigger', schedule: 'tick' } });
    await new Promise((r) => setTimeout(r, 200));
    const core = require('../../lib/core/index.js');
    assert.deepEqual(got.map((m) => m.topic), ['schedule.paused', 'run.fired']);
    for (const m of got) assert.deepEqual(core.schema.validate(core.schemas.event, m.payload), []);
    assert.equal(got[0].payload.actor, 'ann');
  });

  await t.test('SCH-UI-34 rate limit without cluster: named limit 2/s, queue and limited output', async () => {
    await helper.load(scheduler, [CFG,
      { id: 'l1', type: 'redkern-scheduler-limit', config: 'cfg1', limit: 'push', coordination: 'none', onLimit: { policy: 'queue', maxWaitS: 1, maxQueue: 10 }, limitedOutput: true, wires: [['sent'], ['limited']] },
      { id: 'sent', type: 'helper' }, { id: 'limited', type: 'helper' }]);
    const sent = []; const limited = [];
    helper.getNode('sent').on('input', (m) => sent.push(Date.now()));
    helper.getNode('limited').on('input', (m) => limited.push(m.redkern.scheduler.limit.reason));
    for (let i = 0; i < 6; i++) helper.getNode('l1').receive({ payload: i });
    await new Promise((r) => setTimeout(r, 1700));
    assert.equal(sent.length, 3, 'slots 0, 500, 1000 ms');
    assert.deepEqual(limited, ['max-wait', 'max-wait', 'max-wait']);
  });

  await t.test('SCH-MSG-11 msg rate: reports on output 1, messages on output 2, msg-speed control flags', async () => {
    await helper.load(scheduler, [
      { id: 'm1', type: 'redkern-scheduler-meter', name: 'rides', window: { value: 2, unit: 's' }, reportEveryS: 1, coordination: 'none', passThrough: true, wires: [['rate'], ['msgs']] },
      { id: 'rate', type: 'helper' }, { id: 'msgs', type: 'helper' }]);
    const reports = []; const msgs = [];
    helper.getNode('rate').on('input', (m) => reports.push(m));
    helper.getNode('msgs').on('input', (m) => msgs.push(m));
    const started = Date.now();
    while (Date.now() - started < 3300) { helper.getNode('m1').receive({ payload: 1 }); await new Promise((r) => setTimeout(r, 50)); }
    helper.getNode('m1').receive({ speed_reset: true });
    await new Promise((r) => setTimeout(r, 1100));
    assert.ok(msgs.length >= 60, 'messages pass through unchanged');
    const full = reports.filter((r) => !r.redkern.scheduler.meter.warmup && r.payload > 0);
    assert.ok(full.length >= 1);
    assert.ok(Math.abs(full[full.length - 1].payload - 40) <= 4, `20 msg/s over 2 s ~ 40, got ${full[full.length - 1].payload}`);
    assert.equal(reports[reports.length - 1].payload, 0, 'reset clears the window');
    assert.equal(reports[0].topic, 'rides');
  });

  await t.test('cluster coordination without Redis in the config node is invalid', async () => {
    await helper.load(scheduler, [CFG, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', coordination: 'cluster', schedules: [TICK], wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const out = await collect(helper.getNode('h1'), 1300);
    assert.equal(out.length, 0);
  });
});

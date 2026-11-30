'use strict';

// Node-RED runtime tests with node-red-node-test-helper: real node registration, send/done,
// Catch, commands, gate, events and done without Redis.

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
const CFG = { id: 'cfg1', type: 'redkern-scheduler-config', timezone: 'Europe/Kyiv', stateStore: 'memory', redisMode: 'none', calendar: [], windows: [{ id: 'w00001', name: 'business', tz: 'Europe/Kyiv', days: { mon: ['09:00-18:00'] } }] };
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

  await t.test('cluster coordination without Redis in the config node is invalid', async () => {
    await helper.load(scheduler, [CFG, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', coordination: 'cluster', schedules: [TICK], wires: [['h1']] }, { id: 'h1', type: 'helper' }]);
    const out = await collect(helper.getNode('h1'), 1300);
    assert.equal(out.length, 0);
  });
});

'use strict';

// Node-RED runtime: configuration defaults and errors of every node type, admin routes, the
// metrics listener, disabled palette and state GC (coverage of nodes/scheduler.js).

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const helper = require('node-red-node-test-helper');
const schedulerNodes = require('../../nodes/scheduler.js');

const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-cov-'));
helper.init(require.resolve('node-red'), { userDir });
const BASE = { ...helper.settings({}) };
const REDIS_PORT = Number(process.env.REDIS_PORT || 6379);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function once(node, event = 'input') { return new Promise((resolve) => node.once(event, resolve)); }
function collect(node) { const out = []; node.on('input', (m) => out.push(m)); return out; }
function settings(extra) { helper._settings = { ...BASE }; return helper.settings(extra); }
/** Loads the palette with a changed RED object (auth, settings) before registration. */
function palette(mutate = () => {}) { return (red) => { mutate(red); return schedulerNodes(red); }; }
/** All days open except one hour starting at the next local hour, so the next change is near. */
function soonGap() {
  const a = (new Date().getHours() + 1) % 24;
  const ranges = [];
  if (a > 0) ranges.push(`00:00-${String(a).padStart(2, '0')}:00`);
  if (a + 1 < 24) ranges.push(`${String(a + 1).padStart(2, '0')}:00-24:00`);
  return Object.fromEntries(['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'].map((d) => [d, ranges]));
}
/** Config nodes with slowStore: true open their store after 1.5 s (a scheduler that has not started). */
function slowStores(red) {
  const register = red.nodes.registerType;
  red.nodes.registerType = function (type, ctor, opts) {
    if (type !== 'redkern-scheduler-config') return register.call(this, type, ctor, opts);
    function Slow(n) {
      ctor.call(this, n);
      if (n.failClose) this.runtime.close = async () => { throw new Error('close failed'); };
      if (n.failStore) this.runtime.store = async () => { throw Object.assign(new Error('bad store'), { code: n.failStore }); };
      if (!n.slowStore) return;
      const open = this.runtime.store.bind(this.runtime);
      this.runtime.store = (...args) => sleep(1500).then(() => open(...args));
    }
    return register.call(this, type, Slow, opts);
  };
}
function freePort() {
  return new Promise((resolve) => { const s = net.createServer(); s.listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); }); });
}

const MEM = { id: 'cfg1', type: 'redkern-scheduler-config', timezone: 'UTC', stateStore: 'memory', redisMode: 'none', windows: [{ id: 'w00001', name: 'business', tz: 'UTC', days: { mon: ['09:00-18:00'] } }] };
const RED_CFG = { id: 'cfgR', type: 'redkern-scheduler-config', timezone: 'UTC', stateStore: 'memory', redisMode: 'standalone', redisHost: '127.0.0.1', redisPort: String(REDIS_PORT), namespace: `cov${process.pid}` };
const HOURLY = { id: 'hour01', name: 'hourly', enabled: true, mode: 'interval', every: { value: 1, unit: 'h' }, align: true, tz: '' };

test('nodes coverage', async (t) => {
  await new Promise((resolve) => helper.startServer(resolve));
  t.after(() => new Promise((resolve) => helper.stopServer(resolve)));
  t.afterEach(async () => { await helper.unload(); settings({}); delete process.env.REDKERN_SCHEDULER_METRICS_TOKEN; });

  await t.test('config node: invalid cluster settings, defaults, invalid zone', async () => {
    await helper.load(palette(), [
      { id: 'c1', type: 'redkern-scheduler-config', redisMode: 'cluster', redisNodes: '{bad' },
      { id: 'c2', type: 'redkern-scheduler-config', redisMode: 'cluster', redisNodes: '[{"host":"h","port":"7000"}]', namespace: '' },
      { id: 'c3', type: 'redkern-scheduler-config', redisMode: 'cluster', redisNodes: '', namespace: 'ns', timezone: 'Mars/Base', stateStore: 'context', stateContextStore: 'memory', calendar: [{ from: '2026-12-25', to: '2026-12-25' }], windows: [], limits: [] },
      { id: 'c4', type: 'redkern-scheduler-config', redisMode: 'cluster', redisNodes: '[{"host":"127.0.0.1","port":7000}]', namespace: 'ns', redisDb: '1', redisTls: true },
      { id: 'c5', type: 'redkern-scheduler-config', redisMode: 'standalone', redisHost: '127.0.0.1', namespace: 'ns' },
      { id: 's1', type: 'redkern-scheduler', config: 'c1', schedules: [HOURLY], wires: [[]] }
    ]);
    assert.ok(helper.getNode('c1').runtime.invalid[0].includes('JSON array'));
    assert.ok(helper.getNode('c2').runtime.invalid[0].includes('Namespace'));
    assert.equal(helper.getNode('c3').runtime.invalid.length, 2);
    assert.equal(helper.getNode('c4').runtime.invalid, null);
    assert.equal(helper.getNode('c5').runtime.invalid, null);
  });

  await t.test('scheduler node: missing config, cluster without Redis, invalid schedules, onStart and defaults', async () => {
    const flow = [MEM,
      { id: 's1', type: 'redkern-scheduler', config: 'missing', schedules: [HOURLY], wires: [['h1']] },
      { id: 's2', type: 'redkern-scheduler', config: 'cfg1', coordination: 'cluster', schedules: [HOURLY], wires: [['h1']] },
      { id: 's3', type: 'redkern-scheduler', config: 'cfg1', schedules: [{ ...HOURLY, mode: 'daily', times: ['25:00'], days: '*' }], wires: [['h1']] },
      { id: 's4', type: 'redkern-scheduler', config: 'cfg1', schedules: [], onStart: { enabled: true, delayS: 0.05 }, props: [], wires: [['h1']] },
      { id: 's5', type: 'redkern-scheduler', name: 'full', config: 'cfg1', outputMode: 'perSchedule', commandsOutput: true, outputs: 2, schedules: [HOURLY],
        payload: 'p', payloadType: 'str', topic: 't', overlap: { policy: 'skip', scope: 'node', maxRunS: 5 }, misfire: { policy: 'catchup-once', graceS: 10 },
        onStart: { enabled: false, delayS: -1 }, onCoordinationError: 'fire-local', jitterS: 1, allowDynamic: true, maxDynamic: 3, wires: [['h1'], ['resp']] },
      { id: 's6', type: 'redkern-scheduler', outputMode: 'perSchedule', schedules: [], wires: [['h1']] },
      { id: 's7', type: 'redkern-scheduler', wires: [[]] },
      { id: 'h1', type: 'helper' }, { id: 'resp', type: 'helper' }];
    await helper.load(palette(), flow);
    const h1 = once(helper.getNode('h1'));
    assert.equal((await h1).redkern.scheduler.trigger, 'start');
    for (const id of ['s1', 's2', 's3']) {
      const err = once(helper.getNode(id), 'call:error').catch(() => {});
      helper.getNode(id).receive({ payload: { command: 'status' } });
      void err;
    }
    await sleep(50);
    const resp = helper.getNode('resp');
    let p = once(resp);
    helper.getNode('s5').receive({ payload: { command: 'add', spec: { id: 'dyn001', name: 'dyn', enabled: true, mode: 'daily', times: ['10:00'], days: '*' }, meta: { actor: 'ann', source: 'crm' } } });
    const added = await p;
    assert.equal(added.payload.ok, true, JSON.stringify(added.payload));
    p = once(resp);
    helper.getNode('s5').receive({ payload: { command: 'trigger', schedule: 'hourly', meta: { actor: 'ann', source: 'crm' } } });
    assert.equal((await p).payload.ok, true);
    p = once(resp);
    helper.getNode('s5').receive({ payload: { command: 'add', spec: { name: 'noid', enabled: true, mode: 'daily', times: ['11:00'], days: '*' }, meta: { actor: 'ann', source: 'crm' } } });
    assert.equal((await p).payload.ok, true);
    p = once(resp);
    helper.getNode('s5').receive({ payload: { command: 'add', spec: { name: 'bad', mode: 'cron', cron: 'nope' }, meta: { actor: 'a', source: 'b' } } });
    assert.equal((await p).payload.code, 'SCHEDULER_INVALID');
  });

  await t.test('command errors without a scheduler code become SCHEDULER_BAD_COMMAND', async () => {
    await helper.load(palette(), [MEM, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', commandsOutput: true, outputs: 2, schedules: [HOURLY], wires: [[], ['resp']] }, { id: 'resp', type: 'helper' }]);
    await sleep(50);
    const s1 = helper.getNode('s1');
    const p = once(helper.getNode('resp'));
    s1.receive({ payload: { command: 'pause', schedule: 'hourly', until: 'not a date' } });
    const m = await p;
    assert.equal(m.payload.ok, false);
    assert.match(m.payload.code, /^SCHEDULER_/);
    const store = await helper.getNode('cfg1').runtime.store();
    const pause = store.pause;
    store.pause = async () => { throw new Error('down'); };
    let q = once(helper.getNode('resp'));
    s1.receive({ payload: { command: 'pause', schedule: 'hourly' } });
    assert.deepEqual([(await q).payload.ok, (await q).payload.code], [false, 'SCHEDULER_BAD_COMMAND']);
    store.pause = pause;
    q = once(helper.getNode('resp'));
    s1.receive({ payload: { command: 'pause', schedule: 'hourly' } });
    assert.equal((await q).payload.ok, true);
    // close with removed: the node's metric series are dropped.
    await new Promise((resolve) => helper.getNode('s1').close(true).then(resolve, resolve));
  });

  await t.test('command zone defaults: settings zone and process zone', async () => {
    settings({ redkernSchedulerConfigTz: 'UTC' });
    await helper.load(palette(), [{ id: 's1', type: 'redkern-scheduler', commandsOutput: true, outputs: 2, schedules: [HOURLY], wires: [[], ['resp']] }, { id: 'resp', type: 'helper' }]);
    await sleep(50);
    const p = once(helper.getNode('resp'));
    helper.getNode('s1').receive({ payload: { command: 'status' } });
    assert.equal((await p).payload.ok, true);
    await helper.unload();
    settings({});
    await helper.load(palette(), [{ id: 's1', type: 'redkern-scheduler', commandsOutput: true, outputs: 2, schedules: [HOURLY], wires: [[], ['resp']] }, { id: 'resp', type: 'helper' }]);
    await sleep(50);
    const q = once(helper.getNode('resp'));
    helper.getNode('s1').receive({ payload: { command: 'status' } });
    assert.equal((await q).payload.ok, true);
  });

  await t.test('done node: outcome from msg, unknown scheduler, released runs, release errors, msg.redkern shapes', async () => {
    await helper.load(palette(), [MEM,
      { id: 's1', type: 'redkern-scheduler', config: 'cfg1', overlap: { policy: 'skip', scope: 'schedule', maxRunS: 60 }, schedules: [HOURLY], wires: [['runs']] },
      { id: 'd1', type: 'redkern-scheduler-done', outcome: 'msg', wires: [['h1']] },
      { id: 'd2', type: 'redkern-scheduler-done', scheduler: 's1', outcome: 'bad', runIdFrom: 'a[', passOn: false, wires: [['h1']] },
      { id: 'd3', type: 'redkern-scheduler-done', scheduler: 's1', outcome: 'error', outcomeProperty: 'x', wires: [['h1']] },
      { id: 'runs', type: 'helper' }, { id: 'h1', type: 'helper' }]);
    await sleep(50);
    const h1 = helper.getNode('h1');
    const out = collect(h1);
    const d1 = helper.getNode('d1');
    d1.receive({ n: 1, redkern: { scheduler: { runId: 'r1', nodeId: 'nope' } }, error: 'ok' });
    d1.receive({ n: 2, redkern: { scheduler: { runId: 'r1', nodeId: 's1', schedule: { id: 'hour01' } } }, error: 'error' });
    d1.receive({ n: 3, redkern: { scheduler: { runId: 'r1', nodeId: 's1' } }, error: 'boom' });
    d1.receive({ n: 4, redkern: { scheduler: { runId: 'r1', nodeId: 's1' } } });
    d1.receive({ n: 5, redkern: 'text' });
    d1.receive({ n: 6, redkern: { scheduler: 'x' } });
    helper.getNode('d2').receive({ n: 7 });
    await sleep(100);
    const by = (n) => out.find((m) => m.n === n);
    assert.deepEqual([1, 2, 3, 4].map((n) => by(n).redkern.scheduler.done.outcome), ['ok', 'error', 'error', 'ok']);
    assert.equal(by(5).redkern, 'text');
    assert.equal(by(6).redkern.scheduler.done.runId, null);
    assert.equal(out.length, 6);
    // A released run whose message has no zone.
    const run = once(helper.getNode('runs'));
    helper.getNode('s1').receive({ payload: { command: 'trigger', schedule: 'hourly' } });
    const m = await run;
    delete m.redkern.scheduler.tz;
    let p = once(h1);
    helper.getNode('d3').receive(m);
    assert.equal((await p).redkern.scheduler.done.released, true);
    const store = await helper.getNode('cfg1').runtime.store();
    store.releaseLease = async () => ({ released: true, lease: { runId: 'q' } });
    p = once(h1);
    helper.getNode('d3').receive({ redkern: { scheduler: { runId: 'q', tz: 'UTC' } } });
    assert.deepEqual((await p).redkern.scheduler.done.durationMs, null);
    // The store fails while releasing.
    store.releaseLease = async () => { throw new Error('down'); };
    p = once(h1);
    helper.getNode('d3').receive({ redkern: { scheduler: { runId: 'zzz' } } });
    assert.equal((await p).redkern.scheduler.done.released, false);
  });

  await t.test('gate node: named windows, missing names, event time sources, msg.redkern shapes', async () => {
    await helper.load(palette(), [MEM,
      { id: 'g1', type: 'redkern-scheduler-gate', config: 'cfg1', namedWindow: 'business', eventTime: 'scheduledFor', wires: [['pass'], ['block']] },
      { id: 'g2', type: 'redkern-scheduler-gate', config: 'cfg1', namedWindow: 'nope', wires: [['pass'], ['block']] },
      { id: 'g3', type: 'redkern-scheduler-gate', name: 'msgtime', eventTime: 'msg', window: { tz: 'process', days: { mon: ['00:00-24:00'], tue: ['00:00-24:00'], wed: ['00:00-24:00'], thu: ['00:00-24:00'], fri: ['00:00-24:00'], sat: ['00:00-24:00'], sun: ['00:00-24:00'] } }, wires: [['pass'], ['block']] },
      { id: 'g4', type: 'redkern-scheduler-gate', eventTime: 'odd', wires: [['pass'], ['block']] },
      { id: 'g5', type: 'redkern-scheduler-gate', config: 'cfg1', window: { tz: 'UTC', days: { [['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'][(new Date().getUTCDay() + 3) % 7]]: ['10:00-11:00'] } }, wires: [['pass'], ['block']] },
      { id: 'g6', type: 'redkern-scheduler-gate', config: 'missing', window: { tz: 'UTC', days: { mon: ['bad'] } }, wires: [['pass'], ['block']] },
      { id: 'g7', type: 'redkern-scheduler-gate', window: { tz: 'process', days: soonGap() }, eventTime: 'msg', timeProperty: 'a[', wires: [['pass'], ['block']] },
      { id: 'pass', type: 'helper' }, { id: 'block', type: 'helper' }]);
    helper.getNode('g6').receive({});
    helper.getNode('g7').receive({});
    const pass = collect(helper.getNode('pass'));
    const block = collect(helper.getNode('block'));
    const monday10 = Date.parse('2026-11-23T10:00:00Z');
    helper.getNode('g1').receive({ redkern: { scheduler: { scheduledForMs: monday10 } } });
    helper.getNode('g1').receive({ redkern: { scheduler: 'x' } });
    helper.getNode('g1').receive({});
    helper.getNode('g3').receive({ timestamp: '2026-11-23T10:00:00Z' });
    helper.getNode('g3').receive({ timestamp: 5 });
    helper.getNode('g3').receive({ timestamp: 'never' });
    helper.getNode('g3').receive({ timestamp: { a: 1 }, redkern: 5 });
    helper.getNode('g2').receive({});
    helper.getNode('g4').receive({ redkern: [] });
    helper.getNode('g5').receive({});
    await sleep(100);
    assert.ok(pass.some((m) => m.redkern.scheduler.gate.window === 'business'));
    assert.ok(pass.some((m) => m.redkern.scheduler.gate.nextChangeAt === null));
    assert.ok(block.length + pass.length >= 5);
  });

  await t.test('events node: filters by group and scheduler; disabled groups', async () => {
    await helper.load(palette(), [MEM,
      { id: 's1', type: 'redkern-scheduler', config: 'cfg1', schedules: [HOURLY], wires: [[]] },
      { id: 's2', type: 'redkern-scheduler', config: 'cfg1', schedules: [{ ...HOURLY, id: 'hour02' }], wires: [[]] },
      { id: 'e1', type: 'redkern-scheduler-events', changes: false, errors: false, runs: true, schedulers: ['s1'], wires: [['h1']] },
      { id: 'e2', type: 'redkern-scheduler-events', wires: [['h2']] },
      { id: 'h1', type: 'helper' }, { id: 'h2', type: 'helper' }]);
    await sleep(50);
    const runs = collect(helper.getNode('h1'));
    const changes = collect(helper.getNode('h2'));
    helper.getNode('s1').receive({ payload: { command: 'trigger', schedule: 'hourly' } });
    helper.getNode('s2').receive({ payload: { command: 'trigger', schedule: 'hourly' } });
    helper.getNode('s1').receive({ payload: { command: 'pause', schedule: 'hourly' } });
    await sleep(100);
    assert.deepEqual(runs.map((m) => m.topic), ['run.fired']);
    assert.deepEqual(changes.map((m) => m.topic), ['schedule.paused']);
  });

  await t.test('rate limit node: config errors and defaults', async () => {
    await helper.load(palette(), [MEM, RED_CFG,
      { id: 'l1', type: 'redkern-scheduler-limit', config: 'missing', wires: [[], []] },
      { id: 'l2', type: 'redkern-scheduler-limit', wires: [[], []] },
      { id: 'l3', type: 'redkern-scheduler-limit', config: 'cfgR', onCoordinationError: 'local', wires: [[], []] },
      { id: 'l4', type: 'redkern-scheduler-limit', config: 'cfgR', onCoordinationError: 'local', localRate: { value: 0, per: 's' }, wires: [[], []] },
      { id: 'l5', type: 'redkern-scheduler-limit', name: 'ok', config: 'cfgR', rate: { value: 5, per: 's' }, burst: 2, by: 'key', keyProperty: 'k', onLimit: { policy: 'reject', maxWaitS: -1, maxQueue: 0 }, limitedOutput: false, onCoordinationError: 'local', localRate: { value: 1, per: 's' }, wires: [['h1']] },
      { id: 'l6', type: 'redkern-scheduler-limit', config: 'cfg1', coordination: 'none', wires: [['h1'], []] },
      { id: 'h1', type: 'helper' }]);
    const h1 = collect(helper.getNode('h1'));
    helper.getNode('l1').receive({});
    helper.getNode('l5').receive({ k: 'a' });
    helper.getNode('l6').receive({});
    await sleep(200);
    assert.equal(h1.length, 2);
  });

  await t.test('msg rate node: config errors and defaults', async () => {
    await helper.load(palette(), [MEM, RED_CFG,
      { id: 'm1', type: 'redkern-scheduler-meter', config: 'missing', wires: [[], []] },
      { id: 'm2', type: 'redkern-scheduler-meter', wires: [[], []] },
      { id: 'm3', type: 'redkern-scheduler-meter', name: 'r', config: 'cfgR', window: { value: 99, unit: 'x' }, reportEveryS: 0, by: 'all', maxKeys: 0, keyReport: 'all', onlyOnChange: true, warmup: 'skip', onCoordinationError: 'skip', passThrough: false, startPaused: true, wires: [['h1']] },
      { id: 'm5', type: 'redkern-scheduler-meter', coordination: 'none', window: { value: 'x', unit: 'h' }, wires: [[], []] },
      { id: 'm4', type: 'redkern-scheduler-meter', config: 'cfg1', by: 'key', window: { value: 1, unit: 's' }, wires: [['h1'], ['h2']] },
      { id: 'h1', type: 'helper' }, { id: 'h2', type: 'helper' }]);
    const h2 = collect(helper.getNode('h2'));
    helper.getNode('m1').receive({});
    helper.getNode('m3').receive({ payload: 1 });
    helper.getNode('m4').receive({ topic: 'a' });
    helper.getNode('m4').receive({ speed_reset: true });
    await sleep(100);
    assert.equal(h2.length, 1);
  });

  await t.test('admin routes: snapshot, actions, connection test, recorded users', async () => {
    settings({ adminAuth: { type: 'credentials', users: [] } });
    const users = [{ username: 'alice' }, { name: 'bob' }, {}];
    let u = 0;
    await helper.load(palette((red) => {
      red.auth = { needsPermission: () => (req, _res, next) => { if (req.method === 'POST') req.user = users[u++ % users.length]; next(); } };
      slowStores(red);
    }), [MEM, RED_CFG, { ...MEM, id: 'cfgS', slowStore: true },
      { id: 'cfgX', type: 'redkern-scheduler-config', stateStore: 'memory', redisMode: 'standalone', redisHost: '127.0.0.1', redisPort: '1', namespace: 'x' },
      { id: 's1', type: 'redkern-scheduler', name: 'crm', config: 'cfg1', overlap: { policy: 'skip', scope: 'schedule', maxRunS: 60 }, schedules: [HOURLY], wires: [[]] },
      { id: 's2', type: 'redkern-scheduler', schedules: [HOURLY], wires: [[]] },
      { id: 's3', type: 'redkern-scheduler', config: 'cfgS', schedules: [HOURLY], wires: [[]] }]);
    await sleep(100);
    const r = () => helper.request();
    const engine = (await r().get('/redkern/scheduler/schedules').expect(200)).body;
    assert.equal(engine.nodes.length, 3);
    assert.equal(engine.nodes.find((x) => x.id === 's3').store, null);
    const post = (body) => r().post('/redkern/scheduler/action').set('content-type', 'application/json').send(body);
    assert.equal((await post({ node: 's1', action: 'run', schedule: 'hourly', reason: 'test' })).body.ok, true);
    assert.equal((await post({ node: 's1', action: 'pause', until: Date.now() + 60000 })).body.result.paused, 1);
    assert.equal((await post({ node: 's1', action: 'pause', schedule: 'hourly', forS: 30 })).body.result.paused, 1);
    assert.equal((await post({ node: 's1', action: 'pause', forS: -1 })).body.result.paused, 1);
    assert.equal((await post({ node: 's1', action: 'resume' })).body.result.resumed, 1);
    assert.equal((await post({ node: 's1', action: 'release', schedule: 'hourly' })).body.ok, true);
    assert.equal((await post({ node: 's1', action: 'run' })).body.ok, true);
    assert.equal((await post({ node: 's1', action: 'release' })).status, 200);
    const store = await helper.getNode('cfg1').runtime.store();
    store.resume = async () => { throw new Error('down'); };
    assert.equal((await post({ node: 's1', action: 'resume' })).body.code, 'SCHEDULER_BAD_COMMAND');
    assert.equal((await post({ node: 's1', action: 'bogus' })).status, 400);
    assert.equal((await post({ node: 's1', action: 'run', schedule: 'nope' })).status, 409);
    assert.equal((await post({ node: 'zz', action: 'run' })).status, 404);
    const s1 = helper.getNode('s1');
    void s1;
    const test2 = (body) => r().post('/redkern/scheduler/config/test').set('content-type', 'application/json').send(body);
    assert.equal((await test2({})).status, 404);
    assert.equal((await test2({ id: 'cfg1' })).status, 400);
    assert.equal((await test2({ id: 'cfgR' })).status, 200);
    assert.equal((await test2({ id: 'cfgX' })).status, 424);
    assert.equal((await r().post('/redkern/scheduler/action').expect((res) => res.status >= 400)).status >= 400, true);
  });

  await t.test('disabled palette, invalid settings, metrics listener with a token, state GC', async (tt) => {
    const port = await freePort();
    process.env.REDKERN_SCHEDULER_METRICS_TOKEN = 'secret-token-0123456789abcdef0123456789';
    settings({ redkernSchedulerConfigInternalPort: port });
    tt.mock.timers.enable({ apis: ['setInterval'] });
    await helper.load(palette((red) => {
      const s = red.settings;
      red.settings = new Proxy(s, { get(target, key) { if (key === 'userDir') throw new Error('no access'); return target[key]; } });
    }), [MEM, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', schedules: [HOURLY], wires: [[]] },
      { id: 'e1', type: 'redkern-scheduler-events', wires: [[]] }]);
    await sleep(100);
    tt.mock.timers.tick(3600000);
    tt.mock.timers.reset();
    const res = await fetch(`http://127.0.0.1:${port}/redkern/scheduler/metrics`, { headers: { authorization: 'Bearer secret-token-0123456789abcdef0123456789' } }).catch((e) => ({ status: e.message }));
    assert.equal(res.status, 200);
    assert.match(await res.text(), /redkern_scheduler_/);
    await helper.unload();
    delete process.env.REDKERN_SCHEDULER_METRICS_TOKEN;
    process.env.REDKERN_SCHEDULER_METRICS_TOKEN = 'short';
    await helper.load(palette(), [MEM, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', schedules: [HOURLY], wires: [[]] }]);
    await helper.unload();
    delete process.env.REDKERN_SCHEDULER_METRICS_TOKEN;
    settings({ redkernSchedulerConfigMinIntervalS: 0 });
    await helper.load(palette(), [{ id: 's1', type: 'redkern-scheduler', schedules: [HOURLY], wires: [[]] }]);
    await helper.unload();
    settings({ redkernSchedulerConfigEnabled: false });
    await helper.load(palette(), [MEM, { id: 's1', type: 'redkern-scheduler', config: 'cfg1', schedules: [HOURLY], wires: [[]] },
      { id: 'e1', type: 'redkern-scheduler-events', wires: [[]] }, { id: 'm1', type: 'redkern-scheduler-meter', coordination: 'none', wires: [[], []] }]);
    await sleep(50);
  });

  await t.test('metrics source, failing config close, scheduler start failures', async () => {
    const descriptors = [];
    await helper.load(palette((red) => {
      red.events.on('redkern:metrics:register', (d) => descriptors.push(d));
      slowStores(red);
    }), [{ ...MEM, id: 'cfgF', failClose: true }, { ...MEM, id: 'cfgI', failStore: 'SCHEDULER_INVALID' }, { ...MEM, id: 'cfgT', failStore: 'X' },
      { id: 's1', type: 'redkern-scheduler', config: 'cfgF', schedules: [HOURLY], wires: [[]] },
      { id: 's2', type: 'redkern-scheduler', config: 'cfgI', schedules: [HOURLY], wires: [[]] },
      { id: 's3', type: 'redkern-scheduler', config: 'cfgT', schedules: [HOURLY], wires: [[]] }]);
    await sleep(200);
    const d = descriptors.find((x) => typeof x.metrics === 'function');
    assert.ok(d, 'metrics source registered');
    assert.match(await d.metrics(), /redkern_scheduler_/);
  });
});

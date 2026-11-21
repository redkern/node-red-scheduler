'use strict';

// Acceptance (section 12): for core inject fixtures the next 10 runs before and after migration
// are equal and the message properties are the same.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { CronosExpression } = require('cronosjs');
const helper = require('node-red-node-test-helper');
const core = require('../../lib/core/index.js');
const schedulerNodes = require('../../nodes/scheduler.js');
const injectNode = require('@node-red/nodes/core/common/20-inject.js');

helper.init(require.resolve('node-red'), { userDir: fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-mig-')) });

// Forms the core inject dialog writes: interval between times, at a specific time, hourly in a range.
const CRONTABS = ['*/5 9-17 * * 1,2,3,4,5', '00 10 * * 1,2,3,4,5', '0 9-17 * * *', '*/15 * * * *', '30 0 * * 0,6', '0 */2 * * *', '*/20 0-8 * * 1,3,5'];

test('SCH-MIG-4 crontab runs equal core inject (cronosjs) in the process zone, also across DST', () => {
  const saved = process.env.TZ;
  try {
    for (const tz of ['UTC', 'Europe/Kyiv']) {
      process.env.TZ = tz;
      for (const from of ['2026-11-19T12:00:00Z', '2027-03-27T20:00:00Z', '2027-10-30T20:00:00Z']) {
        for (const crontab of CRONTABS) {
          // The crontab pasted as is into Expert mode with the server timezone.
          const spec = core.model.normalizeSchedule({ id: 'inject', name: 'inject', enabled: true, mode: 'cron', cron: crontab, tz: 'process' });
          const ours = core.model.nextRuns(spec, { from: Date.parse(from), count: 10, tz: 'process' }).map((r) => r.at);
          const expr = CronosExpression.parse(crontab);
          const ref = [];
          let d = new Date(from);
          for (let i = 0; i < 10; i++) { d = expr.nextDate(d); ref.push(d.getTime()); }
          assert.deepEqual(ours, ref, `${tz} ${from} ${crontab}`);
        }
      }
    }
  } finally {
    if (saved === undefined) delete process.env.TZ; else process.env.TZ = saved;
  }
});

test('SCH-MIG-2 inject interval set by hand: same message properties as core inject; counts from deploy', async (t) => {
  await new Promise((resolve) => helper.startServer(resolve));
  t.after(() => new Promise((resolve) => helper.stopServer(resolve)));
  const props = [{ p: 'payload' }, { p: 'topic', vt: 'str' }, { p: 'custom', v: '{"a":1}', vt: 'json' }, { p: 'when', v: '', vt: 'date' }];
  const msgProps = { props, payload: 'hello', payloadType: 'str', topic: 'report' };
  const interval = { id: 'inject', name: 'inject', enabled: true, mode: 'interval', every: { value: 1, unit: 's' }, align: false, tz: 'process' };
  await helper.load([injectNode, schedulerNodes], [
    { id: 'i1', type: 'inject', ...msgProps, repeat: '', crontab: '', once: false, wires: [['hi']] },
    { id: 's1', type: 'redkern-scheduler', schedules: [interval], ...msgProps, wires: [['hs']] },
    { id: 'hi', type: 'helper' }, { id: 'hs', type: 'helper' }
  ]);
  const deployedAt = Date.now();
  const fromScheduler = [];
  helper.getNode('hs').on('input', (m) => fromScheduler.push({ at: Date.now(), m }));
  const injected = new Promise((resolve) => helper.getNode('hi').once('input', resolve));
  helper.getNode('i1').receive({});
  const a = await injected;
  await new Promise((r) => setTimeout(r, 3300));
  await helper.unload();
  const b = fromScheduler[0].m;
  for (const key of ['payload', 'topic', 'custom']) assert.deepEqual(b[key], a[key], key);
  assert.equal(typeof b.when, 'number');
  assert.ok(fromScheduler.length >= 3);
  // Like inject repeat: the first run one interval after deploy, then every interval.
  assert.ok(Math.abs(fromScheduler[0].at - deployedAt - 1000) < 200, `first after ${fromScheduler[0].at - deployedAt} ms`);
  for (let i = 1; i < fromScheduler.length; i++) assert.ok(Math.abs(fromScheduler[i].at - fromScheduler[i - 1].at - 1000) < 100);
  assert.equal(b.redkern.scheduler.tz, Intl.DateTimeFormat().resolvedOptions().timeZone, 'server zone like inject');
});

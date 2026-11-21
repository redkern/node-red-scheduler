'use strict';

// Generates docs/verification.json: one entry per requirement of docs/spec.md with its stage,
// method and evidence. Evidence of method "test" is "<file>#<test name fragment>"; check-req-ids
// verifies that the file and the test exist. Review items are checked by a person at release.

const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const ids = Array.from(fs.readFileSync(path.join(root, 'docs/spec.md'), 'utf8').matchAll(/^- (SCH-[A-Z]+-\d+)\./gm)).map((m) => m[1]);

const U = 'test/unit/';
const I = 'test/integration/';
const B = 'test/browser/parity.test.js';
const map = {
  'SCH-UX-1': ['alpha.1', 'test', `test/browser/editor.test.js#every mode is built with clicks`],
  'SCH-UX-2': ['alpha.1', 'test', `${B}#Node and browser compute the same runs`],
  'SCH-UX-3': ['alpha.1', 'test', `${U}validate.test.js#field out of range`],
  'SCH-UX-4': ['alpha.1', 'test', `${I}nodes.test.js#invalid schedule does not run`],
  'SCH-UX-5': ['alpha.1', 'test', `${I}cluster.test.js#Redis down: skip with metric`],
  'SCH-UX-6': ['alpha.1', 'review', 'README.md field and metric names; schemas/*.json'],
  'SCH-UX-7': ['alpha.1', 'lint', 'scripts/check-editor.js: no external URLs'],
  'SCH-UX-8': ['alpha.1', 'lint', 'scripts/check-editor.js: catalog keys and core message templates'],
  'SCH-UX-9': ['beta.1', 'review', 'nodes/icons, nodes/scheduler.html colors and statuses'],
  'SCH-ARCH-1': ['alpha.1', 'lint', 'scripts/check-pack.js: runtime dependencies'],
  'SCH-ARCH-2': ['alpha.1', 'test', `${I}nodes.test.js#inject once after delay maps to onStart`],
  'SCH-ARCH-3': ['alpha.1', 'test', `${B}#Node and browser compute the same runs`],
  'SCH-ARCH-4': ['alpha.1', 'test', `${U}validate.test.js#schema rejects unknown fields`],
  'SCH-ARCH-5': ['rc.1', 'ci', '.github/workflows/ci.yml matrix Node 22/24 x Node-RED 4.1/5'],
  'SCH-UI-12': ['alpha.1', 'test', `${U}validate.test.js#only errors make a schedule invalid`],
  'SCH-UI-13': ['alpha.1', 'test', `${U}validate.test.js#only errors make a schedule invalid`],
  'SCH-UI-5': ['alpha.1', 'test', `${U}model.test.js#workday honours calendar exclusions`],
  'SCH-UI-7': ['alpha.1', 'test', `${U}core-misc.test.js#templates are valid schedules`],
  'SCH-UI-8': ['alpha.1', 'test', `${U}core-misc.test.js#descriptions`],
  'SCH-UI-10': ['alpha.1', 'test', `${U}validate.test.js#density line`],
  'SCH-UI-11': ['alpha.1', 'test', `${B}#Node and browser compute the same runs`],
  'SCH-UI-22': ['beta.1', 'test', `${U}core-misc.test.js#time gate windows`],
  'SCH-UI-34': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-UI-40': ['alpha.2', 'test', `${I}nodes.test.js#msg rate: reports on output 1`],
  'SCH-CFG-1': ['alpha.1', 'test', `${U}model.test.js#daily: several times`],
  'SCH-CFG-2': ['alpha.1', 'test', `${U}validate.test.js#only errors make a schedule invalid`],
  'SCH-CFG-3': ['alpha.1', 'test', `${U}validate.test.js#duplicate names`],
  'SCH-CFG-4': ['alpha.1', 'test', `${U}model.test.js#once: local ISO dates`],
  'SCH-CFG-5': ['alpha.1', 'test', `${U}model.test.js#resolveTz chain`],
  'SCH-CFG-6': ['alpha.1', 'test', `${U}model.test.js#exclusions mark runs`],
  'SCH-CFG-7': ['alpha.1', 'test', `${I}migration.test.js#inject interval set by hand`],
  'SCH-CFG-8': ['alpha.1', 'test', `${U}model.test.js#normalize is byte-stable`],
  'SCH-CFG-9': ['alpha.1', 'review', 'nodes/scheduler.js PARAMS and README settings table'],
  'SCH-CFG-10': ['alpha.2', 'test', `${I}limit-meter.test.js#per key keeps a limit`],
  'SCH-CFG-11': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-CFG-12': ['alpha.2', 'test', `${I}nodes.test.js#msg rate: reports on output 1`],
  'SCH-CFG-13': ['alpha.2', 'review', 'lib/runtime/meter-node.js maxKeys cap'],
  'SCH-RT-1': ['alpha.1', 'test', `${U}model.test.js#cron with seconds`],
  'SCH-RT-2': ['alpha.1', 'test', `${U}model.test.js#DST spring`],
  'SCH-RT-3': ['alpha.1', 'test', `${U}runtime.test.js#timer splits long waits`],
  'SCH-RT-4': ['alpha.1', 'review', 'lib/runtime/engine.js: state keyed by schedule id'],
  'SCH-RT-5': ['alpha.1', 'test', `${I}nodes.test.js#scheduler sends with the msg contract`],
  'SCH-RT-6': ['alpha.2', 'test', `${I}processes.test.js#3 Node-RED processes`],
  'SCH-RT-7': ['alpha.2', 'test', `${I}cluster.test.js#catchup-once after all pods were down`],
  'SCH-RT-8': ['alpha.2', 'test', `${I}engine-extra.test.js#state GC removes`],
  'SCH-RT-9': ['alpha.2', 'test', `${I}cluster.test.js#Redis down: skip with metric`],
  'SCH-RT-10': ['alpha.2', 'test', `${I}cluster.test.js#catchup-once after all pods were down`],
  'SCH-RT-11': ['alpha.2', 'test', `${I}engine-extra.test.js#per-schedule outputs, onStart, jitter`],
  'SCH-RT-12': ['alpha.1', 'test', `${U}runtime.test.js#file state survives a restart`],
  'SCH-RT-13': ['alpha.1', 'test', `${U}runtime.test.js#file state survives a restart`],
  'SCH-RT-14': ['alpha.2', 'test', `${I}cluster.test.js#queue one`],
  'SCH-RT-15': ['alpha.2', 'test', `${I}cluster.test.js#done from another pod releases`],
  'SCH-RT-16': ['alpha.2', 'test', `${I}engine-extra.test.js#commands: describe`],
  'SCH-RT-17': ['alpha.2', 'test', `${I}cluster.test.js#done from another pod releases`],
  'SCH-RT-18': ['alpha.1', 'test', `${I}nodes.test.js#inject once after delay maps to onStart`],
  'SCH-RT-19': ['alpha.1', 'review', 'kit lifecycle close budget'],
  'SCH-RT-20': ['beta.1', 'test', `${U}core-misc.test.js#time gate windows`],
  'SCH-RT-21': ['alpha.2', 'test', `${I}limit-meter.test.js#3 pods, limit 10 msg/s`],
  'SCH-RT-22': ['alpha.2', 'test', `${U}runtime.test.js#local GCRA`],
  'SCH-RT-23': ['alpha.2', 'test', `${I}limit-meter.test.js#per key keeps a limit`],
  'SCH-RT-24': ['alpha.2', 'test', `${I}limit-meter.test.js#per key keeps a limit`],
  'SCH-RT-25': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-RT-26': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-RT-27': ['alpha.2', 'test', `${I}limit-meter.test.js#Redis down: hold rejects`],
  'SCH-RT-28': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-RT-29': ['alpha.2', 'review', 'lib/runtime/limit-node.js close drops the queue'],
  'SCH-RT-30': ['alpha.2', 'review', 'lib/runtime/limit-node.js msg.reset'],
  'SCH-RT-31': ['alpha.2', 'test', `${U}meter-accuracy.test.js#window 5 min`],
  'SCH-RT-32': ['alpha.2', 'test', `${U}runtime.test.js#meter ring buffer`],
  'SCH-RT-33': ['alpha.2', 'test', `${U}meter-accuracy.test.js#estimation (Extrapolate)`],
  'SCH-RT-34': ['alpha.2', 'test', `${U}meter-accuracy.test.js#per key: 20 000 keys`],
  'SCH-RT-35': ['alpha.2', 'test', `${I}limit-meter.test.js#3 pods, 90 msg/s`],
  'SCH-RT-36': ['alpha.2', 'test', `${I}limit-meter.test.js#3 pods, 90 msg/s`],
  'SCH-RT-37': ['alpha.2', 'review', 'lib/runtime/meter-node.js degraded path'],
  'SCH-RT-38': ['alpha.2', 'test', `${I}nodes.test.js#msg rate: reports on output 1`],
  'SCH-MSG-1': ['alpha.1', 'test', `${I}nodes.test.js#scheduler sends with the msg contract`],
  'SCH-MSG-2': ['alpha.1', 'test', `${I}nodes.test.js#scheduler sends with the msg contract`],
  'SCH-MSG-3': ['alpha.1', 'review', 'lib/runtime/engine.js msg.redkern guard'],
  'SCH-MSG-4': ['alpha.1', 'test', `${I}nodes.test.js#commands: status, pause, trigger`],
  'SCH-MSG-5': ['alpha.1', 'test', `${U}runtime.test.js#bad commands`],
  'SCH-MSG-6': ['alpha.2', 'test', `${I}cluster.test.js#dynamic schedules in Redis`],
  'SCH-MSG-7': ['beta.1', 'test', `${I}nodes.test.js#gate: pass and block outputs`],
  'SCH-MSG-8': ['alpha.2', 'test', `${I}nodes.test.js#done: releases, adds metadata`],
  'SCH-MSG-9': ['beta.1', 'test', `${I}nodes.test.js#events: pause and trigger`],
  'SCH-MSG-10': ['alpha.2', 'test', `${I}limit-meter.test.js#per key keeps a limit`],
  'SCH-MSG-11': ['alpha.2', 'test', `${I}nodes.test.js#msg rate: reports on output 1`],
  'SCH-MET-1': ['alpha.2', 'test', `${I}cluster.test.js#3 pods with clock skew`],
  'SCH-MET-2': ['alpha.2', 'review', 'nodes/scheduler.js metrics source and internal server'],
  'SCH-MET-3': ['rc.1', 'review', 'README.md alerts and observability/prometheus-rules.yaml'],
  'SCH-MET-4': ['beta.1', 'test', `test/browser/editor.test.js#actions are audited with the adminAuth user`],
  'SCH-MET-5': ['alpha.1', 'review', 'kit logger with dedupe keys'],
  'SCH-MET-6': ['alpha.2', 'test', `${I}nodes.test.js#rate limit without cluster`],
  'SCH-MET-7': ['alpha.2', 'review', 'lib/runtime/meter-node.js metrics'],
  'SCH-MIG-1': ['rc.1', 'review', 'README.md migration from core inject'],
  'SCH-MIG-2': ['rc.1', 'test', `${I}migration.test.js#inject interval set by hand`],
  'SCH-MIG-3': ['rc.1', 'test', `${U}validate.test.js#process zone after migration`],
  'SCH-MIG-4': ['rc.1', 'test', `${I}migration.test.js#crontab runs equal core inject`],
  'SCH-MIG-5': ['rc.1', 'test', `${I}nodes.test.js#inject once after delay maps to onStart`],
  'SCH-MIG-6': ['rc.1', 'review', 'README.md migration from core delay'],
  'SCH-MIG-7': ['rc.1', 'review', 'README.md migration from msg-speed'],
  'SCH-NFR-1': ['alpha.1', 'test', `${U}model.test.js#10 runs are cheap`],
  'SCH-NFR-2': ['rc.1', 'test', `${I}processes.test.js#3 Node-RED processes`],
  'SCH-NFR-3': ['beta.1', 'test', `test/browser/editor.test.js#sidebar with 500 schedules`],
  'SCH-NFR-4': ['beta.1', 'review', 'keyboard: test/browser/editor.test.js week grid; light and dark theme checked by hand before release']
};

const entries = ids.map((id) => {
  if (map[id]) return { id, stage: map[id][0], method: map[id][1], evidence: map[id][2] };
  const [, group] = id.split('-');
  if (group === 'UI') return { id, stage: Number(id.split('-')[2]) >= 22 && Number(id.split('-')[2]) <= 26 ? 'beta.1' : Number(id.split('-')[2]) >= 27 ? 'alpha.2' : 'alpha.1', method: 'review', evidence: 'nodes/scheduler.html; test/browser/editor.test.js covers the dialog without errors' };
  if (group === 'SB') return { id, stage: 'beta.1', method: 'review', evidence: 'plugins/scheduler-plugins.html; test/browser/editor.test.js covers the sidebar' };
  return { id, stage: 'rc.1', method: 'review', evidence: 'TODO' };
});
fs.writeFileSync(path.join(root, 'docs/verification.json'), `${JSON.stringify({ requirements: entries }, null, 2)}\n`);
process.stdout.write(`${entries.length} requirements, ${entries.filter((e) => e.method === 'test').length} by tests\n`);

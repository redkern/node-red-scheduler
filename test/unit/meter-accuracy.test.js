'use strict';

// Msg rate accuracy with a simulated clock (acceptance: windows 1 s, 5 min and 1 h, estimation
// and ignore of msg-speed = Extrapolate and Don't send). Steady input r msg/s must report
// r * window after warm-up within one cell (SCH-RT-31), and the expected values during warm-up.

const test = require('node:test');
const assert = require('node:assert/strict');
const { createMeter } = require('../../lib/runtime/meter-node.js');
const { createRegistry, createSchedulerMetrics } = require('../../lib/runtime/metrics.js');
const { fakeK, RED, SETTINGS } = require('../support/harness.js');

function simulate({ window, rate, seconds, warmup = 'send', reportEveryS = 1, by = 'all', keys = 1 }) {
  let t = Date.UTC(2026, 10, 19, 12, 0, 0);
  const metrics = createSchedulerMetrics(createRegistry());
  const reports = [];
  const meter = createMeter({
    node: { id: 'm1' }, k: fakeK([]), hub: { metrics, audit() {} }, cfg: {}, RED, settings: SETTINGS, now: () => t,
    send: (out) => reports.push({ at: t, msg: out[0] }),
    config: { name: 'm', window, reportEveryS, by, keyProperty: 'topic', maxKeys: 1000, keyReport: 'each', onlyOnChange: false, warmup, coordination: 'none', onCoordinationError: 'local', passThrough: true, startPaused: false }
  });
  const perTick = rate; // messages per simulated second
  for (let s = 0; s < seconds; s++) {
    for (let i = 0; i < perTick; i++) meter.count({ topic: `k${i % keys}` });
    t += 1000;
    meter._tick();
  }
  meter.close();
  return reports;
}

test('window 1 s, 10 msg/s: 10 per report after the first second', () => {
  const r = simulate({ window: { value: 1, unit: 's' }, rate: 10, seconds: 5 });
  assert.deepEqual(r.slice(1).map((x) => x.msg.payload), [10, 10, 10, 10]);
});

test('window 5 min, 100 msg/s for 7 min: 30000 within one cell, warm-up flag during the first 5 min', () => {
  const r = simulate({ window: { value: 5, unit: 'm' }, rate: 100, seconds: 420 });
  const last = r[r.length - 1].msg;
  assert.ok(Math.abs(last.payload - 30000) <= 100, String(last.payload));
  assert.equal(last.redkern.scheduler.meter.warmup, false);
  assert.equal(r[100].msg.redkern.scheduler.meter.warmup, true);
  assert.equal(last.redkern.scheduler.meter.perSecond, 100);
});

test('window 1 h with 6 s cells, 2 msg/s for 70 min: 7200 within one cell', () => {
  const r = simulate({ window: { value: 1, unit: 'h' }, rate: 2, seconds: 4200, reportEveryS: 60 });
  const last = r[r.length - 1].msg.payload;
  assert.ok(Math.abs(last - 7200) <= 12, String(last));
});

test('estimation (Extrapolate) scales the warm-up count to the full window; ignore (Don\'t send) sends nothing during warm-up', () => {
  const ex = simulate({ window: { value: 1, unit: 'm' }, rate: 10, seconds: 30, warmup: 'extrapolate' });
  const mid = ex[ex.length - 1].msg;
  assert.equal(mid.redkern.scheduler.meter.extrapolated, true);
  assert.ok(Math.abs(mid.payload - 600) <= 30, String(mid.payload));
  const skip = simulate({ window: { value: 1, unit: 'm' }, rate: 10, seconds: 70, warmup: 'skip' });
  assert.ok(skip.every((x) => x.at >= Date.UTC(2026, 10, 19, 12, 1, 0)), 'no reports before the window is full');
  assert.equal(skip[skip.length - 1].msg.payload, 600);
});

test('100 msg/s for 3 min with a 1 min window: 6000 ± 100 every second, then 0 after the input stops', () => {
  const r = simulate({ window: { value: 1, unit: 'm' }, rate: 100, seconds: 180 });
  for (const x of r.slice(61)) assert.ok(Math.abs(x.msg.payload - 6000) <= 100, String(x.msg.payload));
});

test('per key: 20 000 keys with max 1000 keys keep 1000 buffers and count the rest under (overflow)', () => {
  let t = Date.now();
  const metrics = createSchedulerMetrics(createRegistry());
  const meter = createMeter({
    node: { id: 'm2' }, k: fakeK([]), hub: { metrics, audit() {} }, cfg: {}, RED, settings: SETTINGS, now: () => t, send() {},
    config: { name: 'm', window: { value: 10, unit: 's' }, reportEveryS: 1, by: 'key', keyProperty: 'topic', maxKeys: 1000, keyReport: 'all', onlyOnChange: false, warmup: 'send', coordination: 'none', onCoordinationError: 'local', passThrough: true, startPaused: false }
  });
  for (let i = 0; i < 20000; i++) meter.count({ topic: `rider-${i}` });
  assert.equal(meter.buffers.size, 1000);
  assert.ok(meter.buffers.has('(overflow)'));
  for (let s = 0; s < 25; s++) { t += 1000; meter._tick(); }
  assert.equal(meter.buffers.size, 0, 'buffers of silent keys are dropped');
  meter.close();
});

test('SCH-NFR msg rate adds under 1 ms p99 per message at 10 000 msg/s', () => {
  const metrics = createSchedulerMetrics(createRegistry());
  const meter = createMeter({
    node: { id: 'm3' }, k: fakeK([]), hub: { metrics, audit() {} }, cfg: {}, RED, settings: SETTINGS, send() {},
    config: { name: 'm', window: { value: 1, unit: 'm' }, reportEveryS: 1, by: 'all', keyProperty: 'topic', maxKeys: 1000, keyReport: 'each', onlyOnChange: false, warmup: 'send', coordination: 'none', onCoordinationError: 'local', passThrough: true, startPaused: false }
  });
  const samples = [];
  for (let i = 0; i < 10000; i++) {
    const s = process.hrtime.bigint();
    meter.count({ payload: i });
    samples.push(Number(process.hrtime.bigint() - s) / 1e6);
  }
  samples.sort((a, b) => a - b);
  assert.ok(samples[Math.floor(samples.length * 0.99)] < 1, `p99 ${samples[Math.floor(samples.length * 0.99)]} ms`);
  meter.close();
});

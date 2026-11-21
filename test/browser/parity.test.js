'use strict';

// Acceptance: fixtures "schedule -> 10 next runs" are identical in Node and in the browser bundle
// the editor uses (Chromium via Playwright), including several zones in one node (SCH-ARCH-3).

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const core = require('../../lib/core/index.js');
const fixtures = require('../fixtures/schedules.json');

function compute(c, fx) {
  const calendar = c.model.createCalendar(fx.calendar);
  const from = Date.parse(fx.from);
  return fx.schedules.map((s) => {
    const spec = c.model.normalizeSchedule(s);
    return { id: s.id, runs: c.model.nextRuns(spec, { from, count: 10, tz: spec.tz, calendar, anchorMs: from }).map((r) => [r.at, r.excluded]), description: c.describe.describe(spec) };
  });
}

test('SCH-UI-11 Node and browser compute the same runs and descriptions', async (t) => {
  let chromium;
  try { ({ chromium } = require('playwright')); } catch { t.skip('playwright is not installed'); return; }
  assert.ok(fixtures.schedules.length >= 60);
  const node = compute(core, fixtures);
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    await page.addScriptTag({ path: path.join(__dirname, '../../resources/scheduler-core.js') });
    const fromBrowser = await page.evaluate(`(${compute.toString()})(window.RedkernSchedulerCore, ${JSON.stringify(fixtures)})`);
    assert.deepEqual(fromBrowser, node);
    const timing = await page.evaluate(`(() => { const c = window.RedkernSchedulerCore; const fx = ${JSON.stringify(fixtures)}; const t0 = performance.now(); for (const s of fx.schedules) c.model.nextRuns(c.model.normalizeSchedule(s), { from: Date.parse(fx.from), count: 10, tz: s.tz }); return (performance.now() - t0) / fx.schedules.length; })()`);
    assert.ok(timing < 50, `10 runs in ${timing.toFixed(1)} ms per schedule`);
  } finally {
    await browser.close();
  }
});

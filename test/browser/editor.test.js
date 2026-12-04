'use strict';

// Editor E2E on a real Node-RED with adminAuth (Playwright): every builder mode is created with
// clicks, numbers and times only; preview shows 10 runs; the sidebar with 500 schedules opens and
// draws the 24 h timeline within 1 s (SCH-NFR-3); the week grid works from the keyboard (SCH-UI-25);
// a viewer gets no actions; no editor errors.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');

const root = path.join(__dirname, '../..');
const PORT = 18900 + Math.floor(Math.random() * 500);

function makeUserDir() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-e2e-'));
  fs.mkdirSync(path.join(dir, 'node_modules/@redkern'), { recursive: true });
  fs.symlinkSync(root, path.join(dir, 'node_modules/@redkern/node-red-scheduler'));
  const bcrypt = require('bcryptjs');
  const hash = bcrypt.hashSync('password', 8);
  fs.writeFileSync(path.join(dir, 'settings.js'), `module.exports = {
    uiPort: ${PORT}, flowFile: 'flows.json', credentialSecret: 'e2e',
    adminAuth: { type: 'credentials', users: [
      { username: 'admin', password: '${hash}', permissions: '*' },
      { username: 'viewer', password: '${hash}', permissions: 'read' } ] },
    diagnostics: { enabled: false }, telemetry: { enabled: false },
    editorTheme: { tours: false, palette: { catalogues: [] }, projects: { enabled: false } },
    logging: { console: { level: 'info', audit: true } }
  };`);
  const flows = [{ id: 'f1', type: 'tab', label: 'Load' }];
  for (let n = 0; n < 50; n++) {
    flows.push({ id: `s${n}`, type: 'redkern-scheduler', z: 'f1', name: `node ${n}`, x: 120 + (n % 5) * 200, y: 60 + Math.floor(n / 5) * 60, wires: [[]], outputs: 1,
      schedules: Array.from({ length: 10 }, (_, i) => ({ id: `n${String(n).padStart(2, '0')}s${String(i).padStart(2, '0')}`, name: `job-${i}`, enabled: true, mode: 'daily', times: [`${String(8 + i).padStart(2, '0')}:${String(n % 60).padStart(2, '0')}`], days: '*', tz: 'UTC' })) });
  }
  flows.push({ id: 'g1', type: 'redkern-scheduler-gate', z: 'f1', window: { tz: 'UTC', days: {} }, x: 120, y: 700, wires: [[], []] });
  fs.writeFileSync(path.join(dir, 'flows.json'), JSON.stringify(flows));
  return dir;
}

async function login(page, user) {
  await page.goto(`http://127.0.0.1:${PORT}/`);
  await page.waitForSelector('#node-dialog-login-username', { timeout: 20000 });
  await page.fill('#node-dialog-login-username', user);
  await page.fill('#node-dialog-login-password', 'password');
  await page.click('.red-ui-login-button, #node-dialog-login-submit');
  await page.waitForSelector('#red-ui-workspace-chart', { timeout: 20000 });
  await page.waitForFunction(() => window.RED && RED.nodes && RED.nodes.node('s0'), null, { timeout: 20000 });
}

test('editor E2E', { timeout: 180000 }, async (t) => {
  let chromium;
  try { ({ chromium } = require('playwright')); } catch { t.skip('playwright is not installed'); return; }
  const userDir = makeUserDir();
  const red = spawn(process.execPath, [require.resolve('node-red/red.js'), '-u', userDir, '-s', path.join(userDir, 'settings.js')], { stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  red.stdout.on('data', (d) => { log += d; });
  red.stderr.on('data', (d) => { log += d; });
  t.after(() => red.kill('SIGTERM'));
  for (let i = 0; i < 60 && !/Started flows/.test(log); i++) await new Promise((r) => setTimeout(r, 500));
  const browser = await chromium.launch();
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: 1600, height: 1000 } });
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  page.on('console', (m) => { if (m.type() === 'error' && !/401/.test(m.text())) errors.push(m.text()); });
  await login(page, 'admin');

  await t.test('every mode is built with clicks, numbers and times; preview shows 10 runs', async () => {
    await page.evaluate(() => RED.editor.edit(RED.nodes.node('s0')));
    await page.waitForSelector('#node-input-schedules-list');
    await page.click('#node-input-schedules-list .redkern-scheduler-head >> nth=0');
    for (const mode of ['Interval', 'Monthly', 'Once', 'Daily', 'Expert', 'Daily']) {
      await page.click(`#node-input-schedules-list .redkern-scheduler-seg button:has-text("${mode}") >> nth=0`);
      await page.waitForTimeout(250);
      const rows = await page.locator('#node-input-schedules-list .redkern-scheduler-runs >> nth=0').locator('tr:not(:has(td[colspan]))').count();
      assert.equal(rows, mode === 'Once' ? 1 : 10, `${mode}: ${rows} rows`);
      const texts = await page.locator('#node-input-schedules-list .redkern-scheduler-card >> nth=0').locator('input[type=text]:visible').count();
      // Only the schedule name and the timezone are text fields in the builder; Expert adds the cron field.
      assert.ok(texts <= (mode === 'Expert' ? 3 : 2), `${mode}: ${texts} text inputs`);
    }
    await page.evaluate(() => RED.tray.close());
    await page.waitForSelector('#node-input-schedules-list', { state: 'detached' });
  });

  await t.test('durable retry and hold settings are available in the editor', async () => {
    await page.evaluate(() => RED.editor.edit(RED.nodes.node('s0')));
    await page.click('#redkern-scheduler-tabs a[href="#redkern-scheduler-tab-reliability"]');
    assert.equal(await page.inputValue('#node-input-visibilityS'), '300');
    assert.equal(await page.inputValue('#node-input-maxAttempts'), '5');
    assert.equal(await page.inputValue('#node-input-maxHoldS'), '86400');
    await page.fill('#node-input-maxAttempts', '3');
    await page.fill('#node-input-maxHoldS', '3600');
    await page.click('#red-ui-editor-stack button:has-text("Done")');
    await page.waitForSelector('#node-input-schedules-list', { state: 'detached' });
    const saved = await page.evaluate(() => {
      const node = RED.nodes.node('s0');
      return { attempts: Number(node.maxAttempts), hold: Number(node.maxHoldS) };
    });
    assert.deepEqual(saved, { attempts: 3, hold: 3600 });
  });

  await t.test('SCH-NFR-3 sidebar with 500 schedules opens and draws the 24 h timeline within 1 s', async () => {
    const ms = await page.evaluate(() => new Promise((resolve) => {
      const started = performance.now();
      RED.sidebar.show('redkern-scheduler');
      const check = () => {
        const rows = document.querySelectorAll('.redkern-scheduler-sb-table tr').length - 1;
        const svg = document.querySelector('.redkern-scheduler-sb-timeline svg');
        if (rows >= 500 && svg) resolve(performance.now() - started); else setTimeout(check, 10);
      };
      check();
    }));
    t.diagnostic(`sidebar ready in ${Math.round(ms)} ms`);
    assert.ok(ms < 1000, `${Math.round(ms)} ms`);
  });

  await t.test('SCH-UI-25 week grid from the keyboard', async () => {
    await page.evaluate(() => RED.editor.edit(RED.nodes.node('g1')));
    await page.waitForSelector('.redkern-scheduler-grid');
    await page.waitForTimeout(800);
    await page.focus('.redkern-scheduler-grid');
    const focused = await page.evaluate(() => document.activeElement && document.activeElement.className);
    assert.match(focused, /redkern-scheduler-grid/);
    await page.keyboard.press('Space');
    await page.keyboard.down('Shift');
    for (let i = 0; i < 3; i++) await page.keyboard.press('ArrowRight');
    await page.keyboard.up('Shift');
    const on = await page.locator('.redkern-scheduler-grid div.on').count();
    assert.equal(on, 4);
    assert.match(await page.textContent('#redkern-scheduler-gate-desc'), /Mon 09:00-11:00/);
    await page.evaluate(() => RED.tray.close());
  });

  await t.test('viewer: read-only sidebar, the action route refuses', async () => {
    const viewer = await browser.newPage();
    await login(viewer, 'viewer');
    await viewer.evaluate(() => RED.sidebar.show('redkern-scheduler'));
    await viewer.waitForSelector('.redkern-scheduler-sb-table tr:nth-child(2)');
    assert.equal(await viewer.locator('.redkern-scheduler-sb-actions button:not([disabled]) .fa-play').count(), 0);
    const status = await viewer.evaluate(() => new Promise((resolve) => $.ajax({ url: 'redkern/scheduler/action', method: 'POST', contentType: 'application/json', data: JSON.stringify({ action: 'run', node: 's0' }) }).always((a, b, c) => resolve((c && c.status) || a.status))));
    assert.ok([401, 403].includes(status), String(status));
    await viewer.close();
  });

  await t.test('SCH-SB-10 actions are audited with the adminAuth user', async () => {
    const result = await page.evaluate(() => new Promise((resolve) => $.ajax({ url: 'redkern/scheduler/action', method: 'POST', contentType: 'application/json', data: JSON.stringify({ action: 'pause', node: 's1', schedule: 'job-1', forS: 60 }) }).always((a) => resolve(a))));
    assert.equal(result.ok, true);
    await new Promise((r) => setTimeout(r, 300));
    assert.match(log, /"event":"redkern\.scheduler","action":"pause","node":"s1","schedule":"job-1","user":"admin"/);
  });

  await t.test('no editor errors', () => {
    assert.deepEqual(errors, []);
  });
});

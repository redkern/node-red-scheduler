'use strict';

// Release gate: version, changelog entry, verification complete, generated bundle up to date.
// Pre-release versions pass only with ALLOW_PRERELEASE=1; they never go to npm.

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const root = path.join(__dirname, '..');
const pkg = require('../package.json');
const errors = [];
const prerelease = /^\d+\.\d+\.\d+-(alpha|beta|rc)\.\d+$/.test(pkg.version);
if (!/^\d+\.\d+\.\d+$/.test(pkg.version) && !(prerelease && process.env.ALLOW_PRERELEASE === '1')) {
  errors.push(`release version must be stable semver (set ALLOW_PRERELEASE=1 for a GitHub pre-release), got ${pkg.version}`);
}
const changelog = fs.readFileSync(path.join(root, 'CHANGELOG.md'), 'utf8');
if (!changelog.includes(`## ${pkg.version} - `)) errors.push(`CHANGELOG.md has no entry for ${pkg.version}`);
const kitRange = pkg.dependencies['@redkern/node-red-kit'];
if (!/^\^1\.(?:[5-9]|[1-9]\d+)\.\d+$/.test(kitRange)) errors.push(`kit dependency must include the public queue script API, got ${kitRange}`);
if (!prerelease) {
  const checklist = JSON.parse(fs.readFileSync(path.join(root, 'docs/release-checklist.json'), 'utf8'));
  if (!Array.isArray(checklist.human) || checklist.human.length === 0) errors.push('release checklist has no human gates');
  else for (const gate of checklist.human) {
    if (gate.status !== 'passed') errors.push(`human gate ${gate.id}: not passed`);
  }
}
for (const [name, range] of Object.entries(pkg.dependencies)) if (/^(file|link|git|https?):|-/.test(range)) errors.push(`dependency ${name} must not be ${range}`);
const verification = JSON.parse(fs.readFileSync(path.join(root, 'docs/verification.json'), 'utf8')).requirements;
for (const e of verification) if (/TODO|not measured/i.test(e.evidence)) errors.push(`${e.id}: open evidence "${e.evidence}"`);
for (const script of ['check-req-ids.js', 'check-editor.js', 'check-pack.js']) {
  try { execFileSync(process.execPath, [path.join(__dirname, script)], { stdio: 'pipe' }); } catch (error) { errors.push(`${script}: ${String(error.stderr || error.message).trim()}`); }
}
const before = fs.readFileSync(path.join(root, 'resources/scheduler-core.js'), 'utf8');
execFileSync(process.execPath, [path.join(__dirname, 'build-core.js')], { stdio: 'pipe' });
if (fs.readFileSync(path.join(root, 'resources/scheduler-core.js'), 'utf8') !== before) errors.push('resources/scheduler-core.js was out of date; commit the rebuilt bundle');
if (errors.length) {
  process.stderr.write(`${errors.join('\n')}\n`);
  process.exitCode = 1;
} else {
  process.stdout.write(`release ${pkg.version} ok\n`);
}

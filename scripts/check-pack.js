'use strict';

// Pack check: the tarball holds only whitelisted files, has the palette metadata and only the
// allowed runtime dependencies (SCH-ARCH-1).

const { execFileSync } = require('node:child_process');
const path = require('node:path');

const root = path.join(__dirname, '..');
const pkg = require('../package.json');
const errors = [];
const out = JSON.parse(execFileSync('npm', ['pack', '--dry-run', '--json', '--ignore-scripts'], { cwd: root, encoding: 'utf8' }));
const files = out[0].files.map((f) => f.path);
const allowed = [/^nodes\//, /^plugins\//, /^lib\//, /^schemas\//, /^resources\/scheduler-core\.js$/, /^examples\/[^/]+\.json$/, /^observability\/prometheus-rules\.yaml$/, /^(README|CHANGELOG)\.md$/, /^LICENSE$/, /^SECURITY\.md$/, /^package\.json$/];
for (const f of files) {
  if (!allowed.some((r) => r.test(f))) errors.push(`file not allowed in the tarball: ${f}`);
  if (/(^|\/)(test|\.github|coverage|reports)\//.test(f) || /\.env/.test(f) || / 2\.[^/]+$/.test(f) || / 3\.[^/]+$/.test(f)) errors.push(`forbidden file: ${f}`);
}
for (const required of ['nodes/scheduler.js', 'nodes/scheduler.html', 'plugins/scheduler-plugins.js', 'plugins/scheduler-plugins.html', 'resources/scheduler-core.js', 'schemas/schedule.json', 'nodes/locales/en-US/scheduler.json', 'observability/prometheus-rules.yaml', 'LICENSE']) {
  if (!files.includes(required)) errors.push(`missing ${required}`);
}
const deps = Object.keys(pkg.dependencies || {}).sort().join(',');
if (deps !== '@redkern/node-red-kit,croner,cronstrue,ioredis') errors.push(`unexpected runtime dependencies: ${deps}`);
if (pkg.peerDependencies || pkg.optionalDependencies) errors.push('no peer or optional dependencies');
if (pkg.scripts && (pkg.scripts.install || pkg.scripts.postinstall || pkg.scripts.preinstall)) errors.push('no install hooks');
if (pkg.license !== 'Apache-2.0' || pkg.publishConfig?.access !== 'public' || pkg.redkern?.reqPrefix !== 'SCH') errors.push('package metadata');
if (pkg.repository?.url !== 'git+https://github.com/redkern/node-red-scheduler.git') errors.push('repository url');

if (errors.length) {
  process.stderr.write(`${errors.join('\n')}\n`);
  process.exitCode = 1;
} else {
  process.stdout.write(`pack ok: ${files.length} files\n`);
}

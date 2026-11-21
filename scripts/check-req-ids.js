'use strict';

// Requirement gate (kit standard "Packaging, tests and traceability"): every SCH requirement of
// docs/spec.md has exactly one entry in docs/verification.json, and test evidence points to an
// existing test.

const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const STAGES = ['alpha.1', 'alpha.2', 'beta.1', 'rc.1'];
const METHODS = ['test', 'ci', 'lint', 'review'];
const pkg = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
const prefix = pkg.redkern.reqPrefix;
const spec = fs.readFileSync(path.join(root, 'docs/spec.md'), 'utf8');
const errors = [];

const defined = new Map();
let fence = false;
spec.split(/\r?\n/).forEach((line, i) => {
  if (/^\s*```/.test(line)) { fence = !fence; return; }
  if (fence || /^\s*>/.test(line)) return;
  const m = /^\s*[-*+•]\s+([A-Z]+-[A-Z]+-[A-Za-z0-9]+)\.(?:\s|$)/.exec(line);
  if (!m || !m[1].startsWith(`${prefix}-`)) return;
  if (!/^[A-Z]+-[A-Z]+-\d+$/.test(m[1])) errors.push(`Malformed requirement ${m[1]} at line ${i + 1}`);
  if (defined.has(m[1])) errors.push(`Duplicate requirement ${m[1]} at lines ${defined.get(m[1])} and ${i + 1}`);
  defined.set(m[1], i + 1);
});
if (!defined.size) errors.push(`No ${prefix} requirements in docs/spec.md`);

const verification = JSON.parse(fs.readFileSync(path.join(root, 'docs/verification.json'), 'utf8')).requirements;
const seen = new Set();
for (const entry of verification) {
  if (!defined.has(entry.id)) errors.push(`Unknown verification entry ${entry.id}`);
  if (seen.has(entry.id)) errors.push(`Duplicate verification entry ${entry.id}`);
  seen.add(entry.id);
  if (!STAGES.includes(entry.stage)) errors.push(`${entry.id}: invalid stage ${entry.stage}`);
  if (!METHODS.includes(entry.method)) errors.push(`${entry.id}: invalid method ${entry.method}`);
  if (typeof entry.evidence !== 'string' || !entry.evidence.trim() || /TODO/.test(entry.evidence)) errors.push(`${entry.id}: evidence is required`);
  if (entry.method === 'test') {
    const [file, name] = entry.evidence.split('#');
    const full = path.join(root, file);
    if (!fs.existsSync(full)) errors.push(`${entry.id}: missing test file ${file}`);
    else if (name && !fs.readFileSync(full, 'utf8').includes(name)) errors.push(`${entry.id}: no test "${name}" in ${file}`);
  }
}
for (const id of defined.keys()) if (!seen.has(id)) errors.push(`Missing verification entry ${id}`);

if (errors.length) {
  process.stderr.write(`${errors.join('\n')}\n`);
  process.exitCode = 1;
} else {
  const byStage = STAGES.map((s) => `${s}: ${verification.filter((e) => e.stage === s).length}`).join(', ');
  process.stdout.write(`${defined.size} requirements mapped (${byStage})\n`);
}

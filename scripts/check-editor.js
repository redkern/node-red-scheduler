'use strict';

// Editor checks (kit standard "Node-RED runtime and editor"): registered types match the runtime,
// every type has a template, help and an icon, no external resources (SCH-UX-7), en-US only
// (SCH-UX-8), editor scripts run in an IIFE in strict mode.

const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const errors = [];
const runtime = fs.readFileSync(path.join(root, 'nodes/scheduler.js'), 'utf8');
const editor = fs.readFileSync(path.join(root, 'nodes/scheduler.html'), 'utf8');
const pluginEditor = fs.readFileSync(path.join(root, 'plugins/scheduler-plugins.html'), 'utf8');

const runtimeTypes = new Set(Array.from(runtime.matchAll(/RED\.nodes\.registerType\('([^']+)'/g)).map((m) => m[1]));
const editorTypes = new Set(Array.from(editor.matchAll(/RED\.nodes\.registerType\("([^"]+)"/g)).map((m) => m[1]));
for (const t of runtimeTypes) if (!editorTypes.has(t)) errors.push(`type ${t} is not registered in the editor`);
for (const t of editorTypes) if (!runtimeTypes.has(t)) errors.push(`editor type ${t} has no runtime`);
for (const t of runtimeTypes) {
  if (!/^redkern-scheduler(-[a-z]+)?$/.test(t)) errors.push(`type ${t} does not follow redkern-scheduler-<purpose>`);
  if (!editor.includes(`data-template-name="${t}"`)) errors.push(`no template for ${t}`);
  if (!editor.includes(`data-help-name="${t}"`)) errors.push(`no help for ${t}`);
  if (!new RegExp(`registerType\\("${t}", \\{\\s*category: [^,]+,\\s*color: "#F5C6D8"`).test(editor)) errors.push(`${t}: catalog color must be inline`);
}
for (const m of editor.matchAll(/icon: "([^"]+)"/g)) if (!fs.existsSync(path.join(root, 'nodes/icons', m[1]))) errors.push(`missing icon ${m[1]}`);
for (const [name, text] of [['nodes/scheduler.html', editor], ['plugins/scheduler-plugins.html', pluginEditor]]) {
  const scripts = Array.from(text.matchAll(/<script type="text\/javascript">([\s\S]*?)<\/script>/g)).map((m) => m[1].trim());
  for (const s of scripts) if (!/^\(function \(\) \{\s*"use strict";/.test(s)) errors.push(`${name}: editor script is not an IIFE in strict mode`);
  for (const m of text.matchAll(/(?:src|href)="(https?:)?\/\/[^"]+"/g)) errors.push(`${name}: external resource ${m[0]}`);
  if (/cdn\.|unpkg\.com|jsdelivr/.test(text)) errors.push(`${name}: CDN reference`);
  if (/localStorage|sessionStorage/.test(text)) errors.push(`${name}: browser storage is not used by the editor`);
}
// Catalog: every key the editor uses exists, and check texts equal the core templates (SCH-UX-8).
function lookup(catalog, key) {
  return key.split('.').reduce((node, part) => (node && typeof node === 'object' ? node[part] : undefined), catalog);
}
const nodeCatalog = JSON.parse(fs.readFileSync(path.join(root, 'nodes/locales/en-US/scheduler.json'), 'utf8'));
const pluginCatalog = JSON.parse(fs.readFileSync(path.join(root, 'plugins/locales/en-US/scheduler-plugins.json'), 'utf8'));
const { MESSAGES, FIXES } = require('../lib/core/messages.js');
if (JSON.stringify(nodeCatalog.validation) !== JSON.stringify(MESSAGES)) errors.push('catalog "validation" differs from lib/core/messages.js MESSAGES');
if (JSON.stringify(nodeCatalog.fix) !== JSON.stringify(FIXES)) errors.push('catalog "fix" differs from lib/core/messages.js FIXES');
function usedKeys(text) {
  const keys = new Set();
  for (const m of text.matchAll(/\bt\("([A-Za-z0-9_.]+)"/g)) if (!m[1].endsWith('.')) keys.add(m[1]);
  for (const m of text.matchAll(/data-i18n="(?:\[[a-z]+\])?([A-Za-z0-9_.]+)"/g)) keys.add(m[1]);
  return keys;
}
for (const key of usedKeys(editor)) if (lookup(nodeCatalog, key) === undefined) errors.push(`nodes/scheduler.html: catalog key ${key} is missing`);
for (const key of usedKeys(pluginEditor)) if (lookup(pluginCatalog, `sidebar.${key}`) === undefined) errors.push(`plugins/scheduler-plugins.html: catalog key sidebar.${key} is missing`);
const locales = fs.readdirSync(path.join(root, 'nodes/locales'));
if (locales.join() !== 'en-US') errors.push(`locales must be en-US only, found ${locales.join(', ')}`);
JSON.parse(fs.readFileSync(path.join(root, 'nodes/locales/en-US/scheduler.json'), 'utf8'));
if (!fs.existsSync(path.join(root, 'resources/scheduler-core.js'))) errors.push('resources/scheduler-core.js is not built (npm run build)');

if (errors.length) {
  process.stderr.write(`${errors.join('\n')}\n`);
  process.exitCode = 1;
} else {
  process.stdout.write(`editor ok: ${runtimeTypes.size} node types\n`);
}

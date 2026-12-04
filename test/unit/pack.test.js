'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');

test('pack check rejects numbered copies with non-JavaScript extensions', () => {
  const script = path.resolve(__dirname, '../../scripts/check-pack.js');
  for (const file of ['nodes/copy 2.html', 'schemas/copy 3.json']) {
    const result = spawnSync(process.execPath, ['-e', `
      require('node:child_process').execFileSync = () => JSON.stringify([{ files: [{ path: process.argv[1] }] }]);
      require(process.argv[2]);
    `, file, script], { encoding: 'utf8' });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /forbidden file:/);
  }
});

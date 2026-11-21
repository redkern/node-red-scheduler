'use strict';

// Test-only preload for a child "pod": its own host name (kit instanceId) and a skewed clock.
const os = require('node:os');

const host = process.env.POD_HOSTNAME;
if (host) os.hostname = () => host;
const skew = Number(process.env.POD_SKEW_MS || 0);
if (skew) {
  const realNow = Date.now;
  Date.now = () => realNow() + skew;
}

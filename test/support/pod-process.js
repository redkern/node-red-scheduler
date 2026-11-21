'use strict';

// One Node-RED "pod" for the multi-process acceptance test: loads a flow with a cluster
// scheduler and reports every run to the parent over IPC.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const helper = require('node-red-node-test-helper');
const scheduler = require('../../nodes/scheduler.js');

helper.init(require.resolve('node-red'), { userDir: fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-pod-')) });

(async () => {
  await new Promise((resolve) => helper.startServer(resolve));
  const flow = JSON.parse(process.env.POD_FLOW);
  await helper.load(scheduler, flow);
  helper.getNode('out').on('input', (msg) => process.send({ type: 'run', meta: msg.redkern.scheduler }));
  process.send({ type: 'ready' });
  process.on('message', async (m) => {
    if (m === 'stop') {
      await helper.unload();
      helper.stopServer(() => process.exit(0));
    }
  });
})().catch((error) => {
  process.send({ type: 'error', message: error.message });
  process.exit(1);
});

'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const helper = require('node-red-node-test-helper');
const scheduler = require('../../nodes/scheduler.js');

const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nrs-durable-pod-'));
helper.init(require.resolve('node-red'), { userDir });

const pending = new Map();
let holdNext = false;

function deliveryKey(meta) {
  const delivery = meta && meta.delivery;
  return delivery ? `${delivery.id}:${delivery.token}` : '';
}

(async () => {
  await new Promise((resolve) => helper.startServer(resolve));
  await helper.load(scheduler, JSON.parse(process.env.POD_FLOW));
  helper.getNode('capture').on('input', (msg) => {
    const meta = msg.redkern && msg.redkern.scheduler;
    if (holdNext) {
      holdNext = false;
      pending.set(deliveryKey(meta), msg);
      process.send({ type: 'held', meta });
      return;
    }
    helper.getNode('done').receive(msg);
  });
  helper.getNode('out').on('input', (msg) => {
    process.send({ type: 'run', meta: msg.redkern.scheduler });
  });
  process.send({ type: 'ready' });
  process.on('message', async (message) => {
    if (message === 'hold-next') {
      holdNext = true;
      return;
    }
    if (message === 'release-holds') {
      holdNext = false;
      for (const msg of pending.values()) helper.getNode('done').receive(msg);
      pending.clear();
      return;
    }
    if (message === 'stop') {
      await helper.unload();
      helper.stopServer(() => {
        fs.rmSync(userDir, { recursive: true, force: true });
        process.exit(0);
      });
      return;
    }
    if (message && message.type === 'ack') {
      const msg = pending.get(message.key);
      if (msg) {
        pending.delete(message.key);
        helper.getNode('done').receive(msg);
      }
    }
  });
})().catch((error) => {
  process.send({ type: 'error', message: error.message });
  process.exit(1);
});

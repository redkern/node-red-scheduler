'use strict';

// Palette-wide registry created once in the module closure (KIT-ARCH: no module-level state).
// It links scheduler engines, done nodes, events nodes, the sidebar and the metrics source.

const { EventEmitter } = require('node:events');

const PUBLISH_MIN_INTERVAL_MS = 1000;

function createHub({ RED, instanceId, metrics, registry, log }) {
  const engines = new Map();
  const events = new EventEmitter();
  events.setMaxListeners(0);
  let publishTimer;
  let lastPublish = 0;
  let runListeners = 0;

  function publishNow() {
    publishTimer = undefined;
    lastPublish = Date.now();
    try {
      RED.comms.publish('redkern/scheduler/state', { at: lastPublish, nodes: Array.from(engines.keys()) }, false);
    } catch (error) {
      log.debug(`comms publish failed: ${error.message}`, { key: 'COMMS_PUBLISH' });
    }
  }

  return {
    instanceId,
    metrics,
    registry,
    engines,
    events,
    register(id, engine) { engines.set(id, engine); this.publish(); },
    unregister(id, engine) {
      if (engines.get(id) === engine) engines.delete(id);
      this.publish();
    },
    /** Sidebar refresh signal through RED.comms; the sidebar then reads the state route (SCH-SB-8). */
    publish() {
      if (publishTimer) return;
      const wait = Math.max(0, PUBLISH_MIN_INTERVAL_MS - (Date.now() - lastPublish));
      publishTimer = setTimeout(publishNow, wait);
      publishTimer.unref();
    },
    emitEvent(event) {
      events.emit('event', event);
    },
    /** Run events are only built when an events node listens for them (they can be many). */
    wantsRuns() { return runListeners > 0; },
    subscribe(listener, { runs = false } = {}) {
      events.on('event', listener);
      if (runs) runListeners++;
      return () => {
        events.removeListener('event', listener);
        if (runs) runListeners = Math.max(0, runListeners - 1);
      };
    },
    /** Audit through Node-RED log.audit with the adminAuth user (SCH-MET-4, SCH-SB-10). */
    audit(entry, req) {
      try {
        if (RED.log && typeof RED.log.audit === 'function') RED.log.audit({ event: 'redkern.scheduler', ...entry }, req);
      } catch (error) {
        log.warn(`Audit failed: ${error.message}`, { key: 'AUDIT_FAILED' });
      }
      log.info(`audit ${entry.action} node=${entry.node} schedule=${entry.schedule || '*'} user=${entry.user || '-'}`, { key: `AUDIT_${entry.action}` });
    },
    close() {
      if (publishTimer) clearTimeout(publishTimer);
      publishTimer = undefined;
    }
  };
}

module.exports = { createHub };

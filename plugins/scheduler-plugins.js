'use strict';

// Editor-side plugin: the Schedules sidebar (section 6).

module.exports = function registerSchedulerPlugins(RED) {
  RED.plugins.registerPlugin('redkern-scheduler-sidebar', {
    type: 'redkern-scheduler-sidebar',
    onadd() {}
  });
};

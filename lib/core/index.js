'use strict';

// Entry of the shared schedule module. The runtime requires it directly; the editor gets the
// same code bundled as resources/scheduler-core.js (SCH-ARCH-3, SCH-UX-7).

const tz = require('./tz.js');
const model = require('./model.js');
const describe = require('./describe.js');
const validate = require('./validate.js');
const schema = require('./schema.js');
const templates = require('./templates.js');
const gridWindow = require('./window.js');
const messages = require('./messages.js');

module.exports = {
  tz,
  model,
  describe,
  validate,
  schema,
  templates,
  window: gridWindow,
  messages,
  schemas: {
    schedule: require('../../schemas/schedule.json'),
    command: require('../../schemas/command.json'),
    event: require('../../schemas/event.json')
  }
};

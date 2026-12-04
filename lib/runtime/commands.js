'use strict';

// Commands in msg.payload (section 9): one object format checked by schemas/command.json.

const { validate } = require('../core/schema.js');
const commandSchema = require('../../schemas/command.json');
const { parseLocalDateTime } = require('../core/model.js');
const { createTz, PROCESS } = require('../core/tz.js');

const CODES = Object.freeze([
  'SCHEDULER_INVALID', 'SCHEDULER_BAD_COMMAND', 'SCHEDULER_UNKNOWN_SCHEDULE', 'SCHEDULER_DYNAMIC_DISABLED',
  'SCHEDULER_LIMIT', 'SCHEDULER_REDIS_UNAVAILABLE', 'SCHEDULER_STATIC_READONLY', 'SCHEDULER_NOT_RUNNING',
  'SCHEDULER_NO_RUN_ID', 'SCHEDULER_STATE_LOCKED'
]);

function badCommand(message) {
  return Object.assign(new Error(message), { code: 'SCHEDULER_BAD_COMMAND' });
}

function parseCommand(payload) {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) throw badCommand('msg.payload must be a command object');
  const errors = validate(commandSchema, payload);
  if (errors.length) throw badCommand(errors.map((e) => `${e.path} ${e.message}`).join('; '));
  return payload;
}

function untilMs(value, zone) {
  const f = parseLocalDateTime(value);
  if (!f) throw badCommand('until must be YYYY-MM-DDTHH:MM');
  if (!zone || zone === PROCESS) return new Date(f.year, f.month - 1, f.day, f.hour, f.minute, f.second).getTime();
  return createTz().localToInstant(f, zone).ms;
}

/** Executes a parsed command against an engine; returns the result payload. */
async function execute(engine, command, { defaultTz }) {
  const meta = command.meta || {};
  const ctx = { actor: meta.actor || null, source: meta.source || 'msg', reason: meta.reason || null };
  switch (command.command) {
    case 'trigger': {
      const r = await engine.trigger(command.schedule, { trigger: 'command', ...ctx });
      return { outcome: r.outcome, runId: r.runId || null };
    }
    case 'pause': {
      const entry = command.schedule === '*' ? null : engine.findEntry(command.schedule);
      const until = command.until ? untilMs(command.until, entry ? entry.tz : defaultTz) : null;
      const count = await engine.pause(command.schedule, { until, forS: command.forS || null, ...ctx });
      return { paused: count, until: until ? new Date(until).toISOString() : command.forS ? new Date(Date.now() + command.forS * 1000).toISOString() : null };
    }
    case 'resume':
      return { resumed: await engine.resume(command.schedule, ctx) };
    case 'release':
      return engine.releaseRun(command.schedule === '*' ? null : command.schedule, ctx);
    case 'extend':
      return engine.extendDelivery(command.schedule, command.delivery, command.forS);
    case 'status': {
      const all = await engine.status();
      const list = command.schedule ? all.filter((s) => s.id === command.schedule || s.name === command.schedule) : all;
      if (command.schedule && !list.length) throw Object.assign(new Error(`Unknown schedule ${command.schedule}`), { code: 'SCHEDULER_UNKNOWN_SCHEDULE' });
      return list.map(({ spec, ...rest }) => rest);
    }
    case 'describe':
      return engine.describeSpec(command.spec);
    case 'add':
      return engine.addDynamic(command.spec, ctx);
    default: // remove; the schema allows no other command
      return engine.removeDynamic(command.schedule, ctx);
  }
}

module.exports = { parseCommand, execute, CODES };

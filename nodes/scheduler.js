'use strict';

// Runtime entry of @redkern/node-red-scheduler: one kit context for all node types, the admin
// routes of the sidebar and the metrics source (section 4, SCH-ARCH-1).

const Redis = require('ioredis');
const kit = require('@redkern/node-red-kit');
const core = require('../lib/core/index.js');
const { createRegistry, createSchedulerMetrics } = require('../lib/runtime/metrics.js');
const { createHub } = require('../lib/runtime/hub.js');
const { createConfigRuntime, NAMESPACE_RE } = require('../lib/runtime/config-runtime.js');
const { createEngine } = require('../lib/runtime/engine.js');
const { parseCommand, execute } = require('../lib/runtime/commands.js');
const { createLimiter } = require('../lib/runtime/limit-node.js');
const { createMeter } = require('../lib/runtime/meter-node.js');
const { createFormat } = require('../lib/runtime/format.js');

const DOMAIN = 'scheduler';
const CONTENT_TYPE = 'text/plain; version=0.0.4';
const PARAMS = Object.freeze({
  tz: { type: 'str', default: '' },
  namespace: { type: 'str', default: '' },
  minIntervalS: { type: 'int', default: 1, min: 1 },
  clusterMinIntervalS: { type: 'int', default: 10, min: 1 },
  maxDynamicPerNode: { type: 'int', default: 50, min: 0, max: 10000 },
  defaultMaxRunS: { type: 'int', default: 3600, min: 1 },
  clockDriftMs: { type: 'int', default: 2000, min: 100 },
  fireKeyTtlS: { type: 'int', default: 600, min: 60 },
  stateGcHours: { type: 'int', default: 24, min: 1 },
  stateDir: { type: 'str', default: '' },
  limitMaxQueue: { type: 'int', default: 10000, min: 1 },
  meterMaxKeys: { type: 'int', default: 10000, min: 1 }
});
const EVENT_GROUPS = Object.freeze({
  changes: ['schedule.added', 'schedule.removed', 'schedule.paused', 'schedule.resumed'],
  runs: ['run.fired', 'run.manual', 'run.skipped', 'run.released', 'run.timeout'],
  errors: ['error']
});

module.exports = function registerScheduler(RED) {
  const registry = createRegistry();
  const metrics = createSchedulerMetrics(registry);
  const hasMetricsToken = Boolean(kit.readEnv('REDKERN_SCHEDULER_METRICS_TOKEN') || safeSetting(RED, 'redkernSchedulerConfigMetricsToken'));
  const rk = kit.init(RED, {
    domain: DOMAIN,
    settingsType: 'redkern-scheduler-config',
    params: PARAMS,
    secrets: hasMetricsToken ? { metrics: { required: true } } : {},
    metrics: { contentType: CONTENT_TYPE, metrics: async () => registry.render() },
    // Without the prometheus palette the metrics are served on 9554 with a token (SCH-MET-2).
    internalServer: hasMetricsToken ? {
      port: 9554,
      routes: [{ method: 'GET', path: '/metrics', auth: { token: 'metrics' }, handler: async (_req, res) => res.text(registry.render(), CONTENT_TYPE) }]
    } : undefined
  });
  const settings = rk.config.ok ? rk.config.value : Object.fromEntries(Object.entries(PARAMS).map(([key, def]) => [key, def.default]));
  const pluginContext = rk.plugin({ id: 'palette' });
  const log = pluginContext.log;
  const hub = createHub({ RED, instanceId: kit.instanceId(), metrics, registry, log });
  const fmt = createFormat();
  const tzApi = core.tz.createTz();
  let defaultRuntime;

  function userDir() {
    return safeSetting(RED, 'userDir') || '.';
  }

  /** Implicit config without a config node: local mode, zone from settings or env (SCH-ARCH-2). */
  function defaultConfig() {
    if (!defaultRuntime) {
      defaultRuntime = createConfigRuntime({
        id: null, timezone: '', namespace: settings.namespace, calendar: [], windows: [], limits: [],
        state: { kind: 'file' }, redis: null, settings, instanceId: kit.instanceId(), ioredis: Redis, log, userDir: userDir()
      });
    }
    return defaultRuntime;
  }

  function configFor(id) {
    if (!id) return defaultConfig();
    const node = RED.nodes.getNode(id);
    return node && node.runtime ? node.runtime : null;
  }

  const editorSettings = {
    defaultTz: settings.tz || '',
    serverTz: tzApi.processZone(),
    minIntervalS: settings.minIntervalS,
    clusterMinIntervalS: settings.clusterMinIntervalS,
    defaultMaxRunS: settings.defaultMaxRunS,
    maxDynamicPerNode: settings.maxDynamicPerNode,
    limitMaxQueue: settings.limitMaxQueue,
    meterMaxKeys: settings.meterMaxKeys,
    enabled: rk.enabled
  };

  // ---------------------------------------------------------------------------------------
  // Config node (SCH-UI-27)
  // ---------------------------------------------------------------------------------------
  function ConfigNode(n) {
    RED.nodes.createNode(this, n);
    const k = rk.bind(this);
    const redisMode = ['standalone', 'cluster'].includes(n.redisMode) ? n.redisMode : 'none';
    const issues = [];
    let nodes;
    if (redisMode === 'cluster') {
      try { nodes = JSON.parse(n.redisNodes || '[]'); } catch { nodes = null; }
      if (!Array.isArray(nodes) || !nodes.length || nodes.some((x) => !x || typeof x.host !== 'string' || !Number.isInteger(Number(x.port)))) {
        issues.push('Redis Cluster nodes must be a JSON array of { host, port }');
      } else {
        nodes = nodes.map((x) => ({ host: x.host, port: Number(x.port) }));
      }
    }
    const namespace = String(n.namespace || '').trim() || settings.namespace;
    if (redisMode !== 'none' && !NAMESPACE_RE.test(namespace)) issues.push('Namespace is required for the cluster (A-Z a-z 0-9 _ . -)');
    if (n.timezone && !tzApi.isValid(n.timezone)) issues.push(`Unknown IANA timezone ${n.timezone}`);
    for (const message of issues) k.log.error(message, { key: 'SCHEDULER_CONFIG_INVALID' });
    const credentials = Object(this.credentials);
    this.runtime = createConfigRuntime({
      id: this.id,
      name: n.name,
      timezone: n.timezone || '',
      namespace,
      calendar: Array.isArray(n.calendar) ? n.calendar : [],
      windows: Array.isArray(n.windows) ? n.windows : [],
      limits: Array.isArray(n.limits) ? n.limits : [],
      state: { kind: ['file', 'context', 'memory'].includes(n.stateStore) ? n.stateStore : 'file', contextStore: n.stateContextStore || '' },
      redis: redisMode === 'none' || issues.length ? null : {
        mode: redisMode,
        host: n.redisHost,
        port: Number(n.redisPort) || 6379,
        nodes,
        db: Number(n.redisDb) || 0,
        tls: Boolean(n.redisTls),
        username: credentials.username || '',
        password: credentials.password || ''
      },
      settings,
      instanceId: kit.instanceId(),
      ioredis: Redis,
      log: k.log,
      context: this.context().global,
      userDir: userDir()
    });
    this.runtime.invalid = issues.length ? issues : null;
    this.runtime.wantedCluster = redisMode !== 'none';
    const runtime = this.runtime;
    k.onClose(() => runtime.close(), { force: () => runtime.force() });
  }
  RED.nodes.registerType('redkern-scheduler-config', ConfigNode, {
    credentials: { username: { type: 'text' }, password: { type: 'password' } },
    settings: {
      redkernSchedulerConfigEnabled: { value: true, exportable: true },
      redkernSchedulerConfigTz: { value: '', exportable: true },
      redkernSchedulerConfigNamespace: { value: '', exportable: true },
      redkernSchedulerConfigMinIntervalS: { value: 1, exportable: true },
      redkernSchedulerConfigClusterMinIntervalS: { value: 10, exportable: true },
      redkernSchedulerConfigMaxDynamicPerNode: { value: 50, exportable: true },
      redkernSchedulerConfigDefaultMaxRunS: { value: 3600, exportable: true },
      redkernSchedulerConfigClockDriftMs: { value: 2000, exportable: false },
      redkernSchedulerConfigFireKeyTtlS: { value: 600, exportable: false },
      redkernSchedulerConfigStateGcHours: { value: 24, exportable: false },
      redkernSchedulerConfigStateDir: { value: '', exportable: false },
      redkernSchedulerConfigLimitMaxQueue: { value: 10000, exportable: true },
      redkernSchedulerConfigMeterMaxKeys: { value: 10000, exportable: true },
      redkernSchedulerConfigInternalPort: { value: 9554, exportable: false },
      redkernSchedulerConfigMetricsToken: { value: '', exportable: false }
    }
  });

  // ---------------------------------------------------------------------------------------
  // Scheduler node (SCH-UI-1..21, section 8)
  // ---------------------------------------------------------------------------------------
  function normalizeSchedulerConfig(n) {
    const schedules = Array.isArray(n.schedules) ? n.schedules : [];
    const onStart = n.onStart && typeof n.onStart === 'object' ? n.onStart : { enabled: false, delayS: 0.1 };
    const overlap = n.overlap && typeof n.overlap === 'object' ? n.overlap : {};
    const misfire = n.misfire && typeof n.misfire === 'object' ? n.misfire : {};
    const outputMode = n.outputMode === 'perSchedule' ? 'perSchedule' : 'single';
    const mainOutputs = outputMode === 'perSchedule' ? Math.max(1, schedules.length) : 1;
    return {
      name: n.name || '',
      schedules,
      props: Array.isArray(n.props) && n.props.length ? n.props : [{ p: 'payload' }, { p: 'topic', vt: 'str' }],
      payload: n.payload === undefined ? '' : n.payload,
      payloadType: n.payloadType || 'date',
      topic: n.topic || '',
      outputMode,
      commandsOutput: Boolean(n.commandsOutput),
      outputCount: mainOutputs + (n.commandsOutput ? 1 : 0),
      coordination: n.coordination === 'cluster' ? 'cluster' : 'none',
      overlap: {
        policy: ['allow', 'skip', 'queue'].includes(overlap.policy) ? overlap.policy : 'allow',
        scope: overlap.scope === 'node' ? 'node' : 'schedule',
        maxRunS: Number(overlap.maxRunS) > 0 ? Number(overlap.maxRunS) : settings.defaultMaxRunS
      },
      misfire: {
        policy: misfire.policy === 'catchup-once' ? 'catchup-once' : 'skip',
        graceS: Number(misfire.graceS) >= 0 ? Number(misfire.graceS) : 300
      },
      onStart: { enabled: Boolean(onStart.enabled), delayS: Number(onStart.delayS) >= 0 ? Number(onStart.delayS) : 0.1 },
      onCoordinationError: n.onCoordinationError === 'fire-local' ? 'fire-local' : 'skip',
      jitterS: Math.min(300, Math.max(0, Number(n.jitterS) || 0)),
      allowDynamic: Boolean(n.allowDynamic),
      maxDynamic: Math.min(Number(n.maxDynamic) > 0 ? Number(n.maxDynamic) : settings.maxDynamicPerNode, settings.maxDynamicPerNode)
    };
  }

  function SchedulerNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const config = normalizeSchedulerConfig(n);
    const cfg = configFor(n.config);
    let engine = null;
    if (!cfg) {
      k.status('error', 'SCHEDULER_INVALID');
      k.log.error('Config node not found', { key: 'SCHEDULER_INVALID' });
    } else if (cfg.invalid) {
      k.status('error', 'SCHEDULER_INVALID');
    } else if (config.coordination === 'cluster' && !cfg.cluster) {
      k.status('error', 'SCHEDULER_INVALID');
      k.log.error('Cluster coordination needs Redis in the config node', { key: 'SCHEDULER_INVALID' });
    } else if (rk.enabled) {
      engine = createEngine({ node, k, hub, cfg, settings, config, RED, sendMessage: (outputs) => node.send(outputs) });
      engine.configId = n.config || null;
      if (engine.load()) {
        hub.register(node.id, engine);
        k.metrics.acquire();
        if (k.internalServer) k.track(k.internalServer.acquire(node.id, { node }).ready, { label: 'metrics listener' });
        k.onStart(() => engine.start(), {
          classify: (error) => (error.code === 'SCHEDULER_INVALID' ? 'config' : 'transient')
        });
      } else {
        engine = null;
      }
    }

    k.onInput(async (msg, send) => {
      const respond = (payload, topic) => {
        const outputs = new Array(config.outputCount).fill(null);
        outputs[config.commandsOutput ? config.outputCount - 1 : 0] = { topic, payload, _msgid: msg._msgid };
        send(outputs);
      };
      let command;
      try {
        if (!engine) throw Object.assign(new Error('Scheduler is invalid'), { code: 'SCHEDULER_INVALID' });
        command = parseCommand(msg.payload);
        const result = await execute(engine, command, { defaultTz: cfg.timezone || settings.tz || 'process' });
        respond({ ok: true, result }, command.command);
        if (['pause', 'resume', 'release', 'add', 'remove', 'trigger'].includes(command.command)) {
          hub.audit({ action: command.command, node: node.id, schedule: command.schedule || (command.spec && command.spec.id) || null, user: (command.meta && command.meta.actor) || 'msg', source: (command.meta && command.meta.source) || 'msg' });
        }
      } catch (error) {
        const code = error.code && String(error.code).startsWith('SCHEDULER_') ? error.code : 'SCHEDULER_BAD_COMMAND';
        respond({ ok: false, code, message: error.message }, command ? command.command : 'error');
        throw Object.assign(new Error(error.message), { code });
      }
    }, { concurrency: 4, maxQueue: 100, startQueueTimeoutMs: 30000 });

    k.onClose(async ({ removed } = {}) => {
      if (engine) {
        hub.unregister(node.id, engine);
        await engine.close();
      }
      if (removed) registry.removeNode(config.name || node.id);
    });
  }
  RED.nodes.registerType('redkern-scheduler', SchedulerNode, {
    settings: {
      redkernSchedulerEditor: { value: editorSettings, exportable: true }
    }
  });

  // ---------------------------------------------------------------------------------------
  // Done node (SCH-UI-29, SCH-MSG-8)
  // ---------------------------------------------------------------------------------------
  function DoneNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const runIdFrom = n.runIdFrom || 'redkern.scheduler.runId';
    const outcomeMode = ['ok', 'error', 'msg'].includes(n.outcome) ? n.outcome : 'ok';
    const outcomeProperty = n.outcomeProperty || 'error';
    const passOn = n.passOn !== false;

    k.onInput(async (msg, send) => {
      let runId;
      try { runId = RED.util.getMessageProperty(msg, runIdFrom); } catch { runId = undefined; }
      const meta = msg.redkern && msg.redkern.scheduler ? msg.redkern.scheduler : {};
      let outcome = outcomeMode;
      if (outcomeMode === 'msg') {
        let value;
        try { value = RED.util.getMessageProperty(msg, outcomeProperty); } catch { value = undefined; }
        outcome = value === 'ok' || value === 'error' ? value : value ? 'error' : 'ok';
      }
      let result = { runId: runId || null, durationMs: null, outcome, released: false };
      if (!runId) {
        k.log.warn('No runId in the message', { key: 'SCHEDULER_NO_RUN_ID' });
      } else {
        const engine = hub.engines.get(n.scheduler || meta.nodeId);
        if (!engine) {
          k.log.warn('The scheduler of this run is not on this instance', { key: 'SCHEDULER_UNKNOWN_SCHEDULE' });
        } else {
          try {
            const r = await engine.releaseByDone({ runId, scheduleId: meta.schedule ? meta.schedule.id : null, outcome });
            result = { runId, durationMs: r.durationMs, outcome, released: r.released };
            if (r.released) {
              const zone = meta.tz || 'UTC';
              k.status('ok', `released ${fmt.hhmm(Date.now(), zone)} ${r.durationMs !== null ? fmt.duration(r.durationMs) : ''}`.trim());
            } else {
              k.status('idle', 'lease not held');
            }
          } catch (error) {
            k.status('warn', 'release failed');
            k.log.warn(`Release failed: ${error.message}`, { key: error.code || 'RELEASE_FAILED' });
          }
        }
      }
      if (msg.redkern === undefined) msg.redkern = {};
      if (msg.redkern && typeof msg.redkern === 'object' && !Array.isArray(msg.redkern)) {
        if (!msg.redkern.scheduler || typeof msg.redkern.scheduler !== 'object') msg.redkern.scheduler = {};
        msg.redkern.scheduler.done = result;
      }
      if (passOn) send(msg);
    }, { concurrency: 16, maxQueue: 1600 });
    void node;
  }
  RED.nodes.registerType('redkern-scheduler-done', DoneNode);

  // ---------------------------------------------------------------------------------------
  // Time gate (SCH-UI-22..26, SCH-RT-20, SCH-MSG-7)
  // ---------------------------------------------------------------------------------------
  function GateNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const nodeLabel = n.name || node.id;
    const cfg = configFor(n.config) || defaultConfig();
    let windowDef = n.window && typeof n.window === 'object' ? n.window : { tz: '', days: {} };
    let windowName = 'custom';
    if (n.namedWindow) {
      const named = cfg.windows.find((w) => w.id === n.namedWindow || w.name === n.namedWindow);
      if (named) { windowDef = named.window; windowName = named.name; } else {
        k.status('error', 'SCHEDULER_INVALID');
        k.log.error(`Named window ${n.namedWindow} not found`, { key: 'SCHEDULER_INVALID' });
      }
    }
    const issues = core.window.validateWindow(windowDef);
    const defaultTz = cfg.timezone || settings.tz || 'process';
    const gate = core.window.createGate(windowDef, { defaultTz, calendar: cfg.calendar });
    const eventTime = ['now', 'scheduledFor', 'msg'].includes(n.eventTime) ? n.eventTime : 'now';
    let timer;

    function refresh() {
      if (issues.length) { k.status('error', 'SCHEDULER_INVALID'); return; }
      const t = Date.now();
      const s = gate.state(t);
      const next = gate.nextChange(t);
      const label = next === null ? '' : ` → ${nextLabel(next, t)}`;
      k.status(s.open ? 'ok' : 'idle', `${s.open ? 'allowed' : 'blocked'}${label}`);
      clearTimeout(timer);
      if (next !== null) {
        timer = setTimeout(refresh, Math.min(next - t + 50, 3600000));
        timer.unref();
      }
    }

    function nextLabel(ms, t) {
      const p = tzApi.parts(ms, gate.tz === 'process' ? undefined : gate.tz);
      const hm = `${String(p.hour).padStart(2, '0')}:${String(p.minute).padStart(2, '0')}`;
      return ms - t > 86400000 * 0.9 ? `${['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][p.weekday]} ${hm}` : hm;
    }
    refresh();

    k.onInput(async (msg, send) => {
      if (issues.length) throw Object.assign(new Error(issues[0].message), { code: 'SCHEDULER_INVALID' });
      let at = Date.now();
      if (eventTime === 'scheduledFor') {
        const v = msg.redkern && msg.redkern.scheduler ? msg.redkern.scheduler.scheduledForMs : undefined;
        if (Number.isFinite(v)) at = v;
      } else if (eventTime === 'msg') {
        let v;
        try { v = RED.util.getMessageProperty(msg, n.timeProperty || 'timestamp'); } catch { v = undefined; }
        const ms = typeof v === 'number' ? v : Date.parse(v);
        if (!Number.isFinite(ms)) throw Object.assign(new Error('Event time property is not a timestamp'), { code: 'SCHEDULER_BAD_TIME' });
        at = ms;
      }
      const s = gate.state(at);
      const next = gate.nextChange(at);
      if (msg.redkern !== undefined && (msg.redkern === null || typeof msg.redkern !== 'object' || Array.isArray(msg.redkern))) {
        throw Object.assign(new Error('msg.redkern is not an object'), { code: 'MSG_REDKERN_INVALID' });
      }
      if (!msg.redkern) msg.redkern = {};
      if (!msg.redkern.scheduler || typeof msg.redkern.scheduler !== 'object') msg.redkern.scheduler = {};
      msg.redkern.scheduler.gate = {
        decision: s.open ? 'pass' : 'block',
        window: windowName,
        reason: s.reason,
        nextChangeAt: next === null ? null : fmt.iso(next, gate.tz)
      };
      hub.metrics.gateMessages.inc({ node: nodeLabel, decision: s.open ? 'pass' : 'block' });
      send(s.open ? [msg, null] : [null, msg]);
    }, { concurrency: 16, maxQueue: 1600 });

    k.onClose(() => { if (timer) clearTimeout(timer); });
  }
  RED.nodes.registerType('redkern-scheduler-gate', GateNode);

  // ---------------------------------------------------------------------------------------
  // Events (SCH-UI-31, SCH-MSG-9)
  // ---------------------------------------------------------------------------------------
  function EventsNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const wanted = new Set();
    if (n.changes !== false) EVENT_GROUPS.changes.forEach((e) => wanted.add(e));
    if (n.runs === true) EVENT_GROUPS.runs.forEach((e) => wanted.add(e));
    if (n.errors !== false) EVENT_GROUPS.errors.forEach((e) => wanted.add(e));
    const only = Array.isArray(n.schedulers) && n.schedulers.length ? new Set(n.schedulers) : null;
    let minuteStart = Date.now();
    let inMinute = 0;
    let lastMinute = 0;
    const statusTimer = setInterval(() => {
      lastMinute = inMinute;
      inMinute = 0;
      minuteStart = Date.now();
      k.status('ok', `${lastMinute} events/min`);
    }, 60000);
    statusTimer.unref();
    k.status('ok', '0 events/min');
    const unsubscribe = rk.enabled ? hub.subscribe((event) => {
      if (!wanted.has(event.event)) return;
      if (only && !only.has(event.node.id)) return;
      inMinute++;
      node.send({ topic: event.event, payload: event });
    }, { runs: n.runs === true }) : () => {};
    void minuteStart;
    k.onClose(() => { clearInterval(statusTimer); unsubscribe(); });
  }
  RED.nodes.registerType('redkern-scheduler-events', EventsNode);

  // ---------------------------------------------------------------------------------------
  // Rate limit (SCH-UI-32..37, SCH-RT-21..30)
  // ---------------------------------------------------------------------------------------
  function LimitNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const onLimit = n.onLimit && typeof n.onLimit === 'object' ? n.onLimit : {};
    const config = {
      name: n.name || '',
      limit: n.limit || '',
      rate: n.rate && typeof n.rate === 'object' ? { value: Number(n.rate.value), per: n.rate.per } : { value: 1, per: 's' },
      burst: Math.max(1, Number(n.burst) || 1),
      by: n.by === 'key' ? 'key' : 'all',
      keyProperty: n.keyProperty || 'topic',
      coordination: n.coordination === 'none' ? 'none' : 'cluster',
      onLimit: {
        policy: onLimit.policy === 'reject' ? 'reject' : 'queue',
        maxWaitS: Number(onLimit.maxWaitS) >= 0 ? Number(onLimit.maxWaitS) : 60,
        maxQueue: Number(onLimit.maxQueue) > 0 ? Number(onLimit.maxQueue) : 1000
      },
      limitedOutput: n.limitedOutput !== false,
      onCoordinationError: n.onCoordinationError === 'local' ? 'local' : 'hold',
      localRate: n.localRate && typeof n.localRate === 'object' && Number(n.localRate.value) > 0 ? { value: Number(n.localRate.value), per: n.localRate.per } : null
    };
    const cfg = configFor(n.config);
    let limiter = null;
    try {
      if (!cfg && n.config) throw Object.assign(new Error('Config node not found'), { code: 'SCHEDULER_INVALID' });
      // configFor() returns the implicit config when no id is set, so cfg is set here.
      const runtime = cfg;
      if (config.coordination === 'cluster' && !runtime.cluster) throw Object.assign(new Error('All pods via Redis needs a cluster in the config node'), { code: 'SCHEDULER_INVALID' });
      if (config.onCoordinationError === 'local' && !config.localRate && config.coordination === 'cluster') throw Object.assign(new Error('Local limit needs a rate'), { code: 'SCHEDULER_INVALID' });
      limiter = createLimiter({ node, k, hub, cfg: runtime, config, RED, settings });
      limiter.renderStatus();
    } catch (error) {
      k.status('error', 'SCHEDULER_INVALID');
      k.log.error(error.message, { key: 'SCHEDULER_INVALID' });
    }
    if (limiter) k.signal.addEventListener('abort', () => limiter.close(), { once: true });
    const maxQueue = Math.min(config.onLimit.maxQueue, settings.limitMaxQueue);
    k.onInput(async (msg, send) => {
      if (!limiter) throw Object.assign(new Error('Rate limit is invalid'), { code: 'SCHEDULER_INVALID' });
      await limiter.onMessage(msg, send);
    }, { concurrency: maxQueue + 1, maxQueue: 0 });
    k.onClose(() => { if (limiter) limiter.close(); });
  }
  RED.nodes.registerType('redkern-scheduler-limit', LimitNode);

  // ---------------------------------------------------------------------------------------
  // Msg rate (SCH-UI-38..43, SCH-RT-31..38)
  // ---------------------------------------------------------------------------------------
  function MeterNode(n) {
    RED.nodes.createNode(this, n);
    const node = this;
    const k = rk.bind(this);
    const w = n.window && typeof n.window === 'object' ? n.window : { value: 1, unit: 'm' };
    const config = {
      name: n.name || '',
      window: { value: Math.min(60, Math.max(1, Number(w.value) || 1)), unit: ['s', 'm', 'h'].includes(w.unit) ? w.unit : 'm' },
      reportEveryS: Math.min(3600, Math.max(1, Number(n.reportEveryS) || 1)),
      by: n.by === 'key' ? 'key' : 'all',
      keyProperty: n.keyProperty || 'topic',
      maxKeys: Math.max(1, Number(n.maxKeys) || 1000),
      keyReport: n.keyReport === 'all' ? 'all' : 'each',
      onlyOnChange: Boolean(n.onlyOnChange),
      warmup: ['send', 'extrapolate', 'skip'].includes(n.warmup) ? n.warmup : 'send',
      coordination: n.coordination === 'none' || n.by === 'key' ? 'none' : 'cluster',
      onCoordinationError: n.onCoordinationError === 'skip' ? 'skip' : 'local',
      passThrough: n.passThrough !== false,
      startPaused: Boolean(n.startPaused)
    };
    const cfg = configFor(n.config);
    let meter = null;
    try {
      if (!cfg && n.config) throw Object.assign(new Error('Config node not found'), { code: 'SCHEDULER_INVALID' });
      const runtime = cfg;
      if (config.coordination === 'cluster' && !runtime.cluster) throw Object.assign(new Error('All pods via Redis needs a cluster in the config node'), { code: 'SCHEDULER_INVALID' });
      if (rk.enabled) meter = createMeter({ node, k, hub, cfg: runtime, config, RED, settings, send: (out) => node.send(out) });
    } catch (error) {
      k.status('error', 'SCHEDULER_INVALID');
      k.log.error(error.message, { key: 'SCHEDULER_INVALID' });
    }
    k.onInput(async (msg, send) => {
      if (!meter) throw Object.assign(new Error('Msg rate is invalid'), { code: 'SCHEDULER_INVALID' });
      if (meter.control(msg)) return;
      meter.count(msg);
      if (config.passThrough) send([null, msg]);
    }, { concurrency: 64, maxQueue: 6400 });
    k.onClose(() => { if (meter) meter.close(); });
  }
  RED.nodes.registerType('redkern-scheduler-meter', MeterNode);

  // ---------------------------------------------------------------------------------------
  // Admin routes of the sidebar and the node button (SCH-SB-8, SCH-SB-9, SCH-UI-20)
  // ---------------------------------------------------------------------------------------
  // The kit route facade carries the request headers object but not req.user. A preceding
  // handler on the same path (public RED.httpAdmin and RED.auth API, same permission) records
  // the authenticated user by that object, so the audit names the real adminAuth user.
  const requestUsers = new WeakMap();
  const adminReady = Boolean(RED.httpAdmin && safeSetting(RED, 'httpAdminRoot') !== false && safeSetting(RED, 'adminAuth') &&
    RED.auth && typeof RED.auth.needsPermission === 'function');
  if (adminReady) {
    for (const suffix of ['/action', '/config/test']) {
      RED.httpAdmin.post(`${rk.names.routeBase}${suffix}`, RED.auth.needsPermission(rk.names.permWrite), (req, _res, next) => {
        if (req.user) requestUsers.set(req.headers, req.user);
        next();
      });
    }
  }
  function userOf(req) {
    const user = requestUsers.get(req.headers);
    return (user && (user.username || user.name)) || null;
  }

  async function snapshot() {
    const nodes = [];
    for (const [id, engine] of hub.engines) {
      // status() falls back to the cached state when the store fails.
      const schedules = await engine.status();
      nodes.push({
        id,
        config: engine.configId || null,
        stateFile: engine.store && engine.store.file ? engine.store.file : null,
        stateWrittenAt: engine.store ? engine.store.lastWriteAt || null : null,
        name: engine.config.name,
        coordination: engine.coordination,
        overlap: engine.config.overlap,
        store: engine.store ? engine.store.kind : null,
        stateLocked: Boolean(engine.store && engine.store.locked),
        schedules
      });
    }
    return { at: Date.now(), pod: hub.instanceId, serverTz: tzApi.processZone(), nodes };
  }

  const routes = [];
  routes.push(rk.createRouteRegistry({
    method: 'GET', path: '/schedules', permission: rk.names.permRead,
    handler: async (_req, res) => res.json(await snapshot())
  }));
  routes.push(rk.createRouteRegistry({
    method: 'POST', path: '/action', permission: rk.names.permWrite,
    handler: async (req, res) => {
      const body = Object(req.body);
      const engine = hub.engines.get(body.node);
      if (!engine) throw new kit.PublicError(404, 'Scheduler node is not deployed on this instance', { code: 'SCHEDULER_UNKNOWN_NODE' });
      const user = userOf(req) || 'unknown';
      const ctx = { actor: user, source: 'editor', reason: typeof body.reason === 'string' ? body.reason.slice(0, 1000) : null };
      let result;
      try {
        switch (body.action) {
          case 'run': result = await engine.trigger(body.schedule || null, { trigger: 'manual', ...ctx }); break;
          case 'pause': {
            const until = typeof body.until === 'number' ? body.until : null;
            const forS = Number.isInteger(body.forS) && body.forS > 0 ? body.forS : null;
            result = { paused: await engine.pause(body.schedule || '*', { until, forS, ...ctx }) };
            break;
          }
          case 'resume': result = { resumed: await engine.resume(body.schedule || '*', ctx) }; break;
          case 'release': result = await engine.releaseRun(body.schedule || null, ctx); break;
          default: throw new kit.PublicError(400, 'Unknown action', { code: 'SCHEDULER_BAD_COMMAND' });
        }
      } catch (error) {
        if (error instanceof kit.PublicError) throw error;
        throw new kit.PublicError(409, error.message, { code: error.code || 'SCHEDULER_BAD_COMMAND' });
      }
      hub.audit({ action: body.action, node: body.node, schedule: body.schedule || null, user, source: 'editor', params: { until: body.until || null, forS: body.forS || null } });
      res.json({ ok: true, result });
    }
  }));
  routes.push(rk.createRouteRegistry({
    method: 'POST', path: '/config/test', permission: rk.names.permWrite,
    handler: async (req, res) => {
      const body = Object(req.body);
      const node = body.id ? RED.nodes.getNode(body.id) : null;
      if (!node || !node.runtime) throw new kit.PublicError(404, 'Deploy the config node first, then test the connection', { code: 'SCHEDULER_NOT_DEPLOYED' });
      if (!node.runtime.cluster) throw new kit.PublicError(400, 'No cluster configured', { code: 'SCHEDULER_NO_CLUSTER' });
      try {
        res.json(await node.runtime.test());
      } catch (error) {
        // 424: the request was fine, the Redis it depends on failed (kit public errors are 4xx).
        throw new kit.PublicError(424, `Connection failed: ${error.message}`, { code: error.code || 'REDIS_ERROR' });
      }
    }
  }));
  // Routes are palette-level: one permanent entry keeps them available without a deployed node.
  for (const route of routes) if (route.available) route.add('palette', true);

  // Periodic GC of state of schedules that left the flows (SCH-RT-8).
  const gcTimer = setInterval(() => {
    const known = new Set();
    for (const [id, engine] of hub.engines) for (const sid of engine.entries.keys()) known.add(`${id}:${sid}`);
    const stores = new Set();
    for (const engine of hub.engines.values()) if (engine.store) stores.add(engine.store);
    for (const store of stores) {
      pluginContext.track(store.gc(known, settings.stateGcHours * 3600000, hub.instanceId), { label: 'state gc', key: 'STATE_GC' });
    }
  }, Math.min(settings.stateGcHours * 3600000, 3600000));
  gcTimer.unref();
};

function safeSetting(RED, name) {
  try {
    return RED.settings[name];
  } catch {
    return undefined;
  }
}

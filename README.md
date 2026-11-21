# @redkern/node-red-scheduler

Schedules for Node-RED that a junior sets up with the mouse in a minute and cannot get silently wrong:

- **Schedule builder** instead of cron: Interval, Daily, Monthly, Once, and Expert cron. Next to the fields the dialog always shows a description, the timezone, the next 10 runs, a 6-week calendar and warnings with one-click fixes.
- **A timezone per schedule.** One node can hold schedules on Kyiv time and on UTC. DST follows the Debian cron rules.
- **Run once per cluster** (opt-in): on an HPA instance with N pods a schedule fires exactly once, through one atomic Redis call, with no leader.
- **Overlap protection**: a run holds a lease until a `schedule done` node ends it or until its max run time.
- **Time gate**: pass messages only in allowed hours of the week (quiet hours), with a visual week grid.
- **Rate limit shared by all pods** (GCRA in Lua on Redis) instead of core delay, whose limit is per pod.
- **Msg rate**: messages per sliding window for flow logic, per pod or across pods (like node-red-contrib-msg-speed).
- **Schedules sidebar**: every schedule of the instance, pause, run now, release, active runs and a timeline with busy minutes.
- Commands in `msg.payload`, events for an audit log, Prometheus metrics, and a manual migration table for core inject.

> **Status:** `1.0.0-rc.1`, release candidate (GitHub pre-release; npm receives 1.0.0 after the human gates in [docs/release-checklist.json](docs/release-checklist.json)). [docs/spec.md](docs/spec.md) is the specification; [docs/verification.json](docs/verification.json) shows how each requirement is verified.

## Install

```sh
cd ~/.node-red
npm install @redkern/node-red-scheduler
```

Requires Node.js 22+ and Node-RED 4.1 or 5.x. Runtime dependencies: `@redkern/node-red-kit` 1.1+, `croner`, `cronstrue`, `ioredis`. The editor loads nothing from a CDN.

## Nodes

| Node | Type | What it does | Ports |
| --- | --- | --- | --- |
| schedule | `redkern-scheduler` | Holds one or more schedules and sends a message at their times | command input; one output or one per schedule; optional command-response output |
| schedule done | `redkern-scheduler-done` | Ends a run by `runId` and releases the overlap lease | input; optional output |
| time gate | `redkern-scheduler-gate` | Passes messages only in allowed windows of the week | input; `pass` and `block` |
| schedule events | `redkern-scheduler-events` | Changes, runs and errors as structured events | output |
| rate limit | `redkern-scheduler-limit` | Rate shared by all pods through Redis | input; `sent` and optional `limited` |
| msg rate | `redkern-scheduler-meter` | Messages per sliding window | input; `rate` and optional `messages` |
| config | `redkern-scheduler-config` | Default timezone, Redis, state store, calendar, named windows and limits | - |

The config node is optional: without it the scheduler runs locally with the timezone from settings or the environment.

### Schedule model

Schedules are stored as declarative objects, never as a generated cron, so a Git diff shows exactly what the developer changed:

```json
{ "id": "k3f9a1", "name": "morning", "enabled": true, "mode": "daily", "times": ["10:00"], "days": ["mon", "tue", "wed", "thu", "fri"], "tz": "Europe/Kyiv" }
```

Modes: `interval` (`every`, `align`, `window`), `daily` (`times`, `days`), `monthly` (`day`, `times`, `months`), `once` (`at`, local ISO without offset), `cron` (5 or 6 fields, `L`, `W`, `#`). An empty `tz` resolves to the config node, then the setting, then `REDKERN_SCHEDULER_TZ`, then the server zone. `tz: "process"` means the server zone, like core inject.

Node fields that differ from the specification draft: the output mode is stored in `outputMode` (`single` or `perSchedule`) because `outputs` is the Node-RED port count.

### Message

```json
{
  "payload": 1793174400000,
  "topic": "morning",
  "redkern": { "scheduler": {
    "node": "Rider CRM: morning segments", "nodeId": "a1b2c3d4e5f6a7b8",
    "schedule": { "id": "k3f9a1", "name": "morning", "mode": "daily", "description": "At 10:00 on weekdays", "dynamic": false },
    "scheduledFor": "2026-10-28T10:00:00+02:00", "scheduledForMs": 1793174400000,
    "firedAt": "2026-10-28T10:00:00.012+02:00", "lagMs": 12, "tz": "Europe/Kyiv",
    "trigger": "schedule", "runId": "b9c1e6d2-...", "pod": "node-red-worker-7f9c",
    "coordination": "none", "overlap": { "policy": "skip", "maxRunS": 3600, "scope": "schedule" },
    "nextAt": "2026-10-29T10:00:00+02:00"
  } }
}
```

`trigger`: `schedule`, `manual`, `catchup`, `command`, `start`, `queued`. `coordination`: `none`, `cluster`, `degraded`. The palette writes only to `msg.redkern.scheduler` and never replaces `msg.redkern`.

### Commands

| Command | `msg.payload` |
| --- | --- |
| trigger | `{"command":"trigger","schedule":"morning"}` |
| pause | `{"command":"pause","schedule":"*","until":"2026-10-27T18:00"}` or `"forS": 3600` |
| resume | `{"command":"resume","schedule":"morning"}` |
| release | `{"command":"release","schedule":"morning"}` |
| status | `{"command":"status"}` |
| describe | `{"command":"describe","spec":{...}}` |
| add | `{"command":"add","spec":{...},"meta":{"actor":"ann","source":"crm"}}` (needs *Allow dynamic schedules*) |
| remove | `{"command":"remove","schedule":"promo-7","meta":{"actor":"ann","source":"crm"}}` |

The response is `{ ok, code?, message?, result? }` with `topic` = the command. Error codes: `SCHEDULER_INVALID`, `SCHEDULER_BAD_COMMAND`, `SCHEDULER_UNKNOWN_SCHEDULE`, `SCHEDULER_DYNAMIC_DISABLED`, `SCHEDULER_LIMIT`, `SCHEDULER_REDIS_UNAVAILABLE`, `SCHEDULER_STATIC_READONLY`, `SCHEDULER_NOT_RUNNING`, `SCHEDULER_NO_RUN_ID`, `SCHEDULER_STATE_LOCKED`. A failed command also raises an error for the Catch node.

## Cluster mode

Choose *Cluster: run once* on the Reliability tab when the node lives on an HPA instance and the schedule must fire once for all pods. Every pod computes the same runs; at the planned time it calls one Lua script that checks the pause and sets `redkern:scheduler:<namespace>:{<node>:<schedule>}:fire:<plannedMs>` with `NX PX`. The pod that sets the key sends the message; the rest count `skipped_duplicate`. The key holds the planned, not the actual time, so clock differences between pods do not cause duplicates. If a pod dies, another one sets the key.

- The namespace is required: the Redis (ElastiCache) is shared by several Node-RED instances. Use `${REDKERN_SCHEDULER_NAMESPACE}`.
- Every key that can accumulate has a TTL (shared Redis with `volatile-lru`); schedule state is a hash without TTL and is garbage-collected under a lock after `stateGcHours`.
- If Redis is down the run is skipped (yellow ring, `coordination_errors_total`) or, with *Run locally*, runs with `coordination: "degraded"`.
- Without the cluster, state (pause, last run, dynamic schedules, leases) lives in a file in `userDir/redkern-scheduler/` with a single-writer lock. Pods sharing one volume do not write the same file: use the cluster or separate state directories.

## Settings

Each parameter resolves from the environment, then `settings.js`, then the default (kit rule).

| Parameter | Environment | settings.js | Default |
| --- | --- | --- | --- |
| Palette enabled | `REDKERN_SCHEDULER_ENABLED` | `redkernSchedulerConfigEnabled` | `true` |
| Default timezone | `REDKERN_SCHEDULER_TZ` | `redkernSchedulerConfigTz` | server zone |
| Namespace | `REDKERN_SCHEDULER_NAMESPACE` | `redkernSchedulerConfigNamespace` | - |
| Minimum interval | `REDKERN_SCHEDULER_MIN_INTERVAL_S` | `redkernSchedulerConfigMinIntervalS` | 1 |
| Cluster warning below | `REDKERN_SCHEDULER_CLUSTER_MIN_INTERVAL_S` | `redkernSchedulerConfigClusterMinIntervalS` | 10 |
| Dynamic schedules per node | `REDKERN_SCHEDULER_MAX_DYNAMIC_PER_NODE` | `redkernSchedulerConfigMaxDynamicPerNode` | 50 |
| Default max run time | `REDKERN_SCHEDULER_DEFAULT_MAX_RUN_S` | `redkernSchedulerConfigDefaultMaxRunS` | 3600 |
| Clock jump recompute | `REDKERN_SCHEDULER_CLOCK_DRIFT_MS` | `redkernSchedulerConfigClockDriftMs` | 2000 |
| Fire key TTL | `REDKERN_SCHEDULER_FIRE_KEY_TTL_S` | `redkernSchedulerConfigFireKeyTtlS` | 600 |
| State GC | `REDKERN_SCHEDULER_STATE_GC_HOURS` | `redkernSchedulerConfigStateGcHours` | 24 |
| State directory | `REDKERN_SCHEDULER_STATE_DIR` | `redkernSchedulerConfigStateDir` | `<userDir>/redkern-scheduler` |
| Rate limit queue cap | `REDKERN_SCHEDULER_LIMIT_MAX_QUEUE` | `redkernSchedulerConfigLimitMaxQueue` | 10000 |
| Msg rate key cap | `REDKERN_SCHEDULER_METER_MAX_KEYS` | `redkernSchedulerConfigMeterMaxKeys` | 10000 |
| Metrics port | `REDKERN_SCHEDULER_INTERNAL_PORT` | `redkernSchedulerConfigInternalPort` | 9554 |
| Metrics token | `REDKERN_SCHEDULER_METRICS_TOKEN` | `redkernSchedulerConfigMetricsToken` | - |

The specification draft named these `redkern.scheduler.*`; the kit standard uses flat type-prefixed names, so the palette follows the kit.

## Permissions

The sidebar and the button use the Node-RED admin API with `adminAuth`. `*` allows everything, `read` only viewing; give a non-admin role `redkern.scheduler.read` and `redkern.scheduler.write` for actions. Without the permission Node-RED answers 401 (its standard answer for a missing permission). Without `adminAuth` the routes answer 503 `ADMIN_AUTH_REQUIRED` (fail closed). Every action goes to `log.audit` with the adminAuth user and to the events node.

## Metrics

With the redkern prometheus palette the metrics appear in its `/metrics`; otherwise, when `REDKERN_SCHEDULER_METRICS_TOKEN` is set, on port 9554 at `/redkern/scheduler/metrics` with a Bearer token.

| Metric | Labels |
| --- | --- |
| `redkern_scheduler_fires_total` | node, schedule, outcome (`fired`, `skipped_duplicate`, `skipped_paused`, `skipped_excluded`, `skipped_overlap`, `skipped_error`, `queued`, `catchup`, `manual`, `start`) |
| `redkern_scheduler_fire_lag_seconds` | node |
| `redkern_scheduler_run_duration_seconds` | node, schedule |
| `redkern_scheduler_next_fire_timestamp_seconds`, `redkern_scheduler_last_fire_timestamp_seconds`, `redkern_scheduler_paused`, `redkern_scheduler_runs_active` | node, schedule |
| `redkern_scheduler_run_timeouts_total` | node, schedule |
| `redkern_scheduler_coordination_errors_total` | node, code |
| `redkern_scheduler_gate_messages_total` | node, decision |
| `redkern_scheduler_limit_messages_total` | node, limit, outcome |
| `redkern_scheduler_limit_wait_seconds`, `redkern_scheduler_limit_queue_size` | node, limit |
| `redkern_scheduler_meter_messages_total`, `redkern_scheduler_meter_keys`, `redkern_scheduler_meter_overflow_total` | node |

Dynamic schedules use `schedule="dynamic"` so cardinality does not grow with `add`. Per-key values of the rate limit and msg rate never appear in labels or logs.

### Alerts

Ready rules are in [observability/prometheus-rules.yaml](observability/prometheus-rules.yaml):

- next fire in the past for more than 5 min (stuck schedule);
- more than one `fired` across pods for one planned run (duplicate in the cluster);
- growth of `run_timeouts_total` (a run did not reach the done node);
- growth of `coordination_errors_total` (Redis);
- rate limit: `sent` across pods above the limit, growth of `rejected_*`.

## Migration

**From core inject.** Replace each inject by hand, flow by flow. The first step keeps the behaviour one to one: same runs, server timezone, every pod, no overlap protection. The builder, an explicit timezone, the cluster and overlap protection are later steps, one commit each.

| Inject | Set in the scheduler |
| --- | --- |
| Interval every N seconds (`repeat`) | **Interval**, every N s, **Align to clock** off: the first run one interval after deploy, like inject |
| Interval between times, or at a specific time (`crontab`) | **Expert** with the same cron expression; **Open in builder** turns it into Interval with a window or Daily |
| Inject once after N seconds (`once`, `onceDelay`) | **Run once after deploy** with the same delay |
| Message properties (`props`, `payload`, `topic`) | The same properties on the **Output** tab |
| No repeat and no once (button only) | A scheduler without schedules (button and Run once after deploy), or keep the core inject |

For every schedule pick **server timezone** (`tz: "process"`, as inject uses), **Coordination: None** and **Overlap: Allow**. Then wire the outputs the same way and delete the inject.

**From core delay (Rate limit mode).** Replace by hand with `rate limit`: rate and unit as is, *queue intermediate messages* = Queue, *drop intermediate messages* = Reject, *for each msg.topic* = Per key on `msg.topic`. The last one differs: core delay releases only the last message of each topic in turn, the node keeps a separate limit per value. Review such flows.

**From node-red-contrib-msg-speed.** Replace by hand with `msg rate`: frequency and interval = Window, topicDependent = Per key on `msg.topic`, pauseAtStartup = Start paused, estimation = Extrapolate, ignore = Don't send. The port order is the same. The default now counts all pods; tick *This pod only* if the flow expects the number of one pod.

## Development

```sh
npm install
npm run build            # resources/scheduler-core.js from lib/core (the editor uses the same code)
npm test                 # unit tests
npm run test:integration # Node-RED runtime and Redis (needs Redis on 127.0.0.1:6379)
SCH_SOAK_S=1000 npm run test:integration   # the full 1000 s soak of the acceptance criteria
npm run test:coverage    # 100 % lines, branches and functions of lib/, nodes/ and plugins/ (needs Redis)
npm run test:browser     # Node vs browser parity of 66 fixtures (needs Playwright Chromium)
npm run check:editor && npm run verify:requirements && npm run check:pack
```

## Testing

| Suite | What it proves |
| --- | --- |
| `npm test` | Schedule model, DST in Kyiv and Berlin, every check of the dialog, msg rate accuracy (windows 1 s, 5 min, 1 h; extrapolate and skip), state store, GCRA |
| `npm run test:integration` | Node-RED runtime of all nodes; three Node-RED processes with ±2 s clocks and one killed pod: no duplicates, no gaps, p99 lag under 200 ms; cluster pause, done from another pod, queue, catch-up, Redis down; shared rate limit and msg rate across pods; migration from core inject equals cronosjs |
| `npm run test:browser` | Node vs browser parity of 66 fixtures; editor E2E: every mode with clicks only, sidebar with 500 schedules under 1 s, keyboard grid, read-only viewer, audit user |

Human gates before each major release are listed in [docs/release-checklist.json](docs/release-checklist.json): the usability test with three junior or middle developers and the light and dark theme check.

## Support and security

GitHub issues or support@redkern.com. Vulnerabilities: privately to security@redkern.com, see [SECURITY.md](SECURITY.md).

## License

Apache-2.0

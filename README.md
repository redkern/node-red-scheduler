# @redkern/node-red-scheduler

Schedules for Node-RED that a junior sets up with the mouse in a minute and cannot get silently wrong:

- **Schedule builder** instead of cron: Interval, Daily, Monthly, Once, and Expert cron. Next to the fields the dialog always shows a description, the timezone, the next 10 runs, a 6-week calendar and warnings with one-click fixes.
- **A timezone per schedule.** One node can hold schedules on Kyiv time and on UTC. DST follows the Debian cron rules.
- **Cluster coordination** (opt-in): on an HPA instance with N pods, a Redis key selects one pod for each scheduled tick, with no leader. This is not durable delivery; see [Cluster mode](#cluster-mode).
- **Overlap protection**: a run holds a lease until a `schedule done` node ends it or until its max run time.
- **Time gate**: pass messages only in allowed hours of the week (quiet hours), with a visual week grid.
- **Schedules sidebar**: every schedule of the instance, pause, run now, release, active runs and a timeline with busy minutes.
- Commands in `msg.payload`, events for an audit log, Prometheus metrics, and a manual migration table for core inject.

> **Status:** `1.0.0`. [docs/spec.md](docs/spec.md) is the specification; [docs/verification.json](docs/verification.json) shows how each requirement is verified.

## Install

```sh
cd ~/.node-red
npm install @redkern/node-red-scheduler
```

Requires Node.js 22+ and Node-RED 4.1 or 5.x. Runtime dependencies: `@redkern/node-red-kit` 1.5+, `croner`, `cronstrue`, `ioredis`. The editor loads nothing from a CDN.

## Nodes

| Node | Type | What it does | Ports |
| --- | --- | --- | --- |
| schedule | `redkern-scheduler` | Holds one or more schedules and sends a message at their times | command input; one output or one per schedule; optional command-response output |
| schedule done | `redkern-scheduler-done` | Ends a run by `runId` and releases the overlap lease | input; optional output |
| time gate | `redkern-scheduler-gate` | Passes messages only in allowed windows of the week | input; `pass` and `block` |
| schedule events | `redkern-scheduler-events` | Changes, runs and errors as structured events | output |
| config | `redkern-scheduler-config` | Default timezone, Redis, state store, calendar, named windows | - |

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

Durable deliveries additionally carry `delivery: { id, token, attempt }`. Preserve this metadata until `schedule done`.

### Commands

| Command | `msg.payload` |
| --- | --- |
| trigger | `{"command":"trigger","schedule":"morning"}` |
| pause | `{"command":"pause","schedule":"*","until":"2026-10-27T18:00"}` or `"forS": 3600` |
| extend | `{"command":"extend","schedule":"schedule-id","delivery":{"id":"tick-id","token":"token"},"forS":300}` |
| resume | `{"command":"resume","schedule":"morning"}` |
| release | `{"command":"release","schedule":"morning"}` |
| status | `{"command":"status"}` |
| describe | `{"command":"describe","spec":{...}}` |
| add | `{"command":"add","spec":{...},"meta":{"actor":"ann","source":"crm"}}` (needs *Allow dynamic schedules*) |
| remove | `{"command":"remove","schedule":"promo-7","meta":{"actor":"ann","source":"crm"}}` |

The response is `{ ok, code?, message?, result? }` with `topic` = the command. Error codes: `SCHEDULER_INVALID`, `SCHEDULER_BAD_COMMAND`, `SCHEDULER_UNKNOWN_SCHEDULE`, `SCHEDULER_DYNAMIC_DISABLED`, `SCHEDULER_LIMIT`, `SCHEDULER_REDIS_UNAVAILABLE`, `SCHEDULER_STATIC_READONLY`, `SCHEDULER_NOT_RUNNING`, `SCHEDULER_NO_RUN_ID`, `SCHEDULER_STATE_LOCKED`. A failed command also raises an error for the Catch node.

## Cluster mode

Choose *Cluster: run once* on the Reliability tab to coordinate scheduled ticks across HPA pods. In the default non-durable mode every pod computes the same runs; at the planned time it calls one Lua script that checks the pause and sets `redkern:scheduler:<namespace>:{<node>:<schedule>}:fire:<plannedMs>` with `NX PX`. The pod that sets the key sends the message; the rest count `skipped_duplicate`. The key holds the planned, not the actual time.

The key is set before the message is sent. If the winning pod dies after setting the key but before sending, the tick can be lost; the other pods cannot take it over while the key exists. This mode does not acknowledge downstream processing and is not an exactly-once or durable-delivery guarantee. Redis key eviction, expiration, or failover can also permit duplicates. Use idempotent downstream effects and do not rely on this mode alone for jobs that cannot be missed.

- The namespace is required: the Redis (ElastiCache) is shared by several Node-RED instances. Use `${REDKERN_SCHEDULER_NAMESPACE}`.
- In the default non-durable mode fire keys have a TTL; schedule state is a hash without TTL and is garbage-collected under a lock after `stateGcHours`.
- If Redis is down the run is skipped (yellow ring, `coordination_errors_total`) or, with *Run locally*, runs with `coordination: "degraded"`.
- Without the cluster, state (pause, last run, dynamic schedules, leases) lives in a file in `userDir/redkern-scheduler/` with a single-writer lock. Pods sharing one volume do not write the same file: use the cluster or separate state directories.

### Durable delivery (opt-in)

Enable *Durable delivery* on every pod with the same flow, with cluster coordination, overlap **Allow** and Redis error **Skip**. Set `REDKERN_SCHEDULER_ROLE=master` on exactly one pod per namespace and `REDKERN_SCHEDULER_ROLE=worker` on every other pod. Durable nodes reject missing or invalid roles. Deployment must prevent concurrent masters; there is no election or fencing between masters.

The master records the authoritative schedules in Redis. Workers continue using that last recorded state if the master is unavailable. Ticks whose revision differs from the active master revision wait until that revision is activated. Ticks for explicitly removed or disabled schedules are rejected. The maximum tick age `maxHoldS` defaults to 86,400 seconds, measured from `scheduledFor`; pending ticks that expire go to the DLQ as `hold_expired`. Ticks already older than this limit, or older than the last scheduled watermark minus the limit, are rejected as `too_old`. Deduplication keys use a TTL of at least `maxHoldS`. A running master is needed to reconcile and expire waiting ticks.

Scheduled and catch-up ticks accepted by Redis are stored before delivery and retried after the acknowledgement timeout (default 300 seconds). The default maximum is five attempts (`maxAttempts`, configurable); an unacknowledged delivery then moves to the DLQ as `max_attempts`. Invalid delivery data moves to the DLQ as `invalid_data`. Manual, command and on-start runs are not durable. Wire `schedule done` after processing and preserve `msg.redkern.scheduler`: both `ok` and `error` acknowledge the delivery. A superseded delivery token cannot acknowledge a later attempt.

Delivery may be repeated and is not exactly once; a DLQ entry is not a successful delivery. Use `(nodeId, schedule.id, scheduledForMs)` as an idempotency key; `runId` changes on redelivery. A tick accepted under multiple revisions can also be delivered more than once. Long-running flows can send an `extend` command to the scheduler before visibility expires, using the original `msg.redkern.scheduler.schedule.id` and `msg.redkern.scheduler.delivery` token. Supply only `id` and `token` in `delivery`; `forS` resets visibility to that many seconds from the Redis server's current time. The command response is `{ok:true,result:{extended:true}}`; `extended:false` means the token is no longer held. Repeat heartbeats while work makes progress, and still send the original message to `schedule done` when complete. There is no automatic heartbeat: missed or failed extensions may permit concurrent retries, so flows must handle command errors and remain idempotent. Pausing prevents enqueueing new ticks and atomically blocks claims of queued and retry deliveries; a delivery claimed before the pause may still be sent or continue running. Removing or disabling a schedule cancels queued deliveries. The revision is checked before sending, but the check and Node-RED output are not atomic with a concurrent configuration change. The existing misfire policy governs ticks not accepted while Redis or all pods were unavailable. Redis persistence, replication/failover, capacity, and eviction must be configured for the desired durability; Redis scripting does not roll back earlier writes if a later command fails.

Redis replication is asynchronous, and the scheduler does not wait for replica acknowledgements. A primary failure can therefore lose accepted deliveries or recent acknowledgements and fencing state, even with replicas configured. Redis failover can also temporarily interrupt coordination. Configure Redis durability for the workload and handle duplicates downstream; do not assume failover alone guarantees at-least-once delivery.

The queue has no size limit or TTL. Monitor `redkern_scheduler_durable_pending` and the supplied backlog alert, Redis memory and persistence. That metric counts queued and processing deliveries for schedules present on the reporting pod, not revision-waiting ticks or DLQ records. Workers poll only locally known schedules. The master reconciles changes immediately and periodically refreshes unchanged control state every 30 seconds; it skips repeated work for removed schedules once their waiting ticks have drained. The delivery index and token sequence are retained after queue cancellation to avoid losing an active queue or reusing an old acknowledgement token. The master still scans the retained index, which grows with schedule churn. Monitor `redkern_scheduler_durable_index_entries` and its rate of growth; the supplied 10,000-entry warning is an initial threshold, not a measured capacity limit. Benchmark and adjust it for the deployment. Do not manually remove index entries while schedulers are active.

The DLQ is a Redis hash without automatic expiry at `redkern:scheduler:<namespace>:{<nodeId>:<scheduleId>}:delivery:dlq`. Inspect it with `HSCAN`; each JSON record includes its tick ID, reason and data. Waiting ticks invalidated by removal are moved there as `schedule_removed`. A `delivery.dead` event and `redkern_scheduler_durable_dead_total` are emitted when records are moved. Inspect and recover work before manually deleting records with `HDEL`; there is no automatic replay. Existing RC2 deliveries without a stored revision and hold deadline are moved to DLQ as invalid rather than run under an unknown revision.

When the master removes a schedule or node, it cancels pending deliveries and marks the schedule inactive in Redis, even if workers still have the old flow. Stale workers cannot enqueue new deliveries until the master activates the schedule again. Already claimed or sent messages cannot be recalled. Redis must be available during removal; failures are logged and require reconciliation by a running master. If the master is down, workers keep the last recorded state, so removal is not applied until the master returns.

## Settings

Each parameter resolves from the environment, then `settings.js`, then the default (kit rule).

| Parameter | Environment | settings.js | Default |
| --- | --- | --- | --- |
| Palette enabled | `REDKERN_SCHEDULER_ENABLED` | `redkernSchedulerConfigEnabled` | `true` |
| Default timezone | `REDKERN_SCHEDULER_TZ` | `redkernSchedulerConfigTz` | server zone |
| Namespace | `REDKERN_SCHEDULER_NAMESPACE` | `redkernSchedulerConfigNamespace` | - |
| Durable role | `REDKERN_SCHEDULER_ROLE` (`master` or `worker`) | `redkernSchedulerConfigRole` | - |
| Minimum interval | `REDKERN_SCHEDULER_MIN_INTERVAL_S` | `redkernSchedulerConfigMinIntervalS` | 1 |
| Cluster warning below | `REDKERN_SCHEDULER_CLUSTER_MIN_INTERVAL_S` | `redkernSchedulerConfigClusterMinIntervalS` | 10 |
| Dynamic schedules per node | `REDKERN_SCHEDULER_MAX_DYNAMIC_PER_NODE` | `redkernSchedulerConfigMaxDynamicPerNode` | 50 |
| Default max run time | `REDKERN_SCHEDULER_DEFAULT_MAX_RUN_S` | `redkernSchedulerConfigDefaultMaxRunS` | 3600 |
| Clock jump recompute | `REDKERN_SCHEDULER_CLOCK_DRIFT_MS` | `redkernSchedulerConfigClockDriftMs` | 2000 |
| Fire key TTL | `REDKERN_SCHEDULER_FIRE_KEY_TTL_S` | `redkernSchedulerConfigFireKeyTtlS` | 600 |
| State GC | `REDKERN_SCHEDULER_STATE_GC_HOURS` | `redkernSchedulerConfigStateGcHours` | 24 |
| State directory | `REDKERN_SCHEDULER_STATE_DIR` | `redkernSchedulerConfigStateDir` | `<userDir>/redkern-scheduler` |
| Metrics port | `REDKERN_SCHEDULER_INTERNAL_PORT` | `redkernSchedulerConfigInternalPort` | 9554 |
| Metrics token | `REDKERN_SCHEDULER_METRICS_TOKEN` | `redkernSchedulerConfigMetricsToken` | - |

The specification draft named these `redkern.scheduler.*`; the kit standard uses flat type-prefixed names, so the palette follows the kit.

## Permissions

The sidebar and the button use the Node-RED admin API with `adminAuth`. `*` allows everything, `read` only viewing; give a non-admin role `redkern.scheduler.read` and `redkern.scheduler.write` for actions. Without the permission Node-RED answers 401 (its standard answer for a missing permission). Without `adminAuth` the routes answer 503 `ADMIN_AUTH_REQUIRED` (fail closed). Every action goes to `log.audit` with the adminAuth user and to the events node.

## Metrics

With the redkern prometheus palette the metrics appear in its `/metrics`; otherwise, when `REDKERN_SCHEDULER_METRICS_TOKEN` is set, on port 9554 at `/redkern/scheduler/metrics` with a Bearer token.

| Metric | Labels |
| --- | --- |
| `redkern_scheduler_fires_total` | node, schedule, outcome (`fired`, `durable_fired`, `redelivered`, `skipped_duplicate`, `skipped_paused`, `skipped_excluded`, `skipped_overlap`, `skipped_error`, `skipped_removed`, `waiting_revision`, `too_old`, `queued`, `catchup`, `manual`, `start`) |
| `redkern_scheduler_fire_lag_seconds` | node |
| `redkern_scheduler_run_duration_seconds` | node, schedule |
| `redkern_scheduler_next_fire_timestamp_seconds`, `redkern_scheduler_last_fire_timestamp_seconds`, `redkern_scheduler_paused`, `redkern_scheduler_runs_active` | node, schedule |
| `redkern_scheduler_run_timeouts_total` | node, schedule |
| `redkern_scheduler_durable_pending` | node (scheduled plus processing for locally known enabled schedules, reported by each pod) |
| `redkern_scheduler_durable_index_entries` | node (last successful index count on the master pod, including removed schedules) |
| `redkern_scheduler_durable_dead_total` | node, schedule, reason |
| `redkern_scheduler_coordination_errors_total` | node, code |
| `redkern_scheduler_gate_messages_total` | node, decision |

`redkern_scheduler_fire_lag_seconds` measures from the scheduled time and therefore includes configured jitter and durable redelivery delay.

Dynamic schedules use `schedule="dynamic"` so cardinality does not grow with `add`.

### Alerts

Ready rules are in [observability/prometheus-rules.yaml](observability/prometheus-rules.yaml):

- next fire in the past for more than 5 min (stuck schedule);
- more than one `fired` across pods for one planned run (duplicate in the cluster);
- growth of `run_timeouts_total` (a run did not reach the done node);
- growth of `coordination_errors_total` (Redis).
- durable backlog above 10,000 for 5 minutes (adjust to your capacity).
- retained durable index above 10,000 entries for 5 minutes (benchmark and adjust).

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

## Development

```sh
npm install
npm run build            # resources/scheduler-core.js from lib/core (the editor uses the same code)
npm test                 # unit tests
npm run test:integration # Node-RED runtime and Redis (needs Redis on 127.0.0.1:6379)
SCH_SOAK_S=1000 npm run test:integration   # the full 1000 s soak of the acceptance criteria
npm run test:coverage    # 100 % lines, branches and functions of lib/, nodes/ and plugins/ (needs Redis; timing acceptance runs in test:integration)
npm run test:browser     # Node vs browser parity of 66 fixtures (needs Playwright Chromium)
npm run check:editor && npm run verify:requirements && npm run check:pack
```

## Testing

| Suite | What it proves |
| --- | --- |
| `npm test` | Schedule model, DST in Kyiv and Berlin, every check of the dialog, state store |
| `npm run test:integration` | Node-RED runtime of all nodes; three Node-RED processes with ±2 s clocks and one killed pod: no duplicates, no gaps, p99 lag under 200 ms; cluster pause, done from another pod, queue, catch-up, Redis down; migration from core inject equals cronosjs |
| `npm run test:browser` | Node vs browser parity of 66 fixtures; editor E2E: every mode with clicks only, sidebar with 500 schedules under 1 s, keyboard grid, read-only viewer, audit user |

Human gates before each major release are listed in [docs/release-checklist.json](docs/release-checklist.json): the usability test with three junior or middle developers and the light and dark theme check.

## Support and security

GitHub issues or support@redkern.com. Vulnerabilities: privately to security@redkern.com, see [SECURITY.md](SECURITY.md).

## License

Apache-2.0

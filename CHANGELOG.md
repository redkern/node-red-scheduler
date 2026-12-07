# Changelog

## 1.0.1 - 2026-12-07

- Publish using npm Trusted Publishing instead of the bootstrap token. The release checklist no longer requires independent review.
- Make palette colors visible in the Node-RED Flow Library and include schedule events in the example flow.
- Update Croner to 11.1.0 and cronstrue to 3.64.0. Croner fixes several cron and timezone edge cases;
  for example, `SUN-SUN` now matches only Sunday instead of every day.

## 1.0.0 - 2026-12-04

First stable release of the scheduler, including opt-in durable cluster delivery from 1.0.0-rc.2.
Durable deliveries now retain mismatched revisions temporarily and move expired or repeatedly unacknowledged
deliveries to a Redis dead-letter queue.
Long-running durable deliveries can explicitly extend visibility with an `extend` command.
Durable claims atomically check pause and revision, and use the public Kit 1.5 queue script contract.
Workers poll only known schedules; the master avoids repeated reconciliation and retired-schedule work.
The retained durable index has a size metric and a configurable alerting threshold.
The earlier dev-copy human gate was removed; the current gates are listed in the release checklist.

## 1.0.0-rc.2 - 2026-12-01

Release candidate for validating durable schedule delivery and the current release gates. This is a GitHub pre-release only; nothing is published to npm.

- Added: opt-in at-least-once delivery for cluster schedules, with master/worker roles, token-fenced `schedule done` acknowledgements, backlog metric and alert. Requires kit 1.2 or newer.
- Removed: the `rate limit` node (`redkern-scheduler-limit`) with named limits of the config node (`limits`), the `limitMaxQueue` setting (`REDKERN_SCHEDULER_LIMIT_MAX_QUEUE`, `redkernSchedulerConfigLimitMaxQueue`), the `redkern_scheduler_limit_*` metrics and their alert.
- Removed: the `msg rate` node (`redkern-scheduler-meter`), the `meterMaxKeys` setting (`REDKERN_SCHEDULER_METER_MAX_KEYS`, `redkernSchedulerConfigMeterMaxKeys`) and the `redkern_scheduler_meter_*` metrics.
- Removed: the `limit-and-rate` example. Rate limit and msg rate move to a separate redkern palette; the `limits` property of existing config nodes is ignored.

## 1.0.0-rc.1 - 2026-11-21

Release candidate for 1.0.0, published as a GitHub pre-release only (npm receives 1.0.0 and later). See `docs/release-checklist.json` for the current human gates.

- Committed `resources/scheduler-core.js` rebuilt from `lib/core`, so `npm run build` leaves it unchanged.
- Package `exports` expose only the node entry point and `package.json`; `publishConfig.provenance` is set.
- Release workflow: pre-release tags go to a GitHub pre-release with the packed tarball; stable tags publish to npm through OIDC with provenance after the same gates, the 1000 s soak and a smoke install of the packed tarball.
- Fixed: with `SCH_SOAK_S=1000` the cluster rate limit test fed 15 msg/s into a 10 msg/s limit for 1000 s, which overflows Max wait 120 s by design and failed; it now runs at most the 60 s of the acceptance criterion.
- Kit `^1.1.0`.
- Audit records the adminAuth user of sidebar and button actions.
- All editor texts and check messages come from the en-US catalog; the sidebar has its own catalog.
- Quick fix "Add done node" adds a done node bound to the scheduler.
- Msg rate keeps at most `maxKeys` buffers including `(overflow)`.
- Fixed: per-schedule outputs when the node was created by the engine harness; `describe` command rejected every spec.
- Week grid: Shift+arrows paints with the state of the anchor cell.
- Acceptance tests: three Node-RED processes with skewed clocks and a killed pod, p99 fire lag, migration parity with core inject (cronosjs), msg rate accuracy, editor E2E with 500 schedules, audit user.
- Release workflow with npm provenance, release checklist.
- 100 % line, branch and function coverage of lib/, nodes/ and plugins/, enforced by `npm run test:coverage`.
- Fixed: msg rate across pods sent no per-pod reports while Redis was down (onCoordinationError local).
- Fixed: a leap-day cron (`0 0 29 2 *`) was rejected as "never runs" and would not have fired; the next-run search looks 9 years ahead.
- Fixed: the connection test of the config node answered 500 instead of the Redis error (now 424 with the message).
- Fixed: rate limit status said "local limit" when no local rate was set; it holds, and says so.
- Clock drift detection uses the engine clock.

## 1.0.0-alpha.1 - 2026-11-19

First implementation of the specification (docs/spec.md, rev 92):

- Nodes: schedule, schedule done, time gate, schedule events, rate limit, msg rate and the config node.
- Shared schedule core for the runtime and the editor bundle (croner, cronstrue), JSON schemas for schedules, commands and events.
- Builder with Interval, Daily, Monthly, Once and Expert modes, a timezone per schedule, preview of 10 runs, 6-week calendar, density line, checks with quick fixes and templates.
- Cluster coordination through Redis without a leader, overlap leases with CAS release, misfire catch-up, dynamic schedules, pause with a deadline.
- File, context or memory state without the cluster, with a single-writer lock.
- GCRA rate limit and sliding-window msg rate, per pod or across pods.
- Schedules sidebar with actions and a timeline; admin routes with read and write permissions; audit.
- Prometheus metrics through kit, alert rules, a manual migration table for core inject, core delay and msg-speed.

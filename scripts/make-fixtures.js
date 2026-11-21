'use strict';

// Writes test/fixtures/schedules.json: 60+ schedules of every mode and several zones, used by the
// Node vs browser parity test (acceptance: the dialog preview equals the runtime).

const fs = require('node:fs');
const path = require('node:path');

const zones = ['Europe/Kyiv', 'UTC', 'Europe/Berlin', 'America/New_York', 'Asia/Tokyo', 'Australia/Sydney'];
const out = [];
let n = 0;
const id = () => `fx${String(n++).padStart(4, '0')}`;
for (const tz of zones) {
  out.push({ id: id(), name: 'daily', mode: 'daily', times: ['10:00', '18:30'], days: ['mon', 'tue', 'wed', 'thu', 'fri'], tz });
  out.push({ id: id(), name: 'dst', mode: 'daily', times: ['02:30', '03:30'], days: '*', tz });
  out.push({ id: id(), name: 'every15', mode: 'interval', every: { value: 15, unit: 'm' }, align: true, window: { from: '09:00', to: '21:00', days: ['mon', 'tue', 'wed', 'thu', 'fri'] }, tz });
  out.push({ id: id(), name: 'every7', mode: 'interval', every: { value: 7, unit: 'm' }, align: true, tz });
  out.push({ id: id(), name: 'hourly', mode: 'interval', every: { value: 2, unit: 'h' }, align: true, window: { from: '22:00', to: '04:00' }, tz });
  out.push({ id: id(), name: 'lastwork', mode: 'monthly', day: { kind: 'lastWorkday' }, times: ['09:00'], months: '*', tz });
  out.push({ id: id(), name: 'firstwork', mode: 'monthly', day: { kind: 'firstWorkday' }, times: ['09:00'], months: [1, 4, 7, 10], tz });
  out.push({ id: id(), name: 'nth', mode: 'monthly', day: { kind: 'nthWeekday', n: 2, weekday: 'tue' }, times: ['08:15'], months: '*', tz });
  out.push({ id: id(), name: 'cron', mode: 'cron', cron: '0 */5 9-18 * * 1-5', tz });
  out.push({ id: id(), name: 'once', mode: 'once', at: ['2027-03-28T03:30', '2027-10-31T03:30'], tz });
  out.push({ id: id(), name: 'cronL', mode: 'cron', cron: '30 23 L * *', tz });
}
fs.writeFileSync(path.join(__dirname, '..', 'test', 'fixtures', 'schedules.json'), `${JSON.stringify({ from: '2026-11-19T12:00:00Z', calendar: [{ from: '2026-12-25', name: 'Christmas' }, { from: '2027-01-01', to: '2027-01-02', name: 'New Year' }], schedules: out }, null, 1)}\n`);
process.stdout.write(`${out.length} fixtures\n`);

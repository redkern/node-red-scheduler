'use strict';

// Ready-made tasks for the "Templates" button (SCH-UI-7). The list is mirrored in docs/templates.md.

const TEMPLATES = Object.freeze([
  { key: 'weekday-mornings', label: 'Weekday mornings at 10:00', spec: { name: 'weekday-mornings', mode: 'daily', times: ['10:00'], days: ['mon', 'tue', 'wed', 'thu', 'fri'] } },
  { key: 'business-hours-15m', label: 'Every 15 min during business hours', spec: { name: 'business-hours', mode: 'interval', every: { value: 15, unit: 'm' }, align: true, window: { from: '09:00', to: '18:00', days: ['mon', 'tue', 'wed', 'thu', 'fri'] } } },
  { key: 'hourly', label: 'Hourly', spec: { name: 'hourly', mode: 'interval', every: { value: 1, unit: 'h' }, align: true } },
  { key: 'nightly', label: 'Nightly at 02:00', spec: { name: 'nightly', mode: 'daily', times: ['02:00'], days: '*' } },
  { key: 'first-workday', label: 'First workday of the month', spec: { name: 'month-start', mode: 'monthly', day: { kind: 'firstWorkday' }, times: ['09:00'], months: '*' } },
  { key: 'last-workday', label: 'Last workday of the month', spec: { name: 'month-end', mode: 'monthly', day: { kind: 'lastWorkday' }, times: ['09:00'], months: '*' } },
  { key: 'every-monday', label: 'Every Monday', spec: { name: 'mondays', mode: 'daily', times: ['09:00'], days: ['mon'] } },
  { key: 'once-tomorrow', label: 'Once tomorrow at 10:00', spec: { name: 'once', mode: 'once', at: ['TOMORROW'] } }
]);

/** Materializes a template: fresh id and, for "once tomorrow", tomorrow's date in the zone. */
function instantiate(key, { makeId, today }) {
  const t = TEMPLATES.find((x) => x.key === key);
  if (!t) return null;
  const spec = JSON.parse(JSON.stringify(t.spec));
  spec.id = makeId();
  spec.enabled = true;
  spec.tz = '';
  if (spec.mode === 'once') {
    const d = new Date(Date.UTC(today.year, today.month - 1, today.day + 1));
    spec.at = [`${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}T10:00`];
  }
  return spec;
}

module.exports = { TEMPLATES, instantiate };

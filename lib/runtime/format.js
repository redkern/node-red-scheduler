'use strict';

const { createTz, PROCESS } = require('../core/tz.js');

function createFormat() {
  const tz = createTz();

  /** ISO 8601 with the zone offset: 2026-10-28T10:00:00+02:00 (msg contract, SCH-MSG-1). */
  function iso(ms, zone, withMs = false) {
    const z = zone === PROCESS ? undefined : zone;
    const p = tz.parts(ms, z);
    const off = tz.offsetMinutes(ms, z);
    const sign = off >= 0 ? '+' : '-';
    const abs = Math.abs(off);
    const pad = (n, l = 2) => String(n).padStart(l, '0');
    const frac = withMs ? `.${pad(ms % 1000, 3)}` : '';
    return `${p.year}-${pad(p.month)}-${pad(p.day)}T${pad(p.hour)}:${pad(p.minute)}:${pad(p.second)}${frac}${sign}${pad(Math.floor(abs / 60))}:${pad(abs % 60)}`;
  }

  function hhmm(ms, zone) {
    const p = tz.parts(ms, zone === PROCESS ? undefined : zone);
    return `${String(p.hour).padStart(2, '0')}:${String(p.minute).padStart(2, '0')}`;
  }

  /** "in 2h", "in 12m", "in 30s" for status text (SCH-UI-21). */
  function relative(ms, now) {
    const d = Math.max(0, ms - now);
    if (d >= 86400000) return `in ${Math.round(d / 86400000)}d`;
    if (d >= 3600000) return `in ${Math.round(d / 3600000)}h`;
    if (d >= 60000) return `in ${Math.round(d / 60000)}m`;
    return `in ${Math.max(1, Math.round(d / 1000))}s`;
  }

  function duration(ms) {
    if (ms >= 3600000) return `${Math.floor(ms / 3600000)}h${Math.round((ms % 3600000) / 60000)}m`;
    if (ms >= 60000) return `${Math.round(ms / 60000)}m`;
    return `${Math.round(ms / 1000)}s`;
  }

  return { iso, hhmm, relative, duration, tz };
}

module.exports = { createFormat };

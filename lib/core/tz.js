'use strict';

// Time zone helpers shared by the runtime and the editor bundle (SCH-ARCH-3).
// Only Intl is used, so the same code runs in Node.js and in the browser.

const DEPRECATED = Object.freeze({
  'Europe/Kiev': 'Europe/Kyiv',
  'Europe/Zaporozhye': 'Europe/Kyiv',
  'Europe/Uzhgorod': 'Europe/Kyiv',
  'Asia/Calcutta': 'Asia/Kolkata',
  'Asia/Saigon': 'Asia/Ho_Chi_Minh',
  'Asia/Rangoon': 'Asia/Yangon',
  'Asia/Katmandu': 'Asia/Kathmandu',
  'Asia/Dacca': 'Asia/Dhaka',
  'Asia/Thimbu': 'Asia/Thimphu',
  'Asia/Ulan_Bator': 'Asia/Ulaanbaatar',
  'America/Buenos_Aires': 'America/Argentina/Buenos_Aires',
  'America/Indianapolis': 'America/Indiana/Indianapolis',
  'America/Godthab': 'America/Nuuk',
  'Atlantic/Faeroe': 'Atlantic/Faroe',
  'Pacific/Truk': 'Pacific/Chuuk',
  'Pacific/Ponape': 'Pacific/Pohnpei',
  'Pacific/Enderbury': 'Pacific/Kanton',
  'US/Eastern': 'America/New_York',
  'US/Central': 'America/Chicago',
  'US/Mountain': 'America/Denver',
  'US/Pacific': 'America/Los_Angeles',
  'GMT': 'UTC',
  'Etc/UTC': 'UTC',
  'Etc/GMT': 'UTC'
});

const PROCESS = 'process';
const WEEKDAYS = Object.freeze(['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat']);

function createTz() {
  // Formatter cache lives in the factory closure, not at module level (kit runtime rule).
  const formatters = new Map();

  function formatter(tz) {
    const key = tz || '';
    let value = formatters.get(key);
    if (!value) {
      value = new Intl.DateTimeFormat('en-US', {
        timeZone: tz || undefined,
        hourCycle: 'h23',
        year: 'numeric', month: '2-digit', day: '2-digit',
        hour: '2-digit', minute: '2-digit', second: '2-digit',
        weekday: 'short'
      });
      if (formatters.size >= 256) formatters.clear();
      formatters.set(key, value);
    }
    return value;
  }

  /** Wall-clock parts of an instant in a zone ('' or 'process' = process zone). */
  function parts(ms, tz) {
    const zone = tz === PROCESS ? undefined : tz;
    const out = {};
    for (const part of formatter(zone).formatToParts(new Date(ms))) out[part.type] = part.value;
    return {
      year: Number(out.year),
      month: Number(out.month),
      day: Number(out.day),
      hour: Number(out.hour) % 24,
      minute: Number(out.minute),
      second: Number(out.second),
      weekday: WEEKDAYS.indexOf(out.weekday.toLowerCase().slice(0, 3))
    };
  }

  /** Offset of the zone from UTC in minutes at an instant. */
  function offsetMinutes(ms, tz) {
    const p = parts(ms, tz);
    const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
    return Math.round((asUtc - Math.floor(ms / 1000) * 1000) / 60000);
  }

  function isValid(tz) {
    if (tz === PROCESS) return true;
    if (typeof tz !== 'string' || tz.length === 0 || tz.length > 64) return false;
    try {
      new Intl.DateTimeFormat('en-US', { timeZone: tz });
      return true;
    } catch {
      return false;
    }
  }

  function processZone() {
    return Intl.DateTimeFormat().resolvedOptions().timeZone;
  }

  function sameWall(ms, tz, f) {
    const p = parts(ms, tz);
    return p.year === f.year && p.month === f.month && p.day === f.day &&
      p.hour === f.hour && p.minute === f.minute && p.second === (f.second || 0);
  }

  /**
   * Instant of a local wall time. A time inside a DST overlap resolves to the first
   * occurrence; a time inside a DST gap resolves to the first instant after the gap
   * (the same Debian cron rule croner applies to fixed-time schedules, SCH-RT-2).
   */
  function localToInstant(f, tz) {
    const utc = Date.UTC(f.year, f.month - 1, f.day, f.hour, f.minute, f.second || 0);
    const offsets = new Set([
      offsetMinutes(utc - 43200000, tz), offsetMinutes(utc, tz), offsetMinutes(utc + 43200000, tz)
    ]);
    const candidates = Array.from(offsets).map((o) => utc - o * 60000).sort((a, b) => a - b);
    for (const t of candidates) if (sameWall(t, tz, f)) return { ms: t, gap: false };
    // Gap: find the transition between the earliest and the latest candidate.
    let lo = candidates[0];
    let hi = candidates[candidates.length - 1];
    const loOffset = offsetMinutes(lo, tz);
    while (hi - lo > 1000) {
      const mid = Math.floor((lo + hi) / 2000) * 1000;
      if (offsetMinutes(mid, tz) === loOffset) lo = mid; else hi = mid;
    }
    return { ms: hi, gap: true };
  }

  /** DST transitions of a zone in [fromMs, toMs): [{ at, before, after }] offsets in minutes. */
  function transitions(tz, fromMs, toMs) {
    const out = [];
    const step = 6 * 3600000;
    let prevT = fromMs;
    let prevO = offsetMinutes(prevT, tz);
    for (let t = fromMs + step; t <= toMs + step; t += step) {
      const o = offsetMinutes(t, tz);
      if (o !== prevO) {
        let lo = prevT;
        let hi = t;
        while (hi - lo > 60000) {
          const mid = Math.floor((lo + hi) / 120000) * 60000;
          if (offsetMinutes(mid, tz) === prevO) lo = mid; else hi = mid;
        }
        if (hi < toMs) out.push({ at: hi, before: prevO, after: o });
        prevO = o;
      }
      prevT = t;
    }
    return out;
  }

  return { parts, offsetMinutes, isValid, processZone, localToInstant, transitions };
}

function deprecatedReplacement(tz) {
  return Object.prototype.hasOwnProperty.call(DEPRECATED, tz) ? DEPRECATED[tz] : undefined;
}

function zoneList() {
  // Node.js 22 and every supported browser have Intl.supportedValuesOf.
  const list = Intl.supportedValuesOf('timeZone');
  // ICU may still list the old canonical name; show the current IANA names instead.
  const result = new Set();
  for (const zone of list) result.add(deprecatedReplacement(zone) || zone);
  result.add('UTC');
  result.add('Europe/Kyiv');
  return Array.from(result).sort();
}

/** Similar zone names for the "unknown time zone" quick fix. */
function similarZones(input, limit = 5) {
  const needle = String(input || '').toLowerCase().replace(/[^a-z]/g, '');
  const needleCity = String(input || '').split('/').pop().toLowerCase().replace(/[^a-z]/g, '');
  if (!needle) return [];
  const scored = [];
  for (const zone of zoneList()) {
    const hay = zone.toLowerCase().replace(/[^a-z]/g, '');
    const city = zone.split('/').pop().toLowerCase().replace(/[^a-z]/g, '');
    const score = hay.includes(needle) ? 0 : distance(needleCity, city);
    scored.push([score, zone]);
  }
  scored.sort((a, b) => a[0] - b[0] || a[1].localeCompare(b[1]));
  return scored.filter((entry) => entry[0] <= Math.max(2, needleCity.length / 3)).slice(0, limit).map((entry) => entry[1]);
}

function distance(a, b) {
  const row = Array.from({ length: b.length + 1 }, (_, i) => i);
  for (let i = 1; i <= a.length; i++) {
    let prev = row[0];
    row[0] = i;
    for (let j = 1; j <= b.length; j++) {
      const tmp = row[j];
      row[j] = Math.min(row[j] + 1, row[j - 1] + 1, prev + (a[i - 1] === b[j - 1] ? 0 : 1));
      prev = tmp;
    }
  }
  return row[b.length];
}

module.exports = { createTz, deprecatedReplacement, zoneList, similarZones, PROCESS, WEEKDAYS, DEPRECATED };

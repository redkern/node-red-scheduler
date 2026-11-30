'use strict';

// One timer per node (SCH-RT-3). setTimeout is split into chunks of at most 1 h, so long waits
// never overflow and a wall-clock jump is noticed within an hour; a jump larger than
// clockDriftMs makes the owner recompute all schedules.

const MAX_CHUNK_MS = 3600000;
const MAX_TIMEOUT_MS = 2147483647;

function createLongTimeout(fn, delayMs, { now = () => Date.now(), setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
  const deadline = now() + Math.max(0, delayMs);
  let handle;
  let cancelled = false;

  function arm() {
    const remaining = Math.max(0, deadline - now());
    handle = setTimer(() => {
      handle = undefined;
      if (cancelled) return;
      if (now() < deadline) {
        arm();
        return;
      }
      fn();
    }, Math.min(remaining, MAX_TIMEOUT_MS));
    handle.unref();
  }

  arm();
  return {
    cancel() {
      cancelled = true;
      if (handle) clearTimer(handle);
      handle = undefined;
    }
  };
}

function createTimer({ onDue, onDrift, clockDriftMs = 2000, now = () => Date.now(), setTimer = setTimeout, clearTimer = clearTimeout }) {
  let handle;
  let target = null;
  let expectedAt = null;

  function arm() {
    if (handle) clearTimer(handle);
    handle = undefined;
    const wait = Math.max(0, Math.min(target - now(), MAX_CHUNK_MS));
    expectedAt = now() + wait;
    handle = setTimer(wake, wait);
    handle.unref();
  }

  function wake() {
    handle = undefined;
    const t = now();
    const drift = t - expectedAt;
    // A large negative drift means the clock moved back; a large positive one that it moved
    // forward or the loop was blocked. Both call for a recompute.
    if (Math.abs(drift) > clockDriftMs && onDrift) onDrift(drift);
    if (t >= target - 1) {
      target = null;
      onDue(t);
      return;
    }
    arm();
  }

  return {
    /** at: planned instant in ms; the owner clears the timer instead of setting null. */
    set(at) {
      target = at;
      arm();
    },
    clear() {
      target = null;
      if (handle) clearTimer(handle);
      handle = undefined;
    },
    get target() { return target; }
  };
}

module.exports = { createTimer, createLongTimeout, MAX_CHUNK_MS, MAX_TIMEOUT_MS };

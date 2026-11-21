'use strict';

// Palette metrics registry rendered as Prometheus text 0.0.4 (SCH-MET-1, SCH-MET-6, SCH-MET-7).
// Kit owns the source lifecycle; aggregation and cardinality policy stay in the palette.

const LATENCY_BUCKETS = Object.freeze([0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10]);
const DURATION_BUCKETS = Object.freeze([1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 14400]);
const WAIT_BUCKETS = Object.freeze([0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120]);
const MAX_SERIES = 5000;

function escapeLabel(value) {
  return String(value).replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
}

function labelKey(names, labels) {
  return names.map((n) => `${n}="${escapeLabel(labels[n] === undefined ? '' : labels[n])}"`).join(',');
}

function createRegistry() {
  const metrics = new Map();
  let dropped = 0;

  function define(type, name, help, labelNames, buckets) {
    if (metrics.has(name)) return metrics.get(name);
    const metric = { type, name, help, labelNames, buckets, series: new Map() };
    metrics.set(name, metric);
    return metric;
  }

  function series(metric, labels) {
    const key = labelKey(metric.labelNames, labels);
    let s = metric.series.get(key);
    if (!s) {
      let total = 0;
      for (const m of metrics.values()) total += m.series.size;
      if (total >= MAX_SERIES) { dropped++; return null; }
      s = metric.type === 'histogram' ? { key, counts: new Array(metric.buckets.length).fill(0), sum: 0, count: 0 } : { key, value: 0 };
      metric.series.set(key, s);
    }
    return s;
  }

  function counter(name, help, labelNames = []) {
    const m = define('counter', name, help, labelNames);
    return {
      inc(labels = {}, value = 1) { const s = series(m, labels); if (s) s.value += value; }
    };
  }

  function gauge(name, help, labelNames = []) {
    const m = define('gauge', name, help, labelNames);
    return {
      set(labels = {}, value) { const s = series(m, labels); if (s) s.value = value; },
      inc(labels = {}, value = 1) { const s = series(m, labels); if (s) s.value += value; },
      remove(labels = {}) { m.series.delete(labelKey(m.labelNames, labels)); }
    };
  }

  function histogram(name, help, labelNames = [], buckets = LATENCY_BUCKETS) {
    const m = define('histogram', name, help, labelNames, buckets);
    return {
      observe(labels = {}, value) {
        const s = series(m, labels);
        if (!s || !Number.isFinite(value)) return;
        s.sum += value;
        s.count += 1;
        for (let i = 0; i < m.buckets.length; i++) if (value <= m.buckets[i]) s.counts[i] += 1;
      }
    };
  }

  /** Removes all series of a node, so deleted nodes do not leave stale series. */
  function removeNode(nodeId) {
    const needle = `node="${escapeLabel(nodeId)}"`;
    for (const m of metrics.values()) {
      if (m.type === 'counter' || !m.labelNames.includes('node')) continue;
      for (const key of Array.from(m.series.keys())) if (key.split(',').includes(needle)) m.series.delete(key);
    }
  }

  function render() {
    const lines = [];
    for (const m of metrics.values()) {
      lines.push(`# HELP ${m.name} ${m.help}`);
      lines.push(`# TYPE ${m.name} ${m.type}`);
      for (const s of m.series.values()) {
        const lbl = s.key ? `{${s.key}}` : '';
        if (m.type === 'histogram') {
          let cumulative = 0;
          m.buckets.forEach((b, i) => {
            cumulative = s.counts[i];
            lines.push(`${m.name}_bucket{${s.key ? `${s.key},` : ''}le="${b}"} ${cumulative}`);
          });
          lines.push(`${m.name}_bucket{${s.key ? `${s.key},` : ''}le="+Inf"} ${s.count}`);
          lines.push(`${m.name}_sum${lbl} ${s.sum}`);
          lines.push(`${m.name}_count${lbl} ${s.count}`);
        } else {
          lines.push(`${m.name}${lbl} ${s.value}`);
        }
      }
    }
    lines.push('# HELP redkern_scheduler_metric_series_dropped_total Series not created because the series limit was reached');
    lines.push('# TYPE redkern_scheduler_metric_series_dropped_total counter');
    lines.push(`redkern_scheduler_metric_series_dropped_total ${dropped}`);
    return `${lines.join('\n')}\n`;
  }

  return { counter, gauge, histogram, render, removeNode };
}

/** All palette metrics in one place, so names stay consistent everywhere (SCH-UX-6). */
function createSchedulerMetrics(registry) {
  return {
    fires: registry.counter('redkern_scheduler_fires_total', 'Schedule fire outcomes', ['node', 'schedule', 'outcome']),
    fireLag: registry.histogram('redkern_scheduler_fire_lag_seconds', 'Delay between the planned and the actual fire', ['node'], LATENCY_BUCKETS),
    runDuration: registry.histogram('redkern_scheduler_run_duration_seconds', 'Duration of runs released by a done node', ['node', 'schedule'], DURATION_BUCKETS),
    nextFire: registry.gauge('redkern_scheduler_next_fire_timestamp_seconds', 'Next planned fire of a schedule', ['node', 'schedule']),
    lastFire: registry.gauge('redkern_scheduler_last_fire_timestamp_seconds', 'Last fire of a schedule on this pod', ['node', 'schedule']),
    paused: registry.gauge('redkern_scheduler_paused', '1 when a schedule is paused', ['node', 'schedule']),
    runsActive: registry.gauge('redkern_scheduler_runs_active', 'Runs holding an overlap lease', ['node', 'schedule']),
    runTimeouts: registry.counter('redkern_scheduler_run_timeouts_total', 'Runs whose lease expired without a done node', ['node', 'schedule']),
    coordinationErrors: registry.counter('redkern_scheduler_coordination_errors_total', 'Redis coordination failures', ['node', 'code']),
    gateMessages: registry.counter('redkern_scheduler_gate_messages_total', 'Time gate decisions', ['node', 'decision']),
    limitMessages: registry.counter('redkern_scheduler_limit_messages_total', 'Rate limit outcomes', ['node', 'limit', 'outcome']),
    limitWait: registry.histogram('redkern_scheduler_limit_wait_seconds', 'Wait for a rate limit slot', ['node', 'limit'], WAIT_BUCKETS),
    limitQueue: registry.gauge('redkern_scheduler_limit_queue_size', 'Messages waiting in the pod queue', ['node', 'limit']),
    meterMessages: registry.counter('redkern_scheduler_meter_messages_total', 'Messages counted by msg rate nodes on this pod', ['node']),
    meterKeys: registry.gauge('redkern_scheduler_meter_keys', 'Per-key buffers of a msg rate node', ['node']),
    meterOverflow: registry.counter('redkern_scheduler_meter_overflow_total', 'Messages counted under (overflow)', ['node'])
  };
}

module.exports = { createRegistry, createSchedulerMetrics, LATENCY_BUCKETS };

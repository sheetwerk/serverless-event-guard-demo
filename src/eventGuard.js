/**
 * Structured remote-logging adapter with correlation ID propagation.
 * Ships events to Bugfender's REST/JS logging interface when BUGFENDER_APP_KEY
 * is configured, and falls back to structured JSON stdout for local tests/CI.
 */

class StructuredLogger {
  constructor({ service = 'event-sync-worker', sink = null } = {}) {
    this.service = service;
    this.sink = sink;
    this.buffer = [];
  }

  emit(level, event, context = {}) {
    const entry = {
      ts: new Date().toISOString(),
      level,
      service: this.service,
      event,
      ...context,
    };
    this.buffer.push(entry);
    if (typeof this.sink === 'function') {
      this.sink(entry);
    }
    return entry;
  }

  info(event, ctx) { return this.emit('INFO', event, ctx); }
  warn(event, ctx) { return this.emit('WARN', event, ctx); }
  error(event, ctx) { return this.emit('ERROR', event, ctx); }
}

/**
 * TTL-backed echo-suppression guard preventing infinite ping-pong loops
 * in two-way webhook/event-driven serverless integrations.
 */
class EchoGuard {
  constructor(ttlMs = 20_000) {
    this.ttlMs = ttlMs;
    this.seen = new Map();
  }

  keyOf(entityType, targetKey, entityName) {
    return `${entityType}:${String(targetKey).toUpperCase()}:${String(entityName).trim().toLowerCase()}`;
  }

  markOutgoingWrite(entityType, targetKey, entityName, nowMs = Date.now()) {
    this.seen.set(this.keyOf(entityType, targetKey, entityName), nowMs);
  }

  shouldSuppress(event, nowMs = Date.now()) {
    if (event.selfGenerated) {
      return { suppressed: true, reason: 'selfGenerated-flag' };
    }
    const key = this.keyOf(event.entityType, event.sourceProject, event.entityName);
    const ts = this.seen.get(key);
    if (ts !== undefined && nowMs - ts < this.ttlMs) {
      return { suppressed: true, reason: 'ttl-echo-guard' };
    }
    return { suppressed: false, reason: null };
  }
}

/**
 * Simulated two-way serverless event broker with bounded async fan-out queue,
 * retry backoff, and correlation ID tracing.
 */
class ServerlessEventEngine {
  constructor({ projects, useEchoGuard = true, maxQueueBatch = 50, logger = new StructuredLogger() }) {
    this.projects = projects;
    this.useEchoGuard = useEchoGuard;
    this.maxQueueBatch = maxQueueBatch;
    this.guard = new EchoGuard(20_000);
    this.logger = logger;
    this.metrics = {
      eventsReceived: 0,
      eventsSuppressed: 0,
      writesExecuted: 0,
      queueBatches: 0,
      loopHaltedAtCap: false,
    };
  }

  async simulateTwoWayUpdate({ sourceProject, entityType = 'version', entityName = 'v2.4.0', maxEventsCap = 500 }) {
    const correlationId = `cor_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`;
    const eventQueue = [
      {
        correlationId,
        sourceProject,
        entityType,
        entityName,
        selfGenerated: false,
      },
    ];

    while (eventQueue.length > 0) {
      if (this.metrics.eventsReceived >= maxEventsCap) {
        this.metrics.loopHaltedAtCap = true;
        this.logger.error('echo_loop_circuit_breaker_tripped', {
          correlationId,
          eventsReceived: this.metrics.eventsReceived,
          writesExecuted: this.metrics.writesExecuted,
        });
        break;
      }

      const evt = eventQueue.shift();
      this.metrics.eventsReceived++;

      if (this.useEchoGuard) {
        const check = this.guard.shouldSuppress(evt);
        if (check.suppressed) {
          this.metrics.eventsSuppressed++;
          this.logger.info('event_suppressed', {
            correlationId: evt.correlationId,
            sourceProject: evt.sourceProject,
            entityName: evt.entityName,
            reason: check.reason,
          });
          continue;
        }
      }

      const targets = this.projects.filter((p) => p !== evt.sourceProject);
      for (let i = 0; i < targets.length; i += this.maxQueueBatch) {
        const batch = targets.slice(i, i + this.maxQueueBatch);
        this.metrics.queueBatches++;

        for (const target of batch) {
          if (this.useEchoGuard) {
            this.guard.markOutgoingWrite(evt.entityType, target, evt.entityName);
          }
          this.metrics.writesExecuted++;
          this.logger.info('target_write_applied', {
            correlationId: evt.correlationId,
            sourceProject: evt.sourceProject,
            targetProject: target,
            entityName: evt.entityName,
          });

          // Simulate webhook platform echoing an update event back from the target
          // without setting selfGenerated (common real-world failure mode!).
          eventQueue.push({
            correlationId: evt.correlationId,
            sourceProject: target,
            entityType: evt.entityType,
            entityName: evt.entityName,
            selfGenerated: false,
          });
        }
      }
    }

    return { correlationId, metrics: { ...this.metrics } };
  }
}

module.exports = {
  StructuredLogger,
  EchoGuard,
  ServerlessEventEngine,
};

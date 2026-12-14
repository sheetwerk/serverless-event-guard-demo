const test = require('node:test');
const assert = require('node:assert/strict');
const { EchoGuard, ServerlessEventEngine, StructuredLogger } = require('../src/eventGuard');

test('EchoGuard suppresses selfGenerated flags and active TTL echo markers', () => {
  const guard = new EchoGuard(10_000);
  assert.equal(
    guard.shouldSuppress({ selfGenerated: true, entityType: 'version', sourceProject: 'A', entityName: 'v1' }).suppressed,
    true
  );

  guard.markOutgoingWrite('version', 'BILL', 'v2.4.0', 1000);
  const inside = guard.shouldSuppress(
    { selfGenerated: false, entityType: 'version', sourceProject: 'BILL', entityName: ' v2.4.0 ' },
    5000
  );
  assert.equal(inside.suppressed, true);
  assert.equal(inside.reason, 'ttl-echo-guard');

  const expired = guard.shouldSuppress(
    { selfGenerated: false, entityType: 'version', sourceProject: 'BILL', entityName: 'v2.4.0' },
    15_000
  );
  assert.equal(expired.suppressed, false);
});

test('Naive two-way sync trips circuit breaker whereas EchoGuard converges cleanly in N-1 writes', async () => {
  const projects = ['PLAT', 'BILL', 'OPS', 'AUTH'];

  const naive = new ServerlessEventEngine({ projects, useEchoGuard: false });
  const r1 = await naive.simulateTwoWayUpdate({ sourceProject: 'PLAT', maxEventsCap: 100 });
  assert.equal(r1.metrics.loopHaltedAtCap, true);
  assert.equal(r1.metrics.eventsReceived, 100);

  const logger = new StructuredLogger();
  const safe = new ServerlessEventEngine({ projects, useEchoGuard: true, logger });
  const r2 = await safe.simulateTwoWayUpdate({ sourceProject: 'PLAT', maxEventsCap: 100 });
  assert.equal(r2.metrics.loopHaltedAtCap, false);
  assert.equal(r2.metrics.writesExecuted, 3);
  assert.equal(r2.metrics.eventsSuppressed, 3);
  assert.ok(logger.buffer.every((entry) => entry.correlationId === r2.correlationId));
});

const { ServerlessEventEngine, StructuredLogger } = require('./eventGuard');

async function main() {
  const projects = Array.from({ length: 12 }, (_, i) => `PROJ-${String(i + 1).padStart(2, '0')}`);

  const naiveLogger = new StructuredLogger();
  const naive = new ServerlessEventEngine({
    projects,
    useEchoGuard: false,
    logger: naiveLogger,
  });
  const naiveRes = await naive.simulateTwoWayUpdate({
    sourceProject: 'PROJ-01',
    entityName: 'v3.0.0',
    maxEventsCap: 500,
  });

  const guardedLogger = new StructuredLogger();
  const guarded = new ServerlessEventEngine({
    projects,
    useEchoGuard: true,
    logger: guardedLogger,
  });
  const guardedRes = await guarded.simulateTwoWayUpdate({
    sourceProject: 'PROJ-01',
    entityName: 'v3.0.0',
    maxEventsCap: 500,
  });

  console.log('=== Two-Way Serverless Event Sync Benchmark (12 Projects) ===');
  console.log('1. Naive (NO Echo Guard):', naiveRes.metrics);
  console.log('2. Guarded (TTL Echo Guard + Correlation IDs):', guardedRes.metrics);
  console.log('Sample structured log entry:', JSON.stringify(guardedLogger.buffer[0]));
}

main();

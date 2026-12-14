# Serverless Event Guard Demo (Node 24)

Companion repository demonstrating how to detect, reproduce, and prevent silent failures and infinite webhook echo loops in serverless event-driven systems using:

1. **Dual-layer Echo Suppression** (`selfGenerated` flag + TTL idempotency cache)
2. **Bounded Async Fan-Out Queues** (avoiding serverless invocation timeouts)
3. **End-to-End Correlation ID Structured Logging** (ready for remote error/log aggregation such as Bugfender)

## Run Tests & Benchmark

```bash
npm test
npm run bench
```

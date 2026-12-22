/**
 * AFTER: event-driven. One process per service (SERVICE=order|payment|fulfilment|notification).
 * Each process runs: HTTP (/metrics, /healthz, /__fault, and the order API), an outbox relay
 * for its own schema, and a Kafka consumer with inbox dedup, retries and a DLQ.
 */
import { initTelemetry } from '../common/telemetry.js';

const service = process.env.SERVICE ?? 'order';
initTelemetry(`after-${service}`);

void import('./runtime.js').then((m) => m.start(service));

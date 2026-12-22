import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { assertIdent } from './schema.js';
import { captureContext } from './tracing.js';
import type { EventEnvelope } from './topics.js';

export interface NewEvent<T> {
  topic: string;
  type: string;
  aggregateId: string;
  data: T;
  id?: string;
}

/**
 * Record an event in the caller's transaction. Nothing touches Kafka here: if the
 * transaction rolls back the event never existed; if it commits, the relay will
 * publish it (at least once). The current trace context is saved with the row so
 * the trace continues on the far side of the outbox.
 */
export async function enqueue<T>(tx: PoolClient, schema: string, ev: NewEvent<T>): Promise<EventEnvelope<T>> {
  const envelope: EventEnvelope<T> = {
    id: ev.id ?? randomUUID(),
    type: ev.type,
    aggregateId: ev.aggregateId,
    occurredAt: new Date().toISOString(),
    data: ev.data,
  };
  await tx.query(
    `INSERT INTO ${assertIdent(schema)}.outbox (event_id, topic, key, type, payload, headers) VALUES ($1, $2, $3, $4, $5, $6)`,
    [envelope.id, ev.topic, ev.aggregateId, ev.type, JSON.stringify(envelope), JSON.stringify(captureContext())],
  );
  return envelope;
}

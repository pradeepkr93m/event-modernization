import { randomUUID } from 'node:crypto';
import type { Admin, Kafka, Producer } from 'kafkajs';
import type pg from 'pg';
import { EventConsumer, type Handler } from '../lib/consumer.js';
import { dlqTopic, retryTopic, type EventEnvelope } from '../lib/topics.js';
import { freshSchema, log, setupKafka, uid } from './helpers.js';

/** A consumer group on its own topic and schema, with an `effects` table handlers can write to. */
export async function harness(kafka: Kafka, pool: pg.Pool, handlers: (schema: string) => Record<string, Handler>, opts: { maxAttempts?: number } = {}) {
  const schema = await freshSchema(pool, `CREATE TABLE $SCHEMA.effects (id bigserial PRIMARY KEY, event_id uuid NOT NULL, attempt int NOT NULL);`);
  const topic = `consumer-test-${uid()}`;
  const groupId = `g-${uid()}`;
  const { admin, producer } = await setupKafka(kafka, [topic, retryTopic(groupId), dlqTopic(groupId)]);
  const consumer = new EventConsumer({
    kafka,
    producer,
    pool,
    schema,
    groupId,
    topics: [topic],
    handlers: handlers(schema),
    log,
    concurrency: 4,
    retry: { maxAttempts: opts.maxAttempts ?? 3, baseMs: 50, maxMs: 200 },
  });
  const effects = async () => (await pool.query<{ event_id: string; attempt: number }>(`SELECT event_id, attempt FROM ${schema}.effects ORDER BY id`)).rows;
  const publish = async (evs: EventEnvelope[], raw?: string[]) => {
    await producer.send({
      topic,
      messages: [
        ...evs.map((e) => ({ key: e.aggregateId, value: JSON.stringify(e), headers: { 'event-id': e.id, 'event-type': e.type } })),
        ...(raw ?? []).map((value) => ({ key: 'raw', value })),
      ],
    });
  };
  return {
    schema,
    topic,
    groupId,
    consumer,
    admin: admin as Admin,
    producer: producer as Producer,
    effects,
    publish,
    async stop() {
      await consumer.stop();
      await producer.disconnect();
      await admin.disconnect();
      await pool.query(`DROP SCHEMA ${schema} CASCADE`);
    },
  };
}

export const event = (type = 'Thing', data: Record<string, unknown> = {}): EventEnvelope => ({
  id: randomUUID(),
  type,
  aggregateId: `agg-${uid()}`,
  occurredAt: new Date().toISOString(),
  data,
});

export const recordEffect = (schema: string): Handler => async (ev, { tx, attempt }) => {
  await tx.query(`INSERT INTO ${schema}.effects (event_id, attempt) VALUES ($1, $2)`, [ev.id, attempt]);
};

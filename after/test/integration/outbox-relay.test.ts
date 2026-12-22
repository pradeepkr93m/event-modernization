import { context, propagation, trace, TraceFlags } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import type { Admin, Kafka, Producer, ProducerBatch } from 'kafkajs';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { withTx } from '../../../common/db.js';
import { enqueue } from '../../lib/outbox.js';
import { OutboxRelay } from '../../lib/relay.js';
import { collect, deleteCreatedTopics, freshSchema, header, log, PG_URL, setupKafka, testKafka, uid, waitFor } from '../helpers.js';

describe('transactional outbox + relay', () => {
  const pool = new pg.Pool({ connectionString: PG_URL, max: 20 });
  let kafka: Kafka;
  let admin: Admin;
  let producer: Producer;
  const schemas: string[] = [];

  beforeAll(async () => {
    kafka = testKafka();
    ({ admin, producer } = await setupKafka(kafka, []));
  });
  afterAll(async () => {
    for (const s of schemas) await pool.query(`DROP SCHEMA ${s} CASCADE`);
    await producer.disconnect();
    await admin.disconnect();
    await deleteCreatedTopics(kafka);
    await pool.end();
  });

  async function setup(partitions = 3) {
    const schema = await freshSchema(pool, `CREATE TABLE $SCHEMA.orders (id text PRIMARY KEY);`);
    schemas.push(schema);
    const topic = `outbox-test-${uid()}`;
    await setupKafka(kafka, [topic], partitions).then(({ admin, producer }) => Promise.all([admin.disconnect(), producer.disconnect()]));
    return { schema, topic };
  }

  const placeOrder = (schema: string, topic: string, id: string, fail = false) =>
    withTx(pool, async (tx) => {
      await tx.query(`INSERT INTO ${schema}.orders (id) VALUES ($1)`, [id]);
      await enqueue(tx, schema, { topic, type: 'OrderPlaced', aggregateId: id, data: { orderId: id } });
      if (fail) throw new Error('business rule failed after the write');
    });

  const unpublished = async (schema: string) => Number((await pool.query(`SELECT count(*) FROM ${schema}.outbox WHERE published_at IS NULL`)).rows[0].count);

  it('a rolled-back transaction leaves neither the row nor the event', async () => {
    const { schema, topic } = await setup();
    await expect(placeOrder(schema, topic, 'o-1', true)).rejects.toThrow();
    expect((await pool.query(`SELECT count(*) FROM ${schema}.orders`)).rows[0].count).toBe('0');
    expect((await pool.query(`SELECT count(*) FROM ${schema}.outbox`)).rows[0].count).toBe('0');
  });

  it('publishes committed events with key, event id and type, then marks them published', async () => {
    const { schema, topic } = await setup();
    for (let i = 0; i < 25; i++) await placeOrder(schema, topic, `o-${i}`);
    const sink = await collect(kafka, topic);
    const relay = new OutboxRelay({ pool, schema, producer, log, batchSize: 10 });
    expect(await relay.drain()).toBe(25);
    expect(await unpublished(schema)).toBe(0);
    await waitFor(async () => sink.messages.length >= 25);
    await sink.stop();
    const m = sink.messages.find((x) => x.key?.toString() === 'o-7')!;
    const body = JSON.parse(m.value!.toString());
    expect(body).toMatchObject({ type: 'OrderPlaced', aggregateId: 'o-7', data: { orderId: 'o-7' } });
    expect(header(m, 'event-id')).toBe(body.id);
    expect(header(m, 'event-type')).toBe('OrderPlaced');
    expect(await relay.sampleBacklog()).toEqual({ pending: 0, oldestAgeSeconds: 0 });
  });

  it('keeps per-aggregate order: events for one key arrive in insert order', async () => {
    const { schema, topic } = await setup();
    await withTx(pool, async (tx) => {
      for (let i = 0; i < 20; i++) await enqueue(tx, schema, { topic, type: `Step${i}`, aggregateId: 'same-key', data: { i } });
    });
    const sink = await collect(kafka, topic);
    await new OutboxRelay({ pool, schema, producer, log, batchSize: 7 }).drain();
    await waitFor(async () => sink.messages.length >= 20);
    await sink.stop();
    expect(sink.messages.map((m) => JSON.parse(m.value!.toString()).data.i)).toEqual([...Array(20).keys()]);
  });

  it.each([true, false])('concurrent relays (ordered=%s) publish each row exactly once when nothing crashes', async (ordered) => {
    const { schema, topic } = await setup();
    await withTx(pool, async (tx) => {
      for (let i = 0; i < 300; i++) await enqueue(tx, schema, { topic, type: 'E', aggregateId: `k-${i % 13}`, data: { i } });
    });
    const sink = await collect(kafka, topic);
    const relays = Array.from({ length: 4 }, () => new OutboxRelay({ pool, schema, producer, log, batchSize: 25, ordered }));
    // Run all four until the table is empty.
    const counts = await Promise.all(
      relays.map(async (r) => {
        let n = 0;
        while ((await unpublished(schema)) > 0) n += await r.runOnce();
        return n;
      }),
    );
    expect(counts.reduce((a, b) => a + b, 0)).toBe(300);
    await waitFor(async () => sink.messages.length >= 300);
    await new Promise((r) => setTimeout(r, 500));
    await sink.stop();
    const ids = sink.messages.map((m) => header(m, 'event-id'));
    expect(ids).toHaveLength(300);
    expect(new Set(ids).size).toBe(300);
  });

  it('Kafka unavailable: rows stay pending and go out once the broker is back', async () => {
    const { schema, topic } = await setup();
    await placeOrder(schema, topic, 'o-x');
    const down = { sendBatch: async () => Promise.reject(new Error('broker unreachable')) };
    await expect(new OutboxRelay({ pool, schema, producer: down, log }).runOnce()).rejects.toThrow('broker unreachable');
    expect(await unpublished(schema)).toBe(1);
    const backlog = await new OutboxRelay({ pool, schema, producer, log }).sampleBacklog();
    expect(backlog.pending).toBe(1);
    expect(await new OutboxRelay({ pool, schema, producer, log }).drain()).toBe(1);
    expect(await unpublished(schema)).toBe(0);
  });

  it('crash after the broker ack but before COMMIT re-publishes: at-least-once, never zero', async () => {
    const { schema, topic } = await setup();
    await placeOrder(schema, topic, 'o-crash');
    const sink = await collect(kafka, topic);
    const crashing = {
      sendBatch: async (b: ProducerBatch) => {
        await producer.sendBatch(b); // the broker has it...
        throw new Error('process died before marking the row'); // ...but we never commit
      },
    };
    await expect(new OutboxRelay({ pool, schema, producer: crashing, log }).runOnce()).rejects.toThrow();
    expect(await unpublished(schema)).toBe(1);
    await new OutboxRelay({ pool, schema, producer, log }).drain();
    await waitFor(async () => sink.messages.length >= 2);
    await sink.stop();
    const ids = sink.messages.map((m) => header(m, 'event-id'));
    expect(ids).toHaveLength(2);
    expect(new Set(ids).size).toBe(1); // same event id twice: the consumer inbox absorbs it
  });

  it('wakes on NOTIFY instead of waiting for the next poll', async () => {
    const { schema, topic } = await setup();
    const relay = new OutboxRelay({ pool, schema, producer, log, pollMs: 60_000, listenUrl: PG_URL });
    await relay.start();
    try {
      await new Promise((r) => setTimeout(r, 300)); // let the first (empty) pass go idle
      const t0 = Date.now();
      await placeOrder(schema, topic, 'o-notify');
      await waitFor(async () => (await unpublished(schema)) === 0 && (await pool.query(`SELECT 1 FROM ${schema}.outbox`)).rowCount === 1, 5_000, 20);
      expect(Date.now() - t0).toBeLessThan(5_000); // poll interval is 60 s, so only NOTIFY can explain this
    } finally {
      await relay.stop();
    }
  });

  it('carries the trace context from the writing transaction to the Kafka headers', async () => {
    const cm = new AsyncLocalStorageContextManager().enable();
    context.setGlobalContextManager(cm);
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
    try {
      const { schema, topic } = await setup();
      const traceId = 'a'.repeat(32);
      const parent = trace.setSpanContext(context.active(), { traceId, spanId: 'b'.repeat(16), traceFlags: TraceFlags.SAMPLED, isRemote: true });
      await context.with(parent, () => placeOrder(schema, topic, 'o-traced'));
      const row = await pool.query(`SELECT headers FROM ${schema}.outbox`);
      expect(row.rows[0].headers.traceparent).toContain(traceId);
      const sink = await collect(kafka, topic);
      await new OutboxRelay({ pool, schema, producer, log }).drain();
      await waitFor(async () => sink.messages.length >= 1);
      await sink.stop();
      expect(header(sink.messages[0]!, 'traceparent')).toContain(traceId);
    } finally {
      propagation.disable();
      context.disable();
    }
  });
});

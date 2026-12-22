import type { Kafka } from 'kafkajs';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { PermanentError } from '../../lib/backoff.js';
import { dlqTopic, retryTopic } from '../../lib/topics.js';
import { event, harness, recordEffect } from '../consumer-harness.js';
import { collect, deleteCreatedTopics, header, PG_URL, testKafka, waitFor } from '../helpers.js';

describe('EventConsumer: dedup, retries with backoff, dead letters', () => {
  const pool = new pg.Pool({ connectionString: PG_URL, max: 20 });
  let kafka: Kafka;
  beforeAll(() => void (kafka = testKafka()));
  afterAll(async () => {
    await deleteCreatedTopics(kafka);
    await pool.end();
  });

  it('processes a redelivered event once (inbox dedup on the Kafka path)', async () => {
    const h = await harness(kafka, pool, (s) => ({ Thing: recordEffect(s) }));
    try {
      await h.consumer.start();
      const e = event();
      await h.publish([e, e, e]); // the relay crashed twice, say
      await h.publish([event('Unrelated')]);
      await waitFor(async () => (await h.effects()).length >= 1);
      await new Promise((r) => setTimeout(r, 1_000));
      expect(await h.effects()).toEqual([{ event_id: e.id, attempt: 1 }]);
    } finally {
      await h.stop();
    }
  });

  it('retries a transient failure through the retry topic and then succeeds', async () => {
    let calls = 0;
    const h = await harness(kafka, pool, (s) => ({
      Thing: async (ev, ctx) => {
        calls++;
        if (ctx.attempt < 3) throw new Error(`flaky dependency (attempt ${ctx.attempt})`);
        await recordEffect(s)(ev, ctx);
      },
    }));
    const retries = await collect(kafka, retryTopic(h.groupId));
    try {
      await h.consumer.start();
      const e = event();
      await h.publish([e]);
      await waitFor(async () => (await h.effects()).length === 1);
      expect(await h.effects()).toEqual([{ event_id: e.id, attempt: 3 }]);
      expect(calls).toBe(3);
      await waitFor(async () => retries.messages.length >= 2);
      expect(retries.messages.map((m) => header(m, 'x-attempt'))).toEqual(['2', '3']);
      expect(header(retries.messages[0]!, 'x-original-topic')).toBe(h.topic);
      expect(header(retries.messages[0]!, 'x-last-error')).toContain('flaky dependency (attempt 1)');
      // backoff: each retry is scheduled in the future
      for (const m of retries.messages) expect(Number(header(m, 'x-not-before'))).toBeGreaterThan(Number(m.timestamp));
    } finally {
      await retries.stop();
      await h.stop();
    }
  });

  it('dead-letters after maxAttempts, with the reason and attempt count', async () => {
    const h = await harness(kafka, pool, () => ({ Thing: async () => Promise.reject(new Error('still down')) }), { maxAttempts: 3 });
    const dlq = await collect(kafka, dlqTopic(h.groupId));
    try {
      await h.consumer.start();
      const e = event();
      await h.publish([e]);
      await waitFor(async () => dlq.messages.length === 1);
      const m = dlq.messages[0]!;
      expect(header(m, 'event-id')).toBe(e.id);
      expect(header(m, 'x-attempt')).toBe('3');
      expect(header(m, 'x-dlq-reason')).toMatch(/^exhausted 3 attempts: Error: still down/);
      expect(header(m, 'x-original-topic')).toBe(h.topic);
      expect(JSON.parse(m.value!.toString()).id).toBe(e.id);
      expect(await h.effects()).toEqual([]);
    } finally {
      await dlq.stop();
      await h.stop();
    }
  });

  it('sends permanent errors and unparseable messages straight to the DLQ, without retrying', async () => {
    const h = await harness(kafka, pool, () => ({ Thing: async () => Promise.reject(new PermanentError('amount is negative')) }), { maxAttempts: 5 });
    const dlq = await collect(kafka, dlqTopic(h.groupId));
    const retries = await collect(kafka, retryTopic(h.groupId));
    try {
      await h.consumer.start();
      await h.publish([event()], ['{not json']);
      await waitFor(async () => dlq.messages.length === 2);
      const reasons = dlq.messages.map((m) => header(m, 'x-dlq-reason') ?? '').sort();
      expect(reasons[0]).toMatch(/^permanent: Error: amount is negative/);
      expect(reasons[1]).toMatch(/^unparseable/);
      expect(dlq.messages.every((m) => header(m, 'x-attempt') === '1')).toBe(true);
      await new Promise((r) => setTimeout(r, 500));
      expect(retries.messages).toHaveLength(0);
    } finally {
      await dlq.stop();
      await retries.stop();
      await h.stop();
    }
  });

  it('a failing event does not block the rest of its partition', async () => {
    const h = await harness(kafka, pool, (s) => ({
      Thing: async (ev, ctx) => {
        if (ev.data.poison) throw new Error('bad one');
        await recordEffect(s)(ev, ctx);
      },
    }), { maxAttempts: 3 });
    try {
      await h.consumer.start();
      const bad = { ...event('Thing', { poison: true }), aggregateId: 'k' };
      const good = Array.from({ length: 5 }, () => ({ ...event(), aggregateId: 'k' })); // same key → same partition
      await h.publish([bad, ...good]);
      await waitFor(async () => (await h.effects()).length === 5, 5_000);
    } finally {
      await h.stop();
    }
  });

  it('events emitted by a handler land in the outbox in the same transaction', async () => {
    let fail = true;
    const h = await harness(kafka, pool, (s) => ({
      Thing: async (ev, ctx) => {
        await ctx.emit({ topic: 'next.events', type: 'Next', aggregateId: ev.aggregateId, data: {} });
        await recordEffect(s)(ev, ctx);
        if (fail) {
          fail = false;
          throw new Error('fail after emitting');
        }
      },
    }));
    try {
      await h.consumer.start();
      await h.publish([event()]);
      await waitFor(async () => (await h.effects()).length === 1);
      // First attempt emitted then failed: its outbox row rolled back with everything else.
      const { rows } = await pool.query(`SELECT type FROM ${h.schema}.outbox`);
      expect(rows).toEqual([{ type: 'Next' }]);
    } finally {
      await h.stop();
    }
  });
});

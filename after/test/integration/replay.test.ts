import type { Kafka } from 'kafkajs';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { EventConsumer } from '../../lib/consumer.js';
import { dlqSize } from '../../lib/lag.js';
import { replayDlq, replayWindow } from '../../lib/replay.js';
import { event, harness, recordEffect } from '../consumer-harness.js';
import { deleteCreatedTopics, log, PG_URL, testKafka, waitFor } from '../helpers.js';

describe('replay', () => {
  const pool = new pg.Pool({ connectionString: PG_URL, max: 20 });
  let kafka: Kafka;
  beforeAll(() => void (kafka = testKafka()));
  afterAll(async () => {
    await deleteCreatedTopics(kafka);
    await pool.end();
  });

  it('re-drives the DLQ after the bug is fixed, once, and supports --limit', async () => {
    let broken = true;
    const h = await harness(kafka, pool, (s) => ({
      Thing: async (ev, ctx) => {
        if (broken) throw new Error('provider outage');
        await recordEffect(s)(ev, ctx);
      },
    }), { maxAttempts: 2 });
    try {
      await h.consumer.start();
      const evs = Array.from({ length: 6 }, () => event());
      await h.publish(evs);
      await waitFor(async () => (await dlqSize(h.admin, h.groupId)) === 6);

      broken = false;
      const dry = await replayDlq(kafka, h.admin, h.producer, h.groupId, { dryRun: true });
      expect(dry.replayed).toBe(6);
      expect(await dlqSize(h.admin, h.groupId)).toBe(6); // dry run moves nothing

      const first = await replayDlq(kafka, h.admin, h.producer, h.groupId, { limit: 2 });
      expect(first.replayed).toBe(2);
      expect(await dlqSize(h.admin, h.groupId)).toBe(4);

      const rest = await replayDlq(kafka, h.admin, h.producer, h.groupId);
      expect(rest.replayed).toBe(4);
      expect(await dlqSize(h.admin, h.groupId)).toBe(0);

      await waitFor(async () => (await h.effects()).length === 6);
      expect(new Set((await h.effects()).map((e) => e.event_id))).toEqual(new Set(evs.map((e) => e.id)));

      const again = await replayDlq(kafka, h.admin, h.producer, h.groupId);
      expect(again.replayed).toBe(0);
    } finally {
      await h.stop();
    }
  });

  it('replaying an event that was already processed is a no-op (inbox)', async () => {
    let failNext = 0;
    const h = await harness(kafka, pool, (s) => ({
      Thing: async (ev, ctx) => {
        if (failNext-- > 0) throw new Error('x');
        await recordEffect(s)(ev, ctx);
      },
    }), { maxAttempts: 1 });
    try {
      await h.consumer.start();
      const e = event();
      failNext = 1;
      await h.publish([e]); // → DLQ
      await waitFor(async () => (await dlqSize(h.admin, h.groupId)) === 1);
      await h.publish([e]); // the same event arrives again (e.g. relay re-published) and succeeds
      await waitFor(async () => (await h.effects()).length === 1);
      await replayDlq(kafka, h.admin, h.producer, h.groupId); // operator re-drives the DLQ copy anyway
      await new Promise((r) => setTimeout(r, 1_500));
      expect(await h.effects()).toHaveLength(1);
    } finally {
      await h.stop();
    }
  });

  it('re-drives only the events inside a time window, to one group, filtered by type', async () => {
    // Phase 1: the group has no handler for Thing yet (it ignores them, no inbox rows).
    const h = await harness(kafka, pool, () => ({}));
    try {
      await h.consumer.start();
      const early = [event(), event()];
      await h.publish(early);
      await new Promise((r) => setTimeout(r, 1_100));
      const from = new Date();
      const inside = [event(), event(), event()];
      await h.publish([...inside, event('Other')]);
      await new Promise((r) => setTimeout(r, 1_100));
      const to = new Date();
      await new Promise((r) => setTimeout(r, 50));
      await h.publish([event()]);
      await new Promise((r) => setTimeout(r, 1_000));
      await h.consumer.stop();

      // Phase 2: a new version with a Thing handler is deployed; backfill the window.
      const v2 = new EventConsumer({
        kafka,
        producer: h.producer,
        pool,
        schema: h.schema,
        groupId: h.groupId,
        topics: [h.topic],
        handlers: { Thing: recordEffect(h.schema) },
        log,
        retry: { maxAttempts: 3, baseMs: 50, maxMs: 100 },
      });
      await v2.start();
      Object.assign(h, { consumer: v2 });

      const res = await replayWindow(kafka, h.admin, h.producer, h.groupId, h.topic, from, to, { types: ['Thing'] });
      expect(res.replayed).toBe(3);
      expect(res.skipped).toBe(1); // the Other event
      await waitFor(async () => (await h.effects()).length === 3);
      expect(new Set((await h.effects()).map((e) => e.event_id))).toEqual(new Set(inside.map((e) => e.id)));

      // Same window again: everything is a duplicate now.
      await replayWindow(kafka, h.admin, h.producer, h.groupId, h.topic, from, to);
      await new Promise((r) => setTimeout(r, 1_500));
      expect(await h.effects()).toHaveLength(3);
    } finally {
      await h.stop();
    }
  });
});

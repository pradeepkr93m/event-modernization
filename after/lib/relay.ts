import { SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import type { Message, ProducerBatch } from 'kafkajs';
import pg from 'pg';
import { sleep } from '../../common/env.js';
import type { Logger } from '../../common/log.js';
import { outboxOldestAge, outboxPending, outboxPublishDelay, outboxPublishErrors, outboxPublished } from './metrics.js';
import { assertIdent } from './schema.js';
import { captureContext, contextFrom } from './tracing.js';
import { Headers } from './topics.js';

export interface BatchSender {
  sendBatch(batch: ProducerBatch): Promise<unknown>;
}

export interface RelayOptions {
  pool: pg.Pool;
  schema: string;
  producer: BatchSender;
  log: Logger;
  batchSize?: number;
  /** Fallback poll when no NOTIFY arrives. */
  pollMs?: number;
  /**
   * true (default): take a transaction-scoped advisory lock so only one relay per schema
   * publishes at a time. That keeps per-aggregate order; extra relay replicas are hot standbys.
   * false: relays split rows with SKIP LOCKED; more throughput, but events for one aggregate
   * can leave out of order.
   */
  ordered?: boolean;
  /** Delete published rows older than this. 0 disables cleanup. */
  retentionMs?: number;
  listenUrl?: string;
}

interface OutboxRow {
  id: string;
  event_id: string;
  topic: string;
  key: string;
  type: string;
  payload: unknown;
  headers: Record<string, string>;
  created_at: Date;
}

const tracer = trace.getTracer('outbox-relay');

/**
 * Polls (and LISTENs on) the outbox table and publishes rows to Kafka.
 *
 * The rows stay locked (FOR UPDATE) while the batch is sent, and are marked published in the
 * same transaction, after Kafka acks. A crash after the ack but before COMMIT means the batch
 * is sent again: delivery is at-least-once by design, and consumers deduplicate on event id.
 */
export class OutboxRelay {
  private running = false;
  private loop?: Promise<void>;
  private wake?: () => void;
  private notified = false;
  private listener?: pg.Client;
  private lastCleanup = 0;
  private readonly s: string;
  private readonly batchSize: number;
  private readonly pollMs: number;
  private readonly ordered: boolean;
  private readonly lockKey: number;

  constructor(private readonly o: RelayOptions) {
    this.s = assertIdent(o.schema);
    this.batchSize = o.batchSize ?? 200;
    this.pollMs = o.pollMs ?? 500;
    this.ordered = o.ordered ?? true;
    this.lockKey = hash(`outbox:${this.s}`);
  }

  /** Publish one batch. Returns the number of rows published (0 if none, or if another relay holds the lock). */
  async runOnce(): Promise<number> {
    const c = await this.o.pool.connect();
    try {
      await c.query('BEGIN');
      if (this.ordered) {
        const { rows } = await c.query<{ ok: boolean }>('SELECT pg_try_advisory_xact_lock($1) AS ok', [this.lockKey]);
        if (!rows[0]?.ok) {
          await c.query('COMMIT');
          return 0;
        }
      }
      const { rows } = await c.query<OutboxRow>(
        `SELECT id, event_id, topic, key, type, payload, headers, created_at
           FROM ${this.s}.outbox
          WHERE published_at IS NULL
          ORDER BY id
          LIMIT $1
          FOR UPDATE SKIP LOCKED`,
        [this.batchSize],
      );
      if (rows.length === 0) {
        await c.query('COMMIT');
        return 0;
      }

      // One producer span per event, parented on the context saved when the row was written.
      const spans = rows.map((row) =>
        tracer.startSpan(
          `${row.topic} publish`,
          { kind: SpanKind.PRODUCER, attributes: { 'messaging.system': 'kafka', 'messaging.destination.name': row.topic, 'messaging.message.id': row.event_id, 'outbox.schema': this.s } },
          contextFrom(row.headers),
        ),
      );
      const byTopic = new Map<string, Message[]>();
      rows.forEach((row, i) => {
        const msg: Message = {
          key: row.key,
          value: JSON.stringify(row.payload),
          headers: {
            ...captureContext(trace.setSpan(contextFrom(row.headers), spans[i]!)),
            [Headers.eventId]: row.event_id,
            [Headers.eventType]: row.type,
          },
        };
        const list = byTopic.get(row.topic) ?? [];
        list.push(msg);
        byTopic.set(row.topic, list);
      });

      try {
        await this.o.producer.sendBatch({ acks: -1, topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })) });
      } catch (err) {
        spans.forEach((s) => (s.setStatus({ code: SpanStatusCode.ERROR, message: String(err) }), s.end()));
        throw err;
      }
      await c.query(`UPDATE ${this.s}.outbox SET published_at = clock_timestamp() WHERE id = ANY($1::bigint[])`, [rows.map((r) => r.id)]);
      await c.query('COMMIT');

      const now = Date.now();
      for (const row of rows) outboxPublishDelay.observe({ schema: this.s }, (now - row.created_at.getTime()) / 1000);
      outboxPublished.inc({ schema: this.s }, rows.length);
      spans.forEach((s) => s.end());
      return rows.length;
    } catch (err) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      c.release();
    }
  }

  /** Publish until the outbox is empty (used by tests and graceful shutdown). */
  async drain(): Promise<number> {
    let total = 0;
    for (;;) {
      const n = await this.runOnce();
      total += n;
      if (n === 0) return total;
    }
  }

  async sampleBacklog(): Promise<{ pending: number; oldestAgeSeconds: number }> {
    const { rows } = await this.o.pool.query<{ pending: string; oldest: number | null }>(
      `SELECT count(*) AS pending, EXTRACT(EPOCH FROM clock_timestamp() - min(created_at))::float8 AS oldest
         FROM ${this.s}.outbox WHERE published_at IS NULL`,
    );
    const pending = Number(rows[0]?.pending ?? 0);
    const oldestAgeSeconds = rows[0]?.oldest ?? 0;
    outboxPending.set({ schema: this.s }, pending);
    outboxOldestAge.set({ schema: this.s }, oldestAgeSeconds);
    return { pending, oldestAgeSeconds };
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    await this.listen();
    this.loop = this.run();
  }

  async stop(): Promise<void> {
    this.running = false;
    this.wake?.();
    await this.loop;
    await this.listener?.end().catch(() => undefined);
  }

  private async run(): Promise<void> {
    let failures = 0;
    let lastSample = 0;
    while (this.running) {
      let n = 0;
      try {
        n = await this.runOnce();
        failures = 0;
      } catch (err) {
        failures++;
        outboxPublishErrors.inc({ schema: this.s });
        this.o.log.warn('outbox relay batch failed', { schema: this.s, err: String(err), failures });
        await sleep(Math.min(5_000, 100 * 2 ** Math.min(failures, 6)));
        continue;
      }
      const now = Date.now();
      if (now - lastSample > 2_000) {
        lastSample = now;
        await this.sampleBacklog().catch(() => undefined);
      }
      if (this.o.retentionMs && now - this.lastCleanup > 60_000) {
        this.lastCleanup = now;
        await this.o.pool
          .query(`DELETE FROM ${this.s}.outbox WHERE published_at < clock_timestamp() - ($1::bigint * interval '1 millisecond')`, [this.o.retentionMs])
          .catch((err) => this.o.log.warn('outbox cleanup failed', { err: String(err) }));
      }
      if (n < this.batchSize) await this.idle();
    }
  }

  private idle(): Promise<void> {
    if (this.notified) {
      this.notified = false;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const t: NodeJS.Timeout = setTimeout(() => done(), this.pollMs);
      const done = () => {
        clearTimeout(t);
        this.notified = false;
        resolve();
      };
      this.wake = done;
    });
  }

  private async listen(): Promise<void> {
    if (!this.o.listenUrl) return;
    try {
      const client = new pg.Client({ connectionString: this.o.listenUrl });
      client.on('notification', () => {
        // A commit that lands while a batch is in flight must not wait for the next poll.
        this.notified = true;
        this.wake?.();
      });
      client.on('error', (err) => {
        this.o.log.warn('outbox LISTEN connection lost; polling only until restart', { err: String(err) });
        this.listener = undefined;
      });
      await client.connect();
      await client.query(`LISTEN outbox_${this.s}`);
      this.listener = client;
    } catch (err) {
      this.o.log.warn('could not LISTEN for outbox notifications; polling only', { err: String(err) });
    }
  }
}

function hash(s: string): number {
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (Math.imul(31, h) + s.charCodeAt(i)) | 0;
  return h;
}

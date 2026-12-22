import { SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import type { Consumer, EachMessagePayload, IHeaders, Kafka, Producer } from 'kafkajs';
import type pg from 'pg';
import { sleep } from '../../common/env.js';
import type { FaultInjector } from '../../common/fault.js';
import type { Logger } from '../../common/log.js';
import { backoffMs, isPermanent, type RetryPolicy } from './backoff.js';
import { processOnce } from './inbox.js';
import { dlqTotal, endToEnd, handlerDuration, inFlight, messagesProcessed, retriesTotal } from './metrics.js';
import { enqueue, type NewEvent } from './outbox.js';
import { Semaphore } from './semaphore.js';
import { contextFrom, headersToStrings } from './tracing.js';
import { dlqTopic, Headers, retryTopic, type EventEnvelope } from './topics.js';

export interface HandlerContext {
  tx: pg.PoolClient;
  /** Emit a follow-up event in the same transaction as this handler's writes (and its inbox row). */
  emit<T>(ev: NewEvent<T>): Promise<EventEnvelope<T>>;
  attempt: number;
}
export type Handler = (ev: EventEnvelope<any>, ctx: HandlerContext) => Promise<void>;

export interface ConsumerOptions {
  kafka: Kafka;
  producer: Producer;
  pool: pg.Pool;
  schema: string;
  groupId: string;
  topics: string[];
  /** Keyed by event type. Events with no handler are acknowledged and skipped. */
  handlers: Record<string, Handler>;
  log: Logger;
  retry?: RetryPolicy;
  /** Max handlers running at once (also the number of partitions fetched concurrently). */
  concurrency?: number;
  fault?: FaultInjector;
}

const tracer = trace.getTracer('event-consumer');
export const defaultRetry: RetryPolicy = { maxAttempts: 5, baseMs: 1_000, maxMs: 15_000 };

/**
 * Kafka consumer with inbox dedup, non-blocking retries and a dead-letter topic.
 *
 *   main topics ──► handler ──ok──► commit
 *                      │ transient error, attempts left
 *                      ├──────────► <group>.retry  (x-attempt, x-not-before)  ──► same handler, after the delay
 *                      │ permanent error, or attempts used up
 *                      └──────────► <group>.dlq    (x-dlq-reason)             ──► replay CLI
 *
 * A failing event moves to the retry topic so it does not block the partition it came from;
 * the rest of that partition keeps flowing. The cost: events for the same key can be handled
 * out of order once one of them is being retried.
 */
export class EventConsumer {
  readonly consumer: Consumer;
  private readonly sem: Semaphore;
  private readonly retry: RetryPolicy;
  readonly retryTopic: string;
  readonly dlqTopic: string;
  joined = false;

  constructor(private readonly o: ConsumerOptions) {
    this.consumer = o.kafka.consumer({ groupId: o.groupId, sessionTimeout: 30_000, heartbeatInterval: 3_000, allowAutoTopicCreation: false });
    this.retry = o.retry ?? defaultRetry;
    this.sem = new Semaphore(o.concurrency ?? 8);
    this.retryTopic = retryTopic(o.groupId);
    this.dlqTopic = dlqTopic(o.groupId);
    this.consumer.on(this.consumer.events.GROUP_JOIN, () => (this.joined = true));
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [...this.o.topics, this.retryTopic], fromBeginning: true });
    await this.consumer.run({
      partitionsConsumedConcurrently: this.o.concurrency ?? 8,
      // kafkajs otherwise commits only when a whole fetched batch is done. After an outage a batch
      // can be ~1,000 messages per partition, so committed lag looked frozen for ~30 s while work
      // was in fact flowing, and a crash mid-batch would redeliver all of it. Commit often instead.
      autoCommitInterval: 1_000,
      autoCommitThreshold: 100,
      eachMessage: (p) => this.onMessage(p),
    });
  }

  async stop(): Promise<void> {
    await this.consumer.disconnect();
  }

  private async onMessage({ topic, partition, message, heartbeat }: EachMessagePayload): Promise<void> {
    const headers = headersToStrings(message.headers);
    const isRetry = topic === this.retryTopic;
    const sourceTopic = isRetry ? (headers[Headers.originalTopic] ?? topic) : topic;
    const attempt = isRetry ? Number(headers[Headers.attempt] ?? 1) : 1;

    let ev: EventEnvelope;
    try {
      ev = JSON.parse(message.value?.toString() ?? '');
      if (!ev?.id || !ev.type) throw new Error('missing id/type');
    } catch (err) {
      // Poison message: no amount of retrying will parse it.
      await this.deadLetter(sourceTopic, partition, message.offset, message.key, message.value, headers, attempt, `unparseable: ${String(err)}`);
      return;
    }

    const handler = this.o.handlers[ev.type];
    if (!handler) {
      messagesProcessed.inc({ group: this.o.groupId, topic: sourceTopic, outcome: 'ignored' });
      return;
    }

    if (isRetry) {
      // Wait out the backoff without letting the group think we died.
      const due = Number(headers[Headers.notBefore] ?? 0);
      while (Date.now() < due) {
        await sleep(Math.min(1_000, due - Date.now()));
        await heartbeat();
      }
    }

    const parent = contextFrom(headers);
    await tracer.startActiveSpan(
      `${sourceTopic} process`,
      {
        kind: SpanKind.CONSUMER,
        attributes: {
          'messaging.system': 'kafka',
          'messaging.destination.name': sourceTopic,
          'messaging.consumer.group.name': this.o.groupId,
          'messaging.message.id': ev.id,
          'messaging.kafka.offset': Number(message.offset),
          'event.type': ev.type,
          'retry.attempt': attempt,
        },
      },
      parent,
      async (span) => {
        const started = performance.now();
        try {
          const outcome = await this.sem.run(async () => {
            inFlight.set({ group: this.o.groupId }, this.sem.inUse);
            try {
              return await processOnce(this.o.pool, this.o.schema, this.o.groupId, ev.id, sourceTopic, async (tx) => {
                await this.o.fault?.apply(this.o.groupId);
                await handler(ev, { tx, attempt, emit: (next) => enqueue(tx, this.o.schema, next) });
              });
            } finally {
              inFlight.set({ group: this.o.groupId }, this.sem.inUse - 1);
            }
          });
          span.setAttribute('inbox.outcome', outcome);
          messagesProcessed.inc({ group: this.o.groupId, topic: sourceTopic, outcome });
          if (outcome === 'processed') endToEnd.observe({ group: this.o.groupId, type: ev.type }, (Date.now() - Date.parse(ev.occurredAt)) / 1000);
        } catch (err) {
          span.recordException(err as Error);
          span.setStatus({ code: SpanStatusCode.ERROR, message: String(err) });
          if (isPermanent(err)) {
            await this.deadLetter(sourceTopic, partition, message.offset, message.key, message.value, headers, attempt, `permanent: ${String(err)}`);
          } else if (attempt >= this.retry.maxAttempts) {
            await this.deadLetter(sourceTopic, partition, message.offset, message.key, message.value, headers, attempt, `exhausted ${attempt} attempts: ${String(err)}`);
          } else {
            await this.scheduleRetry(sourceTopic, partition, message.offset, message.key, message.value, headers, attempt + 1, String(err));
          }
        } finally {
          handlerDuration.observe({ group: this.o.groupId, topic: sourceTopic }, (performance.now() - started) / 1000);
          span.end();
        }
      },
    );
  }

  private baseHeaders(sourceTopic: string, partition: number, offset: string, headers: Record<string, string>): IHeaders {
    return {
      ...headers,
      [Headers.originalTopic]: sourceTopic,
      [Headers.originalPartition]: headers[Headers.originalPartition] ?? String(partition),
      [Headers.originalOffset]: headers[Headers.originalOffset] ?? offset,
      [Headers.firstFailedAt]: headers[Headers.firstFailedAt] ?? new Date().toISOString(),
    };
  }

  private async scheduleRetry(sourceTopic: string, partition: number, offset: string, key: Buffer | null, value: Buffer | null, headers: Record<string, string>, nextAttempt: number, error: string) {
    const delay = backoffMs(nextAttempt, this.retry);
    await this.o.producer.send({
      topic: this.retryTopic,
      acks: -1,
      messages: [
        {
          key,
          value,
          headers: {
            ...this.baseHeaders(sourceTopic, partition, offset, headers),
            [Headers.attempt]: String(nextAttempt),
            [Headers.notBefore]: String(Date.now() + delay),
            [Headers.lastError]: error.slice(0, 500),
          },
        },
      ],
    });
    retriesTotal.inc({ group: this.o.groupId, attempt: String(nextAttempt) });
    messagesProcessed.inc({ group: this.o.groupId, topic: sourceTopic, outcome: 'retried' });
    this.o.log.warn('handler failed; scheduled retry', { group: this.o.groupId, topic: sourceTopic, nextAttempt, delayMs: delay, err: error });
  }

  private async deadLetter(sourceTopic: string, partition: number, offset: string, key: Buffer | null, value: Buffer | null, headers: Record<string, string>, attempts: number, reason: string) {
    await this.o.producer.send({
      topic: this.dlqTopic,
      acks: -1,
      messages: [
        {
          key,
          value,
          headers: {
            ...this.baseHeaders(sourceTopic, partition, offset, headers),
            [Headers.attempt]: String(attempts),
            [Headers.dlqReason]: reason.slice(0, 500),
          },
        },
      ],
    });
    const short = reason.startsWith('permanent') ? 'permanent' : reason.startsWith('unparseable') ? 'unparseable' : 'exhausted';
    dlqTotal.inc({ group: this.o.groupId, reason: short });
    messagesProcessed.inc({ group: this.o.groupId, topic: sourceTopic, outcome: 'dead_lettered' });
    this.o.log.error('message dead-lettered', { group: this.o.groupId, topic: sourceTopic, offset, reason });
  }
}

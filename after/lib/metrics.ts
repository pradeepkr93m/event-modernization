import { client, registry } from '../../common/metrics.js';

const r = [registry];

export const outboxPublished = new client.Counter({ name: 'outbox_published_total', help: 'Outbox rows published to Kafka', labelNames: ['schema'] as const, registers: r });
export const outboxPublishErrors = new client.Counter({ name: 'outbox_publish_errors_total', help: 'Failed relay batches', labelNames: ['schema'] as const, registers: r });
export const outboxPending = new client.Gauge({ name: 'outbox_pending', help: 'Outbox rows not yet published', labelNames: ['schema'] as const, registers: r });
export const outboxOldestAge = new client.Gauge({ name: 'outbox_oldest_unpublished_age_seconds', help: 'Age of the oldest unpublished outbox row', labelNames: ['schema'] as const, registers: r });
export const outboxPublishDelay = new client.Histogram({
  name: 'outbox_publish_delay_seconds',
  help: 'Time from outbox insert (commit) to Kafka ack',
  labelNames: ['schema'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
  registers: r,
});

export const messagesProcessed = new client.Counter({
  name: 'consumer_messages_total',
  help: 'Messages handled by a consumer, by outcome (processed, duplicate, ignored, retried, dead_lettered)',
  labelNames: ['group', 'topic', 'outcome'] as const,
  registers: r,
});
export const handlerDuration = new client.Histogram({
  name: 'consumer_handler_duration_seconds',
  help: 'Handler duration including the inbox transaction',
  labelNames: ['group', 'topic'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: r,
});
export const retriesTotal = new client.Counter({ name: 'consumer_retries_total', help: 'Messages sent to the retry topic, by attempt number', labelNames: ['group', 'attempt'] as const, registers: r });
export const dlqTotal = new client.Counter({ name: 'consumer_dead_lettered_total', help: 'Messages sent to the dead-letter topic', labelNames: ['group', 'reason'] as const, registers: r });
export const inFlight = new client.Gauge({ name: 'consumer_in_flight', help: 'Handlers currently running', labelNames: ['group'] as const, registers: r });
export const endToEnd = new client.Histogram({
  name: 'event_end_to_end_seconds',
  help: 'Time from the event being created to a consumer finishing it',
  labelNames: ['group', 'type'] as const,
  buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120],
  registers: r,
});

export const consumerLag = new client.Gauge({ name: 'consumer_group_lag', help: 'Messages behind the high watermark, per group and topic', labelNames: ['group', 'topic'] as const, registers: r });
export const dlqDepth = new client.Gauge({ name: 'dlq_depth', help: 'Dead-lettered messages not yet replayed', labelNames: ['group'] as const, registers: r });
export const admissionRejected = new client.Counter({ name: 'admission_rejected_total', help: 'Requests shed with 429 because downstream lag was too high', registers: r });
export const admissionOpen = new client.Gauge({ name: 'admission_shedding', help: '1 while the order API is shedding load', registers: r });

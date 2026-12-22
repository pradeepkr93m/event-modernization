/** One topic per producing service; event type travels in the envelope and the `event-type` header. Keys are order ids, so all events for one order stay in one partition. */
export const Topics = {
  orders: 'orders.events',
  payments: 'payments.events',
  fulfilment: 'fulfilment.events',
  notifications: 'notifications.events',
} as const;

/** Retry and dead-letter topics belong to a consumer group, not to the source topic: when payment-svc fails on an event, only payment-svc should see it again. */
export const retryTopic = (group: string) => `${group}.retry`;
export const dlqTopic = (group: string) => `${group}.dlq`;

export const Headers = {
  eventId: 'event-id',
  eventType: 'event-type',
  originalTopic: 'x-original-topic',
  originalPartition: 'x-original-partition',
  originalOffset: 'x-original-offset',
  attempt: 'x-attempt',
  notBefore: 'x-not-before',
  lastError: 'x-last-error',
  firstFailedAt: 'x-first-failed-at',
  dlqReason: 'x-dlq-reason',
  replayedAt: 'x-replayed-at',
} as const;

export interface EventEnvelope<T = Record<string, unknown>> {
  id: string;
  type: string;
  aggregateId: string;
  occurredAt: string;
  data: T;
}

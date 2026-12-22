import { randomUUID } from 'node:crypto';
import { Kafka, type KafkaMessage } from 'kafkajs';
import pg from 'pg';
import { createKafka, createProducer, ensureTopics } from '../lib/kafka.js';
import { messagingSchema } from '../lib/schema.js';
import { migrate } from '../../common/db.js';
import { logger } from '../../common/log.js';

export const PG_URL = process.env.TEST_DATABASE_URL ?? 'postgres://postgres:postgres@localhost:55432/postgres';
export const log = logger('test');

export const uid = () => randomUUID().replace(/-/g, '').slice(0, 10);

export async function freshSchema(pool: pg.Pool, extraSql = ''): Promise<string> {
  const schema = `t_${uid()}`;
  await migrate(pool, messagingSchema(schema) + extraSql.replaceAll('$SCHEMA', schema));
  return schema;
}

export function testKafka(): Kafka {
  return createKafka(`test-${uid()}`);
}

/** Every topic a test creates, so teardown can delete them (a dev broker runs out of partitions otherwise). */
export const createdTopics = new Set<string>();

export async function deleteCreatedTopics(kafka: Kafka) {
  if (createdTopics.size === 0) return;
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const topics = [...createdTopics].filter((t) => existing.has(t));
    if (topics.length) await admin.deleteTopics({ topics });
    createdTopics.clear();
  } finally {
    await admin.disconnect();
  }
}

export async function setupKafka(kafka: Kafka, topics: string[], partitions = 3) {
  const admin = kafka.admin();
  await admin.connect();
  topics.forEach((t) => createdTopics.add(t));
  await ensureTopics(admin, topics, partitions);
  const producer = createProducer(kafka);
  await producer.connect();
  return { admin, producer };
}

export async function waitFor<T>(fn: () => Promise<T | undefined | false>, timeoutMs = 30_000, stepMs = 100): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  while (Date.now() < deadline) {
    try {
      const v = await fn();
      if (v) return v as T;
    } catch (err) {
      last = err;
    }
    await new Promise((r) => setTimeout(r, stepMs));
  }
  throw new Error(`waitFor timed out${last ? `: ${String(last)}` : ''}`);
}

/** Subscribe to a topic from the beginning and collect everything that arrives. */
export async function collect(kafka: Kafka, topic: string) {
  const consumer = kafka.consumer({ groupId: `collector-${uid()}` });
  const messages: KafkaMessage[] = [];
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({ eachMessage: async ({ message }) => void messages.push(message) });
  return { messages, stop: () => consumer.disconnect() };
}

export const header = (m: KafkaMessage, name: string) => m.headers?.[name]?.toString();

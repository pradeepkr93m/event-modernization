import { Kafka, logLevel, Partitioners, type Admin, type ITopicConfig } from 'kafkajs';

export function createKafka(clientId: string, brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',')): Kafka {
  return new Kafka({
    clientId,
    brokers,
    logLevel: process.env.KAFKAJS_LOG === 'debug' ? logLevel.DEBUG : logLevel.ERROR,
    retry: { initialRetryTime: 300, retries: 10 },
  });
}

/** Idempotent producer: the broker drops duplicates caused by the producer's own retries. (Duplicates caused by the relay crashing before it marks a row published are handled by the consumer inbox.) */
export function createProducer(kafka: Kafka) {
  return kafka.producer({
    idempotent: true,
    maxInFlightRequests: 1,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
}

export async function ensureTopics(admin: Admin, topics: string[], numPartitions = Number(process.env.KAFKA_PARTITIONS ?? 6)): Promise<void> {
  const existing = new Set(await admin.listTopics());
  const missing: ITopicConfig[] = topics.filter((t) => !existing.has(t)).map((topic) => ({ topic, numPartitions, replicationFactor: 1 }));
  if (missing.length === 0) return;
  try {
    await admin.createTopics({ topics: missing, waitForLeaders: true });
  } catch (err) {
    // Another service created it between listTopics and createTopics.
    if (!String(err).includes('already exists')) throw err;
  }
}

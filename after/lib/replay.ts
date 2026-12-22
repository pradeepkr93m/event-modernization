import { randomUUID } from 'node:crypto';
import type { Admin, IHeaders, Kafka, KafkaMessage, Producer } from 'kafkajs';
import { replayGroup } from './lag.js';
import { headersToStrings } from './tracing.js';
import { dlqTopic, Headers, retryTopic } from './topics.js';

export interface PartitionRange {
  partition: number;
  /** inclusive */
  start: number;
  /** exclusive */
  end: number;
}

export interface ReplayResult {
  /** Offset to resume from, per partition. */
  next: Record<number, number>;
  scanned: number;
  replayed: number;
  skipped: number;
  ranges: PartitionRange[];
  dryRun: boolean;
}

/**
 * Read every message in the given offset ranges of one topic, then stop.
 * Returns how many were read and, per partition, the offset to resume from.
 */
export async function readRanges(
  kafka: Kafka,
  topic: string,
  ranges: PartitionRange[],
  onMessage: (m: KafkaMessage, partition: number) => Promise<void>,
  idleTimeoutMs = 15_000,
): Promise<{ count: number; next: Map<number, number> }> {
  const next = new Map(ranges.map((r) => [r.partition, r.start]));
  const todo = ranges.filter((r) => r.end > r.start);
  if (todo.length === 0) return { count: 0, next };
  const consumer = kafka.consumer({ groupId: `replay-reader-${randomUUID()}`, allowAutoTopicCreation: false });
  const remaining = new Map(todo.map((r) => [r.partition, r]));
  let count = 0;
  await consumer.connect();
  try {
    await consumer.subscribe({ topic, fromBeginning: true });
    let finish!: () => void;
    let fail!: (e: unknown) => void;
    const done = new Promise<void>((res, rej) => ((finish = res), (fail = rej)));
    // Offsets can have gaps (e.g. transaction markers), so the last offset of a range may never
    // arrive. Stop once nothing has arrived for a while instead of waiting forever.
    let idle: NodeJS.Timeout = setTimeout(() => finish(), idleTimeoutMs);
    const touch = () => {
      clearTimeout(idle);
      idle = setTimeout(() => finish(), idleTimeoutMs);
    };
    void done.finally(() => clearTimeout(idle)).catch(() => undefined);
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition, message }) => {
        touch();
        const r = remaining.get(partition);
        if (!r) return;
        const off = Number(message.offset);
        if (off < r.start) return;
        if (off < r.end) {
          try {
            await onMessage(message, partition);
            count++;
            next.set(partition, off + 1);
          } catch (e) {
            fail(e);
            return;
          }
        }
        if (off >= r.end - 1) {
          next.set(partition, r.end);
          remaining.delete(partition);
          if (remaining.size === 0) finish();
        }
      },
    });
    for (const r of todo) consumer.seek({ topic, partition: r.partition, offset: String(r.start) });
    await done;
  } finally {
    await consumer.disconnect();
  }
  return { count, next };
}

function redriveHeaders(m: KafkaMessage, sourceTopic: string): IHeaders {
  const h = headersToStrings(m.headers);
  return {
    ...h,
    [Headers.originalTopic]: h[Headers.originalTopic] ?? sourceTopic,
    [Headers.attempt]: '1',
    [Headers.notBefore]: '0',
    [Headers.replayedAt]: new Date().toISOString(),
  };
}

/**
 * Re-drive a consumer group's dead letters into its retry topic, then advance the
 * replay cursor (committed offsets of `replay-cli.<group>` on the DLQ). Only that group
 * sees the replayed events; its inbox drops any it already processed.
 * Running it twice does nothing the second time: the cursor has moved past.
 */
export async function replayDlq(kafka: Kafka, admin: Admin, producer: Producer, group: string, opts: { limit?: number; dryRun?: boolean; filter?: (m: KafkaMessage) => boolean } = {}): Promise<ReplayResult> {
  const topic = dlqTopic(group);
  const cursorGroup = replayGroup(group);
  const [ends, committed] = await Promise.all([admin.fetchTopicOffsets(topic), admin.fetchOffsets({ groupId: cursorGroup, topics: [topic] })]);
  const commitMap = new Map((committed[0]?.partitions ?? []).map((p) => [p.partition, Number(p.offset)]));
  let budget = opts.limit ?? Infinity;
  const ranges: PartitionRange[] = [];
  for (const p of ends.sort((a, b) => a.partition - b.partition)) {
    const c = commitMap.get(p.partition) ?? -1;
    const start = c >= 0 ? c : Number(p.low);
    const end = Math.min(Number(p.high), start + budget);
    budget -= Math.max(0, end - start);
    ranges.push({ partition: p.partition, start, end });
  }
  const res = await redrive(kafka, producer, topic, retryTopic(group), ranges, opts);
  if (!opts.dryRun) {
    // Commit only what was actually re-driven, so an interrupted run resumes where it stopped.
    await admin.setOffsets({ groupId: cursorGroup, topic, partitions: Object.entries(res.next).map(([partition, offset]) => ({ partition: Number(partition), offset: String(offset) })) });
  }
  return res;
}

/**
 * Re-drive every event a topic received in [from, to) to one consumer group, via that
 * group's retry topic. Use it when a consumer missed events (bad deploy that acked
 * without processing, inbox restored from backup, …). The inbox makes it safe to over-select.
 */
export async function replayWindow(kafka: Kafka, admin: Admin, producer: Producer, group: string, topic: string, from: Date, to: Date, opts: { dryRun?: boolean; types?: string[] } = {}): Promise<ReplayResult> {
  if (!(from < to)) throw new Error('--from must be before --to');
  const [startOffsets, endOffsets, watermarks] = await Promise.all([
    admin.fetchTopicOffsetsByTimestamp(topic, from.getTime()),
    admin.fetchTopicOffsetsByTimestamp(topic, to.getTime()),
    admin.fetchTopicOffsets(topic),
  ]);
  const high = new Map(watermarks.map((w) => [w.partition, Number(w.high)]));
  const at = (list: { partition: number; offset: string }[], p: number) => {
    const o = Number(list.find((x) => x.partition === p)?.offset ?? -1);
    return o >= 0 ? o : high.get(p)!; // -1 = no message at/after that time
  };
  const ranges = [...high.keys()].sort((a, b) => a - b).map((p) => ({ partition: p, start: at(startOffsets, p), end: at(endOffsets, p) }));
  const filter = (m: KafkaMessage) => {
    const ts = Number(m.timestamp);
    if (ts < from.getTime() || ts >= to.getTime()) return false;
    if (!opts.types?.length) return true;
    return opts.types.includes(headersToStrings(m.headers)[Headers.eventType] ?? '');
  };
  return redrive(kafka, producer, topic, retryTopic(group), ranges, { ...opts, filter });
}

async function redrive(kafka: Kafka, producer: Producer, sourceTopic: string, target: string, ranges: PartitionRange[], opts: { dryRun?: boolean; filter?: (m: KafkaMessage) => boolean }): Promise<ReplayResult> {
  let replayed = 0;
  let skipped = 0;
  let batch: { key: Buffer | null; value: Buffer | null; headers: IHeaders }[] = [];
  const flush = async () => {
    if (batch.length && !opts.dryRun) await producer.send({ topic: target, acks: -1, messages: batch });
    batch = [];
  };
  const { count: scanned, next } = await readRanges(kafka, sourceTopic, ranges, async (m) => {
    if (opts.filter && !opts.filter(m)) {
      skipped++;
      return;
    }
    replayed++;
    batch.push({ key: m.key, value: m.value, headers: redriveHeaders(m, sourceTopic) });
    if (batch.length >= 500) await flush();
  });
  await flush();
  return { scanned, replayed, skipped, ranges, next: Object.fromEntries(next), dryRun: Boolean(opts.dryRun) };
}

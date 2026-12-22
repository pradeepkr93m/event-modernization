#!/usr/bin/env node
/**
 * Replay CLI: inspect and re-drive events without touching the services.
 *
 *   replay status                                   lag and DLQ depth per consumer group
 *   replay peek   --group payment-svc [--limit 20]  show dead letters and why they died
 *   replay dlq    --group payment-svc [--limit N] [--dry-run]
 *   replay window --group payment-svc --topic orders.events --from <ISO> --to <ISO> [--type OrderPlaced] [--dry-run]
 *
 * Both re-drive commands publish into <group>.retry, so only the named group sees the events
 * again, and its inbox drops any it has already processed. Replaying too much is safe;
 * replaying to the wrong group is not possible.
 */
import { parseArgs } from 'node:util';
import { createKafka, createProducer } from '../lib/kafka.js';
import { dlqSize, groupLag, replayGroup } from '../lib/lag.js';
import { readRanges, replayDlq, replayWindow } from '../lib/replay.js';
import { headersToStrings } from '../lib/tracing.js';
import { dlqTopic, Headers } from '../lib/topics.js';
import { services } from '../services/index.js';

const usage = `usage:
  replay status
  replay peek   --group <group> [--limit 20]
  replay dlq    --group <group> [--limit N] [--dry-run]
  replay window --group <group> --topic <topic> --from <ISO time> --to <ISO time> [--type <EventType>]... [--dry-run]
groups: ${Object.values(services).map((s) => s.groupId).join(', ')}`;

async function main() {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      group: { type: 'string' },
      topic: { type: 'string' },
      from: { type: 'string' },
      to: { type: 'string' },
      type: { type: 'string', multiple: true },
      limit: { type: 'string' },
      'dry-run': { type: 'boolean', default: false },
      json: { type: 'boolean', default: false },
    },
  });
  const cmd = positionals[0];
  if (!cmd || !['status', 'peek', 'dlq', 'window'].includes(cmd)) {
    console.error(usage);
    process.exit(2);
  }
  const known = Object.values(services);
  const group = values.group;
  if (cmd !== 'status' && (!group || !known.some((s) => s.groupId === group))) {
    console.error(`--group must be one of: ${known.map((s) => s.groupId).join(', ')}`);
    process.exit(2);
  }

  const kafka = createKafka('replay-cli');
  const admin = kafka.admin();
  await admin.connect();
  const producer = createProducer(kafka);
  const out = (o: unknown) => console.log(values.json ? JSON.stringify(o) : JSON.stringify(o, null, 2));
  try {
    if (cmd === 'status') {
      const rows = [];
      for (const s of known) {
        const lag = await groupLag(admin, s.groupId, s.consumes);
        rows.push({ group: s.groupId, lag, dlqDepth: await dlqSize(admin, s.groupId) });
      }
      out(rows);
      return;
    }

    if (cmd === 'peek') {
      const topic = dlqTopic(group!);
      const [ends, committed] = await Promise.all([admin.fetchTopicOffsets(topic), admin.fetchOffsets({ groupId: replayGroup(group!), topics: [topic] })]);
      const limit = Number(values.limit ?? 20);
      const cm = new Map((committed[0]?.partitions ?? []).map((p) => [p.partition, Number(p.offset)]));
      const ranges = ends.map((p) => {
        const c = cm.get(p.partition) ?? -1;
        const start = c >= 0 ? c : Number(p.low);
        return { partition: p.partition, start, end: Math.min(Number(p.high), start + limit) };
      });
      const shown: unknown[] = [];
      await readRanges(kafka, topic, ranges, async (m, partition) => {
        if (shown.length >= limit) return;
        const h = headersToStrings(m.headers);
        shown.push({
          partition,
          offset: m.offset,
          eventId: h[Headers.eventId],
          type: h[Headers.eventType],
          originalTopic: h[Headers.originalTopic],
          attempts: h[Headers.attempt],
          reason: h[Headers.dlqReason],
          firstFailedAt: h[Headers.firstFailedAt],
        });
      }, 5_000);
      out(shown);
      return;
    }

    await producer.connect();
    if (cmd === 'dlq') {
      const res = await replayDlq(kafka, admin, producer, group!, { limit: values.limit ? Number(values.limit) : undefined, dryRun: values['dry-run'] });
      out({ command: 'dlq', group, ...res });
      return;
    }

    if (cmd === 'window') {
      if (!values.topic || !values.from || !values.to) {
        console.error(usage);
        process.exit(2);
      }
      const def = known.find((s) => s.groupId === group)!;
      if (!def.consumes.includes(values.topic)) {
        console.error(`${group} does not consume ${values.topic} (it consumes ${def.consumes.join(', ')})`);
        process.exit(2);
      }
      const from = new Date(values.from);
      const to = new Date(values.to);
      if (Number.isNaN(from.getTime()) || Number.isNaN(to.getTime())) throw new Error('--from/--to must be ISO timestamps');
      const res = await replayWindow(kafka, admin, producer, group!, values.topic, from, to, { dryRun: values['dry-run'], types: values.type });
      out({ command: 'window', group, topic: values.topic, from: from.toISOString(), to: to.toISOString(), ...res });
    }
  } finally {
    await producer.disconnect().catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
  }
}

main().catch((err) => {
  console.error(String(err?.stack ?? err));
  process.exit(1);
});

import type { Admin } from 'kafkajs';
import { consumerLag, dlqDepth } from './metrics.js';
import { dlqTopic } from './topics.js';

export interface GroupSpec {
  groupId: string;
  topics: string[];
}

/** The group the replay CLI commits under when it re-drives a DLQ; DLQ depth is measured against it. */
export const replayGroup = (group: string) => `replay-cli.${group}`;

/** Sum over partitions of (high watermark − committed offset). A partition never committed counts from the low watermark. */
export async function groupLag(admin: Admin, groupId: string, topics: string[]): Promise<Record<string, number>> {
  const committed = await admin.fetchOffsets({ groupId, topics });
  const out: Record<string, number> = {};
  for (const t of committed) {
    const ends = await admin.fetchTopicOffsets(t.topic);
    let lag = 0;
    for (const p of ends) {
      const c = Number(t.partitions.find((x) => x.partition === p.partition)?.offset ?? -1);
      const from = c >= 0 ? c : Number(p.low);
      lag += Math.max(0, Number(p.high) - from);
    }
    out[t.topic] = lag;
  }
  return out;
}

export async function dlqSize(admin: Admin, groupId: string): Promise<number> {
  const lag = await groupLag(admin, replayGroup(groupId), [dlqTopic(groupId)]);
  return lag[dlqTopic(groupId)] ?? 0;
}

/** Samples lag and DLQ depth for a set of groups and exports them as gauges. */
export class LagMonitor {
  private timer?: NodeJS.Timeout;
  private last: Record<string, number> = {};

  constructor(
    private readonly admin: Admin,
    private readonly groups: GroupSpec[],
    private readonly onSample?: (maxLag: number) => void,
  ) {}

  async sample(): Promise<Record<string, number>> {
    const totals: Record<string, number> = {};
    for (const g of this.groups) {
      const lag = await groupLag(this.admin, g.groupId, g.topics);
      let total = 0;
      for (const [topic, n] of Object.entries(lag)) {
        consumerLag.set({ group: g.groupId, topic }, n);
        total += n;
      }
      totals[g.groupId] = total;
      dlqDepth.set({ group: g.groupId }, await dlqSize(this.admin, g.groupId));
    }
    this.last = totals;
    this.onSample?.(Math.max(0, ...Object.values(totals)));
    return totals;
  }

  start(intervalMs = 2_000): void {
    const tick = () => void this.sample().catch(() => undefined).finally(() => (this.timer = setTimeout(tick, intervalMs)));
    tick();
  }

  stop(): void {
    clearTimeout(this.timer);
  }

  get latest(): Record<string, number> {
    return this.last;
  }
}

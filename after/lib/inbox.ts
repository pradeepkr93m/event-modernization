import type pg from 'pg';
import { withTx } from '../../common/db.js';
import { assertIdent } from './schema.js';

export type InboxOutcome = 'processed' | 'duplicate';

/**
 * Run `fn` exactly once per (consumer, eventId), even though Kafka delivers at least once.
 *
 * The inbox insert and the handler's writes share one transaction:
 *  - duplicate delivery → primary key conflict → nothing runs;
 *  - two copies racing → the second blocks on the first's uncommitted inbox row, then sees the conflict;
 *  - handler throws → the inbox row rolls back too, so a retry can run it again.
 * Side effects outside Postgres (a PSP call) are not covered; those need the event id as an idempotency key.
 */
export async function processOnce(
  pool: pg.Pool,
  schema: string,
  consumer: string,
  eventId: string,
  topic: string,
  fn: (tx: pg.PoolClient) => Promise<void>,
): Promise<InboxOutcome> {
  const s = assertIdent(schema);
  return withTx(pool, async (tx) => {
    const r = await tx.query(`INSERT INTO ${s}.inbox (consumer, event_id, topic) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [consumer, eventId, topic]);
    if (r.rowCount === 0) return 'duplicate';
    await fn(tx);
    return 'processed';
  });
}

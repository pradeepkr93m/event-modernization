import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { processOnce } from '../../lib/inbox.js';
import { freshSchema, PG_URL } from '../helpers.js';

describe('inbox dedup (processOnce)', () => {
  const pool = new pg.Pool({ connectionString: PG_URL, max: 20 });
  let schema: string;
  const effect = (s: string) => async (tx: pg.PoolClient) => void (await tx.query(`INSERT INTO ${s}.effects (event_id) VALUES ($1)`, [randomUUID()]));
  const effects = async () => Number((await pool.query(`SELECT count(*) FROM ${schema}.effects`)).rows[0].count);

  beforeAll(async () => {
    schema = await freshSchema(pool, `CREATE TABLE $SCHEMA.effects (event_id uuid PRIMARY KEY);`);
  });
  afterAll(async () => {
    await pool.query(`DROP SCHEMA ${schema} CASCADE`);
    await pool.end();
  });

  it('runs the handler once for repeated deliveries of the same event', async () => {
    const id = randomUUID();
    const before = await effects();
    expect(await processOnce(pool, schema, 'g1', id, 't', effect(schema))).toBe('processed');
    expect(await processOnce(pool, schema, 'g1', id, 't', effect(schema))).toBe('duplicate');
    expect(await processOnce(pool, schema, 'g1', id, 't', effect(schema))).toBe('duplicate');
    expect((await effects()) - before).toBe(1);
  });

  it('dedups per consumer group: another group still gets to process the event', async () => {
    const id = randomUUID();
    expect(await processOnce(pool, schema, 'g-a', id, 't', effect(schema))).toBe('processed');
    expect(await processOnce(pool, schema, 'g-b', id, 't', effect(schema))).toBe('processed');
  });

  it('a failed handler leaves no inbox row, so a redelivery processes it', async () => {
    const id = randomUUID();
    const before = await effects();
    await expect(
      processOnce(pool, schema, 'g1', id, 't', async (tx) => {
        await effect(schema)(tx);
        throw new Error('downstream exploded');
      }),
    ).rejects.toThrow('downstream exploded');
    expect((await effects()) - before).toBe(0); // the side effect rolled back with the inbox row
    expect(await processOnce(pool, schema, 'g1', id, 't', effect(schema))).toBe('processed');
    expect((await effects()) - before).toBe(1);
  });

  it('concurrent copies of one event: exactly one wins', async () => {
    const id = randomUUID();
    const before = await effects();
    const slow = async (tx: pg.PoolClient) => {
      await effect(schema)(tx);
      await new Promise((r) => setTimeout(r, 50));
    };
    const results = await Promise.all(Array.from({ length: 10 }, () => processOnce(pool, schema, 'g1', id, 't', slow)));
    expect(results.filter((r) => r === 'processed')).toHaveLength(1);
    expect(results.filter((r) => r === 'duplicate')).toHaveLength(9);
    expect((await effects()) - before).toBe(1);
  });
});

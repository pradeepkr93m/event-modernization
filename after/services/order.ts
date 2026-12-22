import { randomUUID } from 'node:crypto';
import { HttpError } from '../../common/http.js';
import { withTx } from '../../common/db.js';
import { enqueue } from '../lib/outbox.js';
import { Topics } from '../lib/topics.js';
import type { ServiceDef } from './types.js';

/** Status only moves forward, so a late or replayed event can never roll an order back. */
const rank: Record<string, number> = { PLACED: 1, PAID: 2, DECLINED: 2, FULFILLED: 3, COMPLETED: 4 };

export const orderService: ServiceDef = {
  name: 'order',
  schema: 'orders',
  groupId: 'order-svc',
  consumes: [Topics.payments, Topics.fulfilment, Topics.notifications],
  produces: [Topics.orders],
  sql: /* sql */ `
CREATE TABLE IF NOT EXISTS orders.orders (
  id           uuid PRIMARY KEY,
  customer_id  text NOT NULL,
  amount_cents integer NOT NULL,
  status       text NOT NULL,
  status_rank  smallint NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz
);
CREATE INDEX IF NOT EXISTS orders_created_at_idx ON orders.orders (created_at);`,

  routes: ({ app, pool, schema, admit }) => {
    app.route('POST', '/orders', async ({ body }) => {
      admit?.();
      const amount = Number(body.amountCents);
      if (!body.customerId || !Number.isInteger(amount) || amount <= 0) throw new HttpError(400, 'customerId and positive integer amountCents required');
      const id = randomUUID();
      // The order row and the OrderPlaced event commit together, or not at all.
      await withTx(pool, async (tx) => {
        await tx.query(`INSERT INTO orders.orders (id, customer_id, amount_cents, status, status_rank) VALUES ($1, $2, $3, 'PLACED', 1)`, [id, body.customerId, amount]);
        await enqueue(tx, schema, { topic: Topics.orders, type: 'OrderPlaced', aggregateId: id, data: { orderId: id, customerId: body.customerId, amountCents: amount } });
      });
      return { status: 202, body: { orderId: id, status: 'PLACED' }, headers: { location: `/orders/${id}` } };
    });
    app.route('GET', '/orders/:id', async ({ params }) => {
      const { rows } = await pool.query(`SELECT id, customer_id, amount_cents, status, created_at, updated_at, completed_at FROM orders.orders WHERE id = $1`, [params.id]);
      if (!rows[0]) throw new HttpError(404, 'order not found');
      return { status: 200, body: rows[0] };
    });
  },

  handlers: () => {
    const advance = (status: string, complete = false) => async (ev: { aggregateId: string }, { tx }: { tx: import('pg').PoolClient }) => {
      await tx.query(
        `UPDATE orders.orders
            SET status = CASE WHEN status_rank < $3 THEN $2 ELSE status END,
                status_rank = GREATEST(status_rank, $3),
                completed_at = CASE WHEN $4 THEN COALESCE(completed_at, clock_timestamp()) ELSE completed_at END,
                updated_at = clock_timestamp()
          WHERE id = $1`,
        [ev.aggregateId, status, rank[status], complete],
      );
    };
    return {
      PaymentCaptured: advance('PAID'),
      PaymentDeclined: advance('DECLINED'),
      ShipmentCreated: advance('FULFILLED'),
      // The customer has been told: the order's journey is over, whichever way it went.
      NotificationSent: async (ev, ctx) => advance(ev.data.kind === 'PAYMENT_DECLINED' ? 'DECLINED' : 'COMPLETED', true)(ev, ctx),
    };
  },
};

import { envInt, sleep } from '../../common/env.js';
import { PermanentError } from '../lib/backoff.js';
import { Topics } from '../lib/topics.js';
import type { ServiceDef } from './types.js';

const PROVIDER_MS = envInt('PAYMENT_PROVIDER_MS', 30);
const DECLINE_ABOVE_CENTS = envInt('DECLINE_ABOVE_CENTS', 1_000_000);

export const paymentService: ServiceDef = {
  name: 'payment',
  schema: 'payments',
  groupId: 'payment-svc',
  consumes: [Topics.orders],
  produces: [Topics.payments],
  sql: /* sql */ `
CREATE TABLE IF NOT EXISTS payments.payments (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id     uuid NOT NULL UNIQUE,   -- second line of defence behind the inbox
  amount_cents integer NOT NULL,
  status       text NOT NULL,
  event_id     uuid NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);`,
  handlers: () => ({
    OrderPlaced: async (ev, { tx, emit }) => {
      const { orderId, amountCents } = ev.data;
      if (!orderId || !Number.isInteger(amountCents)) throw new PermanentError('OrderPlaced without orderId/amountCents');
      // Simulated PSP call. A real one gets ev.id as its idempotency key: the inbox
      // protects our database, not the PSP, if we crash between the call and COMMIT.
      await sleep(PROVIDER_MS);
      const declined = amountCents > DECLINE_ABOVE_CENTS;
      const status = declined ? 'DECLINED' : 'CAPTURED';
      await tx.query(`INSERT INTO payments.payments (order_id, amount_cents, status, event_id) VALUES ($1, $2, $3, $4)`, [orderId, amountCents, status, ev.id]);
      await emit({ topic: Topics.payments, type: declined ? 'PaymentDeclined' : 'PaymentCaptured', aggregateId: orderId, data: { orderId, amountCents } });
    },
  }),
};

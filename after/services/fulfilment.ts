import { Topics } from '../lib/topics.js';
import type { ServiceDef } from './types.js';

export const fulfilmentService: ServiceDef = {
  name: 'fulfilment',
  schema: 'fulfilment',
  groupId: 'fulfilment-svc',
  consumes: [Topics.payments],
  produces: [Topics.fulfilment],
  sql: /* sql */ `
CREATE TABLE IF NOT EXISTS fulfilment.shipments (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id   uuid NOT NULL UNIQUE,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);`,
  handlers: () => ({
    PaymentCaptured: async (ev, { tx, emit }) => {
      const { orderId } = ev.data;
      await tx.query(`INSERT INTO fulfilment.shipments (order_id) VALUES ($1)`, [orderId]);
      await emit({ topic: Topics.fulfilment, type: 'ShipmentCreated', aggregateId: orderId, data: { orderId } });
    },
  }),
};

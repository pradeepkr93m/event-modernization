import { envInt, sleep } from '../../common/env.js';
import { Topics } from '../lib/topics.js';
import type { Handler } from '../lib/consumer.js';
import type { ServiceDef } from './types.js';

const PROVIDER_MS = envInt('NOTIFY_PROVIDER_MS', 20);

const notify =
  (kind: string): Handler =>
  async (ev, { tx, emit }) => {
    const { orderId } = ev.data;
    await sleep(PROVIDER_MS); // simulated email/SMS provider
    await tx.query(`INSERT INTO notifications.notifications (order_id, kind) VALUES ($1, $2)`, [orderId, kind]);
    await emit({ topic: Topics.notifications, type: 'NotificationSent', aggregateId: orderId, data: { orderId, kind } });
  };

export const notificationService: ServiceDef = {
  name: 'notification',
  schema: 'notifications',
  groupId: 'notification-svc',
  consumes: [Topics.fulfilment, Topics.payments],
  produces: [Topics.notifications],
  sql: /* sql */ `
CREATE TABLE IF NOT EXISTS notifications.notifications (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id   uuid NOT NULL,
  kind       text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (order_id, kind)
);`,
  handlers: () => ({
    ShipmentCreated: notify('ORDER_SHIPPED'),
    PaymentDeclined: notify('PAYMENT_DECLINED'),
  }),
};

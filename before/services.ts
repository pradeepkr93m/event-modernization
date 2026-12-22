import { randomUUID } from 'node:crypto';
import { App, HttpError } from '../common/http.js';
import { createPool, migrate } from '../common/db.js';
import { env, envInt, sleep } from '../common/env.js';
import { logger } from '../common/log.js';
import { downstreamCalls, setDefaultLabels } from '../common/metrics.js';
import { shutdownTelemetry } from '../common/telemetry.js';
import { schema } from './schema.js';

const HOP_TIMEOUT_MS = envInt('HOP_TIMEOUT_MS', 5_000);
const PAYMENT_PROVIDER_MS = envInt('PAYMENT_PROVIDER_MS', 30);
const NOTIFY_PROVIDER_MS = envInt('NOTIFY_PROVIDER_MS', 20);
const DECLINE_ABOVE_CENTS = envInt('DECLINE_ABOVE_CENTS', 1_000_000);

/** POST JSON to the next service and fail loudly, the way most service-to-service calls are written. */
async function call(target: string, url: string, body: unknown): Promise<any> {
  const started = performance.now();
  let outcome = 'ok';
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(HOP_TIMEOUT_MS),
    });
    const json: any = await res.json().catch(() => ({}));
    if (!res.ok) {
      outcome = `http_${res.status}`;
      throw new HttpError(502, `${target} returned ${res.status}: ${json.error ?? ''}`.trim());
    }
    return json;
  } catch (err) {
    if (err instanceof HttpError) throw err;
    const e = err as Error;
    outcome = e.name === 'TimeoutError' ? 'timeout' : 'unreachable';
    throw new HttpError(outcome === 'timeout' ? 504 : 502, `${target} ${outcome}: ${e.message}`);
  } finally {
    downstreamCalls.observe({ target, outcome }, (performance.now() - started) / 1000);
  }
}

export async function start(service: string) {
  const log = logger(`before-${service}`);
  setDefaultLabels({ service: `before-${service}`, arch: 'before' });
  const pool = createPool(env('DATABASE_URL'), envInt('PG_POOL_MAX', 10));
  await migrate(pool, schema);
  const app = new App(log);

  if (service === 'order') {
    const paymentUrl = env('PAYMENT_URL', 'http://localhost:4002');
    app.route('POST', '/orders', async ({ body }) => {
      const id = randomUUID();
      const amount = Number(body.amountCents);
      if (!body.customerId || !Number.isInteger(amount) || amount <= 0) throw new HttpError(400, 'customerId and positive integer amountCents required');
      await pool.query(`INSERT INTO orders.orders (id, customer_id, amount_cents, status) VALUES ($1,$2,$3,'PENDING')`, [id, body.customerId, amount]);
      try {
        const payment = await call('payment', `${paymentUrl}/payments`, { orderId: id, amountCents: amount });
        const status = payment.status === 'DECLINED' ? 'DECLINED' : 'COMPLETED';
        await pool.query(`UPDATE orders.orders SET status=$2, updated_at=now() WHERE id=$1`, [id, status]);
        return { status: 201, body: { orderId: id, status } };
      } catch (err) {
        // Payment may well have been captured before a later hop failed. We cannot tell from here.
        await pool.query(`UPDATE orders.orders SET status='FAILED', error=$2, updated_at=now() WHERE id=$1`, [id, (err as Error).message]);
        throw err;
      }
    });
    app.route('GET', '/orders/:id', async ({ params }) => {
      const { rows } = await pool.query(`SELECT * FROM orders.orders WHERE id=$1`, [params.id]);
      if (!rows[0]) throw new HttpError(404, 'order not found');
      return { status: 200, body: rows[0] };
    });
  }

  if (service === 'payment') {
    const fulfilmentUrl = env('FULFILMENT_URL', 'http://localhost:4003');
    const notificationUrl = env('NOTIFICATION_URL', 'http://localhost:4004');
    app.route('POST', '/payments', async ({ body }) => {
      await app.fault.apply('payment-provider');
      await sleep(PAYMENT_PROVIDER_MS); // simulated PSP call
      if (body.amountCents > DECLINE_ABOVE_CENTS) {
        await pool.query(`INSERT INTO payments.payments (order_id, amount_cents, status) VALUES ($1,$2,'DECLINED')`, [body.orderId, body.amountCents]);
        await call('notification', `${notificationUrl}/notifications`, { orderId: body.orderId, kind: 'PAYMENT_DECLINED' });
        return { status: 201, body: { status: 'DECLINED' } };
      }
      // Money has moved. If anything below fails, nobody refunds it.
      await pool.query(`INSERT INTO payments.payments (order_id, amount_cents, status) VALUES ($1,$2,'CAPTURED')`, [body.orderId, body.amountCents]);
      await call('fulfilment', `${fulfilmentUrl}/shipments`, { orderId: body.orderId });
      return { status: 201, body: { status: 'CAPTURED' } };
    });
  }

  if (service === 'fulfilment') {
    const notificationUrl = env('NOTIFICATION_URL', 'http://localhost:4004');
    app.route('POST', '/shipments', async ({ body }) => {
      await app.fault.apply('fulfilment');
      await pool.query(`INSERT INTO fulfilment.shipments (order_id) VALUES ($1)`, [body.orderId]);
      await call('notification', `${notificationUrl}/notifications`, { orderId: body.orderId, kind: 'ORDER_SHIPPED' });
      return { status: 201, body: { status: 'SHIPPED' } };
    });
  }

  if (service === 'notification') {
    app.route('POST', '/notifications', async ({ body }) => {
      await app.fault.apply('notification-provider');
      await sleep(NOTIFY_PROVIDER_MS); // simulated email/SMS provider
      await pool.query(`INSERT INTO notifications.notifications (order_id, kind) VALUES ($1,$2)`, [body.orderId, body.kind]);
      return { status: 201, body: { status: 'SENT' } };
    });
  }

  const server = app.listen(envInt('PORT', 4001));
  const stop = async () => {
    log.info('shutting down');
    server.close();
    await pool.end().catch(() => undefined);
    await shutdownTelemetry();
    process.exit(0);
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
}

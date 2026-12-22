/**
 * Runs one measured scenario against a running compose stack and writes results/<name>.json.
 *
 *   node dist/tools/scenario.js --arch before --name before-baseline --rate 100 --duration 60
 *   node dist/tools/scenario.js --arch after  --name after-payment-down --fault down --target after-payment --fault-at 30 --fault-for 60 --duration 150
 *   node dist/tools/scenario.js --arch after  --name after-provider-errors --fault error --target after-payment --replay
 *
 * Everything reported comes from this run: HTTP samples from the load generator, and
 * end-state counts read from Postgres after the run.
 */
import { mkdirSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import pg from 'pg';
import { createKafka, createProducer } from '../after/lib/kafka.js';
import { dlqSize, replayGroup } from '../after/lib/lag.js';
import { replayDlq } from '../after/lib/replay.js';
import { dlqTopic } from '../after/lib/topics.js';
import { services } from '../after/services/index.js';
import { setFault, start, stop, waitHealthy } from './fault.js';
import { report, runLoad, timeline } from './loadgen.js';
import { summarize } from './stats.js';

const { values } = parseArgs({
  options: {
    arch: { type: 'string', default: 'after' },
    name: { type: 'string' },
    rate: { type: 'string', default: '100' },
    duration: { type: 'string', default: '60' },
    fault: { type: 'string', default: 'none' }, // none | down | slow | error
    target: { type: 'string' },
    'fault-at': { type: 'string', default: '30' },
    'fault-for': { type: 'string', default: '60' },
    'latency-ms': { type: 'string', default: '2000' },
    replay: { type: 'boolean', default: false },
    'drain-timeout': { type: 'string', default: '300' },
  },
});

process.env.KAFKA_BROKERS ??= 'localhost:19092'; // compose's external listener
const arch = values.arch as 'before' | 'after';
const name = values.name ?? `${arch}-${values.fault}`;
const pgBase = process.env.PG_HOST_URL ?? 'postgres://postgres:postgres@localhost:55432';
const pool = new pg.Pool({ connectionString: `${pgBase}/${arch}_db`, max: 4 });
const log = (msg: string) => console.log(`${new Date().toISOString()} [${name}] ${msg}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function reset() {
  if (arch === 'before') {
    await pool.query('TRUNCATE orders.orders, payments.payments, fulfilment.shipments, notifications.notifications');
    return;
  }
  const s = Object.values(services);
  await pool.query(`TRUNCATE ${['orders.orders', 'payments.payments', 'fulfilment.shipments', 'notifications.notifications', ...s.flatMap((x) => [`${x.schema}.outbox`, `${x.schema}.inbox`])].join(', ')}`);
  // Start every DLQ cursor at the end so DLQ depth counts only this run.
  const admin = createKafka('scenario').admin();
  await admin.connect();
  for (const x of s) await admin.resetOffsets({ groupId: replayGroup(x.groupId), topic: dlqTopic(x.groupId), earliest: false }).catch(() => undefined);
  await admin.disconnect();
}

async function dbStats() {
  if (arch === 'before') {
    const q = async (sql: string) => Number((await pool.query(sql)).rows[0].n);
    const byStatus = Object.fromEntries((await pool.query(`SELECT status, count(*)::int AS n FROM orders.orders GROUP BY status`)).rows.map((r) => [r.status, r.n]));
    return {
      ordersByStatus: byStatus,
      // Money taken, order reported to the customer as failed. Nothing in this design repairs it.
      capturedButOrderFailed: await q(`SELECT count(*) AS n FROM payments.payments p JOIN orders.orders o ON o.id = p.order_id WHERE p.status = 'CAPTURED' AND o.status = 'FAILED'`),
      shippedButOrderFailed: await q(`SELECT count(*) AS n FROM fulfilment.shipments s JOIN orders.orders o ON o.id = s.order_id WHERE o.status = 'FAILED'`),
      capturedWithoutShipment: await q(`SELECT count(*) AS n FROM payments.payments p LEFT JOIN fulfilment.shipments s ON s.order_id = p.order_id WHERE p.status = 'CAPTURED' AND s.id IS NULL`),
    };
  }
  const byStatus = Object.fromEntries((await pool.query(`SELECT status, count(*)::int AS n FROM orders.orders GROUP BY status`)).rows.map((r) => [r.status, r.n]));
  const e2e = (await pool.query(`SELECT EXTRACT(EPOCH FROM completed_at - created_at) * 1000 AS ms FROM orders.orders WHERE completed_at IS NOT NULL`)).rows.map((r) => Number(r.ms));
  const n = async (sql: string) => Number((await pool.query(sql)).rows[0].n);
  return {
    ordersByStatus: byStatus,
    accepted: await n(`SELECT count(*) AS n FROM orders.orders`),
    completed: e2e.length,
    incomplete: await n(`SELECT count(*) AS n FROM orders.orders WHERE completed_at IS NULL`),
    endToEndMs: summarize(e2e),
    capturedWithoutShipment: await n(`SELECT count(*) AS n FROM payments.payments p LEFT JOIN fulfilment.shipments s ON s.order_id = p.order_id WHERE p.status = 'CAPTURED' AND s.id IS NULL`),
    duplicatePayments: await n(`SELECT count(*) - count(DISTINCT order_id) AS n FROM payments.payments`),
    duplicateNotifications: await n(`SELECT count(*) - count(DISTINCT (order_id, kind)) AS n FROM notifications.notifications`),
  };
}

async function sampleLag(): Promise<{ lag: Record<string, number>; shedding: boolean } | undefined> {
  try {
    const r = await fetch('http://localhost:5001/admin/lag');
    return (await r.json()) as { lag: Record<string, number>; shedding: boolean };
  } catch {
    return undefined;
  }
}

async function main() {
  const rate = Number(values.rate);
  const durationS = Number(values.duration);
  const faultAt = Number(values['fault-at']) * 1000;
  const faultFor = Number(values['fault-for']) * 1000;
  const target = values.target;
  const orderUrl = arch === 'before' ? 'http://localhost:4001/orders' : 'http://localhost:5001/orders';
  if (values.fault !== 'none' && !target) throw new Error('--target required with --fault');

  await reset();
  log(`reset done; ${rate} req/s for ${durationS}s, fault=${values.fault}${target ? ` on ${target} at ${faultAt / 1000}s for ${faultFor / 1000}s` : ''}`);

  const events: { t: number; event: string }[] = [];
  const t0 = Date.now();
  const mark = (event: string) => (events.push({ t: (Date.now() - t0) / 1000, event }), log(event));
  const lagSamples: { t: number; maxLag: number; shedding: boolean }[] = [];
  let sampling = arch === 'after';
  const lagLoop = (async () => {
    while (sampling) {
      const s = await sampleLag();
      if (s) lagSamples.push({ t: (Date.now() - t0) / 1000, maxLag: Math.max(0, ...Object.values(s.lag)), shedding: s.shedding });
      await sleep(1_000);
    }
  })();

  const faultTask = (async () => {
    if (values.fault === 'none') return;
    await sleep(faultAt);
    if (values.fault === 'down') {
      mark(`stop ${target}`);
      await stop(target!);
      await sleep(faultFor);
      mark(`start ${target}`);
      await start(target!);
      await waitHealthy(target!, 120_000);
      mark(`${target} healthy`);
    } else if (values.fault === 'slow') {
      mark(`+${values['latency-ms']}ms latency on ${target}`);
      await setFault(target!, { latencyMs: Number(values['latency-ms']), durationMs: faultFor });
      await sleep(faultFor);
      mark(`latency cleared on ${target}`);
    } else if (values.fault === 'error') {
      mark(`100% errors on ${target}`);
      await setFault(target!, { errorRate: 1, durationMs: faultFor });
      await sleep(faultFor);
      mark(`errors cleared on ${target}`);
    }
  })();

  const samples = await runLoad({ url: orderUrl, rate, durationS, timeoutMs: 10_000 });
  mark('load finished');
  await faultTask;

  let replays: unknown[] = [];
  let drainedAt: number | undefined;
  if (arch === 'after') {
    if (values.replay) {
      const kafka = createKafka('scenario-replay');
      const admin = kafka.admin();
      const producer = createProducer(kafka);
      await admin.connect();
      await producer.connect();
      // Let in-flight retries finish dead-lettering before re-driving.
      let prev = -1;
      for (;;) {
        await sleep(5_000);
        let depth = 0;
        for (const s of Object.values(services)) depth += await dlqSize(admin, s.groupId);
        if (depth === prev) break;
        prev = depth;
      }
      for (const s of Object.values(services)) {
        const depth = await dlqSize(admin, s.groupId);
        if (depth === 0) continue;
        mark(`replay dlq ${s.groupId} (${depth} messages)`);
        const res = await replayDlq(kafka, admin, producer, s.groupId);
        replays.push({ group: s.groupId, depthBefore: depth, replayed: res.replayed });
      }
      await producer.disconnect();
      await admin.disconnect();
    }
    // Wait until every accepted order has finished, or progress stops.
    const deadline = Date.now() + Number(values['drain-timeout']) * 1000;
    let last = -1;
    let stuckSince = Date.now();
    while (Date.now() < deadline) {
      const { rows } = await pool.query(`SELECT count(*)::int AS n FROM orders.orders WHERE completed_at IS NULL`);
      const left = rows[0].n as number;
      if (left === 0) {
        drainedAt = (Date.now() - t0) / 1000;
        mark('all accepted orders completed');
        break;
      }
      if (left !== last) {
        last = left;
        stuckSince = Date.now();
      } else if (Date.now() - stuckSince > 45_000) {
        mark(`no progress for 45s with ${left} orders incomplete`);
        break;
      }
      await sleep(1_000);
    }
  }
  sampling = false;
  await lagLoop;

  const result = {
    name,
    arch,
    measuredAt: new Date().toISOString(),
    config: { rate, durationS, fault: values.fault, target, faultAtS: faultAt / 1000, faultForS: faultFor / 1000, latencyMs: values.fault === 'slow' ? Number(values['latency-ms']) : undefined, replay: values.replay },
    http: report(samples),
    db: await dbStats(),
    drainedAtS: drainedAt,
    peakLag: lagSamples.length ? Math.max(...lagSamples.map((s) => s.maxLag)) : undefined,
    events,
    replays,
    timeline: timeline(samples),
    lag: lagSamples,
  };
  mkdirSync('results', { recursive: true });
  writeFileSync(`results/${name}.json`, JSON.stringify(result, null, 2));
  const { timeline: _t, lag: _l, ...brief } = result;
  console.log(JSON.stringify(brief, null, 2));
  await pool.end();
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});

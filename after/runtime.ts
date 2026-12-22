import { App, HttpError } from '../common/http.js';
import { createPool, migrate } from '../common/db.js';
import { env, envInt } from '../common/env.js';
import { logger } from '../common/log.js';
import { setDefaultLabels } from '../common/metrics.js';
import { shutdownTelemetry } from '../common/telemetry.js';
import { AdmissionController } from './lib/admission.js';
import { EventConsumer } from './lib/consumer.js';
import { createKafka, createProducer, ensureTopics } from './lib/kafka.js';
import { LagMonitor } from './lib/lag.js';
import { admissionOpen, admissionRejected } from './lib/metrics.js';
import { OutboxRelay } from './lib/relay.js';
import { messagingSchema } from './lib/schema.js';
import { dlqTopic, retryTopic, Topics } from './lib/topics.js';
import { services } from './services/index.js';
import type { ServiceDeps } from './services/types.js';

export async function start(name: string) {
  const def = services[name];
  if (!def) throw new Error(`unknown SERVICE ${name}; expected one of ${Object.keys(services).join(', ')}`);
  const log = logger(`after-${name}`);
  setDefaultLabels({ service: `after-${name}`, arch: 'after' });

  const dbUrl = env('DATABASE_URL');
  const pool = createPool(dbUrl, envInt('PG_POOL_MAX', 10));
  await migrate(pool, messagingSchema(def.schema) + def.sql);

  const kafka = createKafka(`after-${name}`);
  const admin = kafka.admin();
  await admin.connect();
  await ensureTopics(admin, [...Object.values(Topics), retryTopic(def.groupId), dlqTopic(def.groupId)]);
  const producer = createProducer(kafka);
  await producer.connect();

  const app = new App(log);
  const deps: ServiceDeps = { pool, app, schema: def.schema };

  const relay = new OutboxRelay({
    pool,
    schema: def.schema,
    producer,
    log,
    listenUrl: dbUrl,
    batchSize: envInt('RELAY_BATCH_SIZE', 200),
    pollMs: envInt('RELAY_POLL_MS', 500),
    retentionMs: envInt('OUTBOX_RETENTION_MS', 3_600_000),
  });

  const consumer = new EventConsumer({
    kafka,
    producer,
    pool,
    schema: def.schema,
    groupId: def.groupId,
    topics: def.consumes,
    handlers: def.handlers(deps),
    log,
    concurrency: envInt('CONSUMER_CONCURRENCY', 8),
    retry: { maxAttempts: envInt('RETRY_MAX_ATTEMPTS', 5), baseMs: envInt('RETRY_BASE_MS', 1_000), maxMs: envInt('RETRY_MAX_MS', 15_000) },
    fault: app.fault,
  });

  let monitor: LagMonitor | undefined;
  if (name === 'order') {
    // The order API is the edge, so it is where downstream backpressure turns into 429s.
    const admission = new AdmissionController(envInt('SHED_LAG_HIGH', 50_000), envInt('SHED_LAG_LOW', 10_000));
    const downstream = Object.values(services).map((s) => ({ groupId: s.groupId, topics: s.consumes }));
    monitor = new LagMonitor(admin, downstream, (maxLag) => {
      admission.update(maxLag);
      admissionOpen.set(admission.isShedding ? 1 : 0);
    });
    monitor.start(envInt('LAG_SAMPLE_MS', 2_000));
    deps.admit = () => {
      if (!admission.isShedding) return;
      admissionRejected.inc();
      throw new HttpError(429, 'downstream backlog too high; retry later', { 'retry-after': '5' });
    };
    app.route('GET', '/admin/lag', async () => ({ status: 200, body: { lag: monitor!.latest, shedding: admission.isShedding } }));
  }
  def.routes?.(deps);

  await relay.start();
  await consumer.start();
  app.ready = () => consumer.joined;
  const server = app.listen(envInt('PORT', 5001));
  log.info('service started', { group: def.groupId, consumes: def.consumes });

  const stop = async () => {
    log.info('shutting down');
    server.close();
    monitor?.stop();
    await consumer.stop().catch(() => undefined);
    await relay.stop().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await pool.end().catch(() => undefined);
    await shutdownTelemetry();
    process.exit(0);
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
}

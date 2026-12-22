import client from 'prom-client';

export const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

export function setDefaultLabels(labels: Record<string, string>) {
  registry.setDefaultLabels(labels);
}

export const httpDuration = new client.Histogram({
  name: 'http_server_duration_seconds',
  help: 'HTTP request duration by route and status',
  labelNames: ['route', 'method', 'status'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
  registers: [registry],
});

export const downstreamCalls = new client.Histogram({
  name: 'http_client_duration_seconds',
  help: 'Outgoing synchronous call duration (before architecture)',
  labelNames: ['target', 'outcome'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
  registers: [registry],
});

export { client };

/**
 * Open-model load generator: requests are fired on a fixed schedule whatever the server
 * does, so a slow server cannot slow the test down and hide its own latency
 * ("coordinated omission"). autocannon and wrk use a closed model (N connections, next
 * request after the last reply), which under-reports exactly the cascades this repo is about.
 *
 *   node dist/tools/loadgen.js --url http://localhost:5001/orders --rate 100 --duration 60
 */
import http from 'node:http';
import { parseArgs } from 'node:util';
import { summarize } from './stats.js';

export interface Sample {
  /** ms since start when the request was scheduled */
  t: number;
  latencyMs: number;
  /** HTTP status, or 0 for a transport error / timeout */
  status: number;
  error?: string;
}

export interface LoadOptions {
  url: string;
  rate: number;
  durationS: number;
  timeoutMs?: number;
  body?: () => unknown;
  onSecond?: (sec: number) => void;
}

export async function runLoad(o: LoadOptions): Promise<Sample[]> {
  const url = new URL(o.url);
  const agent = new http.Agent({ keepAlive: true, maxSockets: 2_000 });
  const samples: Sample[] = [];
  const total = Math.round(o.rate * o.durationS);
  const interval = 1_000 / o.rate;
  const start = performance.now();
  const inflight: Promise<void>[] = [];
  let lastSec = -1;
  let i = 0;
  const body = o.body ?? (() => ({ customerId: `c-${Math.floor(Math.random() * 1000)}`, amountCents: 1_000 + Math.floor(Math.random() * 50_000) }));

  await new Promise<void>((resolve) => {
    const tick = () => {
      const now = performance.now() - start;
      while (i < total && i * interval <= now) {
        inflight.push(fire(i * interval));
        i++;
      }
      const sec = Math.floor(now / 1000);
      if (sec !== lastSec) {
        lastSec = sec;
        o.onSecond?.(sec);
      }
      if (i >= total) return resolve();
      setTimeout(tick, Math.max(0, Math.min(interval, i * interval - now)));
    };
    tick();
  });
  await Promise.all(inflight);
  agent.destroy();
  return samples.sort((a, b) => a.t - b.t);

  function fire(t: number): Promise<void> {
    const payload = JSON.stringify(body());
    const sent = performance.now();
    return new Promise<void>((resolve) => {
      const done = (status: number, error?: string) => {
        samples.push({ t, latencyMs: performance.now() - sent, status, ...(error ? { error } : {}) });
        resolve();
      };
      const req = http.request(
        { host: url.hostname, port: url.port, path: url.pathname, method: 'POST', agent, headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(payload) }, timeout: o.timeoutMs ?? 10_000 },
        (res) => {
          res.resume();
          res.on('end', () => done(res.statusCode ?? 0));
          res.on('error', (e) => done(0, e.message));
        },
      );
      req.on('timeout', () => req.destroy(new Error('client timeout')));
      req.on('error', (e) => done(0, e.message));
      req.end(payload);
    });
  }
}

/** Per-second view, for the timeline charts. */
export function timeline(samples: Sample[]) {
  const bySec = new Map<number, Sample[]>();
  for (const s of samples) {
    const k = Math.floor(s.t / 1000);
    bySec.set(k, [...(bySec.get(k) ?? []), s]);
  }
  return [...bySec.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([sec, list]) => {
      const ok = list.filter((s) => s.status >= 200 && s.status < 300);
      return { sec, sent: list.length, ok: ok.length, errors: list.length - ok.length, p95: summarize(ok.map((s) => s.latencyMs)).p95 };
    });
}

export function report(samples: Sample[]) {
  const ok = samples.filter((s) => s.status >= 200 && s.status < 300);
  const statuses: Record<string, number> = {};
  for (const s of samples) {
    const k = s.status === 0 ? `error:${(s.error ?? '').slice(0, 40)}` : String(s.status);
    statuses[k] = (statuses[k] ?? 0) + 1;
  }
  return {
    requests: samples.length,
    ok: ok.length,
    errorRate: samples.length ? (samples.length - ok.length) / samples.length : 0,
    latencyOkMs: summarize(ok.map((s) => s.latencyMs)),
    latencyAllMs: summarize(samples.map((s) => s.latencyMs)),
    statuses,
  };
}

if (require.main === module) {
  const { values } = parseArgs({
    options: {
      url: { type: 'string', default: 'http://localhost:5001/orders' },
      rate: { type: 'string', default: '100' },
      duration: { type: 'string', default: '30' },
      timeout: { type: 'string', default: '10000' },
    },
  });
  void runLoad({ url: values.url!, rate: Number(values.rate), durationS: Number(values.duration), timeoutMs: Number(values.timeout) }).then((s) =>
    console.log(JSON.stringify(report(s), null, 2)),
  );
}

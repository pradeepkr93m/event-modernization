import http, { IncomingMessage, ServerResponse } from 'node:http';
import { httpDuration, registry } from './metrics.js';
import { FaultInjector } from './fault.js';
import type { Logger } from './log.js';

export interface Reply {
  status: number;
  body?: unknown;
  headers?: Record<string, string>;
}
export type Handler = (req: { params: Record<string, string>; body: any; raw: IncomingMessage }) => Promise<Reply>;
interface Route {
  method: string;
  pattern: RegExp;
  keys: string[];
  name: string;
  handler: Handler;
}

export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly headers?: Record<string, string>,
  ) {
    super(message);
  }
}

/** A deliberately tiny router: the point of this repo is the messaging, not the web framework. */
export class App {
  private routes: Route[] = [];
  readonly fault = new FaultInjector();
  /** Extra readiness check (e.g. Kafka consumer joined). */
  ready: () => boolean = () => true;

  constructor(private log: Logger) {}

  route(method: string, path: string, handler: Handler): this {
    const keys: string[] = [];
    const pattern = new RegExp(
      '^' + path.replace(/:([a-zA-Z]+)/g, (_, k: string) => (keys.push(k), '([^/]+)')) + '/?$',
    );
    this.routes.push({ method, pattern, keys, name: path, handler });
    return this;
  }

  listen(port: number): http.Server {
    const server = http.createServer((req, res) => void this.handle(req, res));
    server.keepAliveTimeout = 65_000;
    server.listen(port, () => this.log.info('http listening', { port }));
    return server;
  }

  private async handle(req: IncomingMessage, res: ServerResponse) {
    const url = new URL(req.url ?? '/', 'http://x');
    if (url.pathname === '/metrics') {
      res.setHeader('content-type', registry.contentType);
      res.end(await registry.metrics());
      return;
    }
    if (url.pathname === '/healthz') {
      const ok = this.ready();
      res.statusCode = ok ? 200 : 503;
      res.end(ok ? 'ok' : 'starting');
      return;
    }
    if (url.pathname === '/__fault') {
      if (req.method === 'POST') {
        const body = await readJson(req).catch(() => ({}));
        if (body.clear) this.fault.clear();
        else this.fault.set(body);
      }
      send(res, { status: 200, body: this.fault.get() });
      return;
    }

    const started = process.hrtime.bigint();
    let routeName = 'unmatched';
    let status = 500;
    try {
      const route = this.routes.find((r) => r.method === req.method && r.pattern.test(url.pathname));
      if (!route) {
        status = 404;
        send(res, { status, body: { error: 'not found' } });
        return;
      }
      routeName = route.name;
      const m = route.pattern.exec(url.pathname)!;
      const params = Object.fromEntries(route.keys.map((k, i) => [k, decodeURIComponent(m[i + 1]!)]));
      const body = req.method === 'GET' ? undefined : await readJson(req);
      const reply = await route.handler({ params, body, raw: req });
      status = reply.status;
      send(res, reply);
    } catch (err) {
      if (err instanceof HttpError) {
        status = err.status;
        send(res, { status, body: { error: err.message }, headers: err.headers });
      } else {
        status = 500;
        this.log.error('unhandled error', { err: String(err) });
        send(res, { status, body: { error: 'internal error' } });
      }
    } finally {
      const secs = Number(process.hrtime.bigint() - started) / 1e9;
      httpDuration.observe({ route: routeName, method: req.method ?? '', status: String(status) }, secs);
    }
  }
}

function send(res: ServerResponse, reply: Reply) {
  res.statusCode = reply.status;
  for (const [k, v] of Object.entries(reply.headers ?? {})) res.setHeader(k, v);
  if (reply.body === undefined) return void res.end();
  res.setHeader('content-type', 'application/json');
  res.end(JSON.stringify(reply.body));
}

async function readJson(req: IncomingMessage): Promise<any> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new HttpError(400, 'invalid json');
  }
}

/**
 * Fault injector.
 *
 *   fault down    <container> --for 60          stop the container, start it again after 60 s
 *   fault latency <container> --ms 2000 --for 60 add latency inside the service (via /__fault)
 *   fault error   <container> --rate 1 --for 60  fail a share of requests/messages (via /__fault)
 *   fault clear   <container>
 *
 * <container> is a compose service name, e.g. before-payment or after-notification.
 */
import { execFile } from 'node:child_process';
import { parseArgs } from 'node:util';
import { promisify } from 'node:util';

const run = promisify(execFile);
const compose = (process.env.COMPOSE ?? 'docker compose').split(' ');

export const ports: Record<string, number> = {
  'before-order': 4001,
  'before-payment': 4002,
  'before-fulfilment': 4003,
  'before-notification': 4004,
  'after-order': 5001,
  'after-payment': 5002,
  'after-fulfilment': 5003,
  'after-notification': 5004,
};

export async function composeCmd(...args: string[]) {
  const [bin, ...pre] = compose;
  return run(bin!, [...pre, ...args], { cwd: process.env.COMPOSE_DIR ?? process.cwd() });
}

export async function stop(container: string) {
  await composeCmd('stop', '-t', '0', container);
}
export async function start(container: string) {
  await composeCmd('start', container);
}

export async function setFault(container: string, cfg: { latencyMs?: number; errorRate?: number; durationMs?: number; clear?: boolean }) {
  const port = ports[container];
  if (!port) throw new Error(`unknown container ${container}`);
  const res = await fetch(`http://localhost:${port}/__fault`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(cfg) });
  return res.json();
}

export async function waitHealthy(container: string, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://localhost:${ports[container]}/healthz`);
      if (r.ok) return;
    } catch {
      /* not up yet */
    }
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error(`${container} not healthy after ${timeoutMs} ms`);
}

if (require.main === module) {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: { for: { type: 'string', default: '60' }, ms: { type: 'string', default: '2000' }, rate: { type: 'string', default: '1' } },
  });
  const [cmd, container] = positionals;
  const forMs = Number(values.for) * 1000;
  (async () => {
    if (!cmd || !container) throw new Error('usage: fault <down|latency|error|clear> <container> [--for s] [--ms n] [--rate 0..1]');
    if (cmd === 'down') {
      console.log(`${new Date().toISOString()} stopping ${container} for ${values.for}s`);
      await stop(container);
      await new Promise((r) => setTimeout(r, forMs));
      await start(container);
      console.log(`${new Date().toISOString()} started ${container}`);
    } else if (cmd === 'latency') console.log(await setFault(container, { latencyMs: Number(values.ms), durationMs: forMs }));
    else if (cmd === 'error') console.log(await setFault(container, { errorRate: Number(values.rate), durationMs: forMs }));
    else if (cmd === 'clear') console.log(await setFault(container, { clear: true }));
    else throw new Error(`unknown command ${cmd}`);
  })().catch((e) => {
    console.error(String(e));
    process.exit(1);
  });
}

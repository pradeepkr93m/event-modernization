/**
 * End-to-end smoke test against a running compose stack.
 *   node dist/tools/smoke.js after    (order API on :5001; waits for every order to reach COMPLETED/DECLINED)
 *   node dist/tools/smoke.js before   (order API on :4001)
 */
const arch = process.argv[2] ?? 'after';
const base = arch === 'before' ? 'http://localhost:4001' : 'http://localhost:5001';

async function main() {
  const ids: string[] = [];
  for (let i = 0; i < 20; i++) {
    const amountCents = i === 0 ? 5_000_000 : 1_000 + i; // the first one is declined
    const r = await fetch(`${base}/orders`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ customerId: `smoke-${i}`, amountCents }) });
    if (r.status !== (arch === 'before' ? 201 : 202)) throw new Error(`POST /orders → ${r.status} ${await r.text()}`);
    ids.push(((await r.json()) as { orderId: string }).orderId);
  }
  const deadline = Date.now() + 60_000;
  for (const id of ids) {
    for (;;) {
      const o = (await (await fetch(`${base}/orders/${id}`)).json()) as { status: string };
      if (o.status === 'COMPLETED' || o.status === 'DECLINED') break;
      if (Date.now() > deadline) throw new Error(`order ${id} stuck in ${o.status}`);
      await new Promise((r) => setTimeout(r, 200));
    }
  }
  const first = (await (await fetch(`${base}/orders/${ids[0]}`)).json()) as { status: string };
  if (first.status !== 'DECLINED') throw new Error(`expected first order DECLINED, got ${first.status}`);
  console.log(`smoke ${arch}: ${ids.length} orders reached a final state`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});

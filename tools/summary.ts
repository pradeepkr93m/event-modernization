/** Prints the README results table from results/*.json. */
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';

const rows = readdirSync('results')
  .filter((f) => f.endsWith('.json'))
  .map((f) => JSON.parse(readFileSync(`results/${f}`, 'utf8')))
  .sort((a, b) => a.name.localeCompare(b.name));

const pct = (x: number) => `${(x * 100).toFixed(1)}%`;
const lines = [
  '| scenario | requests | API error rate | API p95 (ms) | API p99 (ms) | orders finished | end-to-end p95 (ms) | paid but reported failed / dup payments | drained at (s) | peak lag |',
  '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|',
];
for (const r of rows) {
  const before = r.arch === 'before';
  const finished = before ? (r.db.ordersByStatus.COMPLETED ?? 0) + (r.db.ordersByStatus.DECLINED ?? 0) : r.db.completed;
  const inconsistent = before ? r.db.capturedButOrderFailed : r.db.capturedWithoutShipment + r.db.duplicatePayments;
  const e2e = before ? r.http.latencyOkMs.p95 : r.db.endToEndMs.p95;
  lines.push(
    `| ${r.name} | ${r.http.requests} | ${pct(r.http.errorRate)} | ${r.http.latencyOkMs.p95} | ${r.http.latencyOkMs.p99} | ${finished} / ${r.http.requests} | ${e2e} | ${inconsistent} | ${r.drainedAtS ?? '–'} | ${r.peakLag ?? '–'} |`,
  );
}
const out = lines.join('\n');
writeFileSync('results/summary.md', out + '\n');
console.log(out);

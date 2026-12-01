import { readFileSync, writeFileSync } from 'node:fs';
import { mean, sd } from './lib.js';
const load = (n: string) => JSON.parse(readFileSync(new URL(`../results/${n}.json`, import.meta.url), 'utf8'));
const agg = (rows: any[], keys: string[]) => Object.fromEntries(keys.map((k) => {
  const xs = rows.map((r) => k.split('.').reduce((o, p) => o[p], r)); 
  return [k, { mean: mean(xs), sd: sd(xs), min: Math.min(...xs), max: Math.max(...xs), total: xs.reduce((a, b) => a + b, 0) }];
}));
const out: any = {};
const e1 = load('e1_oversell'); out.meta = e1.meta;
out.e1 = Object.fromEntries(Object.entries(e1.res).map(([k, v]: any) => [k, agg(v, ['sold', 'oversold', 'finalStock', 'unexpectedErrors', 'p50', 'p95', 'p99', 'throughput'])]));
const e2 = load('e2_duplicates'); out.e2 = Object.fromEntries(Object.entries(e2.res).map(([k, v]: any) => [k, agg(v, ['orders', 'duplicateOrders', 'unitsTaken'])]));
const e3 = load('e3_webhooks'); out.e3 = { naive: agg(e3.res.naive, ['events', 'deliveries', 'wrongFinalStatus', 'duplicateCaptures', 'revenueErrorCents', 'duplicateEmails']),
  guarded: agg(e3.res.guarded, ['events', 'deliveries', 'wrongFinalStatus', 'duplicateCaptures', 'revenueErrorCents', 'ledgerSum', 'duplicateEmails', 'stockSold', 'stockStillReserved']) };
const e4 = load('e4_crash'); out.e4 = { dual: agg(e4.res['dual-write'], ['lostEvents', 'brokerDuplicates']), outbox: agg(e4.res.outbox, ['crashes', 'relayRounds', 'lostEvents', 'brokerDuplicates', 'effects', 'duplicateEffects']) };
const e5 = load('e5_refunds'); out.e5 = Object.fromEntries(Object.entries(e5.res).map(([k, v]: any) => [k, agg(v, ['overRefundedOrders', 'overRefundCents', 'accepted'])]));
const e6 = load('e6_reconcile'); out.e6 = Object.fromEntries(Object.entries(e6.res).map(([k, v]: any) => [k, agg(v, ['events', 'dropped', 'before.mismatched', 'before.ordersNotPaid', 'repaired', 'reconcileMs', 'after.mismatched', 'after.ordersNotPaid', 'afterLateRedelivery.duplicateCaptures', 'afterLateRedelivery.ledgerSum', 'afterLateRedelivery.duplicateEmails', 'afterLateRedelivery.ordersNotPaid'])]));
const e7 = load('e7_overhead'); out.e7 = Object.fromEntries(Object.entries(e7.res).map(([k, v]: any) => [k, agg(v, ['p50', 'p95', 'p99', 'throughput'])]));
writeFileSync(new URL('../results/summary.json', import.meta.url), JSON.stringify(out, null, 2));
const f = (x: any, d = 1) => `${x.mean.toFixed(d)} ± ${x.sd.toFixed(d)} [${x.min.toFixed(d)}–${x.max.toFixed(d)}]`;
console.log('META', JSON.stringify(out.meta));
for (const [k, v] of Object.entries<any>(out.e1)) console.log('E1', k, 'sold', f(v.sold,1), 'oversold', f(v.oversold,1), 'unexp', v.unexpectedErrors.total, 'p50', f(v.p50), 'p95', f(v.p95), 'tput', f(v.throughput,0));
for (const [k, v] of Object.entries<any>(out.e2)) console.log('E2', k, 'orders', f(v.orders,1), 'dup', f(v.duplicateOrders,1), 'units', f(v.unitsTaken,1));
for (const [k, v] of Object.entries<any>(out.e3)) console.log('E3', k, Object.entries<any>(v).map(([a, b]) => `${a}=${f(b,1)}`).join(' | '));
for (const [k, v] of Object.entries<any>(out.e4)) console.log('E4', k, Object.entries<any>(v).map(([a, b]) => `${a}=${f(b,1)} tot=${b.total}`).join(' | '));
for (const [k, v] of Object.entries<any>(out.e5)) console.log('E5', k, Object.entries<any>(v).map(([a, b]) => `${a}=${f(b,1)}`).join(' | '));
for (const [k, v] of Object.entries<any>(out.e6)) console.log('E6', k, Object.entries<any>(v).map(([a, b]) => `${a}=${f(b,1)}`).join(' | '));
for (const [k, v] of Object.entries<any>(out.e7)) console.log('E7', k, Object.entries<any>(v).map(([a, b]) => `${a}=${f(b,1)}`).join(' | '));

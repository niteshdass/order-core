import type pg from 'pg';
import { randomUUID } from 'node:crypto';
import { resetSchema, withTx } from '../src/db.js';
import { checkout, enqueue, transition } from '../src/core/orders.js';
import { startPayment, handleWebhook } from '../src/core/payments.js';
import { requestRefund } from '../src/core/refunds.js';
import { relayOnce, consumeAll } from '../src/core/outbox.js';
import { reconcile } from '../src/core/reconcile.js';
import { MockGateway, sign, type ProviderEvent } from '../src/gateway/mockGateway.js';
import { naiveCheckout, lockedCheckout, conditionalCheckout, naiveWebhook, naiveRefund, naiveDualWrite } from '../src/naive/naive.js';
import { rng, shuffle, pct, runConcurrent, timed } from './lib.js';

const q1 = async (pool: pg.Pool, sql: string, p: any[] = []) => (await pool.query(sql, p)).rows[0];

// ---------- E1: overselling under contention ----------
export async function e1Oversell(pool: pg.Pool, variant: 'naive' | 'locked' | 'conditional' | 'full', stock: number, buyers: number, conc: number) {
  await resetSchema(pool);
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'HOT',1000,$1)`, [stock]);
  await pool.query(`INSERT INTO naive_products (id, stock) VALUES (1,$1)`, [stock]);
  const lat: number[] = [];
  const tasks = Array.from({ length: buyers }, (_, i) => timed(() => {
    const rid = `b${i}`;
    if (variant === 'naive') return naiveCheckout(pool, rid, 1, 1, 1000);
    if (variant === 'locked') return lockedCheckout(pool, rid, 1, 1, 1000);
    if (variant === 'conditional') return conditionalCheckout(pool, rid, 1, 1, 1000);
    return checkout(pool, rid, { customerId: rid, items: [{ productId: 1, qty: 1 }] });
  }, lat));
  const t0 = performance.now();
  const res = await runConcurrent(tasks, conc);
  const secs = (performance.now() - t0) / 1000;
  const ok = res.filter((r) => r.status === 'fulfilled').length;
  const isOOS = (e: any) => e?.name === 'OutOfStockError' || /out of stock/i.test(String(e?.message));
  const unexpected = res.filter((r) => r.status === 'rejected' && !isOOS((r as any).reason)).length;
  const finalStock = variant === 'full'
    ? (await q1(pool, `SELECT on_hand - reserved AS s FROM products WHERE id=1`)).s
    : (await q1(pool, `SELECT stock AS s FROM naive_products WHERE id=1`)).s;
  return { variant, stock, buyers, conc, sold: ok, oversold: Math.max(0, ok - stock), finalStock, unexpectedErrors: unexpected,
    p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), throughput: buyers / secs };
}

// ---------- E2: duplicate submissions (double-click / client retry) ----------
export async function e2Duplicates(pool: pg.Pool, variant: 'naive' | 'idempotent', logical: number, copies: number, seed: number) {
  await resetSchema(pool);
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'A',1000,1000000)`);
  await pool.query(`INSERT INTO naive_products (id, stock) VALUES (1,1000000)`);
  const r = rng(seed);
  const reqs = shuffle(Array.from({ length: logical * copies }, (_, i) => Math.floor(i / copies)), r);
  const tasks = reqs.map((k) => () => variant === 'naive'
    ? naiveCheckout(pool, `req${k}`, 1, 1, 1000)
    : checkout(pool, `req${k}`, { customerId: `c${k}`, items: [{ productId: 1, qty: 1 }] }));
  await runConcurrent(tasks, 100);
  if (variant === 'naive') {
    const a = await q1(pool, `SELECT COUNT(*)::int n, COUNT(DISTINCT request_id)::int d FROM naive_orders`);
    const s = await q1(pool, `SELECT 1000000 - stock AS taken FROM naive_products WHERE id=1`);
    return { variant, logical, copies, orders: a.n, duplicateOrders: a.n - a.d, unitsTaken: s.taken };
  }
  const a = await q1(pool, `SELECT COUNT(*)::int n FROM orders`);
  const s = await q1(pool, `SELECT reserved AS taken FROM products WHERE id=1`);
  return { variant, logical, copies, orders: a.n, duplicateOrders: a.n - logical, unitsTaken: s.taken };
}

// Shared setup: N orders, each with one product line; a fraction pays only on the second attempt.
async function paidScenario(pool: pg.Pool, gw: MockGateway, n: number, failFirstFrac: number, r: () => number) {
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'A',1000,1000000)`);
  const events: ProviderEvent[] = [];
  const orders: string[] = [];
  for (let i = 0; i < n; i++) {
    const o = await checkout(pool, `o${i}`, { customerId: `c${i}`, items: [{ productId: 1, qty: 1 }] });
    const id = o.response.orderId; orders.push(id);
    await pool.query(`INSERT INTO naive_orders (id, status, total_cents) VALUES ($1,'PENDING',1000)`, [id]);
    if (r() < failFirstFrac) {
      const ref1 = await startPayment(pool, gw, id);
      events.push(...await gw.settle(ref1, 'failed'));
    }
    const ref2 = await startPayment(pool, gw, id);
    events.push(...await gw.settle(ref2, 'succeeded'));
  }
  return { events, orders };
}

// ---------- E3: duplicated + reordered webhook deliveries ----------
export async function e3Webhooks(pool: pg.Pool, variant: 'naive' | 'guarded', n: number, seed: number) {
  await resetSchema(pool);
  const gw = new MockGateway(pool); const r = rng(seed);
  const { events } = await paidScenario(pool, gw, n, 0.2, r);
  // Each event is delivered 1-4 times; all deliveries are shuffled (providers retry and do not order).
  const deliveries = shuffle(events.flatMap((e) => Array(1 + Math.floor(r() * 4)).fill(e)), r);
  await runConcurrent(deliveries.map((e) => () => {
    if (variant === 'naive') return naiveWebhook(pool, e);
    const b = JSON.stringify(e); return handleWebhook(pool, b, sign(b));
  }), 50);
  if (variant === 'naive') {
    const wrong = await q1(pool, `SELECT COUNT(*)::int n FROM naive_orders WHERE status <> 'PAID'`);
    const led = await q1(pool, `SELECT COUNT(*)::int n, COALESCE(SUM(amount_cents),0)::bigint s FROM naive_ledger`);
    const mails = await q1(pool, `SELECT COUNT(*)::int n FROM ext.side_effects`);
    return { variant, orders: n, events: events.length, deliveries: deliveries.length,
      wrongFinalStatus: wrong.n, duplicateCaptures: led.n - n, revenueErrorCents: led.s - n * 1000, duplicateEmails: mails.n - n };
  }
  let cur = 0; for (let i = 0; i < 50; i++) { const x = await relayOnce(pool, { batch: 500 }); cur = await consumeAll(pool, async () => {}, cur); if (x.published === 0) break; }
  const wrong = await q1(pool, `SELECT COUNT(*)::int n FROM orders WHERE status <> 'PAID'`);
  const led = await q1(pool, `SELECT COUNT(*)::int n, COALESCE(SUM(CASE WHEN account='gateway_clearing' THEN amount_cents END),0)::bigint s, SUM(amount_cents)::bigint z FROM ledger_entries`);
  const mails = await q1(pool, `SELECT COUNT(*)::int n FROM ext.side_effects`);
  const inv = await q1(pool, `SELECT on_hand, reserved FROM products WHERE id=1`);
  return { variant, orders: n, events: events.length, deliveries: deliveries.length,
    wrongFinalStatus: wrong.n, duplicateCaptures: led.n / 2 - n, revenueErrorCents: led.s - n * 1000, ledgerSum: led.z,
    duplicateEmails: mails.n - n, stockSold: 1000000 - inv.on_hand, stockStillReserved: inv.reserved };
}

// ---------- E4: crash between state change and event publication ----------
export async function e4Crash(pool: pg.Pool, variant: 'dual-write' | 'outbox', n: number, crashProb: number, seed: number) {
  await resetSchema(pool);
  const r = rng(seed);
  if (variant === 'dual-write') {
    const ids = Array.from({ length: n }, () => randomUUID());
    for (const id of ids) await pool.query(`INSERT INTO naive_orders (id, status, total_cents) VALUES ($1,'PENDING',1000)`, [id]);
    for (const id of ids) await naiveDualWrite(pool, id, r() < crashProb);
    const paid = await q1(pool, `SELECT COUNT(*)::int n FROM naive_orders WHERE status='PAID'`);
    const msgs = await q1(pool, `SELECT COUNT(DISTINCT payload->>'orderId')::int n, COUNT(*)::int m FROM ext.broker`);
    return { variant, n, crashProb, paid: paid.n, lostEvents: paid.n - msgs.n, brokerDuplicates: msgs.m - msgs.n, duplicateEffects: 0 };
  }
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'A',1000,1000000)`);
  const ids: string[] = [];
  for (let i = 0; i < n; i++) ids.push((await checkout(pool, `o${i}`, { customerId: `c${i}`, items: [{ productId: 1, qty: 1 }] })).response.orderId);
  for (const id of ids) await withTx(pool, async (tx) => { await transition(tx, id, 'PAID', 'exp'); await enqueue(tx, 'order.paid', { orderId: id }); });
  let crashes = 0, rounds = 0, cur = 0;
  while (true) {
    rounds++;
    const x = await relayOnce(pool, { batch: 10, crashAfterPublishProb: crashProb, rand: r });
    if (x.crashed) crashes++;
    const left = await q1(pool, `SELECT COUNT(*)::int n FROM outbox WHERE published_at IS NULL`);
    if (left.n === 0) break;
  }
  cur = await consumeAll(pool, async () => {}, cur);
  const msgs = await q1(pool, `SELECT COUNT(DISTINCT payload->>'orderId')::int n, COUNT(*)::int m FROM ext.broker`);
  const fx = await q1(pool, `SELECT COUNT(*)::int n, COUNT(DISTINCT order_id)::int d FROM ext.side_effects`);
  return { variant, n, crashProb, paid: n, crashes, relayRounds: rounds, lostEvents: n - msgs.n,
    brokerDuplicates: msgs.m - msgs.n, effects: fx.n, duplicateEffects: fx.n - fx.d };
}

// ---------- E5: concurrent partial refunds ----------
export async function e5Refunds(pool: pg.Pool, variant: 'naive' | 'guarded', n: number, perOrder: number, amount: number) {
  await resetSchema(pool);
  const gw = new MockGateway(pool);
  const total = 10000;
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'A',$1,1000000)`, [total]);
  const ids: string[] = [];
  for (let i = 0; i < n; i++) {
    const o = await checkout(pool, `o${i}`, { customerId: `c${i}`, items: [{ productId: 1, qty: 1 }] });
    const id = o.response.orderId; ids.push(id);
    await pool.query(`INSERT INTO naive_orders (id, status, total_cents) VALUES ($1,'PAID',$2)`, [id, total]);
    if (variant === 'guarded') {
      const ref = await startPayment(pool, gw, id);
      const [, s] = await gw.settle(ref, 'succeeded'); const b = JSON.stringify(s); await handleWebhook(pool, b, sign(b));
    }
  }
  const tasks = ids.flatMap((id) => Array.from({ length: perOrder }, (_, k) => () =>
    variant === 'naive' ? naiveRefund(pool, id, amount) : requestRefund(pool, id, amount, `rf${k}`)));
  await runConcurrent(tasks, 100);
  const table = variant === 'naive' ? 'naive_refunds' : 'refunds';
  const rows = (await pool.query(`SELECT order_id, SUM(amount_cents)::bigint s FROM ${table} GROUP BY order_id`)).rows;
  const over = rows.filter((x) => x.s > total);
  return { variant, orders: n, attemptsPerOrder: perOrder, amount, maxAllowedPerOrder: Math.floor(total / amount),
    overRefundedOrders: over.length, overRefundCents: over.reduce((s, x) => s + (x.s - total), 0),
    accepted: rows.reduce((s, x) => s + x.s / amount, 0) };
}

// ---------- E6: lost webhooks + reconciliation ----------
export async function e6Reconcile(pool: pg.Pool, n: number, dropProb: number, seed: number) {
  await resetSchema(pool);
  const gw = new MockGateway(pool); const r = rng(seed);
  const { events } = await paidScenario(pool, gw, n, 0.2, r);
  const kept = events.filter(() => r() >= dropProb);
  const deliver = (e: ProviderEvent) => { const b = JSON.stringify(e); return handleWebhook(pool, b, sign(b)); };
  await runConcurrent(shuffle(kept, r).map((e) => () => deliver(e)), 50);
  const mism = async () => (await q1(pool, `SELECT COUNT(*)::int n FROM app.payments p JOIN gw.payments g USING (provider_ref) WHERE p.status <> g.status`)).n;
  const unpaid = async () => (await q1(pool, `SELECT COUNT(*)::int n FROM orders WHERE status <> 'PAID'`)).n;
  const before = { mismatched: await mism(), ordersNotPaid: await unpaid() };
  const t0 = performance.now(); const rec = await reconcile(pool, gw); const ms = performance.now() - t0;
  const after = { mismatched: await mism(), ordersNotPaid: await unpaid() };
  // Provider finally redelivers everything (including what was "lost") after the repair.
  await runConcurrent(shuffle(events, r).map((e) => () => deliver(e)), 50);
  let cur = 0; for (let i = 0; i < 50; i++) { const x = await relayOnce(pool, { batch: 500 }); cur = await consumeAll(pool, async () => {}, cur); if (x.published === 0) break; }
  const led = await q1(pool, `SELECT COUNT(*)::int n, SUM(amount_cents)::bigint z FROM ledger_entries`);
  const mails = await q1(pool, `SELECT COUNT(*)::int n FROM ext.side_effects`);
  return { n, dropProb, events: events.length, dropped: events.length - kept.length, before, repaired: rec.repaired,
    reconcileMs: ms, after, afterLateRedelivery: { duplicateCaptures: led.n / 2 - n, ledgerSum: led.z, duplicateEmails: mails.n - n, ordersNotPaid: await unpaid() } };
}

// ---------- E7: cost of the guarantees without contention ----------
export async function e7Overhead(pool: pg.Pool, variant: 'naive' | 'locked' | 'conditional' | 'full', n: number, conc: number) {
  await resetSchema(pool);
  await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) SELECT g, 'P'||g, 1000, 1000 FROM generate_series(1,$1) g`, [n]);
  await pool.query(`INSERT INTO naive_products (id, stock) SELECT g, 1000 FROM generate_series(1,$1) g`, [n]);
  const lat: number[] = [];
  const tasks = Array.from({ length: n }, (_, i) => timed(() => {
    const pid = i + 1;
    if (variant === 'naive') return naiveCheckout(pool, `u${i}`, pid, 1, 1000);
    if (variant === 'locked') return lockedCheckout(pool, `u${i}`, pid, 1, 1000);
    if (variant === 'conditional') return conditionalCheckout(pool, `u${i}`, pid, 1, 1000);
    return checkout(pool, `u${i}`, { customerId: `c${i}`, items: [{ productId: pid, qty: 1 }] });
  }, lat));
  const t0 = performance.now(); await runConcurrent(tasks, conc); const secs = (performance.now() - t0) / 1000;
  return { variant, n, conc, p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), throughput: n / secs };
}

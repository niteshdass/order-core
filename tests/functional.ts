import assert from 'node:assert/strict';
import { makePool, resetSchema } from '../src/db.js';
import { checkout, expireOverdue, ConflictError, OutOfStockError } from '../src/core/orders.js';
import { startPayment, handleWebhook } from '../src/core/payments.js';
import { requestRefund, RefundRejected } from '../src/core/refunds.js';
import { relayOnce, consumeAll } from '../src/core/outbox.js';
import { reconcile } from '../src/core/reconcile.js';
import { MockGateway, sign } from '../src/gateway/mockGateway.js';

const pool = makePool(20);
await resetSchema(pool);
const gw = new MockGateway(pool);
await pool.query(`INSERT INTO products (id, sku, price_cents, on_hand) VALUES (1,'A',1000,5),(2,'B',2500,1)`);
const deliver = (ev: any) => { const b = JSON.stringify(ev); return handleWebhook(pool, b, sign(b)); };
const st = async (id: string) => (await pool.query(`SELECT status FROM orders WHERE id=$1`, [id])).rows[0].status;
const stock = async (id: number) => (await pool.query(`SELECT on_hand, reserved FROM products WHERE id=$1`, [id])).rows[0];
let pass = 0; const ok = (m: string) => { pass++; console.log('  ok -', m); };

// 1. checkout + idempotent replay + key reuse with another body
const req = { customerId: 'c1', items: [{ productId: 1, qty: 2 }, { productId: 2, qty: 1 }] };
const a = await checkout(pool, 'k1', req);
const b = await checkout(pool, 'k1', req);
assert.equal(a.response.totalCents, 4500); assert.equal(b.replayed, true); assert.equal(b.response.orderId, a.response.orderId);
ok('checkout is idempotent and prices are server-side');
await assert.rejects(checkout(pool, 'k1', { ...req, customerId: 'c2' }), ConflictError); ok('key reuse with different body is rejected');
assert.deepEqual(await stock(1), { on_hand: 5, reserved: 2 }); ok('stock reserved, not yet sold');
await assert.rejects(checkout(pool, 'k2', { customerId: 'c3', items: [{ productId: 2, qty: 1 }] }), OutOfStockError); ok('cannot reserve the last unit twice');

// 2. pay: duplicated + reordered + bad-signature webhooks
const oid = a.response.orderId;
const ref = await startPayment(pool, gw, oid);
const [proc, succ] = await gw.settle(ref, 'succeeded');
assert.equal(await handleWebhook(pool, JSON.stringify(succ), 'bad'), 'rejected-signature'); ok('bad signature rejected');
assert.equal(await deliver(succ), 'applied');
assert.equal(await deliver(succ), 'duplicate');
assert.equal(await deliver(proc), 'ignored');           // late "processing" cannot regress
assert.equal(await st(oid), 'PAID'); ok('duplicate and out-of-order events are harmless');
assert.deepEqual(await stock(1), { on_hand: 3, reserved: 0 }); ok('reservation committed on payment');
const led = await pool.query(`SELECT SUM(amount_cents)::bigint s, COUNT(*)::int n FROM ledger_entries`);
assert.equal(led.rows[0].s, 0); assert.equal(led.rows[0].n, 2); ok('ledger balanced, capture posted once');

// 3. refunds
await requestRefund(pool, oid, 1500, 'r1');
await requestRefund(pool, oid, 1500, 'r1');                // replay
await assert.rejects(requestRefund(pool, oid, 3500, 'r2'), RefundRejected); ok('over-refund rejected');
let cur = 0;
for (let i = 0; i < 3; i++) {
  await relayOnce(pool);
  cur = await consumeAll(pool, async (topic, p) => {
    if (topic === 'refund.requested') { const ev = await gw.refund(p.refundId, p.providerRef, p.amountCents); await deliver(ev); }
  }, cur);
}
assert.equal(await st(oid), 'PARTIALLY_REFUNDED'); ok('partial refund flows through outbox -> provider -> webhook');
const fx = await pool.query(`SELECT COUNT(*)::int n FROM ext.side_effects WHERE order_id=$1`, [oid]);
assert.equal(fx.rows[0].n, 1); ok('exactly one confirmation e-mail');

// 4. expiry releases stock; late payment on expired order with stock available revives it
const o2 = await checkout(pool, 'k3', { customerId: 'c4', items: [{ productId: 1, qty: 1 }] }, 0);
const ref2 = await startPayment(pool, gw, o2.response.orderId);
await new Promise((r) => setTimeout(r, 20));
await expireOverdue(pool);
assert.equal(await st(o2.response.orderId), 'EXPIRED'); assert.equal((await stock(1)).reserved, 0); ok('TTL expiry releases reservation');
const [, s2] = await gw.settle(ref2, 'succeeded');
await deliver(s2);
assert.equal(await st(o2.response.orderId), 'PAID'); assert.equal((await stock(1)).on_hand, 2); ok('late payment revives expired order when stock allows');

// 5. lost webhook repaired by reconciliation; real event arriving afterwards is harmless
const o3 = await checkout(pool, 'k4', { customerId: 'c5', items: [{ productId: 1, qty: 1 }] });
const ref3 = await startPayment(pool, gw, o3.response.orderId);
const [, s3] = await gw.settle(ref3, 'succeeded');               // webhook "lost"
const rec = await reconcile(pool, gw);
assert.equal(rec.repaired, 1); assert.equal(await st(o3.response.orderId), 'PAID');
assert.equal(await deliver(s3), 'ignored');                     // new event id, payment already succeeded
const n3 = await pool.query(`SELECT COUNT(*)::int n FROM ledger_entries WHERE order_id=$1`, [o3.response.orderId]);
assert.equal(n3.rows[0].n, 2); ok('reconciliation repairs a lost webhook; late original is a no-op');

const inv = await pool.query(`SELECT COUNT(*)::int n FROM products WHERE reserved > on_hand OR on_hand < 0`);
assert.equal(inv.rows[0].n, 0); ok('stock invariants hold');
console.log(`\n${pass} checks passed`);
await pool.end();

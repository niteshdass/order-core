// Naive baselines: the designs found in typical tutorials. Each is plausible, passes
// single-user testing, and is used here only as a comparison point.
import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { withTx } from '../db.js';
import type { ProviderEvent } from '../gateway/mockGateway.js';

/** Check-then-act stock decrement (READ COMMITTED, no row lock, no constraint). */
export async function naiveCheckout(pool: pg.Pool, requestId: string, productId: number, qty: number, price: number) {
  return withTx(pool, async (tx) => {
    const { rows } = await tx.query(`SELECT stock FROM naive_products WHERE id=$1`, [productId]);
    if (rows[0].stock < qty) throw new Error('out of stock');
    await tx.query(`UPDATE naive_products SET stock = stock - $2 WHERE id=$1`, [productId, qty]);
    const id = randomUUID();
    await tx.query(`INSERT INTO naive_orders (id, request_id, status, total_cents) VALUES ($1,$2,'PENDING',$3)`,
      [id, requestId, price * qty]);
    return id;
  });
}

/** Pessimistic-lock variant (correct, used to compare cost): SELECT ... FOR UPDATE. */
export async function lockedCheckout(pool: pg.Pool, requestId: string, productId: number, qty: number, price: number) {
  return withTx(pool, async (tx) => {
    const { rows } = await tx.query(`SELECT stock FROM naive_products WHERE id=$1 FOR UPDATE`, [productId]);
    if (rows[0].stock < qty) throw new Error('out of stock');
    await tx.query(`UPDATE naive_products SET stock = stock - $2 WHERE id=$1`, [productId, qty]);
    const id = randomUUID();
    await tx.query(`INSERT INTO naive_orders (id, request_id, status, total_cents) VALUES ($1,$2,'PENDING',$3)`,
      [id, requestId, price * qty]);
    return id;
  });
}

/** Conditional decrement (same work as the two above, but one atomic statement). */
export async function conditionalCheckout(pool: pg.Pool, requestId: string, productId: number, qty: number, price: number) {
  return withTx(pool, async (tx) => {
    const u = await tx.query(`UPDATE naive_products SET stock = stock - $2 WHERE id=$1 AND stock >= $2`, [productId, qty]);
    if (u.rowCount === 0) throw new Error('out of stock');
    const id = randomUUID();
    await tx.query(`INSERT INTO naive_orders (id, request_id, status, total_cents) VALUES ($1,$2,'PENDING',$3)`,
      [id, requestId, price * qty]);
    return id;
  });
}

const STATUS: Record<string, string> = {
  'payment.processing': 'PROCESSING', 'payment.succeeded': 'PAID', 'payment.failed': 'FAILED',
};

/** Webhook that trusts every delivery: overwrite status, write ledger row, send e-mail directly. */
export async function naiveWebhook(pool: pg.Pool, ev: ProviderEvent) {
  const orderId = ev.payload.order_ref;
  await withTx(pool, async (tx) => {
    await tx.query(`UPDATE naive_orders SET status=$2 WHERE id=$1`, [orderId, STATUS[ev.type]]);
    if (ev.type === 'payment.succeeded') {
      await tx.query(`INSERT INTO naive_ledger (order_id, kind, amount_cents) VALUES ($1,'capture',$2)`,
        [orderId, ev.payload.amount_cents]);
      await tx.query(`INSERT INTO ext.side_effects (order_id, kind) VALUES ($1,'naive-email')`, [orderId]);
    }
  });
}

/** Refund guarded by an application-level check on the sum of earlier refunds (no lock). */
export async function naiveRefund(pool: pg.Pool, orderId: string, amount: number) {
  return withTx(pool, async (tx) => {
    const t = await tx.query(`SELECT total_cents FROM naive_orders WHERE id=$1`, [orderId]);
    const s = await tx.query(`SELECT COALESCE(SUM(amount_cents),0)::bigint AS s FROM naive_refunds WHERE order_id=$1`, [orderId]);
    if (s.rows[0].s + amount > t.rows[0].total_cents) throw new Error('exceeds');
    await tx.query(`INSERT INTO naive_refunds (order_id, amount_cents) VALUES ($1,$2)`, [orderId, amount]);
  });
}

/** Dual write: commit the state change, then publish the event. A crash in between loses it. */
export async function naiveDualWrite(pool: pg.Pool, orderId: string, crash: boolean) {
  await pool.query(`UPDATE naive_orders SET status='PAID' WHERE id=$1`, [orderId]);
  if (crash) return; // process dies here
  await pool.query(`INSERT INTO ext.broker (message_id, topic, payload) VALUES ($1,'order.paid',$2)`,
    [randomUUID(), JSON.stringify({ orderId })]);
}

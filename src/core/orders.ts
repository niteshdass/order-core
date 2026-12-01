import { createHash, randomUUID } from 'node:crypto';
import type pg from 'pg';
import { withTx, type Tx } from '../db.js';
import { canTransition, type OrderState } from './stateMachine.js';

export class ConflictError extends Error { constructor(m: string) { super(m); this.name = 'ConflictError'; } }
export class OutOfStockError extends Error { constructor(m: string) { super(m); this.name = 'OutOfStockError'; } }

export interface CheckoutRequest { customerId: string; items: { productId: number; qty: number }[] }
export interface CheckoutResponse { orderId: string; totalCents: number; status: OrderState }

export function hashRequest(body: unknown): string {
  return createHash('sha256').update(JSON.stringify(body)).digest('hex');
}

/**
 * Idempotency, single-database variant: the key row is inserted in the SAME transaction as the
 * business effect. A concurrent duplicate blocks on the primary-key index until the first
 * transaction ends; it then either sees the stored response (first committed) or proceeds
 * itself (first rolled back). No "in-progress" state, no lease, no orphaned keys.
 */
export async function idempotent<T>(
  tx: Tx, scope: string, key: string, requestHash: string, run: () => Promise<T>,
): Promise<{ replayed: boolean; response: T }> {
  const ins = await tx.query(
    `INSERT INTO idempotency_keys (scope, key, request_hash) VALUES ($1,$2,$3)
     ON CONFLICT DO NOTHING RETURNING key`, [scope, key, requestHash]);
  if (ins.rowCount === 0) {
    const { rows } = await tx.query(
      `SELECT request_hash, response FROM idempotency_keys WHERE scope=$1 AND key=$2`, [scope, key]);
    if (rows[0].request_hash !== requestHash) {
      throw new ConflictError('idempotency key reused with a different request body');
    }
    return { replayed: true, response: rows[0].response as T };
  }
  const response = await run();
  await tx.query(`UPDATE idempotency_keys SET response=$3 WHERE scope=$1 AND key=$2`,
    [scope, key, JSON.stringify(response)]);
  return { replayed: false, response };
}

/** Atomically reserve stock: one conditional UPDATE per line, in a fixed order (deadlock-free). */
export async function reserveStock(tx: Tx, items: { productId: number; qty: number }[]) {
  const sorted = [...items].sort((a, b) => a.productId - b.productId);
  const priced: { productId: number; qty: number; price: number }[] = [];
  for (const it of sorted) {
    const r = await tx.query(
      `UPDATE products SET reserved = reserved + $2
        WHERE id = $1 AND on_hand - reserved >= $2
        RETURNING price_cents`, [it.productId, it.qty]);
    if (r.rowCount === 0) throw new OutOfStockError(`product ${it.productId}`);
    priced.push({ ...it, price: r.rows[0].price_cents });
  }
  return priced;
}

export async function transition(
  tx: Tx, orderId: string, to: OrderState, cause: string,
): Promise<{ from: OrderState; changed: boolean }> {
  const { rows } = await tx.query(`SELECT status FROM orders WHERE id=$1 FOR UPDATE`, [orderId]);
  const from = rows[0].status as OrderState;
  if (from === to && to !== 'PARTIALLY_REFUNDED') return { from, changed: false };
  if (!canTransition(from, to)) return { from, changed: false };
  await tx.query(`UPDATE orders SET status=$2, version=version+1 WHERE id=$1`, [orderId, to]);
  await tx.query(
    `INSERT INTO order_transitions (order_id, from_state, to_state, cause) VALUES ($1,$2,$3,$4)`,
    [orderId, from, to, cause]);
  return { from, changed: true };
}

export async function enqueue(tx: Tx, topic: string, payload: unknown) {
  await tx.query(`INSERT INTO outbox (message_id, topic, payload) VALUES ($1,$2,$3)`,
    [randomUUID(), topic, JSON.stringify(payload)]);
}

/** Checkout = idempotent { reserve stock, create order, record transition }. */
export async function checkout(
  pool: pg.Pool, idemKey: string, req: CheckoutRequest, ttlSeconds = 900,
): Promise<{ replayed: boolean; response: CheckoutResponse }> {
  return withTx(pool, (tx) =>
    idempotent(tx, 'checkout', idemKey, hashRequest(req), async () => {
      const priced = await reserveStock(tx, req.items);
      const total = priced.reduce((s, p) => s + p.price * p.qty, 0);
      const id = randomUUID();
      await tx.query(
        `INSERT INTO orders (id, customer_id, status, total_cents, expires_at)
         VALUES ($1,$2,'PENDING_PAYMENT',$3, now() + make_interval(secs => $4))`,
        [id, req.customerId, total, ttlSeconds]);
      for (const p of priced) {
        await tx.query(
          `INSERT INTO order_items (order_id, product_id, qty, unit_price_cents) VALUES ($1,$2,$3,$4)`,
          [id, p.productId, p.qty, p.price]);
      }
      await tx.query(
        `INSERT INTO order_transitions (order_id, from_state, to_state, cause) VALUES ($1,NULL,'PENDING_PAYMENT','checkout')`,
        [id]);
      return { orderId: id, totalCents: total, status: 'PENDING_PAYMENT' as OrderState };
    }));
}

/** Move reserved units to sold (on payment) - must run inside the payment transaction. */
export async function commitReservation(tx: Tx, orderId: string) {
  await tx.query(
    `UPDATE products p SET on_hand = p.on_hand - i.qty, reserved = p.reserved - i.qty
       FROM order_items i WHERE i.order_id = $1 AND i.product_id = p.id`, [orderId]);
}

export async function releaseReservation(tx: Tx, orderId: string) {
  await tx.query(
    `UPDATE products p SET reserved = p.reserved - i.qty
       FROM order_items i WHERE i.order_id = $1 AND i.product_id = p.id`, [orderId]);
}

/** Try to take stock again for an EXPIRED order (late payment). Returns false if unavailable. */
export async function retakeStock(tx: Tx, orderId: string): Promise<boolean> {
  const { rows } = await tx.query(
    `SELECT product_id, qty FROM order_items WHERE order_id=$1 ORDER BY product_id`, [orderId]);
  await tx.query('SAVEPOINT retake');
  for (const r of rows) {
    const u = await tx.query(
      `UPDATE products SET on_hand = on_hand - $2 WHERE id=$1 AND on_hand - reserved >= $2`,
      [r.product_id, r.qty]);
    if (u.rowCount === 0) { await tx.query('ROLLBACK TO SAVEPOINT retake'); return false; }
  }
  await tx.query('RELEASE SAVEPOINT retake');
  return true;
}

/** Expire unpaid orders whose reservation TTL has passed; releases their stock. */
export async function expireOverdue(pool: pg.Pool, limit = 500): Promise<number> {
  return withTx(pool, async (tx) => {
    const { rows } = await tx.query(
      `SELECT id FROM orders WHERE status='PENDING_PAYMENT' AND expires_at < now()
       ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED`, [limit]);
    for (const r of rows) {
      const t = await transition(tx, r.id, 'EXPIRED', 'reservation-ttl');
      if (t.changed) { await releaseReservation(tx, r.id); await enqueue(tx, 'order.expired', { orderId: r.id }); }
    }
    return rows.length;
  });
}

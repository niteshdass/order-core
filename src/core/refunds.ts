import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { withTx } from '../db.js';
import { ConflictError, enqueue, hashRequest, idempotent } from './orders.js';

export class RefundRejected extends Error { constructor(m: string) { super(m); this.name = 'RefundRejected'; } }

/**
 * Request a (partial) refund. Serialised per order by the order row lock, so the invariant
 *   sum(non-failed refunds) <= captured amount
 * holds under any concurrency. The provider call happens later, from the outbox.
 */
export async function requestRefund(
  pool: pg.Pool, orderId: string, amountCents: number, idemKey: string,
): Promise<{ replayed: boolean; response: { refundId: string } }> {
  return withTx(pool, (tx) =>
    idempotent(tx, `refund:${orderId}`, idemKey, hashRequest({ orderId, amountCents }), async () => {
      const o = await tx.query(`SELECT status FROM orders WHERE id=$1 FOR UPDATE`, [orderId]);
      if (!['PAID', 'FULFILLED', 'PARTIALLY_REFUNDED'].includes(o.rows[0].status)) {
        throw new RefundRejected(`order not refundable in state ${o.rows[0].status}`);
      }
      const cap = await tx.query(
        `SELECT COALESCE(SUM(amount_cents),0)::bigint AS c FROM ledger_entries
          WHERE order_id=$1 AND account='gateway_clearing' AND ref LIKE 'capture:%'`, [orderId]);
      const ref = await tx.query(
        `SELECT COALESCE(SUM(amount_cents),0)::bigint AS r FROM refunds
          WHERE order_id=$1 AND status <> 'failed'`, [orderId]);
      const refundable = cap.rows[0].c - ref.rows[0].r;
      if (amountCents > refundable) throw new RefundRejected(`exceeds refundable amount ${refundable}`);
      const pay = await tx.query(
        `SELECT provider_ref FROM payments WHERE order_id=$1 AND status='succeeded' LIMIT 1`, [orderId]);
      const id = randomUUID();
      await tx.query(
        `INSERT INTO refunds (id, order_id, amount_cents, status) VALUES ($1,$2,$3,'requested')`,
        [id, orderId, amountCents]);
      await enqueue(tx, 'refund.requested', { refundId: id, orderId, providerRef: pay.rows[0].provider_ref, amountCents });
      return { refundId: id };
    }));
}
export { ConflictError };

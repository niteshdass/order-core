import { timingSafeEqual } from 'node:crypto';
import type pg from 'pg';
import { withTx, type Tx } from '../db.js';
import { MockGateway, sign, type ProviderEvent } from '../gateway/mockGateway.js';
import { paymentCanMove } from './stateMachine.js';
import { commitReservation, enqueue, retakeStock, transition } from './orders.js';
import { postEntry } from './ledger.js';

const PROVIDER = 'mockpay';

/** Start a payment attempt for an order. Several attempts per order are allowed (retries). */
export async function startPayment(pool: pg.Pool, gw: MockGateway, orderId: string): Promise<string> {
  const { rows } = await pool.query(`SELECT total_cents, status FROM orders WHERE id=$1`, [orderId]);
  if (rows[0].status !== 'PENDING_PAYMENT') throw new Error(`order not payable: ${rows[0].status}`);
  const ref = await gw.createIntent(orderId, rows[0].total_cents);
  await pool.query(
    `INSERT INTO payments (order_id, provider, provider_ref, amount_cents, status) VALUES ($1,$2,$3,$4,'pending')`,
    [orderId, PROVIDER, ref, rows[0].total_cents]);
  return ref;
}

export type WebhookOutcome = 'applied' | 'duplicate' | 'ignored' | 'rejected-signature';

/**
 * Webhook handler. Four independent guards, all inside one transaction:
 *  1. signature check;
 *  2. inbox insert (exact-duplicate events are dropped);
 *  3. monotone payment state + explicit order state machine (stale / out-of-order events are no-ops);
 *  4. unique ledger refs (a financial fact can be posted only once, even via a different event).
 * Side effects leave only through the outbox.
 */
export async function handleWebhook(pool: pg.Pool, rawBody: string, signature: string): Promise<WebhookOutcome> {
  const expected = Buffer.from(sign(rawBody));
  const given = Buffer.from(signature);
  if (expected.length !== given.length || !timingSafeEqual(expected, given)) return 'rejected-signature';
  const ev = JSON.parse(rawBody) as ProviderEvent;

  return withTx(pool, async (tx) => {
    const ins = await tx.query(
      `INSERT INTO inbox (provider, event_id) VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING event_id`,
      [PROVIDER, ev.event_id]);
    if (ins.rowCount === 0) return 'duplicate';
    return applyEvent(tx, ev);
  });
}

export async function applyEvent(tx: Tx, ev: ProviderEvent): Promise<WebhookOutcome> {
  if (ev.type === 'refund.succeeded') return applyRefundSucceeded(tx, ev);

  // Lock the order first, then the payment (global lock order: orders -> payments).
  const orderId = ev.payload.order_ref as string;
  const o = await tx.query(`SELECT status FROM orders WHERE id=$1 FOR UPDATE`, [orderId]);
  const orderState = o.rows[0].status as string;
  const { rows } = await tx.query(
    `SELECT id, status FROM payments WHERE provider=$1 AND provider_ref=$2 FOR UPDATE`,
    [PROVIDER, ev.object_ref]);
  if (rows.length === 0) return 'ignored';
  const to = ev.type.split('.')[1]; // processing | succeeded | failed
  if (!paymentCanMove(rows[0].status, to)) return 'ignored';
  await tx.query(`UPDATE payments SET status=$2 WHERE id=$1`, [rows[0].id, to]);

  if (to === 'succeeded') {
    const amount = ev.payload.amount_cents as number;
    await postEntry(tx, orderId, `capture:${ev.object_ref}`, [
      ['gateway_clearing', amount], ['sales_revenue', -amount]]);
    if (orderState === 'PENDING_PAYMENT') {
      await transition(tx, orderId, 'PAID', `payment ${ev.object_ref}`);
      await commitReservation(tx, orderId);
      await enqueue(tx, 'order.paid', { orderId });
    } else if (orderState === 'EXPIRED') {
      // Late success after the reservation expired: revive only if stock can be taken again.
      if (await retakeStock(tx, orderId)) {
        await transition(tx, orderId, 'PAID', `late payment ${ev.object_ref}`);
        await enqueue(tx, 'order.paid', { orderId, late: true });
      } else {
        await transition(tx, orderId, 'CANCELLED', `late payment, no stock ${ev.object_ref}`);
        await enqueue(tx, 'refund.required', { orderId, providerRef: ev.object_ref, amount, reason: 'late-no-stock' });
      }
    } else {
      // Already paid by another attempt, or cancelled: money was captured twice -> refund this attempt.
      await enqueue(tx, 'refund.required', { orderId, providerRef: ev.object_ref, amount, reason: 'duplicate-attempt' });
    }
  }
  return 'applied';
}

async function applyRefundSucceeded(tx: Tx, ev: ProviderEvent): Promise<WebhookOutcome> {
  const refundId = ev.object_ref;
  const { rows } = await tx.query(`SELECT order_id, amount_cents, status FROM refunds WHERE id=$1`, [refundId]);
  if (rows.length === 0) return 'ignored';
  const orderId = rows[0].order_id;
  await tx.query(`SELECT 1 FROM orders WHERE id=$1 FOR UPDATE`, [orderId]);
  const r = await tx.query(`SELECT status FROM refunds WHERE id=$1 FOR UPDATE`, [refundId]);
  if (r.rows[0].status === 'succeeded') return 'ignored';
  await tx.query(`UPDATE refunds SET status='succeeded' WHERE id=$1`, [refundId]);
  const amt = rows[0].amount_cents as number;
  await postEntry(tx, orderId, `refund:${refundId}`, [['sales_revenue', amt], ['gateway_clearing', -amt]]);
  const bal = await tx.query(
    `SELECT COALESCE(SUM(amount_cents),0)::bigint AS b FROM ledger_entries
      WHERE order_id=$1 AND account='gateway_clearing'`, [orderId]);
  await transition(tx, orderId, bal.rows[0].b === 0 ? 'REFUNDED' : 'PARTIALLY_REFUNDED', `refund ${refundId}`);
  return 'applied';
}

import { createHmac, randomUUID } from 'node:crypto';
import type pg from 'pg';

export const WEBHOOK_SECRET = 'whsec_test_only';

export interface ProviderEvent {
  event_id: string;
  type: 'payment.processing' | 'payment.succeeded' | 'payment.failed' | 'refund.succeeded';
  object_ref: string;           // payment provider_ref or refund_ref
  payload: Record<string, any>; // amount, order_ref, provider_ref, ...
}

export function sign(body: string): string {
  return createHmac('sha256', WEBHOOK_SECRET).update(body).digest('hex');
}

/** A minimal stand-in for a payment provider. Its state lives in schema gw (outside "our" system). */
export class MockGateway {
  constructor(private pool: pg.Pool) {}

  private async emit(type: ProviderEvent['type'], objectRef: string, payload: Record<string, any>) {
    const ev: ProviderEvent = { event_id: 'evt_' + randomUUID(), type, object_ref: objectRef, payload };
    await this.pool.query(`INSERT INTO gw.events (event_id, type, object_ref, payload) VALUES ($1,$2,$3,$4)`,
      [ev.event_id, type, objectRef, JSON.stringify(payload)]);
    return ev;
  }

  async createIntent(orderRef: string, amountCents: number): Promise<string> {
    const ref = 'pi_' + randomUUID().replace(/-/g, '').slice(0, 20);
    await this.pool.query(
      `INSERT INTO gw.payments (provider_ref, order_ref, amount_cents, status, updated_seq)
       VALUES ($1,$2,$3,'pending', nextval('gw.events_seq_seq'))`, [ref, orderRef, amountCents]);
    return ref;
  }

  /** Customer completes payment. Emits processing then a terminal event (in that true order). */
  async settle(ref: string, outcome: 'succeeded' | 'failed'): Promise<ProviderEvent[]> {
    const { rows } = await this.pool.query(
      `UPDATE gw.payments SET status=$2, updated_seq=nextval('gw.events_seq_seq') WHERE provider_ref=$1
       RETURNING order_ref, amount_cents`, [ref, outcome]);
    const p = { provider_ref: ref, order_ref: rows[0].order_ref, amount_cents: rows[0].amount_cents };
    const e1 = await this.emit('payment.processing', ref, p);
    const e2 = await this.emit(outcome === 'succeeded' ? 'payment.succeeded' : 'payment.failed', ref, p);
    return [e1, e2];
  }

  async refund(refundRef: string, providerRef: string, amountCents: number): Promise<ProviderEvent> {
    await this.pool.query(
      `INSERT INTO gw.refunds (refund_ref, provider_ref, amount_cents, status) VALUES ($1,$2,$3,'succeeded')
       ON CONFLICT (refund_ref) DO NOTHING`, [refundRef, providerRef, amountCents]);
    return this.emit('refund.succeeded', refundRef,
      { refund_ref: refundRef, provider_ref: providerRef, amount_cents: amountCents });
  }

  /** "List payments" API used by reconciliation. */
  async listPayments(): Promise<{ provider_ref: string; order_ref: string; amount_cents: number; status: string }[]> {
    const { rows } = await this.pool.query(`SELECT provider_ref, order_ref, amount_cents, status FROM gw.payments`);
    return rows;
  }
}

import type pg from 'pg';
import { withTx } from '../db.js';
import type { MockGateway, ProviderEvent } from '../gateway/mockGateway.js';
import { applyEvent } from './payments.js';

/**
 * Reconciliation: compare the provider's view of every payment with ours and repair drift by
 * synthesising the missing event and feeding it through the SAME guarded handler. Because the
 * handler is idempotent at three levels, a real event that arrives after the repair is harmless.
 */
export async function reconcile(pool: pg.Pool, gw: MockGateway): Promise<{ checked: number; repaired: number }> {
  const remote = await gw.listPayments();
  const { rows: local } = await pool.query(`SELECT provider_ref, status FROM payments`);
  const localStatus = new Map(local.map((r) => [r.provider_ref, r.status]));
  let repaired = 0;
  for (const p of remote) {
    const mine = localStatus.get(p.provider_ref);
    if (mine === undefined || mine === p.status) continue;
    if (p.status !== 'succeeded' && p.status !== 'failed') continue;
    const ev: ProviderEvent = {
      event_id: `recon:${p.provider_ref}:${p.status}`,
      type: p.status === 'succeeded' ? 'payment.succeeded' : 'payment.failed',
      object_ref: p.provider_ref,
      payload: { provider_ref: p.provider_ref, order_ref: p.order_ref, amount_cents: p.amount_cents },
    };
    const out = await withTx(pool, async (tx) => {
      const ins = await tx.query(
        `INSERT INTO inbox (provider, event_id) VALUES ('mockpay',$1) ON CONFLICT DO NOTHING RETURNING 1`, [ev.event_id]);
      if (ins.rowCount === 0) return 'duplicate';
      return applyEvent(tx, ev);
    });
    if (out === 'applied') repaired++;
  }
  return { checked: remote.length, repaired };
}

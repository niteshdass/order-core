import type { Tx } from '../db.js';

/**
 * Post one balanced financial fact. Each leg is a row; legs must sum to zero.
 * UNIQUE(ref, account) makes the post idempotent: re-posting the same fact is a no-op.
 * Returns true if the fact was newly recorded.
 */
export async function postEntry(
  tx: Tx, orderId: string, ref: string, legs: [account: string, amountCents: number][],
): Promise<boolean> {
  const sum = legs.reduce((s, [, a]) => s + a, 0);
  if (sum !== 0) throw new Error(`unbalanced entry ${ref}: ${sum}`);
  let inserted = 0;
  for (const [account, amount] of legs) {
    const r = await tx.query(
      `INSERT INTO ledger_entries (order_id, ref, account, amount_cents) VALUES ($1,$2,$3,$4)
       ON CONFLICT (ref, account) DO NOTHING`, [orderId, ref, account, amount]);
    inserted += r.rowCount ?? 0;
  }
  if (inserted !== 0 && inserted !== legs.length) throw new Error(`partially posted entry ${ref}`);
  return inserted === legs.length;
}

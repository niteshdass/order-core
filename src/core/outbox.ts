import type pg from 'pg';
import { withTx } from '../db.js';

export class SimulatedCrash extends Error { constructor() { super('simulated crash'); this.name = 'SimulatedCrash'; } }

/**
 * Outbox relay: claim unpublished rows (SKIP LOCKED lets several relays run), publish each to the
 * broker, then mark them published. Publishing happens on a different connection, i.e. outside the
 * claim transaction - exactly like a real broker. A crash after publishing but before the mark
 * makes the row be published again later: delivery is at-least-once, never at-most-once.
 */
export async function relayOnce(
  pool: pg.Pool, opts: { batch?: number; crashAfterPublishProb?: number; rand?: () => number } = {},
): Promise<{ published: number; crashed: boolean }> {
  const rand = opts.rand ?? Math.random;
  let published = 0;
  try {
    await withTx(pool, async (tx) => {
      const { rows } = await tx.query(
        `SELECT id, message_id, topic, payload FROM outbox WHERE published_at IS NULL
         ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, [opts.batch ?? 100]);
      // Fault injection: with probability p the relay process dies after publishing a random
      // number of the claimed messages and before their claim transaction commits.
      const crashAt = rows.length > 0 && rand() < (opts.crashAfterPublishProb ?? 0)
        ? Math.floor(rand() * rows.length) : -1;
      for (let i = 0; i < rows.length; i++) {
        const m = rows[i];
        await pool.query(`INSERT INTO ext.broker (message_id, topic, payload) VALUES ($1,$2,$3)`,
          [m.message_id, m.topic, JSON.stringify(m.payload)]);   // the "network call"
        published++;
        if (i === crashAt) throw new SimulatedCrash();
        await tx.query(`UPDATE outbox SET published_at = now() WHERE id=$1`, [m.id]);
      }
    });
    return { published, crashed: false };
  } catch (e) {
    if (e instanceof SimulatedCrash) return { published, crashed: true };
    throw e;
  }
}

/** Idempotent consumer: a message id is processed at most once; side effects happen exactly once. */
export async function consumeAll(
  pool: pg.Pool, handle: (topic: string, payload: any) => Promise<void>, fromId = 0,
): Promise<number> {
  const { rows } = await pool.query(
    `SELECT id, message_id, topic, payload FROM ext.broker WHERE id > $1 ORDER BY id`, [fromId]);
  let last = fromId;
  for (const m of rows) {
    await withTx(pool, async (tx) => {
      const ins = await tx.query(
        `INSERT INTO ext.consumer_processed (message_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING 1`,
        [m.message_id]);
      if (ins.rowCount === 1 && m.topic === 'order.paid') {
        await tx.query(`INSERT INTO ext.side_effects (order_id, kind) VALUES ($1,'confirmation-email')`,
          [m.payload.orderId]);
      }
    });
    if (m.topic !== 'order.paid') await handle(m.topic, m.payload);
    last = m.id;
  }
  return last;
}

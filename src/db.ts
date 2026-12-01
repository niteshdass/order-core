import pg from 'pg';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

// BIGINT -> number (all amounts in this project stay far below 2^53).
pg.types.setTypeParser(20, (v) => Number(v));

export type Tx = pg.PoolClient;

export function makePool(max = 50): pg.Pool {
  return new pg.Pool({
    host: process.env.PGHOST ?? 'localhost',
    user: process.env.PGUSER ?? 'postgres',
    database: process.env.PGDATABASE ?? 'orders',
    max,
    options: '-c search_path=app',
  });
}

const RETRYABLE = new Set(['40001', '40P01']); // serialization failure, deadlock

/** Run fn inside a transaction; retry on serialization failures and deadlocks. */
export async function withTx<T>(
  pool: pg.Pool,
  fn: (tx: Tx) => Promise<T>,
  opts: { isolation?: 'READ COMMITTED' | 'REPEATABLE READ' | 'SERIALIZABLE'; retries?: number } = {},
): Promise<T> {
  const retries = opts.retries ?? 10;
  for (let attempt = 0; ; attempt++) {
    const c = await pool.connect();
    try {
      await c.query(`BEGIN ISOLATION LEVEL ${opts.isolation ?? 'READ COMMITTED'}`);
      const out = await fn(c);
      await c.query('COMMIT');
      return out;
    } catch (e: any) {
      await c.query('ROLLBACK').catch(() => {});
      if (RETRYABLE.has(e?.code) && attempt < retries) {
        await new Promise((r) => setTimeout(r, Math.random() * 5 * (attempt + 1)));
        continue;
      }
      throw e;
    } finally {
      c.release();
    }
  }
}

export async function resetSchema(pool: pg.Pool): Promise<void> {
  const here = dirname(fileURLToPath(import.meta.url));
  const sql = readFileSync(join(here, 'schema.sql'), 'utf8');
  await pool.query(sql);
}

import { makePool } from '../src/db.js';
import { env, save } from './lib.js';
import { e1Oversell, e2Duplicates, e3Webhooks, e4Crash, e5Refunds, e6Reconcile, e7Overhead } from './experiments.js';

const RUNS = Number(process.env.RUNS ?? 10);
const SCALE = Number(process.env.SCALE ?? 1);       // 0.1 for a quick smoke run
const only = process.env.ONLY?.split(',');
const want = (k: string) => !only || only.includes(k);
const pool = makePool(50);
const pg = (await pool.query(`SELECT version() v, current_setting('max_connections') mc`)).rows[0];
const meta = { ...env(), postgres: pg.v.split(' ').slice(0, 2).join(' '), poolSize: 50, runs: RUNS, scale: SCALE, startedAt: new Date().toISOString() };
const S = (x: number) => Math.max(1, Math.round(x * SCALE));
const log = (name: string, r: any) => console.log(name, JSON.stringify(r));

async function series<T>(name: string, fn: (run: number) => Promise<T>) {
  const out: T[] = [];
  for (let i = 0; i < RUNS; i++) { const r = await fn(i); out.push(r); log(`${name}#${i}`, r); }
  return out;
}

if (want('e1')) {
  const res: any = {};
  for (const [stock, buyers] of [[100, 500], [1, 200]]) {
    for (const v of ['naive', 'locked', 'conditional', 'full'] as const) {
      res[`${v}_s${stock}_b${buyers}`] = await series(`E1 ${v} s=${stock}`, () => e1Oversell(pool, v, stock, S(buyers), 200));
    }
  }
  save('e1_oversell', { meta, res });
}
if (want('e2')) {
  const res: any = {};
  for (const v of ['naive', 'idempotent'] as const) res[v] = await series(`E2 ${v}`, (i) => e2Duplicates(pool, v, S(200), 3, 1000 + i));
  save('e2_duplicates', { meta, res });
}
if (want('e3')) {
  const res: any = {};
  for (const v of ['naive', 'guarded'] as const) res[v] = await series(`E3 ${v}`, (i) => e3Webhooks(pool, v, S(300), 2000 + i));
  save('e3_webhooks', { meta, res });
}
if (want('e4')) {
  const res: any = {};
  for (const v of ['dual-write', 'outbox'] as const) res[v] = await series(`E4 ${v}`, (i) => e4Crash(pool, v, S(1000), 0.1, 3000 + i));
  save('e4_crash', { meta, res });
}
if (want('e5')) {
  const res: any = {};
  for (const v of ['naive', 'guarded'] as const) res[v] = await series(`E5 ${v}`, () => e5Refunds(pool, v, S(200), 5, 3000));
  save('e5_refunds', { meta, res });
}
if (want('e6')) {
  const res: any = {};
  for (const d of [0.05, 0.2]) res[`drop${d}`] = await series(`E6 drop=${d}`, (i) => e6Reconcile(pool, S(500), d, 4000 + i));
  save('e6_reconcile', { meta, res });
}
if (want('e7')) {
  const res: any = {};
  for (const v of ['naive', 'locked', 'conditional', 'full'] as const) res[v] = await series(`E7 ${v}`, () => e7Overhead(pool, v, S(2000), 20));
  save('e7_overhead', { meta, res });
}
await pool.end();

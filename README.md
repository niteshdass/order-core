# order-core

Reference implementation and fault-injection experiments for the paper
**"Order Systems That Do Not Lose Money: A Reference Design and Fault-Injection Evaluation of Consistency Patterns on a Single Relational Database"** (Nitesh Das, 2026).

`order-core` shows how to build a complete order life cycle (checkout, stock reservation, payment,
fulfilment, partial refunds) that stays correct under concurrent requests, client retries,
duplicated and reordered webhooks, crashes and lost webhooks, using only one PostgreSQL database.

## What is inside

| Path | Contents |
| --- | --- |
| `src/schema.sql` | Schema: orders, idempotency keys, payments, inbox, outbox, refunds, double-entry ledger |
| `src/core/stateMachine.ts` | Order state machine and monotone payment-attempt states |
| `src/core/orders.ts` | Transactional idempotency keys, conditional stock reservation, TTL expiry |
| `src/core/payments.ts` | Guarded webhook handler (signature, inbox, state machine, unique ledger refs) |
| `src/core/outbox.ts` | Transactional outbox relay and idempotent consumer |
| `src/core/refunds.ts` | Concurrency-safe partial refunds |
| `src/core/ledger.ts` | Balanced, append-only, idempotent ledger posting |
| `src/core/reconcile.ts` | Reconciliation against the provider through the same guarded handler |
| `src/gateway/mockGateway.ts` | Simulated payment provider (signed, at-least-once events) |
| `src/naive/naive.ts` | Naive baselines used for comparison |
| `tests/functional.ts` | 15 functional checks over the whole life cycle |
| `experiments/` | Experiments E1-E7, harness and summariser |
| `results/` | Raw per-run results (JSON) and `summary.json` from the paper's run |

## Running

Requirements: Node.js 22 and a local PostgreSQL 16 with a database named `orders`
(connection via `PGHOST`, `PGUSER`, `PGDATABASE`; defaults `localhost`, `postgres`, `orders`).
Raise `max_connections` above 50 for the experiments.

```bash
npm install
npm run typecheck
npm test                       # functional checks
npm run experiments            # E1-E7, 10 runs each (RUNS=, SCALE=, ONLY=e1,e3 to customise)
npx tsx experiments/summarize.ts
```

**Warning:** the schema script drops and recreates the schemas `app`, `gw` and `ext`.
Use a dedicated database.

## Results (10 runs each, 2 vCPU / 8 GB, PostgreSQL 16.15)

| Experiment | Naive baseline | Reference design |
| --- | --- | --- |
| E1 Overselling (500 buyers, stock 100) | 48.9 units oversold per run | 0 |
| E2 Duplicate submissions (200 x 3) | 400 duplicate orders | 0 |
| E3 Duplicate + reordered webhooks (300 orders) | 54% wrong final state, 452 duplicate captures | 0 |
| E4 Crash after commit (1000 events, p=0.1) | 95.1 events lost | 0 lost, duplicates absorbed |
| E5 Concurrent refunds (200 orders x 5) | 99% of orders over-refunded | 0 |
| E6 Lost webhooks (5% / 20%) | - | all drift repaired |
| E7 Overhead, no contention | p50 3.7 ms | p50 9.9 ms |

## Licence

MIT - see `LICENSE`.

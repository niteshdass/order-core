-- order-core reference schema (PostgreSQL 16)
DROP SCHEMA IF EXISTS app CASCADE;
DROP SCHEMA IF EXISTS gw CASCADE;
DROP SCHEMA IF EXISTS ext CASCADE;
CREATE SCHEMA app;
CREATE SCHEMA gw;   -- simulated payment provider (outside our system boundary)
CREATE SCHEMA ext;  -- simulated message broker + downstream consumer

SET search_path TO app;

CREATE TABLE products (
  id            bigint PRIMARY KEY,
  sku           text NOT NULL UNIQUE,
  price_cents   bigint NOT NULL CHECK (price_cents >= 0),
  on_hand       int    NOT NULL CHECK (on_hand >= 0),
  reserved      int    NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  CONSTRAINT reserved_le_on_hand CHECK (reserved <= on_hand)
);

-- Naive baselines use a single "stock" column, like most tutorials.
CREATE TABLE naive_products (
  id bigint PRIMARY KEY,
  stock int NOT NULL          -- deliberately no CHECK: naive code relies on app-level checks
);

CREATE TABLE orders (
  id           uuid PRIMARY KEY,
  customer_id  text NOT NULL,
  status       text NOT NULL,
  total_cents  bigint NOT NULL CHECK (total_cents >= 0),
  currency     text NOT NULL DEFAULT 'USD',
  version      int  NOT NULL DEFAULT 0,
  expires_at   timestamptz NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
  order_id    uuid   NOT NULL REFERENCES orders(id),
  product_id  bigint NOT NULL REFERENCES products(id),
  qty         int    NOT NULL CHECK (qty > 0),
  unit_price_cents bigint NOT NULL,
  PRIMARY KEY (order_id, product_id)
);

-- Append-only audit trail of every accepted state transition.
CREATE TABLE order_transitions (
  id         bigserial PRIMARY KEY,
  order_id   uuid NOT NULL REFERENCES orders(id),
  from_state text,
  to_state   text NOT NULL,
  cause      text NOT NULL,
  at         timestamptz NOT NULL DEFAULT now()
);

-- Idempotency keys for client-facing commands.
CREATE TABLE idempotency_keys (
  scope        text NOT NULL,
  key          text NOT NULL,
  request_hash text NOT NULL,
  response     jsonb,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, key)
);

CREATE TABLE payments (
  id            bigserial PRIMARY KEY,
  order_id      uuid NOT NULL REFERENCES orders(id),
  provider      text NOT NULL,
  provider_ref  text NOT NULL,
  amount_cents  bigint NOT NULL,
  status        text NOT NULL,          -- pending | processing | succeeded | failed
  UNIQUE (provider, provider_ref)
);

-- Inbox: one row per provider event ever applied (webhook de-duplication).
CREATE TABLE inbox (
  provider    text NOT NULL,
  event_id    text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (provider, event_id)
);

-- Transactional outbox.
CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  message_id   uuid NOT NULL UNIQUE,
  topic        text NOT NULL,
  payload      jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE refunds (
  id            uuid PRIMARY KEY,
  order_id      uuid NOT NULL REFERENCES orders(id),
  amount_cents  bigint NOT NULL CHECK (amount_cents > 0),
  status        text NOT NULL,          -- requested | succeeded | failed
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- Double-entry, append-only ledger. Every financial fact is two rows summing to zero.
-- (ref, account) is unique, so re-applying the same fact is impossible.
CREATE TABLE ledger_entries (
  id           bigserial PRIMARY KEY,
  order_id     uuid NOT NULL,
  ref          text NOT NULL,
  account      text NOT NULL,
  amount_cents bigint NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  UNIQUE (ref, account)
);

-- Naive baseline tables (common tutorial designs).
CREATE TABLE naive_orders (
  id uuid PRIMARY KEY,
  request_id text,          -- recorded only to measure duplicates; NOT used for de-duplication
  status text NOT NULL,
  total_cents bigint NOT NULL
);
CREATE TABLE naive_ledger (
  id bigserial PRIMARY KEY, order_id uuid NOT NULL, kind text NOT NULL, amount_cents bigint NOT NULL
);
CREATE TABLE naive_refunds (
  id bigserial PRIMARY KEY, order_id uuid NOT NULL, amount_cents bigint NOT NULL
);

-- ===== Simulated payment provider =====
CREATE TABLE gw.payments (
  provider_ref text PRIMARY KEY,
  order_ref    text NOT NULL,
  amount_cents bigint NOT NULL,
  status       text NOT NULL,
  updated_seq  bigint NOT NULL
);
CREATE TABLE gw.refunds (
  refund_ref   text PRIMARY KEY,
  provider_ref text NOT NULL,
  amount_cents bigint NOT NULL,
  status       text NOT NULL
);
CREATE TABLE gw.events (
  seq        bigserial PRIMARY KEY,
  event_id   text NOT NULL UNIQUE,
  type       text NOT NULL,
  object_ref text NOT NULL,
  payload    jsonb NOT NULL
);

-- ===== Simulated broker and downstream consumer =====
CREATE TABLE ext.broker (
  id          bigserial PRIMARY KEY,
  message_id  uuid NOT NULL,
  topic       text NOT NULL,
  payload     jsonb NOT NULL
);
CREATE TABLE ext.consumer_processed (
  message_id uuid PRIMARY KEY
);
CREATE TABLE ext.side_effects (       -- e.g. "confirmation e-mail sent"
  id bigserial PRIMARY KEY,
  order_id uuid NOT NULL,
  kind text NOT NULL
);

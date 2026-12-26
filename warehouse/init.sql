CREATE SCHEMA raw;

-- Every valid order event, once. The primary key is what removes duplicates.
CREATE TABLE raw.order_events (
  event_id         BIGINT PRIMARY KEY,
  order_id         UUID NOT NULL,
  event_type       TEXT NOT NULL,
  occurred_at      TIMESTAMPTZ NOT NULL,
  user_id          UUID NOT NULL,
  store_id         INTEGER NOT NULL,
  total_paise      BIGINT NOT NULL,
  items            JSONB,
  kafka_partition  INTEGER NOT NULL,
  kafka_offset     BIGINT NOT NULL,
  loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX order_events_by_order ON raw.order_events (order_id);
CREATE INDEX order_events_by_load ON raw.order_events (loaded_at);

-- Messages that failed a check, kept as they arrived with the reason.
CREATE TABLE raw.rejected_events (
  kafka_partition  INTEGER NOT NULL,
  kafka_offset     BIGINT NOT NULL,
  reason           TEXT NOT NULL,
  message          TEXT,
  loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (kafka_partition, kafka_offset)
);

-- Spark writes here first, then one transaction moves the rows on.
-- UNLOGGED is faster, and losing these rows in a crash is fine: Spark reads
-- the same batch from Kafka again.
CREATE UNLOGGED TABLE raw.incoming_events (
  event_id BIGINT, order_id TEXT, event_type TEXT, occurred_at TIMESTAMPTZ, user_id TEXT,
  store_id INTEGER, total_paise BIGINT, items TEXT, kafka_partition INTEGER, kafka_offset BIGINT
);
CREATE UNLOGGED TABLE raw.incoming_rejects (
  kafka_partition INTEGER, kafka_offset BIGINT, reason TEXT, message TEXT
);

-- One row per Spark batch.
CREATE TABLE raw.load_batches (
  id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  received    INTEGER NOT NULL,
  added       INTEGER NOT NULL,
  duplicates  INTEGER NOT NULL,
  rejected    INTEGER NOT NULL,
  loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Copied from the shop's database by Airflow.
CREATE TABLE raw.stores (
  id INTEGER PRIMARY KEY, name TEXT NOT NULL, copied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE raw.products (
  id INTEGER PRIMARY KEY, name TEXT NOT NULL, unit TEXT NOT NULL, category TEXT NOT NULL,
  price_paise INTEGER NOT NULL, copied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The result of each comparison between the shop and the warehouse.
CREATE TABLE raw.reconciliations (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  up_to         TIMESTAMPTZ NOT NULL,
  measure       TEXT NOT NULL,
  in_shop       NUMERIC NOT NULL,
  in_warehouse  NUMERIC NOT NULL,
  checked_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

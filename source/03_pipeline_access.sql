-- What the pipeline needs in the shop's database: a login that can read the
-- shop's tables but not change them, and one small table to remember its place.
CREATE ROLE pipeline LOGIN PASSWORD 'pipeline';
GRANT USAGE ON SCHEMA public TO pipeline;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pipeline;

-- Lets the relay see when other sessions' transactions began.
GRANT pg_read_all_stats TO pipeline;

CREATE SCHEMA pipeline AUTHORIZATION pipeline;
CREATE TABLE pipeline.relay_cursor (
  name           TEXT PRIMARY KEY,
  last_event_at  TIMESTAMPTZ NOT NULL,
  last_event_id  BIGINT NOT NULL,
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE pipeline.relay_cursor OWNER TO pipeline;

CREATE INDEX IF NOT EXISTS events_by_time ON order_events (created_at, id);

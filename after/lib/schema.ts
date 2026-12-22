const ident = /^[a-z_][a-z0-9_]*$/;

export function assertIdent(s: string): string {
  if (!ident.test(s)) throw new Error(`unsafe SQL identifier: ${s}`);
  return s;
}

/**
 * Outbox + inbox for one service schema.
 *
 * outbox: written in the same transaction as the business change, so "state changed" and
 * "event will be published" commit or roll back together. The relay publishes rows and stamps
 * published_at. The partial index keeps the relay's scan cheap however big the table gets.
 *
 * inbox: one row per (consumer, event) processed. Inserted in the same transaction as the
 * consumer's side effects; a duplicate delivery hits the primary key and does nothing.
 */
export function messagingSchema(schemaName: string): string {
  const s = assertIdent(schemaName);
  return /* sql */ `
CREATE SCHEMA IF NOT EXISTS ${s};

CREATE TABLE IF NOT EXISTS ${s}.outbox (
  id           bigserial PRIMARY KEY,
  event_id     uuid NOT NULL UNIQUE,
  topic        text NOT NULL,
  key          text NOT NULL,
  type         text NOT NULL,
  payload      jsonb NOT NULL,
  headers      jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON ${s}.outbox (id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_published_at_idx ON ${s}.outbox (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS ${s}.inbox (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  topic        text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS inbox_processed_at_idx ON ${s}.inbox (processed_at);

-- Wake the relay as soon as a transaction that wrote to the outbox commits (NOTIFY is delivered on commit).
CREATE OR REPLACE FUNCTION ${s}.outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('outbox_${s}', '');
  RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER outbox_notify AFTER INSERT ON ${s}.outbox
  FOR EACH STATEMENT EXECUTE FUNCTION ${s}.outbox_notify();
`;
}

-- Dead letter queue for events that failed decoding or processing (#306).
-- The raw event is kept so a retry can decode and apply it again; rows whose
-- retry budget is exhausted stay with dead_at set for inspection.
CREATE TABLE event_dlq (
    id                 BIGSERIAL PRIMARY KEY,
    event_id           TEXT NOT NULL UNIQUE,
    contract           TEXT NOT NULL,
    ledger             BIGINT NOT NULL,
    closed_at          TIMESTAMPTZ,
    tx_hash            TEXT NOT NULL DEFAULT '',
    topics_xdr         TEXT[] NOT NULL,
    value_xdr          TEXT NOT NULL DEFAULT '',
    protocol_version   TEXT,
    last_error         TEXT NOT NULL,
    attempts           INTEGER NOT NULL CHECK (attempts > 0),
    first_failed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_failed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    next_retry_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    dead_at            TIMESTAMPTZ
);
CREATE INDEX event_dlq_due ON event_dlq (next_retry_at, id) WHERE dead_at IS NULL;
CREATE INDEX event_dlq_ledger ON event_dlq (ledger DESC, id DESC);

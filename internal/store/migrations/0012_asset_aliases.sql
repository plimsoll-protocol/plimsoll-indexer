-- Asset succession: the coverage ledger's asset_aliased event (old, new)
-- registers new as the successor of the deprecated asset old
-- (plimsoll-contracts#80). An asset has at most one successor, so old_sac is
-- the key and a later alias replaces the earlier one.
--
-- event_id is the event the row reflects. RPC event ids are zero-padded, so
-- comparing them byte-wise ("C" collation) is chain order: a replayed older
-- event never overwrites a newer alias, and re-ingesting the same event is a
-- no-op.
CREATE TABLE asset_aliases (
    old_sac        TEXT PRIMARY KEY,
    new_sac        TEXT NOT NULL,
    aliased_ledger BIGINT NOT NULL,
    aliased_at     TIMESTAMPTZ NOT NULL,
    tx_hash        TEXT NOT NULL DEFAULT '',
    event_id       TEXT NOT NULL
);

-- GET /v1/assets/{sac}/succession lists the assets that point at an asset as
-- well as the one it points at.
CREATE INDEX asset_aliases_new_sac ON asset_aliases (new_sac);

-- Asset freezes: the coverage ledger halts new reports for a deprecated or
-- migrated asset with asset_frozen and lifts the halt with asset_unfrozen
-- (plimsoll-contracts#240). One row per asset holds its current state.
--
-- frozen_ledger, frozen_at and frozen_tx_hash describe the freeze that is in
-- force: a second asset_frozen while the asset is already frozen updates the
-- reason and admin but keeps when the freeze began. They are NULL for an asset
-- that was only ever unfrozen. unfrozen_ledger and unfrozen_at record the most
-- recent lift.
--
-- event_id is the event the row reflects; byte-wise ("C" collation) id order
-- is chain order, so an older event replayed later does not win.
CREATE TABLE asset_freezes (
    sac             TEXT PRIMARY KEY,
    frozen          BOOLEAN NOT NULL,
    reason          TEXT,
    frozen_by       TEXT,
    frozen_ledger   BIGINT,
    frozen_at       TIMESTAMPTZ,
    frozen_tx_hash  TEXT,
    unfrozen_ledger BIGINT,
    unfrozen_at     TIMESTAMPTZ,
    event_id        TEXT NOT NULL,
    CHECK (NOT frozen OR (frozen_ledger IS NOT NULL AND frozen_at IS NOT NULL))
);

-- GET /v1/assets/frozen pages the frozen assets, most recently frozen first.
CREATE INDEX asset_freezes_frozen
    ON asset_freezes (frozen_ledger DESC, sac)
    WHERE frozen;

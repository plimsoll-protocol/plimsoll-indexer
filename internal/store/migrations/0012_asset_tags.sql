-- Asset tags: category labels the coverage ledger attaches to an asset
-- (plimsoll-contracts#251), such as stablecoin or commodity. Each
-- asset_tags_updated event carries the asset's whole tag set, so one row per
-- asset holds the current set, sorted and without duplicates. An event that
-- clears every tag leaves the row with an empty array, which keeps the
-- ordering guard for later replays.
--
-- event_id is the event the row reflects; byte-wise ("C" collation) id order
-- is chain order, so an older event replayed later does not win.
CREATE TABLE asset_tags (
    sac            TEXT PRIMARY KEY,
    tags           TEXT[] NOT NULL DEFAULT '{}',
    updated_ledger BIGINT NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL,
    event_id       TEXT NOT NULL
);

-- GET /v1/tags/{tag}/assets asks which assets carry a tag: tags @> ARRAY[tag]
-- is answered from this index rather than by scanning every asset.
CREATE INDEX asset_tags_tags ON asset_tags USING GIN (tags);

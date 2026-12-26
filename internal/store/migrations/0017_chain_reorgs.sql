-- #363: detecting a chain that no longer agrees with what was indexed.
--
-- Ledger hashes seen while ingesting. A ledger whose hash later differs was
-- replaced, and everything stored after the newest checkpoint that still
-- matches came from the replaced chain.
CREATE TABLE ledger_checkpoints (
    ledger      BIGINT PRIMARY KEY,
    hash        TEXT NOT NULL,
    closed_at   TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per rollback, written in the transaction that did it.
CREATE TABLE chain_reorgs (
    id                BIGSERIAL PRIMARY KEY,
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    ancestor_ledger   BIGINT NOT NULL,
    checkpoint_ledger BIGINT NOT NULL,
    old_hash          TEXT NOT NULL,
    new_hash          TEXT NOT NULL,
    raw_events        BIGINT NOT NULL,
    assets            BIGINT NOT NULL,
    supply_snapshots  BIGINT NOT NULL,
    reserve_reports   BIGINT NOT NULL
);

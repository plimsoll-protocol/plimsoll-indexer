-- Dispute bonds (#271). A disputer locks a bond when opening a dispute; the
-- bond is released or forfeited when the dispute is resolved. The event layout
-- is provisional until plimsoll-contracts#279 settles it.
CREATE TABLE dispute_bonds (
    id                BIGSERIAL PRIMARY KEY,
    locked_event_id   TEXT NOT NULL UNIQUE,
    sac               TEXT NOT NULL,
    report_as_of      TIMESTAMPTZ NOT NULL,
    disputer          TEXT NOT NULL,
    amount            NUMERIC(40, 0) NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('locked', 'released', 'forfeited')),
    locked_ledger     BIGINT NOT NULL,
    locked_at         TIMESTAMPTZ NOT NULL,
    locked_tx_hash    TEXT NOT NULL DEFAULT '',
    released_event_id TEXT,
    released_ledger   BIGINT,
    released_at       TIMESTAMPTZ,
    released_tx_hash  TEXT,
    released_amount   NUMERIC(40, 0)
);

-- One open bond per (asset, report, disputer). Replaying a lock event is
-- ignored instead of opening a second bond.
CREATE UNIQUE INDEX dispute_bonds_one_open
    ON dispute_bonds (sac, report_as_of, disputer) WHERE status = 'locked';
CREATE INDEX dispute_bonds_sac ON dispute_bonds (sac, locked_at DESC, id DESC);
CREATE INDEX dispute_bonds_disputer ON dispute_bonds (disputer, locked_at DESC, id DESC);

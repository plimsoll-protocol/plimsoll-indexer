-- Excess coverage over an asset's configured floor, captured as it happens
-- (#273).
--
-- The coverage ledger publishes no surplus event: it emits asset_listed,
-- supply_posted, reserve_posted and the provisional group events, and nothing
-- else. Surplus is therefore derived here, in the same transaction as the
-- events that moved it, from the asset's coverage and the floor its active
-- groups require of it (#272). Deriving it at capture time rather than at read
-- time is what makes the history queryable: a later supply post overwrites the
-- figures a surplus was computed from, so a read-time calculation could only
-- ever answer "now".
--
-- One row per (asset, event): event_id is the newest event in the batch that
-- moved the asset, so replaying a page inserts nothing new.
CREATE TABLE surplus_distributions (
    sac            TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    -- The group whose policy set the binding floor. An asset in several
    -- groups must satisfy all of them, so this is the strictest one.
    group_id       TEXT NOT NULL,
    coverage_bps   BIGINT NOT NULL,
    floor_bps      BIGINT NOT NULL,
    -- coverage_bps - floor_bps. Always > 0: rows are only written for an
    -- asset that is actually in surplus.
    surplus_bps    BIGINT NOT NULL,
    -- Reserves beyond what the floor requires, in the asset's own units.
    surplus_amount NUMERIC(40, 0) NOT NULL,
    supply_amount  NUMERIC(40, 0) NOT NULL,
    reserve_amount NUMERIC(40, 0) NOT NULL,
    -- Tier and as_of of the report the coverage figure came from.
    tier           SMALLINT NOT NULL,
    as_of          TIMESTAMPTZ NOT NULL,
    ledger         BIGINT NOT NULL,
    closed_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (sac, event_id)
);

CREATE INDEX surplus_distributions_sac_ledger
    ON surplus_distributions (sac, ledger DESC, event_id DESC);

-- Reading one group's surplus across its members is the distribution view.
CREATE INDEX surplus_distributions_group_ledger
    ON surplus_distributions (group_id, ledger DESC);

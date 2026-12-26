-- reserve_reports is partitioned by the month (UTC) a report was posted in.
--
-- Reports only ever grow, and they are read and expired by time: date-bounded
-- queries now open only the months they cover, and retention drops a whole
-- month instead of deleting it row by row and vacuuming the table afterwards.
--
-- reserve_reports_default takes rows of any month that has no partition of its
-- own, so an insert never fails for want of one. The indexer's `partitions` job
-- creates months ahead and moves rows out of the default partition.
--
-- A unique key on a partitioned table must contain the partition key, so the
-- primary key is (event_id, posted_at) rather than event_id alone. posted_at
-- is the close time of the event's ledger, so one event always has one value;
-- the inserts also check event_id on its own.

-- The view reads the table it is defined on, so it is rebuilt below.
DROP MATERIALIZED VIEW latest_coverage;

ALTER TABLE reserve_reports RENAME TO reserve_reports_unpartitioned;

-- LIKE keeps every column the table has gained since 0001, in the same order.
CREATE TABLE reserve_reports (LIKE reserve_reports_unpartitioned INCLUDING DEFAULTS)
    PARTITION BY RANGE (posted_at);
CREATE TABLE reserve_reports_default PARTITION OF reserve_reports DEFAULT;

-- Creates the partition of the month holding `day` and moves that month's rows
-- into it from the default partition. Returns false when it already exists.
--
-- It gives up on a lock after 5 seconds: every reader of reserve_reports would
-- otherwise queue behind it for as long as a backup or a long query runs. The
-- job that calls it tries again on its next tick.
CREATE FUNCTION ensure_reserve_reports_partition(day date) RETURNS boolean
LANGUAGE plpgsql SET lock_timeout = '5s' AS $$
DECLARE
    month_start date := date_trunc('month', day::timestamp)::date;
    -- Bounds are midnight UTC whatever the session's time zone is.
    lower_bound timestamptz := month_start::timestamp AT TIME ZONE 'UTC';
    upper_bound timestamptz := (month_start + interval '1 month') AT TIME ZONE 'UTC';
    part text := 'reserve_reports_' || to_char(month_start, 'YYYY_MM');
BEGIN
    IF to_regclass(part) IS NOT NULL THEN
        RETURN false;
    END IF;
    -- Keeps rows from arriving in the default partition while they are moved,
    -- and makes a second instance wait here and then find the partition.
    LOCK TABLE reserve_reports_default IN ACCESS EXCLUSIVE MODE;
    IF to_regclass(part) IS NOT NULL THEN
        RETURN false;
    END IF;
    EXECUTE format('CREATE TABLE %I (LIKE reserve_reports INCLUDING DEFAULTS INCLUDING INDEXES)', part);
    EXECUTE format('INSERT INTO %I SELECT * FROM reserve_reports_default WHERE posted_at >= $1 AND posted_at < $2', part)
        USING lower_bound, upper_bound;
    DELETE FROM reserve_reports_default WHERE posted_at >= lower_bound AND posted_at < upper_bound;
    -- Attaching locks the parent against other schema changes only, so reads
    -- and inserts of other months carry on.
    EXECUTE format('ALTER TABLE reserve_reports ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
        part, lower_bound, upper_bound);
    RETURN true;
END
$$;

-- One partition per month that has reports, plus this month and the next two.
SELECT ensure_reserve_reports_partition(month)
FROM (
    SELECT DISTINCT date_trunc('month', posted_at AT TIME ZONE 'UTC')::date AS month
    FROM reserve_reports_unpartitioned
    UNION
    SELECT (date_trunc('month', now() AT TIME ZONE 'UTC') + n * interval '1 month')::date
    FROM generate_series(0, 2) AS n
) months
ORDER BY month;

INSERT INTO reserve_reports SELECT * FROM reserve_reports_unpartitioned;
DROP TABLE reserve_reports_unpartitioned;

-- The indexes of 0001, 0003, 0005, 0007 and 0012, built after the copy.
ALTER TABLE reserve_reports ADD CONSTRAINT reserve_reports_pkey PRIMARY KEY (event_id, posted_at);
CREATE INDEX reserve_reports_sac_tier_asof ON reserve_reports (sac, tier, as_of DESC);
CREATE INDEX reserve_reports_posted_at ON reserve_reports (posted_at);
CREATE INDEX reserve_reports_sac_posted_ledger ON reserve_reports (sac, posted_ledger DESC, as_of DESC);
CREATE INDEX reserve_reports_reporter ON reserve_reports (reporter);
CREATE INDEX reserve_reports_proof ON reserve_reports (sac, as_of DESC) WHERE proof_hash IS NOT NULL;

ANALYZE reserve_reports;

-- latest_coverage exactly as 0012_protocol_version defines it.
CREATE MATERIALIZED VIEW latest_coverage AS
SELECT
    a.sac,
    s.amount        AS supply_amount,
    s.at_ledger     AS supply_ledger,
    s.posted_at     AS supply_posted_at,
    s.breakdown_hash,
    s.poster,
    s.tx_hash       AS supply_tx_hash,
    s.source        AS supply_source,
    s.protocol_version AS supply_protocol_version,
    COALESCE(r.tier, 0) AS tier,
    r.amount        AS report_amount,
    r.as_of,
    r.posted_at     AS report_posted_at,
    r.reporter,
    r.doc_hash,
    r.doc_uri,
    r.tx_hash       AS report_tx_hash,
    r.source        AS report_source,
    r.doc_check,
    r.protocol_version AS report_protocol_version
FROM assets a
LEFT JOIN LATERAL (
    SELECT amount, at_ledger, posted_at, breakdown_hash, poster, tx_hash, source, protocol_version
    FROM supply_snapshots
    WHERE sac = a.sac
    ORDER BY at_ledger DESC
    LIMIT 1
) s ON true
LEFT JOIN LATERAL (
    SELECT DISTINCT ON (tier)
           tier, amount, as_of, posted_at, reporter, doc_hash, doc_uri, tx_hash, source, doc_check, protocol_version
    FROM reserve_reports
    WHERE sac = a.sac
    ORDER BY tier, as_of DESC
) r ON true;

CREATE UNIQUE INDEX latest_coverage_sac_tier
    ON latest_coverage (sac, tier);

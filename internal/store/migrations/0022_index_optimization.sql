-- Index optimization audit (issue #317).
--
-- Each index below covers a query path that had no supporting index or only a
-- single-column prefix that still required a sort. All statements are IF NOT
-- EXISTS so the migration is safe to re-run and additive for existing data.

-- GET /v1/reporters/{address}/contributions and LatestReporterReports read one
-- reporter's reports newest as_of first. The old reserve_reports_reporter index
-- only covered the equality, so Postgres sorted every matching row.
CREATE INDEX IF NOT EXISTS reserve_reports_reporter_asof
    ON reserve_reports (reporter, as_of DESC, event_id DESC);

-- The document hash checker polls unverified reports that have a URI, newest
-- posted_ledger first. Partial so checked rows cost nothing.
CREATE INDEX IF NOT EXISTS reserve_reports_doc_check_pending
    ON reserve_reports (posted_ledger DESC, event_id)
    WHERE doc_check IS NULL AND doc_uri <> '';

-- GET /v1/admin/time-locked-actions can list every status and contract, ordered
-- by executable_at_ledger then proposed_event_id. The existing status index
-- leads with status and cannot serve that order when no status is given.
CREATE INDEX IF NOT EXISTS time_locked_actions_executable
    ON time_locked_actions (executable_at_ledger, proposed_event_id);

-- Coverage webhook delivery checks whether an earlier undelivered row for the
-- same webhook is still waiting. The pending index leads with next_attempt_at;
-- this one serves the per-webhook predecessor lookups.
CREATE INDEX IF NOT EXISTS coverage_webhook_deliveries_webhook_order
    ON coverage_webhook_deliveries (webhook_id, id)
    WHERE delivered_at IS NULL;

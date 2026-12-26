# Database index audit (#317)

This audit reviews the hot queries behind the HTTP API and background workers
and lists the indexes added by migration
`0022_index_optimization.sql`. Every index is additive (`IF NOT EXISTS`) and
uses the ordinary `CREATE INDEX` form so it can run inside the migration
transaction.

## Query paths reviewed

| Query path | Table | Existing index | Finding |
| --- | --- | --- | --- |
| Coverage selection (`latestReportsSQL`) | `reserve_reports` | `reserve_reports_sac_tier_asof` | Covered |
| Report history (`reportHistorySQL`) | `reserve_reports` | `reserve_reports_sac_posted_ledger` | Covered |
| Supply history | `supply_snapshots` | `supply_snapshots_sac_ledger` | Covered |
| Reporter contributions (`ReporterReports`) | `reserve_reports` | `reserve_reports_reporter` (single column) | Missing sort order; added `reserve_reports_reporter_asof` |
| Doc hash checker (`ListPendingDocChecks`) | `reserve_reports` | none | Added partial `reserve_reports_doc_check_pending` |
| Time-locked admin actions without status filter | `time_locked_actions` | `time_locked_actions_status` | Added `time_locked_actions_executable` |
| Coverage webhook delivery ordering | `coverage_webhook_deliveries` | `coverage_webhook_deliveries_pending` | Added partial `coverage_webhook_deliveries_webhook_order` |
| Coverage bond per-reporter history | `coverage_bond_events` | `coverage_bond_events_reporter` | Covered |
| Issuer TOML snapshots | `issuer_toml_snapshots` | `issuer_toml_snapshots_issuer_id` | Covered |
| Disputes by asset and status | `disputes` | `disputes_sac_opened`, `disputes_sac_status_opened` | Covered |
| Watcher subscriptions by sac/reporter/disputer/status | `watcher_subscriptions` | four lookup indexes | Covered |
| Retention deletes by `posted_at` | `supply_snapshots`, `reserve_reports` | `*_posted_at` | Covered |
| Failed webhook attempts | `webhook_deliveries` | `webhook_deliveries_webhook_id_failed` | Covered |
| Pending webhook delivery queue | `webhook_delivery_queue` | `idx_webhook_delivery_queue_pending` | Covered |
| API key validation | `api_keys` | primary key lookup by `id` | Covered |

## How to verify

`TestIndexOptimizationMigration` in
`internal/store/index_optimization_test.go` opens a fresh database, checks that
every new index exists and is valid, and confirms the planner can use them for
their intended queries.

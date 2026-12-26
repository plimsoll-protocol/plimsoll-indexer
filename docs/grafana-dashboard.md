# Grafana dashboard (#318)

`deploy/grafana/plimsoll-indexer.json` is a Grafana dashboard template for the
indexer's Prometheus metrics.

## Import

1. Set `METRICS_ENABLED=true` and let Prometheus scrape `GET /metrics`.
2. In Grafana, open **Dashboards → New → Import** and upload
   `deploy/grafana/plimsoll-indexer.json`.
3. Pick your Prometheus data source when Grafana asks for the `datasource`
   variable.

## Panels and metrics

| Panel | Metrics |
| --- | --- |
| Ingest lag | `plimsoll_ingest_lag_ledgers` |
| Active assets | `plimsoll_assets_active` |
| Last event age | `plimsoll_ingest_last_event_age_seconds` |
| Report rate | `plimsoll_reports_per_minute`, `plimsoll_reports_ingested_total` |
| Events by type | `plimsoll_events_ingested_total` |
| DB latency p95 | `plimsoll_db_query_duration_seconds_bucket` |
| HTTP latency and requests | `plimsoll_http_request_duration_seconds_bucket`, `plimsoll_http_requests_total` |
| Supply posts | `plimsoll_supply_posts_attempted_total`, `plimsoll_supply_posts_succeeded_total`, `plimsoll_supply_posts_failed_total` |
| RPC drift | `plimsoll_rpc_last_seen_ledger`, `plimsoll_rpc_ledger_drift_ledgers` |
| Supply post age | `plimsoll_supply_post_last_age_seconds` |

`internal/metrics/dashboard_test.go` checks that the template is valid JSON and
that every metric it queries is defined by the indexer.

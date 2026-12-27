# Operations runbook

How to run, watch and recover the Plimsoll indexer. Everything here is read
from the code in this repository; variable names and defaults come from
`internal/config/config.go` and `.env.example`.

## What is running

One process (`cmd/plimsoll-indexer`) runs these jobs and an HTTP server on
`PORT` (default `8080`):

| Job | Log field `job` | Interval | Needs a key |
| --- | --- | --- | --- |
| Event ingester | `ingest` | `INGEST_INTERVAL` (10s) | no |
| Reporter watcher | `reporters` | `REPORTER_INTERVAL` (5s, about one ledger) | no |
| State reconciler | `reconcile` | `RECONCILE_INTERVAL` (15m) | no |
| Reporter score decay | `reporter_score_decay` | `REPORTER_SCORE_INTERVAL` (1h) | no |
| Event dead-letter retry | `event_dlq` | `EVENT_DLQ_INTERVAL` (1m) | no |
| Materialized view refresh | `materialized_view_refresh` | `MATERIALIZED_VIEW_REFRESH_INTERVAL` (disabled) | no |
| stellar.toml sync | `toml` | checked every minute, each asset refreshed every `TOML_INTERVAL` (6h) | no |
| Coverage alerts | `webhooks` | `WEBHOOK_INTERVAL` (1m) | no |
| Supply poster | `poster` | `POST_INTERVAL` (15m), reposts after `REPOST_AFTER` (6h) | yes, `SUPPLY_POSTER_SECRET` |
| RPC drift monitor | `rpc-drift` | `INGEST_INTERVAL` (10s) | no |
| Retention | `retention` | 24h, off with `RETENTION_DAYS=0` | no |
| Report partitions | `partitions` | 1h | no |
| Database backup | `backup` | `BACKUP_INTERVAL` (24h), checked every 15 minutes; off without `BACKUP_S3_BUCKET` | no |
| Keep-awake | `keepawake` | `KEEP_AWAKE_INTERVAL` (10m) | no |

Ingest, the reporter watcher and reconcile run once before the server starts
listening. A job that
returns an error is logged as `job failed` with `err` and retried on its next
tick; it does not stop the process. The process exits non-zero if the
environment fails validation, the database cannot be opened, or the HTTP server
fails.

For deployments with many assets or heavy traffic, see the
[performance tuning guide](performance.md).

## Configuration

Required: `DATABASE_URL`, `COVERAGE_LEDGER_ID`, `REPORTER_REGISTRY_ID`. Before
touching the database, RPC or listener, the indexer validates every variable
documented below and prints a table of variable, expected type, current value
(redacted for secrets) and error, then exits 1 if anything is wrong.

| Variable | Default | Notes |
| --- | --- | --- |
| `NETWORK` | `testnet` | Preset: `testnet`, `mainnet` or `standalone`. Sets the next three defaults. |
| `STELLAR_RPC_URL` | preset | Required for `mainnet` (no public SDF RPC). |
| `STELLAR_RPC_URLS` | empty | Extra RPC endpoints, comma separated, compared with `STELLAR_RPC_URL` for ledger drift. |
| `MAX_RPC_DRIFT_LEDGERS` | `10` | How far the RPC endpoints may differ before the drift monitor logs a warning. |
| `HORIZON_URL` | preset | |
| `STELLAR_NETWORK_PASSPHRASE` | preset | Must match the network, or signed posts are rejected. |
| `HORIZON_CHECK_URL` | empty | Second, independently operated Horizon. Empty disables the cross-check. |
| `BOND_CONTRACT_ID` | empty | Contract that emits coverage bond events. Set it to index bond deposits and forfeitures; look for `coverage bond indexing enabled` at startup. |
| `START_LEDGER` | `0` | First ledger to ingest. `0` or a ledger in the future means "latest"; older than RPC retention is clamped. |
| `SUPPLY_POSTER_SECRET` | empty | Empty runs read-only. Never log or share it. Ignored when `SUPPLY_POSTER_SECRET_NAME` is set. |
| `SECRETS_PROVIDER` | `env` | `env`, `ssm` (AWS Systems Manager Parameter Store) or `gcp` (GCP Secret Manager). |
| `SUPPLY_POSTER_SECRET_NAME` | empty | SSM parameter or GCP secret holding the poster secret. Empty keeps `SUPPLY_POSTER_SECRET`. |
| `DATABASE_PASSWORD_SECRET_NAME` | empty | SSM parameter or GCP secret holding the database password. Empty keeps the password in `DATABASE_URL`. |
| `DATABASE_POOL_MAX_CONNS` | `0` | Maximum Postgres connections in the pool. `0` keeps the pgx default (max(4, NumCPU)). |
| `DATABASE_POOL_MAX_CONN_IDLE_TIME` | `30m` | How long a pooled connection may sit idle before it is closed. `0` keeps the pgx default (30m). |
| `DATABASE_AUTO_MIGRATE` | `true` | Apply pending schema migrations on startup. Set `false` when migrations run as a separate step. |
| `API_KEY_AUTH_ENABLED` | `false` | Require `X-Api-Key` on premium endpoints (stats, batch, export, analytics, vault, audit and `/v1/events`). Create keys with `plimsoll-indexer keygen`. |
| `REPORTER_STALE_THRESHOLD` | `720h` | Warn once per ingest cycle when an active reporter's newest report `as_of` is older than this duration. `0` disables the check. |
| `SUPPLY_POSTER_SECRET` | empty | Empty runs read-only. Never log or share it. |
| `WEBHOOK_ADMIN_TOKEN` | empty | Enables authenticated webhook management when set with `WEBHOOK_ENCRYPTION_KEY`. |
| `WEBHOOK_API_KEYS` | empty | Optional comma-separated owner API keys; each can delete only its own webhooks. |
| `SHUTDOWN_TIMEOUT` | `30s` | Maximum time to drain in-flight jobs and stop HTTP connections. In-flight work, including a supply transaction already sent, may finish within this budget. |
| `REPORTER_SCORE_INTERVAL` | `1h` | How often reporter scores are recomputed. |
| `REPORTER_SCORE_GRACE` | `720h` | Time since a reporter's last report before its score starts to decay. `0` starts decay at once. |
| `REPORTER_SCORE_DECAY_PER_DAY` | `100` | Points lost per full day a reporter stays dark after the grace period. `0` disables decay. |
| `EVENT_DLQ_INTERVAL` | `1m` | How often dead-lettered events are retried. |
| `EVENT_DLQ_MAX_ATTEMPTS` | `5` | Total attempts before a dead-lettered event is marked dead. |
| `EVENT_DLQ_RETRY_BASE` | `30s` | Delay before the first retry; doubles after each later failure. |
| `WEBHOOK_ENCRYPTION_KEY` | empty | Base64-encoded 32-byte key (`openssl rand -base64 32`); keep stable to preserve webhook delivery. |

| `WEBHOOK_ADMIN_TOKEN` | empty | Enables authenticated webhook management for both the issuer TOML subscriptions and the coverage alerts. |
| `WEBHOOK_ENCRYPTION_KEY` | empty | Base64-encoded 32-byte key (`openssl rand -base64 32`) for TOML subscription secrets; keep stable to preserve webhook delivery. |
| `WEBHOOK_SIGNING_SECRET` | empty | HMAC-SHA256 key for coverage alert deliveries; needs `WEBHOOK_ADMIN_TOKEN`. |
| `PORT` | `8080` | |
| `CORS_ORIGINS` | `*` | Comma-separated allowed browser origins (`scheme://host[:port]`), or `*` for any origin. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. Logs are JSON on stdout. |
| `CONFIG_PROFILE` | empty | `dev`, `staging` or `prod`: defaults for `ENVIRONMENT`, `LOG_LEVEL`, `METRICS_ENABLED`, `ENABLE_GRAPHQL` and `RETENTION_DAYS`. Moving to a profile with a shorter `RETENTION_DAYS` deletes older history on the next nightly run. |
| `REORG_MAX_DEPTH` | `720` | Most ledgers ingestion may roll back by itself when RPC serves another chain. `0` turns the check off. |
| `REORG_CHECK_INTERVAL` | `1m` | How often the chain is checked while no events arrive. Each check reads about 0.5 MB per RPC endpoint. |
| `GO_ENV` | empty | `production` disables the local `.env.local` overlay. Set it on every deployed instance. |
| `LOG_LEVEL_API` | `LOG_LEVEL` | Log level override for the HTTP API server. Reloaded on `SIGHUP`. |
| `LOG_LEVEL_WORKER` | `LOG_LEVEL` | Log level override for background workers (`reconcile`, `toml`, `poster`, `keepawake`). Reloaded on `SIGHUP`. |
| `LOG_LEVEL_INGEST` | `LOG_LEVEL` | Log level override for the event ingester (`ingest`). Reloaded on `SIGHUP`. |
| `KEEP_AWAKE_URL` | derived | `none` disables; otherwise `$RENDER_EXTERNAL_URL/healthz` on Render. |
| `REPORTER_INTERVAL` | `5s` | How often registry reporter events are polled on their own cursor, so a registration reaches `/v1/reporters` within about one ledger. |
| `INGEST_EVENT_TYPES` | empty (all) | Comma-separated event types to index. The rest stay in `raw_events` only; see "Indexing only some event types" in the README. |
| `HTTP_KEEPALIVE_TIMEOUT` | `90s` | How long an idle HTTP/2 connection to Horizon or Soroban RPC is kept open for reuse. |
| `BACKUP_S3_BUCKET` | empty | Bucket for database backups. Empty disables them. |
| `BACKUP_S3_ENDPOINT` | empty | URL of an S3-compatible service (MinIO, R2, B2). Empty means AWS S3. |
| `BACKUP_S3_REGION` | `us-east-1` | Region of the bucket. Cloudflare R2 uses `auto`. |
| `BACKUP_S3_PREFIX` | empty | Put in front of every object name, for example `plimsoll/testnet/`. |
| `BACKUP_S3_PATH_STYLE` | `false` | `true` puts the bucket in the URL's path, which MinIO usually needs. |
| `BACKUP_S3_ACCESS_KEY_ID`, `BACKUP_S3_SECRET_ACCESS_KEY` | empty | Set both, or neither to use the AWS SDK's usual credentials. |
| `BACKUP_INTERVAL` | `24h` | A backup is taken once the newest one in the bucket is this old. |
| `BACKUP_KEEP` | `7` | How many backups are kept. `0` keeps all of them. |
| `PUSHGATEWAY_URL` | empty | Prometheus Pushgateway the one-off subcommands push to. Empty disables it. |
| `PUSHGATEWAY_USERNAME`, `PUSHGATEWAY_PASSWORD` | empty | Basic auth for the Pushgateway. Credentials inside the URL are refused. |
| `INGEST_BATCH_SIZE` | `200` | Maximum events requested per `getEvents` page. Raise for throughput or lower for smaller transactions. |
| `DB_QUERY_TIMEOUT` | `30s` | Default Postgres query timeout when the read and write timeouts are unset. |
| `DB_READ_TIMEOUT` | `DB_QUERY_TIMEOUT` | Timeout for read queries (`SELECT`, `SHOW`, `EXPLAIN`). |
| `DB_WRITE_TIMEOUT` | `DB_QUERY_TIMEOUT` | Timeout for write statements (`INSERT`, `UPDATE`, `DELETE`, `REFRESH` and DDL). |
| `DB_MIGRATION_TIMEOUT` | `5m` | Timeout for schema migrations at startup. |
| `DB_PING_TIMEOUT` | `5s` | Timeout for database connection pings. |

Intervals use Go duration syntax (`10s`, `15m`, `6h`).

### Secrets backend

`SECRETS_PROVIDER` selects where the poster secret and the database password
come from. `env` (the default) reads `SUPPLY_POSTER_SECRET` and the password in
`DATABASE_URL`. `ssm` reads AWS Systems Manager Parameter Store parameters and
needs `AWS_REGION` plus the AWS SDK's usual credentials (environment, shared
config or instance role). `gcp` reads GCP Secret Manager with application
default credentials; `GOOGLE_CLOUD_PROJECT` is needed when
`*_SECRET_NAME` is a bare secret id rather than a `projects/…` resource.

`SUPPLY_POSTER_SECRET_NAME` and `DATABASE_PASSWORD_SECRET_NAME` name the
parameter or secret. Values are fetched once before the database connection is
opened, so a rotated secret takes effect on restart. Leave a name empty and
that credential keeps its environment variable, which lets one stay in env vars
while the other comes from the backend. Lookups are made with decryption on
for SSM (`SecureString`) and against the latest version for GCP; a missing or
empty secret stops startup with an error naming the variable and the key, never
the value.

Presets:

| `NETWORK` | RPC | Horizon | Passphrase |
| --- | --- | --- | --- |
| `testnet` | `https://soroban-testnet.stellar.org` | `https://horizon-testnet.stellar.org` | `Test SDF Network ; September 2015` |
| `mainnet` | none, set `STELLAR_RPC_URL` | `https://horizon.stellar.org` | `Public Global Stellar Network ; September 2015` |
| `standalone` | `http://localhost:8000/rpc` | `http://localhost:8000` | `Standalone Network ; February 2017` |

## Starting and stopping

Local, with embedded Postgres:

```bash
go run ./cmd/devdb &
cp .env.example .env && set -a && . ./.env && set +a
go run ./cmd/plimsoll-indexer
```

Containers: `docker compose up --build` (Postgres on host port 54329, indexer on
8080). Render: see `render.yaml`; set `SUPPLY_POSTER_SECRET` in the dashboard.

Pending schema migrations (`internal/store/migrations/`) are applied on start,
under an advisory lock, so deploying a new version needs no separate migration
step and several instances can start at once. `schema_migrations` records the
version each database is at. To see what a new version will change first, run its
binary with `migrate -dry-run`: it prints the pending migrations and their SQL
in a read-only transaction. It does not run them, so it cannot tell whether one
would fail on the data or how long it would take. Stop with `SIGINT` or `SIGTERM`: HTTP requests and
jobs in flight get up to `SHUTDOWN_TIMEOUT` (30s) to finish. No new job tick
starts during shutdown, and a supply post already in flight keeps its context
until it completes or the deadline hits. If `SHUTDOWN_TIMEOUT` is shorter than
the post's poll window it can still be cancelled at the deadline.

## Health checks

`GET /healthz` returns `200` with:

```json
{"status":"ok","ingested_to_ledger":0,"last_event_ledger":0,
 "last_event_at":"...","last_event_age_seconds":0}
```

- `503 {"code":"db_unavailable","message":"database is unavailable"}`: Postgres is unreachable.
- `503 {"code":"progress_unavailable","message":"ingest progress is unavailable"}`: the ingest cursor cannot be read.

Every `4xx` and `5xx` response, including the `404` and `405` the router writes
for an unknown path or method, has the same body:
`{"code":"…","message":"…"}` plus an optional `details` object. `code` is
machine-readable and stable; clients should match it instead of `message`. The
schema is `ErrorResponse` in `internal/api/openapi.yaml`.
- `ingested_to_ledger` advances on every scan, even when nothing is stored, so
  it is **not** evidence that ingestion works. Alert on `last_event_age_seconds`
  instead. The keep-alive workflow fails when it exceeds 28800 (8 hours), which
  is the repost interval plus slack. `last_event_age_seconds` is absent until
  the first event is stored.

`GET /healthz/db` checks only the Postgres connection, so it tells a database
problem from an ingest problem:

```json
{"status":"ok","latency_ms":0.412,
 "pool":{"max_connections":8,"open_connections":3,"in_use_connections":1,"idle_connections":2}}
```

It answers `503 db_unavailable` when the query fails or takes over 2 seconds,
with `latency_ms` and `pool` under `details`; the cause is in the logs.
`in_use_connections` equal to `max_connections` means the pool is exhausted.

With `INGEST_EVENT_TYPES` set, `last_event_age_seconds` on `/healthz` counts
only the selected types.

Other checks:

- `GET /v1/health/db` runs a trivial query and returns
  `{"ok":true,"latencyMs":0.41,"openConnections":4,"idleConnections":3}`. The
  latency includes waiting for a pooled connection, so a high value with
  `idleConnections` at 0 means the pool is exhausted rather than Postgres slow.
  After 2 seconds it gives up and answers `503 db_unavailable` with the same
  fields under `details`. Use it for diagnosis and dashboards; keep the
  platform's health check on `/healthz`.
- `GET /v1/assets` shows each asset's latest supply snapshot and its age.
- `GET /v1/network` shows the contract ids and URLs the instance is using.
- Verify a snapshot end to end with
  `go run ./cmd/plimsoll-indexer verify --sac <SAC> --indexer http://localhost:8080`;
  it exits `0` on match and `1` on mismatch.

`GET /metrics` serves Prometheus gauges in the text exposition format. They
include `plimsoll_ingested_ledger`, `plimsoll_ingest_lag_ledgers`, the supply
post counters, and the RPC drift pair:
`plimsoll_rpc_last_seen_ledger{endpoint="…"}`, the latest ledger each configured
endpoint reported, and `plimsoll_rpc_ledger_drift_ledgers`, the spread between
the endpoints that answered. Alert when the drift stays above
`MAX_RPC_DRIFT_LEDGERS`: a lagging endpoint serves stale events. Monitoring is
otherwise `/healthz`, the API and the logs. For a stale-ingest alert, follow
[diagnosing a stale ingest](runbook-stale-ingest.md) step by step.

`plimsoll_backup_last_success_timestamp_seconds` is there too when backups are
on: alert when `time() - plimsoll_backup_last_success_timestamp_seconds` exceeds
twice `BACKUP_INTERVAL`.

### Metrics of one-off commands

With `PUSHGATEWAY_URL` set, `backfill`, `backfill-event-type`, `reindex`,
`replay`, `migrate`, `verify`, `backup` and `restore` push to it when they
finish, whether they succeeded or not. The long-running service never pushes; it
is scraped at `/metrics`. Everything is labelled `job="plimsoll-indexer-batch"`
and `command="<subcommand>"`:

| Metric | Meaning |
| --- | --- |
| `plimsoll_batch_last_run_timestamp_seconds` | When the command last finished. |
| `plimsoll_batch_last_success_timestamp_seconds` | When it last exited 0. A failed run leaves it as it was. |
| `plimsoll_batch_duration_seconds` | How long the last run took. |
| `plimsoll_batch_exit_code` | Exit code of the last run. |
| `plimsoll_events_ingested_total`, `plimsoll_reports_ingested_total`, `plimsoll_db_query_duration_seconds` | What the last run did. They start at zero each run, so read them as values and not with `rate()`. |

Set `honor_labels: true` on the scrape of the Pushgateway, or Prometheus renames
the `job` label. A push that fails prints `metrics not pushed` to stderr and
does not change the command's exit code. A process killed with `SIGKILL` pushes
nothing, so alert on the age of the last success too.

## Logs to watch

Logs are JSON (`log/slog`). Key messages:

| Level | Message | Meaning and action |
| --- | --- | --- |
| error | `job failed` (`job`, `err`) | A tick failed; it will retry. Persistent failures need the `err` investigated. |
| error | `shutdown deadline reached with jobs still running` (`running_jobs`) | These jobs did not end within `SHUTDOWN_TIMEOUT` and were cancelled. If `poster` is listed, check for an [interrupted post](runbook-poster-drain.md#3-check-for-an-interrupted-post). |
| info | `reporter score decayed` (`reporter`, `previous`, `score`, `last_activity`) | The score decay job lowered a dark reporter's score. |
| warn/error | `dead-lettered event retry failed` / `event moved to dead letter after exhausting retries` (`event_id`, `attempts`) | A failed event could not be processed on retry. Inspect `event_dlq` for the last error. |
| error | `horizons disagree about supply` | The two Horizons reported different totals for the same ledger. The post is refused. Do not override: find out which Horizon is wrong. |
| warn | `supply cross-check unavailable` | `HORIZON_CHECK_URL` is down. Posting continues unchecked. |
| warn | `supply not cross-checked: horizons are at different ledgers` | Ledger skew after a retry. Posting continues. Frequent occurrences mean the two Horizons lag each other. |
| warn | `rpc endpoints have drifted apart` (`drift_ledgers`, `newest_endpoint`, `oldest_endpoint`) | One RPC endpoint is more than `MAX_RPC_DRIFT_LEDGERS` behind another. Logged once per episode. Compare `plimsoll_rpc_last_seen_ledger` and remove or replace the endpoint that is behind. |
| info | `rpc endpoints agree again` | The spread fell back within `MAX_RPC_DRIFT_LEDGERS`; the episode is over. |
| warn | `rpc endpoint did not report its latest ledger` (`endpoint`, `err`) | One endpoint failed a `getLatestLedger` call. The drift figure covers the endpoints that answered. |
| warn | `ingest cursor is older than RPC retention...` | Ingestion was down longer than RPC's ~7 days. Events in the gap are gone from RPC; the reconciler repairs the latest state. |
| warn | `start ledger is outside RPC retention` | `START_LEDGER` is too old and was clamped. |
| warn | `rpc node is rate limiting; backing off` (`attempt`, `wait`) | The RPC node answered `429 Too Many Requests`. The request is retried after `Retry-After` when the node sends it, otherwise after a delay that doubles per attempt. Frequent entries mean the node's limit is too low for the ingest interval. |
| warn | `chain reorganization: rolled back` (`common_ledger`, `depth`) | RPC serves a chain that replaced ledgers already indexed. Everything after `common_ledger` was undone and is being read again. Also recorded in the `chain_reorgs` table and counted by `plimsoll_reorg_rollbacks_total`. |
| error | `job failed` with `rpc serves a different chain than the one indexed` | Ingestion is paused and nothing was deleted (`plimsoll_reorg_ingest_paused` is 1). See "Ingestion paused by a chain mismatch" below. |
| warn | `reporter report is stale` (`reporter`, `age`) | An active reporter's latest report date is older than `REPORTER_STALE_THRESHOLD`. |
| warn | `recovered a supply snapshot / reserve report from contract state...` | The reconciler filled a gap. Rows are marked `"source": "chain"` with no `tx_hash`. |
| info | `coverage below webhook threshold` (`webhook_id`, `sac`, `bps`, `min_bps`) | A registered alert fired. |
| warn | `webhook delivery failed` (`webhook_id`, `delivery_id`, `status`, `retry_at`) | Delivery will be retried with backoff, at most five attempts in total. |
| error | `job failed` with `job=backup` | No backup was stored; the old ones are untouched. It is retried every 15 minutes. |
| info | `database backed up` (`key`, `bytes`, `rows`, `duration`) | A backup was stored. |
| warn | `old backups not deleted` | The new backup is stored, but the bucket refused a list or delete. Check the credentials' permissions. |
| info | `created report partitions` (`count`) | New months of `reserve_reports` are ready. Expected once a month. |
| info | `supply posting disabled (no poster secret configured)` | Expected on read-only instances. |
| info | `secrets loaded` (`provider`) | Credentials were read from `ssm` or `gcp`. The values themselves are never logged. |
| info | `supply cross-check disabled (HORIZON_CHECK_URL not set)` | The poster signs on one Horizon's word. |
| info | `indexed reporter events` | The reporter watcher stored a registration or revocation. |
| info | `replay progress` / `replay complete` | A `replay` run advanced through its ledger range. |
| info | `issuer stellar.toml changed` | The issuer document hash changed; includes `old_hash` and `new_hash`. |
| error | `issuer stellar.toml change webhook delivery failed` | Delivery exhausted its retries and was saved to the DLQ. Inspect `GET /v1/webhooks/{id}/dlq` and retry with `POST /v1/webhooks/{id}/dlq/{delivery_id}/retry`. |

## Common procedures

**Enable posting.** The account must be registered as `SupplyPoster` in the
reporter registry and funded for fees. Set `SUPPLY_POSTER_SECRET`, or name a
backend secret in `SUPPLY_POSTER_SECRET_NAME`, restart, and look for `supply
posting enabled` with the poster address. An invalid seed stops startup with
`SUPPLY_POSTER_SECRET is not a valid secret seed`.

**Rotate the poster key.** Register the new account as `SupplyPoster`, set the
new secret, [drain and restart](runbook-poster-drain.md), confirm a post
succeeds, then revoke the old reporter.

**Rebuild a materialized view.** Ingestion refreshes `latest_coverage` after
every batch. If rows were changed outside ingestion (a manual fix, a restore),
rebuild it without waiting for the next batch:

```bash
curl -fsS -X POST -H "Authorization: Bearer $WEBHOOK_ADMIN_TOKEN" \
  "$API/v1/admin/materialized-views/latest_coverage/refresh?concurrently=true"
```

`concurrently=true` keeps the view readable during the rebuild. `GET
/v1/admin/materialized-views` lists the views and the last manual rebuild of
each; every rebuild is recorded in `materialized_view_refreshes`. A second
request for the same view while one runs answers `409`.

**Ingestion stalled** (`last_event_age_seconds` high):
[diagnosing a stale ingest](runbook-stale-ingest.md) covers this in full; in
short:

1. Check `job failed` entries with `job=ingest`.
2. Check the RPC is reachable and `STELLAR_RPC_URL`, `COVERAGE_LEDGER_ID` and
   `REPORTER_REGISTRY_ID` match the deployment (`/v1/network`).
3. Confirm the poster is running, because a healthy poster is what raises new
   `supply_posted` events; a read-only instance can legitimately see none.

**Ingestion paused by a chain mismatch.** The message says which case it is:

- `checking again before rolling back`: wait; it resolves within seconds.
- `still has the indexed chain` or `disagree about ledger`: the RPC endpoints are
  on different chains. Remove the wrong one from `RPC_URLS` /
  `STELLAR_RPC_URLS` and restart.
- `no common ledger` or `the network was reset`: the chain was replaced further
  back than `REORG_MAX_DEPTH`. After a network reset the contracts are gone too:
  deploy them again and start with an empty database. If the contracts are still
  there, raise `REORG_MAX_DEPTH` (it only helps while older checkpoints are
  stored).

The API keeps serving what was indexed while ingestion is paused.

**Supply snapshot stale.** Posting needs `SUPPLY_POSTER_SECRET`, a funded
account and a ledger above the last snapshot (the poster never posts at or below
the last snapshot's ledger). Check `job failed` entries with `job=poster`.

**Replay a ledger range.** Re-ingest a window of ledgers without deleting
anything and without moving the ingest cursor:

```bash
plimsoll-indexer replay -from 5034380 -to 5035000
plimsoll-indexer replay -from 5034380 -to 5035000 -dry-run
```

Rows are keyed by event id, so running the same range twice produces the same
state; reporter changes only apply when they are not older than what is
stored. `-dry-run` needs no database and logs what would be upserted. Progress
is logged every 1 000 ledgers, and the command exits 2 on a bad range, 1 on an
RPC or database failure, and 0 on success.

**Breakdown returns 404 for an on-chain hash.** The poster saves each
breakdown before it posts it and serves it only once the post is confirmed: by
the successful transaction, by ingesting its `supply_posted` event, or by
reading the ledger's current snapshot back (the poster does this every tick).
A breakdown whose post never landed is deleted after 24 hours
(`DefaultBreakdownGrace`); the poster logs `deleted breakdowns whose post never
reached the chain`. A 404 for a hash that is on chain therefore means the
confirmation has not run yet (check `job failed` entries with `job=poster` and
`job=ingest`) or the breakdown was never stored by this database.

**After a decoder change.** Events the old decoder did not track are already
in `raw_events`. Deploy the new binary, then run
`plimsoll-indexer replay` against the same `DATABASE_URL` once: it prints how
many raw events it decoded. It is idempotent and can run while the indexer is
up.

**Move to another network.** Set `NETWORK` (and `STELLAR_RPC_URL` for mainnet),
the two contract ids and `START_LEDGER` for that deployment. Use a fresh
database: one database holds one network's history.

**Database restore or loss.** With backups enabled, see [Backups](#backups).
Without one the schema recreates itself. Ingestion restarts
from `START_LEDGER` and is clamped to RPC retention; older events cannot be
recovered from RPC, but the reconciler restores the latest supply and report
state from the contracts. A backup that holds `raw_events` can rebuild the
typed tables with `plimsoll-indexer replay`. Breakdowns for old snapshots can be lost: they are
stored only in this database.

## Backups

A backup is one object, `<prefix>plimsoll-<UTC time>.tar.gz`, holding the rows
of every table as of a single moment. Reads, ingestion and posting carry on
while it is taken. The credentials need to list the bucket and to get, put and
delete objects in it, and to abort multipart uploads. Keep the bucket private:
a backup contains everything the database does, including encrypted webhook
secrets and hashed API keys.

Whether a backup is due is judged by the newest one in the bucket, so restarts
add none, and instances sharing a database take turns. Give two databases
different prefixes: they would otherwise count, and delete, each other's
backups. An upload that fails or is interrupted leaves no object behind.

To restore:

1. Stop every indexer that uses the target database.
2. Use the indexer version that wrote the backup. Only data is stored, and the
   schema comes from the binary; a mismatch is refused with the version to use.
3. Run `plimsoll-indexer restore` with the same `BACKUP_S3_*` variables and
   `DATABASE_URL` set to the target. It takes the newest backup; `-key` picks
   another one from `plimsoll-indexer backup -list`.
4. Start the indexer. It continues from the restored cursor, and what happened
   since the backup is ingested again as far as RPC retention reaches.

A restore runs in one transaction: if the backup is damaged or anything fails,
the database is left as it was. A database that holds rows is refused unless
`-force` is given, which **deletes them**. Try a restore into a scratch database
from time to time; a backup nobody has restored is not known to work.

An archive can be read without the indexer, too: `tables/<table>/*.copy` are
chunks in Postgres `COPY` text format, and `manifest.json` lists the columns.

## Report partitions

`reserve_reports` is partitioned by the UTC month of `posted_at`, as
`reserve_reports_YYYY_MM`. The `partitions` job keeps the current month and the
next two ready. A report of any other month goes to `reserve_reports_default`,
so ingestion never depends on the job, and the job moves it to a partition of
its own afterwards.

Migration `0017` rewrites the table in one transaction when the first instance
of this version starts. Reads and writes of reports wait for it, so on a
database with millions of reports deploy it in a quiet moment, with free disk
space for a second copy of the table. An instance of an older version cannot
store reports once it has run; do not leave one running next to the new one.

## Local network testing

An end-to-end test runs against `stellar/quickstart`; see "End-to-end test" in
[CONTRIBUTING.md](../CONTRIBUTING.md). To point a local instance at it, run
quickstart with `--local` and set `NETWORK=standalone`.

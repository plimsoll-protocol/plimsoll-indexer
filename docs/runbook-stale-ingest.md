# Runbook: diagnosing a stale-ingest alert

The keep-alive workflow (`.github/workflows/keepalive.yml`) fails when
`/healthz` reports no event for longer than `MAX_EVENT_AGE_SECONDS` (28800
seconds, eight hours: `REPOST_AFTER` plus two hours of slack), or when an
asset's supply snapshot has gone stale. This runbook covers the first case:
nothing new has been ingested even though the process answers.

A scan position is not evidence of progress. `ingested_to_ledger` advances on
every scan, even when nothing is stored, which is how ingestion once stopped for
nine days while `/healthz` kept answering `ok`. Judge ingestion by
`last_event_age_seconds` and `plimsoll_ingest_lag_ledgers`, never by the ledger
number on its own.

If the alert was the supply-snapshot check instead, see "Supply snapshot stale"
in [runbook.md](runbook.md). That is a poster problem, not an ingest problem.

## Before you start

Export the values for the instance you are diagnosing. For a deployed instance,
take them from the hosting provider's settings; never paste a secret into shell
history.

```bash
export INDEXER='http://localhost:8080'
export DATABASE_URL='postgres://plimsoll:plimsoll@localhost:54329/plimsoll?sslmode=disable'
export STELLAR_RPC_URL='https://soroban-testnet.stellar.org'
```

`jq` is used for readability. Without it, drop the `| jq` and read the raw JSON.
If `psql` is not installed but the stack runs under Compose, replace
`psql "$DATABASE_URL"` with:

```bash
docker compose exec db psql -U plimsoll -d plimsoll
```

## Step 1 — Confirm the alert against /healthz

```bash
curl -s "$INDEXER/healthz" | jq .
```

Example:

```json
{
  "status": "ok",
  "ingested_to_ledger": 5453219,
  "last_event_ledger": 5450110,
  "last_event_at": "2026-11-30T09:14:02Z",
  "last_event_age_seconds": 3108
}
```

- `status: ok` with a high `last_event_age_seconds` is the stale-ingest case:
  the process is healthy, ingestion is not.
- `ingested_to_ledger` is the **lowest** scan position across the contract
  streams. One stream that has stopped is enough to alert, and the other stream
  can still look current.
- `last_event_ledger` and `last_event_at` describe the newest event actually
  stored.
- `last_event_age_seconds` is absent until the first event is stored. That is
  also an alert condition (the workflow fails on it).
- `503 db_unavailable` / `progress_unavailable` mean Postgres or the cursor
  table is unreachable; fix that first and re-run this step.

Note the ledger from this response. You will compare it with RPC in step 3 and
with the cursor rows in step 4.

## Step 2 — Read the ingest lag metric

`/metrics` is only registered when `METRICS_ENABLED=true`. If it is off, skip to
step 4; the cursor rows give the same answer.

```bash
curl -s "$INDEXER/metrics" | grep -E \
  '^plimsoll_(ingested_ledger|ingest_lag_ledgers|rpc_last_seen_ledger|rpc_ledger_drift_ledgers)'
```

Example:

```
plimsoll_ingest_lag_ledgers 1840
plimsoll_ingested_ledger 5451379
plimsoll_rpc_last_seen_ledger{endpoint="https://soroban-testnet.stellar.org"} 5453219
plimsoll_rpc_ledger_drift_ledgers 0
```

Take two scrapes a minute apart rather than trusting one sample:

```bash
for i in 1 2; do
  curl -s "$INDEXER/metrics" | grep '^plimsoll_ingest_lag_ledgers'
  sleep 60
done
```

Interpretation:

| Observation | Meaning | Next step |
| --- | --- | --- |
| Lag 0–2 and `last_event_age_seconds` still rising | The ingester is at the chain head but pages hold no events | Step 4: check the cursors and the configured contract ids |
| Lag small but `last_event_age_seconds` high | Same as above; the scan is healthy, the events are not being decoded or stored | Step 4, then check `job failed` entries with `job=ingest` |
| Lag large and steady | The ingester is behind and not catching up; usually a slow or rate-limited RPC | Step 3 |
| Lag grows between scrapes | Falling further behind every tick; ingestion is slower than the chain | Step 3 |
| Lag drops to ~0 after a restart | The process was wedged on one request | Step 7 confirms recovery |

`plimsoll_ingested_ledger` is the ledger the ingester last reported reaching.
It moves on every scan, so a current value proves nothing on its own.

## Step 3 — Inspect RPC connectivity

Ask the configured RPC for its latest ledger and compare it with the number from
step 1. First confirm which endpoint the instance is using:

```bash
curl -s "$INDEXER/v1/network" | jq .
```

Then call it directly:

```bash
curl -sS -m 10 "$STELLAR_RPC_URL" \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getLatestLedger"}' | jq .
```

Expected: `result.sequence` is at or very near the network head, and no `error`
object. Problems to look for:

| Response | Cause | Action |
| --- | --- | --- |
| Connection refused, DNS failure, TLS error | Network path or the URL is wrong | Check `STELLAR_RPC_URL` against `/v1/network`; try the endpoint from the host |
| `context deadline exceeded` / timeout | RPC overloaded or unreachable | Retry; if persistent, point at another endpoint |
| `-32001` / `429 Too Many Requests` | Node rate limiting | The client backs off and logs `rpc node is rate limiting; backing off`; raise the node limit or lower `INGEST_WORKERS` |
| `sequence` far behind Horizon | Endpoint lagging | Compare with `HORIZON_URL`; replace the endpoint |

If several endpoints are configured (`STELLAR_RPC_URLS`), the drift gauges show
which one is behind:

```bash
curl -s "$INDEXER/metrics" | grep '^plimsoll_rpc_last_seen_ledger'
```

A spread above `MAX_RPC_DRIFT_LEDGERS` (default 10) is the warning `rpc
endpoints have drifted apart` in the logs; remove or replace the lagging
endpoint and restart (step 6).

Next, prove that `getEvents` itself works for the coverage ledger. Read the id
from `/v1/network`, then request one event at the ledger from step 1:

```bash
LEDGER=$(curl -s "$INDEXER/healthz" | jq -r '.ingested_to_ledger')
COVERAGE=$(curl -s "$INDEXER/v1/network" | jq -r '.coverage_ledger_id')

curl -sS -m 10 "$STELLAR_RPC_URL" \
  -H 'Content-Type: application/json' \
  -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getEvents\",\"params\":{\"startLedger\":$LEDGER,\"filters\":[{\"type\":\"contract\",\"contractIds\":[\"$COVERAGE\"]}],\"pagination\":{\"limit\":1}}}" | jq .
```

- A `result` with `latestLedger` means the RPC serves events and the problem is
  on the indexer side.
- An error that the requested ledger is outside retention means the cursor is
  older than the RPC's roughly seven-day window. Restarting cannot recover that
  gap; see step 8.
- An `invalid contract` error means `COVERAGE_LEDGER_ID` and the network do not
  match the RPC the instance is talking to. Fix the configuration before
  restarting.

Also check the ingest logs for the failure mode:

```bash
docker compose logs --since 30m indexer | grep -E 'job failed|rate limiting|retention|drifted'
```

On a hosted platform, filter the log stream on `job=ingest` and level `error`
over the same window.

## Step 4 — Examine the last-processed ledger

`/healthz` is a summary. The cursor table is the detail: one row per contract
stream, plus the reporter watcher and the legacy combined cursor.

```bash
psql "$DATABASE_URL" -c "
  SELECT name,
         ledger       AS scanned_ledger,
         event_ledger AS last_event_ledger,
         event_at     AS last_event_at,
         now() - updated_at AS since_update
  FROM ingest_cursor
  ORDER BY name;"
```

Example:

```
               name                | scanned_ledger | last_event_ledger |     last_event_at      |  since_update
-----------------------------------+----------------+-------------------+------------------------+----------------
 plimsoll-events:CC2QQ7R4...MN4D   |        5453219 |           5453219 | 2026-11-30 10:02:11+00 | 00:00:09
 plimsoll-events:CCZCBR7M...7GOB   |        5451379 |           5450110 | 2026-11-29 23:40:02+00 | 00:41:12
 reporters                         |        5453210 |           5453201 | 2026-11-30 10:01:48+00 | 00:00:32
```

What to look for:

- `plimsoll-events:<coverage contract>` and
  `plimsoll-events:<registry contract>` are the two live streams.
  `plimsoll-events` on its own is the legacy cursor, kept for upgrades and used
  when only one contract is configured.
- A row whose `since_update` is more than a few `INGEST_INTERVAL`s old (default
  10s) is the stream that is stuck. In the example the registry stream is
  nearly an hour behind.
- `last_event_ledger` far below `scanned_ledger` means pages are arriving but
  no recognised events are stored. That points at a wrong contract id, a wrong
  network, or a decoder that no longer matches the contracts — not at RPC.
- `scanned_ledger` standing still while `since_update` grows means the scan
  itself has stopped: a hung RPC call or a database error.

Confirm the newest rows the tables actually hold, which should track
`last_event_ledger`:

```bash
psql "$DATABASE_URL" -c "
  SELECT 'supply' AS kind, max(posted_ledger) AS ledger, max(posted_at) AS at
  FROM supply_snapshots
  UNION ALL
  SELECT 'reports', max(posted_ledger), max(posted_at) FROM reserve_reports;"
```

If the cursors are advancing and the tables are current, the alert was about a
quiet period rather than a stall. Confirm the poster is running, since a healthy
poster is what raises fresh `supply_posted` events, and check whether the
instance is read-only (`supply posting disabled` in the logs is expected there).

## Step 5 — Choose the repair

| Finding | Repair |
| --- | --- |
| One stream stuck, RPC healthy | Restart the worker (step 6) |
| Cursor older than RPC retention | Restart once, then backfill or accept the reconciler repair (step 8) |
| RPC unreachable from the host | Fix networking or `STELLAR_RPC_URL`, then restart (step 6) |
| One endpoint of several lagging | Remove the endpoint from `STELLAR_RPC_URLS`, restart (step 6) |
| Contract ids or network wrong | Fix the configuration; do not restart until it is corrected |
| History is wrong, not just missing | Reindex (step 8) |
| Tables current, no events expected | Nothing to repair; review the alert threshold and the poster |

Never delete rows from `ingest_cursor` by hand. A cursor older than RPC
retention is handled deliberately: the ingester logs `ingest cursor is older
than RPC retention; restarting from the oldest ledger RPC serves and skipping
the gap` and recovers once per run. Reindex is the supported way to reset it.

## Step 6 — Restart the worker safely

A restart is safe. It deletes nothing, pending schema migrations are applied on
start under an advisory lock, and the ingester resumes from the cursors in
step 4. Ingest, the reporter watcher and reconcile each run once before the
server starts listening.

Before restarting, save the evidence for the incident:

```bash
curl -s "$INDEXER/healthz"     > /tmp/health-before.json
curl -s "$INDEXER/metrics"     > /tmp/metrics-before.txt 2>/dev/null
psql "$DATABASE_URL" -c "SELECT * FROM ingest_cursor ORDER BY name;" \
  > /tmp/cursors-before.txt
```

Then stop the process with `SIGTERM` and let it drain. Do **not** use `kill -9`
while a post or an ingest transaction is in flight; graceful shutdown gets
`SHUTDOWN_TIMEOUT` (default 30s) to finish in-flight jobs and close connections.

Pick the command for the platform:

```bash
# Local process: find it, then signal it.
pgrep -af plimsoll-indexer
kill -TERM "$(pgrep -f 'plimsoll-indexer$' | head -1)"

# Compose: stop grace period defaults to 10s, shorter than SHUTDOWN_TIMEOUT,
# so give it 40s explicitly.
docker compose stop -t 40 indexer
docker compose up -d indexer

# systemd
sudo systemctl restart plimsoll-indexer

# Kubernetes: rollout restart honours terminationGracePeriodSeconds; make sure
# it is larger than SHUTDOWN_TIMEOUT before relying on it.
kubectl rollout restart deployment/plimsoll-indexer
```

On Render, use the dashboard's restart/manual deploy action; the platform sends
`SIGTERM` and waits for the instance to exit.

Watch for these log lines while it restarts:

- `starting plimsoll-indexer` — the process came back.
- `invalid configuration` followed by a table — the environment is wrong; it
  exits before touching the database or the network. Fix and restart again.
- `listening` — the HTTP server is up, which happens after ingest, reporters
  and reconcile have run once.
- `shutdown deadline reached with jobs still running` — the drain overran
  `SHUTDOWN_TIMEOUT`. The next start is still safe (rows are keyed by event id),
  but note which job was slow.
- `ingest cursor is older than RPC retention ... skipping the gap` — expected
  after a long outage; continue to step 8.

Only one full worker should ingest against a database in normal operation.
Extra instances are safe for reads, but avoid running two ingesters over the
same contract streams at once.

## Step 7 — Verify recovery

```bash
curl -s "$INDEXER/healthz" | jq .
curl -s "$INDEXER/metrics" | grep -E \
  '^plimsoll_(ingested_ledger|ingest_lag_ledgers)'
psql "$DATABASE_URL" -c "
  SELECT name, ledger, event_ledger, event_at, now() - updated_at AS since_update
  FROM ingest_cursor ORDER BY name;"
```

Recovery looks like:

- `last_event_age_seconds` falls, then stops growing.
- `plimsoll_ingest_lag_ledgers` returns to single digits and stays there.
- Every cursor row's `since_update` is a few seconds old and `scanned_ledger`
  moves between two reads 30 seconds apart.
- The log shows `ingested events` with `stream` and `latest_ledger`, and no new
  `job failed` entries with `job=ingest`.

If the metrics still show a growing lag and the logs still show RPC timeouts,
the restart did not help: the problem is upstream of the process. Return to
step 3 rather than restarting repeatedly.

## Step 8 — When a restart is not enough

**A gap inside RPC retention.** Re-ingest a ledger range without deleting
anything or moving the ingest cursor. `-dry-run` needs no database and reports
what the range holds:

```bash
go run ./cmd/plimsoll-indexer replay -from 5034380 -to 5035000 -dry-run
go run ./cmd/plimsoll-indexer replay -from 5034380 -to 5035000
```

Rows are keyed by event id, so the command is idempotent and can run beside the
live indexer.

**Bad or incomplete history.** Discard from a ledger and replay from RPC. Start
with `-dry-run` to see the row counts:

```bash
go run ./cmd/plimsoll-indexer reindex --from-ledger 5034380 --dry-run
go run ./cmd/plimsoll-indexer reindex --from-ledger 5034380
```

Reindex deletes listings, snapshots and reports at or after the ledger, resets
the ingest cursor and replays. Reporters are current state, not an event log, so
they are updated idempotently instead of deleted.

**A gap outside RPC retention.** Events older than the RPC window are gone.
Import them from the history archives with Stellar Core v23 or later on `PATH`:

```bash
go run ./cmd/plimsoll-indexer backfill --from 5000000 --to 5100000
```

Start with a 1,000-ledger sample and use its progress logs to estimate the
range; see "Backfilling archived events" in the [README](../README.md). Without
a backfill, the reconciler still restores each asset's latest supply and report
from contract state, marked `"source": "chain"`, but the history inside the gap
stays missing.

**A decoder change.** Raw events are already stored. Deploy the new binary and
run the no-argument replay once; it re-decodes every raw event in chain order
and leaves existing rows alone:

```bash
go run ./cmd/plimsoll-indexer replay
```

## Escalating

If none of the above restores ingestion, collect and attach:

- `/tmp/health-before.json` and `/tmp/cursors-before.txt` from step 6;
- the last 200 lines of the worker log containing `job=ingest`;
- the RPC responses from step 3 and the output of `/v1/network`;
- the version from the start-up log (`starting plimsoll-indexer` carries
  `version` and `commit`).

Open an issue with those, or a thread in GitHub Discussions. Do not work around
a stall by editing `raw_events` or deleting cursor rows: both hide the cause and
make the next diagnosis harder.

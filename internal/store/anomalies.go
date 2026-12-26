package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// Queries behind the daily anomaly summary (worker.AnomalyEmail) and the
// bookkeeping that sends each day's summary once.
//
// Every list query takes a limit and also returns how many rows matched in
// all, so the email can say "and 12 more" instead of growing without bound.

// SupplyDrop is a supply snapshot that fell against the asset's previous one.
// DropBps is (previous - current) * 10_000 / previous, rounded down.
type SupplyDrop struct {
	SAC      string
	Code     string
	Previous *big.Int
	Current  *big.Int
	DropBps  int64
	AtLedger uint32
	PostedAt time.Time
	TxHash   string
}

// SupplyDrops returns the snapshots posted in [start, end) whose amount fell
// by at least minDropBps basis points against the asset's previous snapshot,
// largest drop first.
func (s *Store) SupplyDrops(ctx context.Context, start, end time.Time, minDropBps int64, limit int) ([]SupplyDrop, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.sac, COALESCE(a.code, ''), p.amount::text, s.amount::text,
		       div((p.amount - s.amount) * 10000, p.amount)::bigint AS drop_bps,
		       s.at_ledger, s.posted_at, s.tx_hash,
		       count(*) OVER ()
		FROM supply_snapshot_values s
		JOIN LATERAL (
		    SELECT amount FROM supply_snapshot_values p
		    WHERE p.sac = s.sac AND p.at_ledger < s.at_ledger
		    ORDER BY p.at_ledger DESC
		    LIMIT 1
		) p ON true
		LEFT JOIN assets a ON a.sac = s.sac
		WHERE s.posted_at >= $1 AND s.posted_at < $2
		  AND p.amount > 0 AND s.amount < p.amount
		  AND (p.amount - s.amount) * 10000 >= $3::numeric * p.amount
		ORDER BY drop_bps DESC, s.sac, s.at_ledger
		LIMIT $4`, start, end, minDropBps, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query supply drops: %w", err)
	}
	defer rows.Close()
	var out []SupplyDrop
	var total int64
	for rows.Next() {
		var d SupplyDrop
		var prev, cur string
		var ledger int64
		if err := rows.Scan(&d.SAC, &d.Code, &prev, &cur, &d.DropBps, &ledger, &d.PostedAt, &d.TxHash, &total); err != nil {
			return nil, 0, fmt.Errorf("scan supply drop: %w", err)
		}
		var ok bool
		if d.Previous, ok = new(big.Int).SetString(prev, 10); !ok {
			return nil, 0, fmt.Errorf("supply drop %s: bad amount %q", d.SAC, prev)
		}
		if d.Current, ok = new(big.Int).SetString(cur, 10); !ok {
			return nil, 0, fmt.Errorf("supply drop %s: bad amount %q", d.SAC, cur)
		}
		d.AtLedger = uint32(ledger)
		d.PostedAt = d.PostedAt.UTC()
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read supply drops: %w", err)
	}
	return out, total, nil
}

// DocCheckFailure is a reserve report whose document did not hash to the
// doc_hash posted on chain ("mismatch") or could not be fetched
// ("unreachable").
type DocCheckFailure struct {
	SAC      string
	Code     string
	Tier     uint32
	Reporter string
	DocURI   string
	Result   string
	PostedAt time.Time
	TxHash   string
}

// FailedDocChecks returns the reports posted in [start, end) whose document
// check failed, newest first. Reports not checked yet are not included.
func (s *Store) FailedDocChecks(ctx context.Context, start, end time.Time, limit int) ([]DocCheckFailure, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.sac, COALESCE(a.code, ''), r.tier, r.reporter, r.doc_uri, r.doc_check,
		       r.posted_at, r.tx_hash, count(*) OVER ()
		FROM reserve_reports r
		LEFT JOIN assets a ON a.sac = r.sac
		WHERE r.posted_at >= $1 AND r.posted_at < $2
		  AND r.doc_check IN ('mismatch', 'unreachable')
		ORDER BY r.posted_at DESC, r.event_id DESC
		LIMIT $3`, start, end, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query failed doc checks: %w", err)
	}
	defer rows.Close()
	var out []DocCheckFailure
	var total int64
	for rows.Next() {
		var f DocCheckFailure
		var tier int16
		if err := rows.Scan(&f.SAC, &f.Code, &tier, &f.Reporter, &f.DocURI, &f.Result, &f.PostedAt, &f.TxHash, &total); err != nil {
			return nil, 0, fmt.Errorf("scan failed doc check: %w", err)
		}
		f.Tier = uint32(tier)
		f.PostedAt = f.PostedAt.UTC()
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read failed doc checks: %w", err)
	}
	return out, total, nil
}

// StaleSupply is a listed asset whose newest supply snapshot is older than the
// cutoff, or that has none. LastPostedAt and LastLedger are nil for an asset
// that was never posted.
type StaleSupply struct {
	SAC          string
	Code         string
	LastPostedAt *time.Time
	LastLedger   *uint32
}

// StaleSupplies returns the assets listed before cutoff whose newest supply
// snapshot was posted before cutoff, or that have never been posted, oldest
// first. Frozen assets and assets aliased to a successor are retired, so they
// are left out: nothing is expected to post for them.
func (s *Store) StaleSupplies(ctx context.Context, cutoff time.Time, limit int) ([]StaleSupply, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT a.sac, a.code, sn.posted_at, sn.at_ledger, count(*) OVER ()
		FROM assets a
		LEFT JOIN LATERAL (
		    SELECT posted_at, at_ledger FROM supply_snapshots
		    WHERE sac = a.sac
		    ORDER BY at_ledger DESC
		    LIMIT 1
		) sn ON true
		WHERE a.listed_at < $1
		  AND (sn.posted_at IS NULL OR sn.posted_at < $1)
		  AND NOT EXISTS (SELECT 1 FROM asset_freezes f WHERE f.sac = a.sac AND f.frozen)
		  AND NOT EXISTS (SELECT 1 FROM asset_aliases al WHERE al.old_sac = a.sac)
		ORDER BY sn.posted_at ASC NULLS FIRST, a.sac
		LIMIT $2`, cutoff, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query stale supplies: %w", err)
	}
	defer rows.Close()
	var out []StaleSupply
	var total int64
	for rows.Next() {
		var st StaleSupply
		var ledger *int64
		if err := rows.Scan(&st.SAC, &st.Code, &st.LastPostedAt, &ledger, &total); err != nil {
			return nil, 0, fmt.Errorf("scan stale supply: %w", err)
		}
		if st.LastPostedAt != nil {
			t := st.LastPostedAt.UTC()
			st.LastPostedAt = &t
		}
		if ledger != nil {
			l := uint32(*ledger)
			st.LastLedger = &l
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read stale supplies: %w", err)
	}
	return out, total, nil
}

// OpenedDispute is a dispute opened against a reserve report.
type OpenedDispute struct {
	SAC             string
	Code            string
	Reporter        string
	Disputer        string
	ReportAsOf      time.Time
	OpenedAt        time.Time
	HoldUntilLedger uint32
	Status          string
}

// DisputesOpened returns the disputes opened in [start, end), newest first,
// whatever their status now.
func (s *Store) DisputesOpened(ctx context.Context, start, end time.Time, limit int) ([]OpenedDispute, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT d.sac, COALESCE(a.code, ''), d.reporter, d.disputer, d.report_as_of, d.opened_at,
		       d.hold_until_ledger, d.status, count(*) OVER ()
		FROM disputes d
		LEFT JOIN assets a ON a.sac = d.sac
		WHERE d.opened_at >= $1 AND d.opened_at < $2
		ORDER BY d.opened_at DESC, d.id DESC
		LIMIT $3`, start, end, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query opened disputes: %w", err)
	}
	defer rows.Close()
	var out []OpenedDispute
	var total int64
	for rows.Next() {
		var d OpenedDispute
		var hold int64
		if err := rows.Scan(&d.SAC, &d.Code, &d.Reporter, &d.Disputer, &d.ReportAsOf, &d.OpenedAt, &hold, &d.Status, &total); err != nil {
			return nil, 0, fmt.Errorf("scan opened dispute: %w", err)
		}
		d.HoldUntilLedger = uint32(hold)
		d.ReportAsOf = d.ReportAsOf.UTC()
		d.OpenedAt = d.OpenedAt.UTC()
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read opened disputes: %w", err)
	}
	return out, total, nil
}

// FreezesIn returns the assets frozen in [start, end) that are still frozen,
// newest freeze first.
func (s *Store) FreezesIn(ctx context.Context, start, end time.Time, limit int) ([]FrozenAsset, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT f.sac, COALESCE(a.code, ''), COALESCE(a.issuer, ''), a.sac IS NOT NULL,
		       f.reason, f.frozen_by, f.frozen_ledger, f.frozen_at, COALESCE(f.frozen_tx_hash, ''),
		       al.new_sac, count(*) OVER ()
		FROM asset_freezes f
		LEFT JOIN assets a ON a.sac = f.sac
		LEFT JOIN asset_aliases al ON al.old_sac = f.sac
		WHERE f.frozen AND f.frozen_at >= $1 AND f.frozen_at < $2
		ORDER BY f.frozen_ledger DESC, f.sac
		LIMIT $3`, start, end, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query freezes: %w", err)
	}
	defer rows.Close()
	var out []FrozenAsset
	var total int64
	for rows.Next() {
		var a FrozenAsset
		var ledger int64
		if err := rows.Scan(&a.SAC, &a.Code, &a.Issuer, &a.Listed, &a.Reason, &a.FrozenBy,
			&ledger, &a.FrozenAt, &a.TxHash, &a.Successor, &total); err != nil {
			return nil, 0, fmt.Errorf("scan freeze: %w", err)
		}
		a.FrozenLedger = uint32(ledger)
		a.FrozenAt = a.FrozenAt.UTC()
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read freezes: %w", err)
	}
	return out, total, nil
}

// DeadLetters summarises the webhook deliveries one endpoint gave up on.
// URL is the registered destination; callers that show it to people should
// reduce it to its host, since a URL may carry a token.
type DeadLetters struct {
	WebhookID    int64
	URL          string
	Count        int64
	LastError    string
	LastFailedAt time.Time
}

// WebhookDeadLetters groups the deliveries dead-lettered in [start, end) by
// webhook, most failures first.
func (s *Store) WebhookDeadLetters(ctx context.Context, start, end time.Time, limit int) ([]DeadLetters, int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT d.webhook_id, w.url, count(*), max(d.failed_at),
		       (array_agg(d.last_error ORDER BY d.failed_at DESC, d.id DESC))[1],
		       count(*) OVER ()
		FROM webhook_dlq d
		JOIN webhooks w ON w.id = d.webhook_id
		WHERE d.failed_at >= $1 AND d.failed_at < $2
		GROUP BY d.webhook_id, w.url
		ORDER BY count(*) DESC, d.webhook_id
		LIMIT $3`, start, end, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("query webhook dead letters: %w", err)
	}
	defer rows.Close()
	var out []DeadLetters
	var total int64
	for rows.Next() {
		var d DeadLetters
		if err := rows.Scan(&d.WebhookID, &d.URL, &d.Count, &d.LastFailedAt, &d.LastError, &total); err != nil {
			return nil, 0, fmt.Errorf("scan webhook dead letters: %w", err)
		}
		d.LastFailedAt = d.LastFailedAt.UTC()
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read webhook dead letters: %w", err)
	}
	return out, total, nil
}

// CoverageInput is what coverage.Compute needs for one asset: its newest
// supply snapshot (nil when there is none) and its newest report per tier.
type CoverageInput struct {
	SAC     string
	Code    string
	Supply  *coverage.Supply
	Reports map[uint32]coverage.Report
}

// CoverageInputs reads every listed asset's newest supply snapshot and newest
// report per tier from the latest_coverage view, in asset order. Frozen and
// aliased assets are left out, as in StaleSupplies.
func (s *Store) CoverageInputs(ctx context.Context) ([]CoverageInput, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT lc.sac, a.code,
		       lc.supply_amount::text, lc.supply_ledger, lc.supply_posted_at,
		       lc.tier, lc.report_amount::text, lc.as_of, lc.report_posted_at,
		       COALESCE(lc.reporter, ''), COALESCE(lc.doc_uri, '')
		FROM latest_coverage lc
		JOIN assets a ON a.sac = lc.sac
		WHERE NOT EXISTS (SELECT 1 FROM asset_freezes f WHERE f.sac = lc.sac AND f.frozen)
		  AND NOT EXISTS (SELECT 1 FROM asset_aliases al WHERE al.old_sac = lc.sac)
		ORDER BY lc.sac, lc.tier`)
	if err != nil {
		return nil, fmt.Errorf("query coverage inputs: %w", err)
	}
	defer rows.Close()
	var out []CoverageInput
	for rows.Next() {
		var (
			sac, code            string
			supplyAmount         *string
			supplyLedger         *int64
			supplyPostedAt       *time.Time
			tier                 int16
			reportAmount         *string
			asOf, reportPostedAt *time.Time
			reporter, docURI     string
		)
		if err := rows.Scan(&sac, &code, &supplyAmount, &supplyLedger, &supplyPostedAt,
			&tier, &reportAmount, &asOf, &reportPostedAt, &reporter, &docURI); err != nil {
			return nil, fmt.Errorf("scan coverage input: %w", err)
		}
		if len(out) == 0 || out[len(out)-1].SAC != sac {
			in := CoverageInput{SAC: sac, Code: code, Reports: map[uint32]coverage.Report{}}
			if supplyAmount != nil && supplyLedger != nil && supplyPostedAt != nil {
				amount, ok := new(big.Int).SetString(*supplyAmount, 10)
				if !ok {
					return nil, fmt.Errorf("coverage input %s: bad supply %q", sac, *supplyAmount)
				}
				in.Supply = &coverage.Supply{Amount: amount, Ledger: uint32(*supplyLedger), PostedAt: supplyPostedAt.UTC()}
			}
			out = append(out, in)
		}
		if tier == 0 || reportAmount == nil || asOf == nil {
			continue
		}
		amount, ok := new(big.Int).SetString(*reportAmount, 10)
		if !ok {
			return nil, fmt.Errorf("coverage input %s: bad report amount %q", sac, *reportAmount)
		}
		r := coverage.Report{Tier: uint32(tier), Amount: amount, AsOf: asOf.UTC(), Reporter: reporter, DocURI: docURI}
		if reportPostedAt != nil {
			r.PostedAt = reportPostedAt.UTC()
		}
		out[len(out)-1].Reports[uint32(tier)] = r
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read coverage inputs: %w", err)
	}
	return out, nil
}

// ---- send-once bookkeeping --------------------------------------------------

// Anomaly email run states, as stored in anomaly_email_runs.status.
const (
	AnomalyEmailSending = "sending"
	AnomalyEmailSent    = "sent"
	AnomalyEmailSkipped = "skipped"
	AnomalyEmailFailed  = "failed"
)

// ClaimAnomalyEmail takes the right to send the summary of [start, end). It
// succeeds for the first caller, and later for one caller at a time while the
// window has neither been sent nor skipped, its lease has expired at now, and
// fewer than maxAttempts attempts were made. The claim is held until
// lockedUntil. attempt is the number of this attempt, from 1.
func (s *Store) ClaimAnomalyEmail(ctx context.Context, start, end, now, lockedUntil time.Time, maxAttempts int) (attempt int, claimed bool, err error) {
	err = s.pool.QueryRow(ctx, `
		INSERT INTO anomaly_email_runs (window_end, window_start, status, attempts, locked_until, started_at)
		VALUES ($1, $2, 'sending', 1, $4, $3)
		ON CONFLICT (window_end) DO UPDATE
		SET status = 'sending', attempts = anomaly_email_runs.attempts + 1,
		    locked_until = EXCLUDED.locked_until, started_at = EXCLUDED.started_at,
		    finished_at = NULL
		WHERE anomaly_email_runs.status NOT IN ('sent', 'skipped')
		  AND anomaly_email_runs.attempts < $5
		  AND anomaly_email_runs.locked_until <= $3
		RETURNING attempts`, end, start, now, lockedUntil, maxAttempts).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("claim anomaly email for %s: %w", end.UTC().Format(time.RFC3339), err)
	}
	return attempt, true, nil
}

// AnomalyEmailOutcome is how one attempt ended.
type AnomalyEmailOutcome struct {
	// Status is AnomalyEmailSent, AnomalyEmailSkipped or AnomalyEmailFailed.
	Status     string
	Provider   string
	Recipients int
	Anomalies  int
	MessageID  string
	// Error is why a failed attempt failed. It must not contain credentials.
	Error      string
	FinishedAt time.Time
	// RetryAfter is when a failed window may be claimed again.
	RetryAfter time.Time
}

// FinishAnomalyEmail records how the attempt holding the claim on the window
// that ends at end turned out.
func (s *Store) FinishAnomalyEmail(ctx context.Context, end time.Time, o AnomalyEmailOutcome) error {
	switch o.Status {
	case AnomalyEmailSent, AnomalyEmailSkipped, AnomalyEmailFailed:
	default:
		return fmt.Errorf("finish anomaly email: unknown status %q", o.Status)
	}
	lockedUntil := o.FinishedAt
	if o.Status == AnomalyEmailFailed && o.RetryAfter.After(lockedUntil) {
		lockedUntil = o.RetryAfter
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE anomaly_email_runs
		SET status = $2, provider = $3, recipients = $4, anomalies = $5, message_id = $6,
		    last_error = $7, finished_at = $8, locked_until = $9
		WHERE window_end = $1 AND status = 'sending'`,
		end, o.Status, o.Provider, o.Recipients, o.Anomalies, o.MessageID, o.Error, o.FinishedAt, lockedUntil)
	if err != nil {
		return fmt.Errorf("finish anomaly email for %s: %w", end.UTC().Format(time.RFC3339), err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("finish anomaly email for %s: %w", end.UTC().Format(time.RFC3339), ErrNotFound)
	}
	return nil
}

// AnomalyEmailRun is the stored record of one summary window.
type AnomalyEmailRun struct {
	WindowStart time.Time
	WindowEnd   time.Time
	Status      string
	Attempts    int
	Provider    string
	Recipients  int
	Anomalies   int
	MessageID   string
	LastError   string
	FinishedAt  *time.Time
}

// AnomalyEmailRunFor returns the record of the window ending at end.
func (s *Store) AnomalyEmailRunFor(ctx context.Context, end time.Time) (AnomalyEmailRun, error) {
	var r AnomalyEmailRun
	err := s.pool.QueryRow(ctx, `
		SELECT window_start, window_end, status, attempts, provider, recipients, anomalies,
		       message_id, last_error, finished_at
		FROM anomaly_email_runs WHERE window_end = $1`, end).Scan(
		&r.WindowStart, &r.WindowEnd, &r.Status, &r.Attempts, &r.Provider, &r.Recipients,
		&r.Anomalies, &r.MessageID, &r.LastError, &r.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	if err != nil {
		return r, fmt.Errorf("read anomaly email run: %w", err)
	}
	r.WindowStart, r.WindowEnd = r.WindowStart.UTC(), r.WindowEnd.UTC()
	if r.FinishedAt != nil {
		t := r.FinishedAt.UTC()
		r.FinishedAt = &t
	}
	return r, nil
}

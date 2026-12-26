package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/url"
	"sort"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/mailer"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// anomalyStore is the storage surface the daily anomaly summary needs.
type anomalyStore interface {
	ClaimAnomalyEmail(ctx context.Context, start, end, now, lockedUntil time.Time, maxAttempts int) (int, bool, error)
	FinishAnomalyEmail(ctx context.Context, end time.Time, o store.AnomalyEmailOutcome) error
	SupplyDrops(ctx context.Context, start, end time.Time, minDropBps int64, limit int) ([]store.SupplyDrop, int64, error)
	FailedDocChecks(ctx context.Context, start, end time.Time, limit int) ([]store.DocCheckFailure, int64, error)
	StaleSupplies(ctx context.Context, cutoff time.Time, limit int) ([]store.StaleSupply, int64, error)
	DisputesOpened(ctx context.Context, start, end time.Time, limit int) ([]store.OpenedDispute, int64, error)
	FreezesIn(ctx context.Context, start, end time.Time, limit int) ([]store.FrozenAsset, int64, error)
	WebhookDeadLetters(ctx context.Context, start, end time.Time, limit int) ([]store.DeadLetters, int64, error)
	CoverageInputs(ctx context.Context) ([]store.CoverageInput, error)
}

// Defaults for the AnomalyEmail fields left zero.
const (
	defaultAnomalyItemLimit   = 25
	defaultAnomalyMaxAttempts = 5
	defaultAnomalyRetryDelay  = 15 * time.Minute
	defaultAnomalyLease       = 10 * time.Minute
	anomalyFinishTimeout      = 30 * time.Second
)

// AnomalyEmail emails a summary of the last 24 hours' anomalies once a day.
//
// Run is meant to be called every minute. Once the day's send time (SendAt
// after midnight UTC) has passed it claims the window that ended then, so the
// summary goes out once however many instances run it: the first to claim the
// window sends, and the others find it taken. A failed send is retried on a
// later run, RetryDelay after the failure, up to MaxAttempts times. An
// indexer that was down at the send time sends the missed summary when it
// comes back the same day; a day it is down for entirely is not sent later.
//
// The summary reports:
//   - supply snapshots that fell by SupplyDropBps or more against the
//     previous one;
//   - assets whose coverage, chosen and rounded as coverage() does on chain,
//     is below CoverageMinBps;
//   - assets whose newest supply snapshot is older than StaleSupplyAfter;
//   - reserve documents that did not match their on-chain hash or could not
//     be fetched;
//   - disputes opened, assets frozen, and webhook deliveries dead-lettered in
//     the window.
//
// Frozen assets and assets aliased to a successor are retired: they are not
// reported as stale or under-covered.
type AnomalyEmail struct {
	Store  anomalyStore
	Sender mailer.Sender
	From   string
	To     []string

	// SendAt is the time of day, in UTC, as an offset from midnight.
	SendAt time.Duration
	// SendEmpty sends a summary on days with nothing to report.
	SendEmpty     bool
	SubjectPrefix string

	SupplyDropBps    int64
	CoverageMinBps   uint32
	StaleSupplyAfter time.Duration

	// ItemLimit caps how many rows each section lists; the rest are counted.
	ItemLimit int
	// MaxAttempts, RetryDelay and Lease govern retries and how long a claim
	// is held before another instance may take over a stalled attempt.
	MaxAttempts int
	RetryDelay  time.Duration
	Lease       time.Duration

	Log *slog.Logger
	Now func() time.Time
}

// AnomalySummary is everything one summary reports. Each list holds at most
// the item limit; the matching Total counts every match.
type AnomalySummary struct {
	Start, End time.Time

	SupplyDropBps    int64
	CoverageMinBps   uint32
	StaleSupplyAfter time.Duration

	SupplyDrops        []store.SupplyDrop
	SupplyDropsTotal   int64
	Shortfalls         []CoverageShortfall
	ShortfallsTotal    int64
	StaleSupplies      []store.StaleSupply
	StaleSuppliesTotal int64
	DocChecks          []store.DocCheckFailure
	DocChecksTotal     int64
	Disputes           []store.OpenedDispute
	DisputesTotal      int64
	Freezes            []store.FrozenAsset
	FreezesTotal       int64
	DeadLetters        []store.DeadLetters
	DeadLettersTotal   int64
}

// Total is the number of anomalies in the summary.
func (s AnomalySummary) Total() int64 {
	return s.SupplyDropsTotal + s.ShortfallsTotal + s.StaleSuppliesTotal + s.DocChecksTotal +
		s.DisputesTotal + s.FreezesTotal + s.DeadLettersTotal
}

// CoverageShortfall is an asset whose live coverage is below the threshold.
type CoverageShortfall struct {
	SAC        string
	Code       string
	Bps        uint32
	Tier       uint32
	Supply     *big.Int
	Reserves   *big.Int
	ReportAsOf time.Time
}

func (w *AnomalyEmail) now() time.Time {
	if w.Now != nil {
		return w.Now().UTC()
	}
	return time.Now().UTC()
}

func (w *AnomalyEmail) log() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

func positiveOr[T int | time.Duration](v, fallback T) T {
	if v > 0 {
		return v
	}
	return fallback
}

// Window returns the most recent summary window that has ended at now: the
// 24 hours up to the latest SendAt at or before now.
func (w *AnomalyEmail) Window(now time.Time) (start, end time.Time) {
	now = now.UTC()
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	end = midnight.Add(w.SendAt)
	if now.Before(end) {
		end = end.AddDate(0, 0, -1)
	}
	return end.AddDate(0, 0, -1), end
}

// Run sends the latest window's summary unless it was already sent.
func (w *AnomalyEmail) Run(ctx context.Context) error {
	if w.Store == nil || w.Sender == nil {
		return errors.New("anomaly email: store and sender are required")
	}
	now := w.now()
	start, end := w.Window(now)
	attempt, claimed, err := w.Store.ClaimAnomalyEmail(ctx, start, end, now,
		now.Add(positiveOr(w.Lease, defaultAnomalyLease)), positiveOr(w.MaxAttempts, defaultAnomalyMaxAttempts))
	if err != nil {
		return fmt.Errorf("anomaly email: %w", err)
	}
	if !claimed {
		return nil
	}
	log := w.log().With("window_end", end.Format(time.RFC3339), "attempt", attempt)

	summary, err := w.Collect(ctx, start, end)
	if err != nil {
		return w.fail(ctx, end, store.AnomalyEmailOutcome{}, err)
	}
	total := summary.Total()
	if total == 0 && !w.SendEmpty {
		w.finish(ctx, end, store.AnomalyEmailOutcome{Status: store.AnomalyEmailSkipped, Provider: w.Sender.Provider()})
		log.Info("no anomalies; summary not sent")
		return nil
	}

	msg := mailer.Message{
		From:    w.From,
		To:      w.To,
		Subject: AnomalySubject(w.SubjectPrefix, summary),
		Text:    RenderAnomalyText(summary),
	}
	if msg.HTML, err = RenderAnomalyHTML(summary); err != nil {
		return w.fail(ctx, end, store.AnomalyEmailOutcome{Anomalies: int(total)}, err)
	}
	id, err := w.Sender.Send(ctx, msg)
	if err != nil {
		return w.fail(ctx, end, store.AnomalyEmailOutcome{Recipients: len(w.To), Anomalies: int(total)}, err)
	}
	w.finish(ctx, end, store.AnomalyEmailOutcome{
		Status:     store.AnomalyEmailSent,
		Provider:   w.Sender.Provider(),
		Recipients: len(w.To),
		Anomalies:  int(total),
		MessageID:  id,
	})
	log.Info("anomaly summary sent", "provider", w.Sender.Provider(), "recipients", len(w.To), "anomalies", total, "message_id", id)
	return nil
}

// fail records a failed attempt, to be retried RetryDelay from now, and
// returns err for the scheduler to log.
func (w *AnomalyEmail) fail(ctx context.Context, end time.Time, o store.AnomalyEmailOutcome, err error) error {
	o.Status = store.AnomalyEmailFailed
	o.Provider = w.Sender.Provider()
	o.Error = err.Error()
	o.RetryAfter = w.now().Add(positiveOr(w.RetryDelay, defaultAnomalyRetryDelay))
	w.finish(ctx, end, o)
	return fmt.Errorf("anomaly email for window ending %s: %w", end.Format(time.RFC3339), err)
}

// finish records the outcome even while the indexer shuts down, so a summary
// that went out is not sent again by the next instance.
func (w *AnomalyEmail) finish(ctx context.Context, end time.Time, o store.AnomalyEmailOutcome) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), anomalyFinishTimeout)
	defer cancel()
	o.FinishedAt = w.now()
	if err := w.Store.FinishAnomalyEmail(ctx, end, o); err != nil {
		w.log().Error("record anomaly email outcome", "window_end", end.Format(time.RFC3339), "status", o.Status, "err", err)
	}
}

// Collect gathers the anomalies of [start, end).
func (w *AnomalyEmail) Collect(ctx context.Context, start, end time.Time) (AnomalySummary, error) {
	limit := positiveOr(w.ItemLimit, defaultAnomalyItemLimit)
	s := AnomalySummary{
		Start:            start.UTC(),
		End:              end.UTC(),
		SupplyDropBps:    w.SupplyDropBps,
		CoverageMinBps:   w.CoverageMinBps,
		StaleSupplyAfter: w.StaleSupplyAfter,
	}
	var err error
	if w.SupplyDropBps > 0 {
		if s.SupplyDrops, s.SupplyDropsTotal, err = w.Store.SupplyDrops(ctx, start, end, w.SupplyDropBps, limit); err != nil {
			return s, err
		}
	}
	if w.CoverageMinBps > 0 {
		if s.Shortfalls, s.ShortfallsTotal, err = w.shortfalls(ctx, limit); err != nil {
			return s, err
		}
	}
	if w.StaleSupplyAfter > 0 {
		if s.StaleSupplies, s.StaleSuppliesTotal, err = w.Store.StaleSupplies(ctx, end.Add(-w.StaleSupplyAfter), limit); err != nil {
			return s, err
		}
	}
	if s.DocChecks, s.DocChecksTotal, err = w.Store.FailedDocChecks(ctx, start, end, limit); err != nil {
		return s, err
	}
	if s.Disputes, s.DisputesTotal, err = w.Store.DisputesOpened(ctx, start, end, limit); err != nil {
		return s, err
	}
	if s.Freezes, s.FreezesTotal, err = w.Store.FreezesIn(ctx, start, end, limit); err != nil {
		return s, err
	}
	if s.DeadLetters, s.DeadLettersTotal, err = w.Store.WebhookDeadLetters(ctx, start, end, limit); err != nil {
		return s, err
	}
	// A webhook URL can carry a token in its path or query; the email names
	// the host only.
	for i := range s.DeadLetters {
		s.DeadLetters[i].URL = webhookHost(s.DeadLetters[i].URL)
	}
	return s, nil
}

// shortfalls computes every asset's coverage with the contract's rules
// (coverage.Compute, any tier) and keeps those below CoverageMinBps, lowest
// first. An asset with no supply snapshot or no report has no coverage
// figure and is not a shortfall; missing supply shows up as stale instead.
func (w *AnomalyEmail) shortfalls(ctx context.Context, limit int) ([]CoverageShortfall, int64, error) {
	inputs, err := w.Store.CoverageInputs(ctx)
	if err != nil {
		return nil, 0, err
	}
	var out []CoverageShortfall
	for _, in := range inputs {
		r := coverage.Compute(in.Supply, in.Reports, coverage.TierTranscribed)
		if r == nil || r.NothingIsOwed || r.Bps >= w.CoverageMinBps {
			continue
		}
		out = append(out, CoverageShortfall{
			SAC: in.SAC, Code: in.Code, Bps: r.Bps, Tier: r.Tier,
			Supply: r.Supply, Reserves: r.Reserves, ReportAsOf: r.ReportAsOf,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bps != out[j].Bps {
			return out[i].Bps < out[j].Bps
		}
		return out[i].SAC < out[j].SAC
	})
	total := int64(len(out))
	if len(out) > limit {
		out = out[:limit]
	}
	return out, total, nil
}

func webhookHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "(unparsable URL)"
	}
	return u.Host
}

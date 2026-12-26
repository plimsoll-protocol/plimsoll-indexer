package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// DefaultReporterMaxScore is the score a reporter holds while current.
const DefaultReporterMaxScore int32 = 1000

// scoreDecayStore is the storage surface score decay needs.
type scoreDecayStore interface {
	ReporterScoreInputs(ctx context.Context) ([]store.ReporterScoreInput, error)
	UpdateReporterScore(ctx context.Context, address string, score int32, at time.Time) error
}

// ReporterScoreDecay lowers the reputation score of reporters whose newest
// report is older than Grace. The score is recomputed from the last report
// date on every pass, so the job is idempotent and a reporter who reports
// again recovers the full score.
type ReporterScoreDecay struct {
	Store       scoreDecayStore
	Grace       time.Duration
	DecayPerDay int64
	// MaxScore is the score a current reporter holds. Zero means
	// DefaultReporterMaxScore.
	MaxScore int32
	Log      *slog.Logger
	Now      func() time.Time
}

// DecayedScore returns the score for a reporter whose last activity was at
// lastActivity. It stays at max until grace has passed, then drops by perDay
// for every full day, never below zero.
func DecayedScore(now, lastActivity time.Time, grace time.Duration, maxScore int32, perDay int64) int32 {
	if maxScore <= 0 {
		maxScore = DefaultReporterMaxScore
	}
	if perDay <= 0 || grace < 0 {
		grace = max(grace, 0)
		if perDay <= 0 {
			return maxScore
		}
	}
	elapsed := now.Sub(lastActivity)
	if elapsed <= grace {
		return maxScore
	}
	days := int64(elapsed-grace) / int64(24*time.Hour)
	if days <= 0 {
		return maxScore
	}
	score := int64(maxScore) - days*perDay
	if score < 0 {
		return 0
	}
	if score > int64(maxScore) {
		return maxScore
	}
	return int32(score)
}

// Run recomputes and stores the score of every active reporter once.
func (d *ReporterScoreDecay) Run(ctx context.Context) error {
	clock := d.Now
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	inputs, err := d.Store.ReporterScoreInputs(ctx)
	if err != nil {
		return fmt.Errorf("list reporter score inputs: %w", err)
	}
	maxScore := d.MaxScore
	if maxScore <= 0 {
		maxScore = DefaultReporterMaxScore
	}
	var errs []error
	for _, in := range inputs {
		if ctx.Err() != nil {
			return errors.Join(append(errs, ctx.Err())...)
		}
		start := in.UpdatedAt
		if in.LastReportAt != nil && in.LastReportAt.After(start) {
			start = *in.LastReportAt
		}
		score := DecayedScore(now, start, d.Grace, maxScore, d.DecayPerDay)
		if in.CurrentScore != nil && *in.CurrentScore == score {
			continue
		}
		if err := d.Store.UpdateReporterScore(ctx, in.Address, score, now); err != nil {
			errs = append(errs, fmt.Errorf("reporter %s: %w", in.Address, err))
			continue
		}
		switch {
		case in.CurrentScore != nil && score < *in.CurrentScore:
			d.Log.Info("reporter score decayed",
				"reporter", in.Address, "previous", *in.CurrentScore, "score", score,
				"last_activity", start, "grace", d.Grace.String())
		case in.CurrentScore != nil && score > *in.CurrentScore:
			d.Log.Info("reporter score restored",
				"reporter", in.Address, "previous", *in.CurrentScore, "score", score)
		}
	}
	return errors.Join(errs...)
}

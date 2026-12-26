package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// Defaults for the event dead-letter retry policy.
const (
	DefaultEventDLQMaxAttempts = 5
	DefaultEventDLQBaseBackoff = 30 * time.Second
	eventDLQBatchSize          = 100
	eventDLQMaxBackoff         = 24 * time.Hour
)

// eventDLQStore is the storage surface the retrier needs.
type eventDLQStore interface {
	DueEventDLQ(ctx context.Context, now time.Time, limit int) ([]store.EventDLQEntry, error)
	ResolveEventDLQ(ctx context.Context, eventID string, ev any) (bool, error)
	RecordEventDLQFailure(ctx context.Context, eventID, lastError string, attempts int, nextRetryAt time.Time, deadAt *time.Time) error
}

// EventDLQRetrier retries events that failed decoding or processing. Each
// failure backs off exponentially; after MaxAttempts the row is marked dead
// and kept for inspection.
type EventDLQRetrier struct {
	Store       eventDLQStore
	Filter      soroban.EventFilter
	MaxAttempts int
	BaseBackoff time.Duration
	BatchSize   int
	Log         *slog.Logger
	Now         func() time.Time
}

// Run retries the dead-letter events that are due once.
func (r *EventDLQRetrier) Run(ctx context.Context) error {
	clock := r.Now
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	batch := r.BatchSize
	if batch <= 0 {
		batch = eventDLQBatchSize
	}
	maxAttempts := r.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultEventDLQMaxAttempts
	}
	entries, err := r.Store.DueEventDLQ(ctx, now, batch)
	if err != nil {
		return fmt.Errorf("list due event DLQ rows: %w", err)
	}
	var errs []error
	for _, entry := range entries {
		if ctx.Err() != nil {
			return errors.Join(append(errs, ctx.Err())...)
		}
		ev, decodeErr := r.Filter.Decode(entry.Event.Info())
		if decodeErr == nil && ev == nil {
			// The current filter no longer selects this event. Retire the row
			// rather than retrying it forever.
			if _, err := r.Store.ResolveEventDLQ(ctx, entry.Event.ID, nil); err != nil {
				errs = append(errs, fmt.Errorf("retire event DLQ %s: %w", entry.Event.ID, err))
				continue
			}
			r.Log.Info("retired event DLQ row no longer selected by the event filter",
				"event_id", entry.Event.ID)
			continue
		}
		if decodeErr != nil {
			errs = append(errs, r.fail(ctx, entry, decodeErr.Error(), now, maxAttempts))
			continue
		}
		if _, err := r.Store.ResolveEventDLQ(ctx, entry.Event.ID, ev); err != nil {
			errs = append(errs, r.fail(ctx, entry, err.Error(), now, maxAttempts))
			continue
		}
		r.Log.Info("retried dead-lettered event",
			"event_id", entry.Event.ID, "ledger", entry.Event.Ledger,
			"attempt", entry.Attempts+1)
	}
	return errors.Join(errs...)
}

func (r *EventDLQRetrier) fail(ctx context.Context, entry store.EventDLQEntry, reason string, now time.Time, maxAttempts int) error {
	attempts := entry.Attempts + 1
	var deadAt *time.Time
	nextRetry := now
	if attempts >= maxAttempts {
		at := now
		deadAt = &at
	} else {
		nextRetry = now.Add(r.backoff(entry.Attempts))
	}
	if err := r.Store.RecordEventDLQFailure(ctx, entry.Event.ID, reason, attempts, nextRetry, deadAt); err != nil {
		return fmt.Errorf("record event DLQ failure %s: %w", entry.Event.ID, err)
	}
	if deadAt != nil {
		r.Log.Error("event moved to dead letter after exhausting retries",
			"event_id", entry.Event.ID, "ledger", entry.Event.Ledger,
			"attempts", attempts, "err", reason)
	} else {
		r.Log.Warn("dead-lettered event retry failed",
			"event_id", entry.Event.ID, "ledger", entry.Event.Ledger,
			"attempts", attempts, "retry_at", nextRetry, "err", reason)
	}
	return nil
}

// backoff returns the wait after the given number of failed attempts, capped
// at one day.
func (r *EventDLQRetrier) backoff(attempts int) time.Duration {
	base := r.BaseBackoff
	if base <= 0 {
		base = DefaultEventDLQBaseBackoff
	}
	d := base
	for i := 1; i < attempts; i++ {
		if d >= eventDLQMaxBackoff/2 {
			return eventDLQMaxBackoff
		}
		d *= 2
	}
	if d <= 0 || d > eventDLQMaxBackoff {
		return eventDLQMaxBackoff
	}
	return d
}

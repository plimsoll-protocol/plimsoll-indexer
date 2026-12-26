package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// EventDLQEntry is one raw event waiting to be decoded and applied again.
type EventDLQEntry struct {
	ID            int64
	Event         soroban.RawEvent
	LastError     string
	Attempts      int
	FirstFailedAt time.Time
	LastFailedAt  time.Time
	NextRetryAt   time.Time
	DeadAt        *time.Time
}

// applyFailedEvent stores an event whose decoding failed in event_dlq. The
// ingest page still commits, so one malformed event cannot stop the cursor.
func applyFailedEvent(ctx context.Context, tx pgx.Tx, e soroban.FailedEvent) error {
	topics := e.Raw.TopicXDR
	if topics == nil {
		topics = []string{}
	}
	var closedAt *time.Time
	if !e.Raw.ClosedAt.IsZero() {
		closedAt = &e.Raw.ClosedAt
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO event_dlq
		  (event_id, contract, ledger, closed_at, tx_hash, topics_xdr, value_xdr,
		   protocol_version, last_error, attempts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1)
		ON CONFLICT (event_id) DO NOTHING`,
		e.Raw.ID, e.Raw.Contract, int64(e.Raw.Ledger), closedAt, e.Raw.TxHash,
		topics, e.Raw.ValueXDR, e.Raw.ProtocolVersion, e.Error)
	if err != nil {
		return fmt.Errorf("save failed event %s: %w", e.Raw.ID, err)
	}
	return nil
}

// DueEventDLQ returns live dead-letter rows whose next retry is due, oldest
// first.
func (s *Store) DueEventDLQ(ctx context.Context, now time.Time, limit int) ([]EventDLQEntry, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	defer measureQuery("due_event_dlq")()
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id, contract, ledger, closed_at, tx_hash, topics_xdr,
		       value_xdr, protocol_version, last_error, attempts,
		       first_failed_at, last_failed_at, next_retry_at, dead_at
		FROM event_dlq
		WHERE dead_at IS NULL AND next_retry_at <= $1
		ORDER BY id
		LIMIT $2`, now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("query event DLQ: %w", err)
	}
	defer rows.Close()
	var out []EventDLQEntry
	for rows.Next() {
		var e EventDLQEntry
		var ledger int64
		var closedAt *time.Time
		if err := rows.Scan(&e.ID, &e.Event.ID, &e.Event.Contract, &ledger, &closedAt,
			&e.Event.TxHash, &e.Event.TopicXDR, &e.Event.ValueXDR, &e.Event.ProtocolVersion,
			&e.LastError, &e.Attempts, &e.FirstFailedAt, &e.LastFailedAt, &e.NextRetryAt, &e.DeadAt); err != nil {
			return nil, fmt.Errorf("scan event DLQ row: %w", err)
		}
		e.Event.Ledger = uint32(ledger)
		if closedAt != nil {
			e.Event.ClosedAt = closedAt.UTC()
		}
		e.FirstFailedAt, e.LastFailedAt, e.NextRetryAt =
			e.FirstFailedAt.UTC(), e.LastFailedAt.UTC(), e.NextRetryAt.UTC()
		if e.DeadAt != nil {
			at := e.DeadAt.UTC()
			e.DeadAt = &at
		}
		if e.Event.TopicXDR == nil {
			e.Event.TopicXDR = []string{}
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read event DLQ: %w", err)
	}
	return out, nil
}

// RecordEventDLQFailure increments a dead-letter row's attempt count and
// records when it may be retried, or marks it dead when deadAt is set.
func (s *Store) RecordEventDLQFailure(ctx context.Context, eventID, lastError string, attempts int, nextRetryAt time.Time, deadAt *time.Time) error {
	defer measureQuery("record_event_dlq_failure")()
	tag, err := s.pool.Exec(ctx, `
		UPDATE event_dlq
		SET attempts = $2, last_error = $3, last_failed_at = now(),
		    next_retry_at = $4, dead_at = $5
		WHERE event_id = $1`,
		eventID, attempts, lastError, nextRetryAt.UTC(), deadAt)
	if err != nil {
		return fmt.Errorf("record event DLQ failure for %s: %w", eventID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ResolveEventDLQ applies a retried event and removes its dead-letter row in
// one transaction. A nil event removes the row without writing a typed row,
// which is how an event the current filter no longer selects is retired.
func (s *Store) ResolveEventDLQ(ctx context.Context, eventID string, ev any) (bool, error) {
	defer measureQuery("resolve_event_dlq")()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin resolve event DLQ %s: %w", eventID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	inserted := false
	if ev != nil {
		inserted, err = applyEvent(ctx, tx, ev)
		if err != nil {
			return false, err
		}
	}
	tag, err := tx.Exec(ctx, `DELETE FROM event_dlq WHERE event_id = $1`, eventID)
	if err != nil {
		return false, fmt.Errorf("delete event DLQ row %s: %w", eventID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, ErrNotFound
	}
	if ev != nil {
		if err := refreshLatestCoverage(ctx, tx); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit resolve event DLQ %s: %w", eventID, err)
	}
	if inserted && s.Publisher != nil {
		s.Publisher.Publish([]any{ev})
	}
	return inserted, nil
}

// GetEventDLQ returns one row by event id for inspection and tests.
func (s *Store) GetEventDLQ(ctx context.Context, eventID string) (EventDLQEntry, bool, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id, contract, ledger, closed_at, tx_hash, topics_xdr,
		       value_xdr, protocol_version, last_error, attempts,
		       first_failed_at, last_failed_at, next_retry_at, dead_at
		FROM event_dlq WHERE event_id = $1`, eventID)
	if err != nil {
		return EventDLQEntry{}, false, fmt.Errorf("get event DLQ row: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return EventDLQEntry{}, false, rows.Err()
	}
	var e EventDLQEntry
	var ledger int64
	var closedAt *time.Time
	if err := rows.Scan(&e.ID, &e.Event.ID, &e.Event.Contract, &ledger, &closedAt,
		&e.Event.TxHash, &e.Event.TopicXDR, &e.Event.ValueXDR, &e.Event.ProtocolVersion,
		&e.LastError, &e.Attempts, &e.FirstFailedAt, &e.LastFailedAt, &e.NextRetryAt, &e.DeadAt); err != nil {
		return EventDLQEntry{}, false, fmt.Errorf("scan event DLQ row: %w", err)
	}
	e.Event.Ledger = uint32(ledger)
	if closedAt != nil {
		e.Event.ClosedAt = closedAt.UTC()
	}
	if e.DeadAt != nil {
		at := e.DeadAt.UTC()
		e.DeadAt = &at
	}
	return e, true, rows.Err()
}

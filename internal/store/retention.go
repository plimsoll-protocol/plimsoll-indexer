package store

import (
	"context"
	"fmt"
	"time"
)

// ArchiveOldReports deletes or archives reports and events older than retentionDays.
func (s *Store) ArchiveOldReports(ctx context.Context, retentionDays int) (int64, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	cutoff := time.Now().AddDate(0, 0, -retentionDays)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin archive old reports: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `DELETE FROM raw_events WHERE created_at < $1`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("archive old reports: %w", err)
	}
	deleted := tag.RowsAffected()
	if deleted > 0 {
		if err := recordAudit(ctx, tx, "", "retention.archive_raw_events", "retention", cutoff.UTC().Format(time.RFC3339),
			map[string]any{"retention_days": retentionDays, "raw_events": deleted}); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit archive old reports: %w", err)
	}
	return deleted, nil
}

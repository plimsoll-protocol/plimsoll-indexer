package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// partitionMonthsAhead is how many months beyond the current one always have a
// partition, so the job may fail for weeks before a report lands in the default
// partition, and even then nothing is lost.
const partitionMonthsAhead = 2

type partitionStore interface {
	EnsureReportPartitions(ctx context.Context, now time.Time, ahead int) (int, error)
}

// Partitions keeps the monthly partitions of reserve_reports ahead of the
// reports being ingested.
type Partitions struct {
	Store partitionStore
	Log   *slog.Logger
	Now   func() time.Time
}

// Run creates whatever partitions are missing.
func (p *Partitions) Run(ctx context.Context) error {
	created, err := p.Store.EnsureReportPartitions(ctx, p.Now(), partitionMonthsAhead)
	if err != nil {
		return fmt.Errorf("ensure report partitions: %w", err)
	}
	if created > 0 {
		p.Log.Info("created report partitions", "count", created)
	}
	return nil
}

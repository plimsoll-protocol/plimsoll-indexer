package store

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// reserve_reports is partitioned by the UTC month of posted_at (migration
// 0017). Months are named reserve_reports_YYYY_MM; rows of a month without a
// partition wait in reserve_reports_default.

var reportPartitionName = regexp.MustCompile(`^reserve_reports_([0-9]{4})_([0-9]{2})$`)

// reportPartition is one monthly partition of reserve_reports.
type reportPartition struct {
	Name string
	// End is the first instant after the partition's month.
	End time.Time
}

// EnsureReportPartitions creates the partitions for now's month and the ahead
// months after it, and gives every month found in the default partition one of
// its own, moving its rows there. It returns how many partitions it created.
func (s *Store) EnsureReportPartitions(ctx context.Context, now time.Time, ahead int) (int, error) {
	defer measureQuery("ensure_report_partitions")()
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT date_trunc('month', posted_at AT TIME ZONE 'UTC')::date FROM reserve_reports_default`)
	if err != nil {
		return 0, fmt.Errorf("list months in the default partition: %w", err)
	}
	months, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return 0, fmt.Errorf("list months in the default partition: %w", err)
	}
	first := time.Date(now.UTC().Year(), now.UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
	for i := range ahead + 1 {
		months = append(months, first.AddDate(0, i, 0))
	}

	created := 0
	for _, month := range months {
		// One statement, and so one short transaction, per month.
		var added bool
		if err := s.pool.QueryRow(ctx, `SELECT ensure_reserve_reports_partition($1::date)`, month).Scan(&added); err != nil {
			return created, fmt.Errorf("create report partition %s: %w", month.Format("2006-01"), err)
		}
		if added {
			created++
		}
	}
	return created, nil
}

// reportPartitions lists the monthly partitions, oldest first.
func (s *Store) reportPartitions(ctx context.Context) ([]reportPartition, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT c.relname::text
		FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'reserve_reports'::regclass
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("list report partitions: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list report partitions: %w", err)
	}
	var out []reportPartition
	for _, name := range names {
		m := reportPartitionName.FindStringSubmatch(name)
		if m == nil {
			continue // The default partition.
		}
		year, err := strconv.Atoi(m[1])
		if err != nil {
			return nil, fmt.Errorf("report partition %s: %w", name, err)
		}
		month, err := strconv.Atoi(m[2])
		if err != nil {
			return nil, fmt.Errorf("report partition %s: %w", name, err)
		}
		out = append(out, reportPartition{
			Name: name,
			End:  time.Date(year, time.Month(month)+1, 1, 0, 0, 0, 0, time.UTC),
		})
	}
	return out, nil
}

// dropReportPartitions drops the partitions that lie entirely before cutoff and
// returns how many rows they held. Each drop is a transaction of its own:
// it locks reserve_reports, which must not be held while a prune refreshes
// latest_coverage, and it gives up rather than queue every reader behind a
// lock it cannot get. A backup in progress holds such a lock for as long as it
// runs; Prune then deletes the rows instead, and the empty partition is dropped
// by the next pass.
func (s *Store) dropReportPartitions(ctx context.Context, cutoff time.Time) (int64, error) {
	partitions, err := s.reportPartitions(ctx)
	if err != nil {
		return 0, err
	}
	var dropped int64
	for _, p := range partitions {
		if p.End.After(cutoff) {
			break
		}
		n, err := s.dropReportPartition(ctx, p.Name)
		if isLockTimeout(err) {
			return dropped, nil
		}
		if err != nil {
			return dropped, fmt.Errorf("drop report partition %s: %w", p.Name, err)
		}
		dropped += n
	}
	return dropped, nil
}

func (s *Store) dropReportPartition(ctx context.Context, name string) (int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	table := pgx.Identifier{name}.Sanitize()
	var n int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&n); err != nil {
		return 0, fmt.Errorf("count rows: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
		return 0, fmt.Errorf("set lock timeout: %w", err)
	}
	if _, err := tx.Exec(ctx, `DROP TABLE `+table); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return n, nil
}

// isLockTimeout reports whether err is Postgres giving up on a lock after
// lock_timeout (lock_not_available).
func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

package store

import (
	"context"
	"fmt"
	"time"
)

// DBHealth is what one probe of the database saw.
type DBHealth struct {
	// Latency is how long the probe took, waiting for a pooled connection
	// included: a saturated pool is as slow for a request as a slow server.
	Latency time.Duration
	// OpenConnections is every connection of the pool, IdleConnections the
	// ones no query is using.
	OpenConnections int32
	IdleConnections int32
}

// DBHealth runs a trivial query and reports its latency with the state of the
// connection pool. The figures are filled in when the query fails too.
func (s *Store) DBHealth(ctx context.Context) (DBHealth, error) {
	defer measureQuery("db_health")()
	start := time.Now()
	var one int
	err := s.pool.QueryRow(ctx, `SELECT 1`).Scan(&one)
	stat := s.pool.Stat()
	h := DBHealth{
		Latency:         time.Since(start),
		OpenConnections: stat.TotalConns(),
		IdleConnections: stat.IdleConns(),
	}
	if err != nil {
		return h, fmt.Errorf("probe database: %w", err)
	}
	return h, nil
}

package store

import (
	"context"
	"fmt"
	"time"
)

// ReporterScoreInput is the data the score decay worker needs for one active
// reporter: when they last reported, when they registered, and the score stored
// now.
type ReporterScoreInput struct {
	Address      string
	LastReportAt *time.Time
	UpdatedAt    time.Time
	CurrentScore *int32
}

// ReporterScoreInputs returns every active reporter with its newest report
// date. Reporters that never reported have LastReportAt nil.
func (s *Store) ReporterScoreInputs(ctx context.Context) ([]ReporterScoreInput, error) {
	defer measureQuery("reporter_score_inputs")()
	rows, err := s.pool.Query(ctx, `
		SELECT r.address,
		       (SELECT max(rr.as_of) FROM reserve_reports rr WHERE rr.reporter = r.address),
		       r.updated_at, r.reputation_score
		FROM reporters r
		WHERE r.active
		ORDER BY r.address`)
	if err != nil {
		return nil, fmt.Errorf("query reporter score inputs: %w", err)
	}
	defer rows.Close()
	var out []ReporterScoreInput
	for rows.Next() {
		var in ReporterScoreInput
		var last *time.Time
		if err := rows.Scan(&in.Address, &last, &in.UpdatedAt, &in.CurrentScore); err != nil {
			return nil, fmt.Errorf("scan reporter score input: %w", err)
		}
		if last != nil {
			at := last.UTC()
			in.LastReportAt = &at
		}
		in.UpdatedAt = in.UpdatedAt.UTC()
		out = append(out, in)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read reporter score inputs: %w", err)
	}
	return out, nil
}

// UpdateReporterScore stores a computed reputation score for an active
// reporter. A revoked reporter is not updated and returns ErrNotFound.
func (s *Store) UpdateReporterScore(ctx context.Context, address string, score int32, at time.Time) error {
	defer measureQuery("update_reporter_score")()
	tag, err := s.pool.Exec(ctx, `
		UPDATE reporters
		SET reputation_score = $2, score_updated_at = $3
		WHERE address = $1 AND active = true`,
		address, score, at.UTC())
	if err != nil {
		return fmt.Errorf("update reporter score for %s: %w", address, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
